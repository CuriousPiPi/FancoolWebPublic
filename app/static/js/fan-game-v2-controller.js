(() => {
  "use strict";

  const api = window.FanPhysicsV2Input;
  // The standalone demo loads this file directly, so its Worker sits next to it.
  const scriptSource = typeof document !== "undefined" && document.currentScript && document.currentScript.src;
  const DEFAULT_WORKER_URL = scriptSource && typeof URL === "function"
    ? new URL("fan-game-v2-worker.js?v=sweat-meter-1", scriptSource).href
    : "fan-game-v2-worker.js?v=sweat-meter-1";
  const STEP = 1 / 240, MAX_BACKLOG = .25, MAX_BATCH_STEPS = 8, FRAME_METERS = .12 / .98;
  const TIME_EPSILON = 1e-9;
  const INPUT_DELAY_THRESHOLD = .008, INPUT_DELAY_MARGIN = 1 / 60, MAX_INPUT_DELAY = .1;

  function create({ canvas, getState, getCampaign, getTuning, onBatch, onFailure, onReady, wake, press = null,
    onInitializing = null,
    trace = null, diagnostics = null, getCatalog = null, getMotor = null, getRotorLocked = null, loadDiagnostics = null,
    getInjuryCutoff = null,
    fingerSideView = null,
    workerUrl = DEFAULT_WORKER_URL, workerType = "classic", recoverInputDelay = false,
    stepDuration = STEP, fixedInputStep = false, startupTimeoutMs = 5000, reuseWorker = false }) {
    if (!Number.isFinite(startupTimeoutMs) || startupTimeoutMs <= 0) {
      throw new RangeError("Invalid physics Worker startup timeout.");
    }
    if (!Number.isFinite(stepDuration) || stepDuration <= 0 || stepDuration > 1 / 120) {
      throw new RangeError("Invalid physics step duration.");
    }
    if (typeof fixedInputStep !== "boolean" || fixedInputStep && stepDuration > STEP) {
      throw new RangeError("Invalid fixed physics step configuration.");
    }
    if (!["classic", "module"].includes(workerType)) throw new RangeError("Invalid physics Worker type.");
    let worker = null, ready = false, paused = false, epoch = 0, sequence = 0, inFlight = null;
    let startupTimer = null, resetEpoch = null;
    let physicsState = null, damageState = null, motorState = null, resetContact = false;
    let queue = [], strokes = [], active = null, clock = null, lastToken = null, inputDelay = 0;
    let lastInputReceived = null;
    let gridOrigin = null;
    let timedActions = [], barrierTarget = null;
    const pendingBarriers = new Set();
    const pendingReady = new Set();
    const motorInspections = new Map();
    let motorInspectionId = 0;
    let lastPoint = { x: .04, y: 0 }, token = 0, failure = "";
    let previousPhysics = null;
    const costs = [], latencies = [];

    const seconds = () => performance.now() / 1000;
    const logging = () => Boolean(diagnostics && diagnostics.enabled());
    const isBusy = () => Boolean(inFlight || queue.length);
    const hasPendingInjuries = () => Boolean(damageState && damageState.pendingImpacts
      && damageState.pendingImpacts.length);
    const record = (list, value) => {
      list.push(value);
      if (list.length > 240) list.shift();
    };
    function pointOf(event) {
      const rect = canvas.getBoundingClientRect();
      if (!(rect.width > 0) || !(rect.height > 0)) throw new Error("风扇画布尺寸无效。");
      return { x: (event.clientX - rect.left - rect.width / 2) / rect.width * FRAME_METERS,
        y: (event.clientY - rect.top - rect.height / 2) / rect.width * FRAME_METERS };
    }
    function samplesOf(event) {
      const received = performance.now();
      const samples = api.pointerSamples(event, pointOf, received, performance.timeOrigin || 0)
        .sort((a, b) => a.time - b.time);
      if (logging()) diagnostics.record("pointer", { type: event.type, pointerId: event.pointerId,
        pointerType: event.pointerType, timeStamp: event.timeStamp, received,
        width: event.width, height: event.height, pressure: event.pressure, samples });
      if (samples.length) {
        const age = Math.max(0, received / 1000 - samples[samples.length - 1].time);
        if (recoverInputDelay && lastInputReceived !== null) {
          inputDelay = Math.max(0, inputDelay - Math.max(0, received - lastInputReceived) / 1000 * .1);
        }
        lastInputReceived = received;
        if (age > INPUT_DELAY_THRESHOLD) {
          inputDelay = Math.max(inputDelay, Math.min(MAX_INPUT_DELAY, age + INPUT_DELAY_MARGIN));
        }
      }
      return samples;
    }
    function stopWorker({ preserveReadyWaiters = false } = {}) {
      if (startupTimer !== null) window.clearTimeout(startupTimer);
      startupTimer = null;
      resetEpoch = null;
      if (!preserveReadyWaiters) {
        for (const pending of pendingReady) pending.reject(new Error(failure || "物理引擎已停止。"));
        pendingReady.clear();
      }
      for (const pending of motorInspections.values()) {
        window.clearTimeout(pending.timer);
        pending.reject(new Error("物理引擎已停止，无法检查电机负载。"));
      }
      motorInspections.clear();
      if (worker) worker.terminate();
      worker = null;
      ready = false;
    }
    function clearPending() {
      for (const reject of pendingBarriers) reject(new Error(failure || "物理计算已中断。"));
      pendingBarriers.clear();
      epoch += 1;
      inFlight = null;
      queue = [];
      timedActions = [];
      barrierTarget = null;
      strokes = [];
      active = null;
      clock = null;
      gridOrigin = null;
      lastToken = null;
      inputDelay = 0;
      lastInputReceived = null;
      resetContact = true;
      if (press) press.release();
    }
    function fail(error, completed = inFlight, response = null) {
      if (paused) return;
      failure = error && error.message ? error.message : String(error);
      if (logging()) diagnostics.pause({
        message: failure, stack: error && error.stack,
        replay: completed && completed.replay || null, response,
        controller: { epoch, sequence, clock, inputDelay, lastToken, lastPoint,
          ready, costs, latencies, elapsedMs: completed ? (seconds() - completed.sent) * 1000 : null,
          state: physicsState, damageState, motorState, tuning: getTuning(), campaign: getCampaign(),
          queue: queue.map(item => item.action ? { action: true } : { steps: item.steps, duration: item.duration }),
          strokes: strokes.map(stroke => ({ id: stroke.id, token: stroke.token, start: stroke.start,
            end: stroke.end, samples: stroke.trajectory.samples, committedTime: stroke.trajectory.committedTime,
            forces: stroke.forces })) },
      });
      paused = true;
      stopWorker();
      clearPending();
      onFailure(failure);
    }
    function startWorker({ preserveReadyWaiters = false } = {}) {
      stopWorker({ preserveReadyWaiters });
      previousPhysics = null;
      try {
        onInitializing?.();
        if (!api) throw new Error("新版输入轨迹模块未加载。");
        worker = new Worker(workerUrl, { type: workerType });
        const current = worker;
        worker.addEventListener("message", event => {
          if (current !== worker) return;
          const data = event.data;
          if (data.requestId !== undefined) {
            const pending = motorInspections.get(data.requestId);
            if (!pending) return;
            motorInspections.delete(data.requestId);
            window.clearTimeout(pending.timer);
            if (data.type === "error") pending.reject(new Error(data.message));
            else if (data.type !== "motorInspection" || !data.result
              || !Number.isFinite(data.result.resistance) || data.result.resistance < 0
              || typeof data.result.stalled !== "boolean") {
              pending.reject(new Error("电机负载检查结果无效。"));
            } else pending.resolve(data.result);
            return;
          }
          if (data.type === "resetReady" && (resetEpoch === null || data.epoch !== resetEpoch)) return;
          if (data.type === "ready" || data.type === "resetReady") {
            if (startupTimer !== null) window.clearTimeout(startupTimer);
            startupTimer = null;
            resetEpoch = null;
            ready = true;
            paused = false;
            failure = "";
            clock = seconds();
            gridOrigin = clock;
            if (logging()) diagnostics.record("worker-ready", { epoch, ...(data.engine ? { engine: data.engine } : {}) });
            onReady();
            for (const pending of pendingReady) pending.resolve();
            pendingReady.clear();
            drain();
            wake();
            return;
          }
          if (data.type === "error" && resetEpoch !== null && data.epoch === resetEpoch
              && data.sequence === undefined) {
            startWorker({ preserveReadyWaiters: true });
            return;
          }
          if (data.type === "error" && data.sequence === undefined) {
            fail(new Error(`物理引擎初始化失败：${data.message}`));
            return;
          }
          if (!inFlight || data.epoch !== epoch || data.sequence !== inFlight.sequence) return;
          const completed = inFlight;
          inFlight = null;
          try {
            if (logging()) diagnostics.record("worker-result", { ...data,
              elapsedMs: (seconds() - completed.sent) * 1000 });
            if (data.type === "error") throw new Error(`物理计算失败：${data.message}`);
            if (data.type !== "result" || !data.result) throw new Error("物理引擎返回了无效结果。");
            if (seconds() - completed.sent > MAX_BACKLOG) throw new Error("物理计算延迟超过 250 毫秒。");
            if (data.result.status !== "advanced") {
              throw new Error(`接触求解未完成：${data.result.reason || "未知原因"}`);
            }
            if (!data.result.state || !data.result.damageState || !Array.isArray(data.result.records)
              || !data.result.records.length || data.result.records.length > completed.steps.length
              || data.result.records.length !== completed.steps.length
                && (!completed.breakOnInjury || !data.result.records.at(-1)?.injuries?.length)) {
              throw new Error("物理引擎返回了不完整的子步。");
            }
            const result = data.result, last = result.records[result.records.length - 1];
            const remainingSteps = completed.steps.slice(result.records.length);
            const remainingDuration = remainingSteps.reduce((sum, step) => sum + step.dt, 0);
            if (!Number.isFinite(data.cost) || data.cost < 0 || !last
              || !Number.isFinite(result.state.time) || !Number.isFinite(result.state.omega)
              || !result.state.pose || !Number.isFinite(result.state.pose.angle)
              || !result.state.pose.finger || !Array.isArray(result.state.pose.finger.root)
              || result.state.pose.finger.root.length !== 3
              || !result.state.pose.finger.root.every(Number.isFinite)
              || !Array.isArray(result.damageState.broken) || !Array.isArray(result.damageState.impactWindows)
              || Math.abs(last.endTime - result.state.time) > 1e-9
              || last.omega !== result.state.omega
              || result.records.some((record, index) => !record
                || Math.abs(record.dt - completed.steps[index].dt) > 1e-9
                || completed.rotorLocked && (!Number.isFinite(record.rotorContactTorque)
                  || record.omega !== 0 || record.deltaAngle !== 0))) {
              throw new Error("物理引擎返回了无效的状态。");
            }
            if (completed.thermal && (!result.motorState
              || !Number.isFinite(result.motorState.temperature) || result.motorState.temperature < -273.15
              || !Number.isFinite(result.motorState.power)
              || result.motorState.power <= 0 || !Number.isFinite(result.motorState.maxTorque)
              || result.motorState.maxTorque <= 0 || !Number.isFinite(result.motorState.cooling)
              || result.motorState.cooling <= 0 || !Number.isFinite(result.motorState.ratedLoss)
              || result.motorState.ratedLoss <= 0 || !Number.isFinite(result.motorState.ratedHeatTorque)
              || result.motorState.ratedHeatTorque <= 0 || typeof result.motorState.key !== "string")) {
              throw new Error("物理引擎返回了无效的电机热状态。");
            }
            if (remainingSteps.length) queue.unshift({ steps: remainingSteps, duration: remainingDuration,
              endTime: completed.endTime });
            onBatch(data.result.records, completed.endTime - remainingDuration);
            physicsState = data.result.state;
            damageState = data.result.damageState;
            const cutoff = getInjuryCutoff ? getInjuryCutoff() : null;
            if (Number.isFinite(cutoff) && cutoff <= completed.endTime - remainingDuration + TIME_EPSILON
              && damageState.pendingImpacts && damageState.pendingImpacts.length) {
              damageState = { ...damageState, pendingImpacts: [] };
            }
            motorState = result.motorState || null;
            record(costs, data.cost);
            record(latencies, (seconds() - completed.sent) * 1000);
            drain();
            continueBarrierCatchup();
            wake();
          } catch (error) {
            fail(error, completed, data);
          }
        });
        worker.addEventListener("error", event => {
          if (current !== worker) return;
          if (event.preventDefault) event.preventDefault();
          if (resetEpoch !== null) {
            startWorker({ preserveReadyWaiters: true });
            return;
          }
          fail(new Error(`物理 Worker 不可用：${event.message || "未知错误"}`));
        });
        startupTimer = window.setTimeout(() => {
          if (current === worker && !ready) fail(new Error("物理引擎初始化超时。"));
        }, startupTimeoutMs);
        worker.postMessage({ type: "initialize" });
      } catch (error) {
        fail(new Error(`无法启动物理 Worker：${error.message}`));
      }
    }
    function splitAtCutoff(frame, cutoff) {
      const start = frame.endTime - frame.duration;
      if (!Number.isFinite(cutoff) || cutoff <= start + TIME_EPSILON
        || cutoff >= frame.endTime - TIME_EPSILON) return frame;
      const before = [], after = [];
      let time = start;
      for (const step of frame.steps) {
        const end = time + step.dt;
        if (end <= cutoff + TIME_EPSILON) before.push(step);
        else if (time >= cutoff - TIME_EPSILON) after.push(step);
        else {
          const first = { ...step, dt: cutoff - time }, second = { ...step, dt: end - cutoff };
          delete second.fingerStart;
          if (step.held) {
            const input = step._input;
            if (!input) throw new Error("缺少挑战截止时间的输入轨迹。");
            const trajectory = new api.InputTrajectory();
            trajectory.begin("cutoff", input.samples[0]);
            trajectory.append("cutoff", input.samples.slice(1));
            const point = trajectory.at(cutoff);
            first.root = [point.x, point.y];
            if (fixedInputStep) {
              const a = trajectory.average(time, cutoff), b = trajectory.average(cutoff, end);
              first.rootAverage = [a.x, a.y];
              second.rootAverage = [b.x, b.y];
              first.targetSpeed = a.speed;
              second.targetSpeed = b.speed;
              if (input.forces) {
                first.pressForce = averageForce(input.forces, time, cutoff);
                second.pressForce = averageForce(input.forces, cutoff, end);
              }
            } else {
              const a = trajectory.at((time + cutoff) / 2), b = trajectory.at((cutoff + end) / 2);
              first.targetSpeed = Math.hypot(a.vx, a.vy);
              second.targetSpeed = Math.hypot(b.vx, b.vy);
              if (input.forces) {
                first.pressForce = forceAt(input.forces, (time + cutoff) / 2);
                second.pressForce = forceAt(input.forces, (cutoff + end) / 2);
              }
            }
          }
          before.push(first);
          after.push(second);
        }
        time = end;
      }
      if (after.length) queue.unshift({ steps: after, duration: frame.endTime - cutoff, endTime: frame.endTime });
      return { steps: before, duration: cutoff - start, endTime: cutoff };
    }
    function drain() {
      if (paused || !ready || inFlight) return;
      while (queue.length && queue[0].action) {
        const action = queue.shift().action;
        try { action(); } catch (error) { fail(error); return; }
        if (paused) return;
      }
      if (!queue.length) return;
      try {
        let frame = queue.shift();
        const injuryCutoff = getInjuryCutoff ? getInjuryCutoff() : null;
        frame = splitAtCutoff(frame, injuryCutoff);
        const state = getState();
        const job = {
          state: physicsState, damageState, motorState, resetContact,
          angle: state.angle, omega: state.omega, campaign: getCampaign(),
          missing: state.brokenBlades.map((blade, index) => blade ? index : null).filter(index => index !== null),
          tuning: getTuning(), steps: frame.steps.map(({ _input, ...step }) => step), trace: Boolean(trace && trace()),
          ...(loadDiagnostics && loadDiagnostics() ? { loadDiagnostics: true } : {}),
          ...(fingerSideView && fingerSideView() ? { fingerSideView: true } : {}),
          debug: logging(), captureContacts: Boolean(diagnostics && diagnostics.captureContacts && diagnostics.captureContacts()),
          catalog: getCatalog ? getCatalog() : undefined,
          motor: getMotor ? getMotor(frame.endTime) : null,
          rotorLocked: Boolean(getRotorLocked && getRotorLocked()),
          injuryCutoff, frameEndTime: frame.endTime, breakOnInjury: injuryCutoff !== null,
        };
        inFlight = { sequence: ++sequence, sent: seconds(), steps: frame.steps, endTime: frame.endTime,
          thermal: Boolean(job.motor && job.motor.thermal), rotorLocked: job.rotorLocked,
          breakOnInjury: job.breakOnInjury,
          ...(job.debug ? { replay: { job, previousPhysics } } : {}) };
        if (job.debug) diagnostics.record("worker-submit", { epoch, sequence,
          replay: inFlight.replay, queued: queue.length, inputDelay });
        previousPhysics = job.tuning.physics || null;
        worker.postMessage({ type: "frame", epoch, sequence, job });
        resetContact = false;
      } catch (error) {
        fail(new Error(`无法提交物理计算：${error.message}`));
      }
    }
    function enqueue(steps, duration, endTime) {
      if (!steps.length) return;
      let offset = 0, batchStart = endTime - duration;
      while (offset < steps.length) {
        const tail = queue[queue.length - 1];
        const available = tail && tail.steps ? MAX_BATCH_STEPS - tail.steps.length : 0;
        const count = Math.min(steps.length - offset, available || MAX_BATCH_STEPS);
        const batch = steps.slice(offset, offset + count);
        const batchDuration = batch.reduce((sum, step) => sum + step.dt, 0);
        const batchEnd = offset + count === steps.length ? endTime : batchStart + batchDuration;
        if (available) {
          tail.steps.push(...batch);
          tail.duration += batchDuration;
          tail.endTime = batchEnd;
        } else queue.push({ steps: batch, duration: batchDuration, endTime: batchEnd });
        offset += count;
        batchStart = batchEnd;
      }
      if (queue.reduce((sum, item) => sum + (item.duration || 0), 0) > MAX_BACKLOG + TIME_EPSILON) {
        fail(new Error("待处理的物理时间超过 250 毫秒。"));
        return;
      }
      drain();
    }
    function begin(event) {
      if (paused || !ready) return false;
      try {
        if (press && press.intercept(event)) return false;
        const samples = samplesOf(event);
        if (!samples.length) throw new Error("无法读取触摸位置。");
        const first = samples[0];
        if (!isBusy() && !strokes.length && !getState().omega && lastToken === null && !hasPendingInjuries()) {
          clock = first.time;
          gridOrigin = clock;
        }
        const start = Math.max(first.time, clock === null ? first.time : clock);
        const trajectory = new api.InputTrajectory();
        trajectory.begin(event.pointerId, { ...first, time: start });
        trajectory.append(event.pointerId, samples.slice(1));
        active = { trajectory, id: event.pointerId, token: ++token, start, end: null,
          forces: press ? [{ time: start, force: press.sample(event, start, true) }] : null };
        strokes.push(active);
        return true;
      } catch (error) {
        fail(error);
        return false;
      }
    }
    function move(event) {
      if (!active || active.id !== event.pointerId || paused) return;
      try {
        const samples = samplesOf(event);
        active.trajectory.append(event.pointerId, samples);
        if (active.forces && samples.length) {
          const time = Math.max(samples[samples.length - 1].time, active.forces[active.forces.length - 1].time);
          active.forces.push({ time, force: press.sample(event, time) });
        }
      } catch (error) { fail(error); }
    }
    function end(event) {
      if (!active || event && active.id !== event.pointerId) return;
      try {
        if (event && event.type === "pointerup" && Number.isFinite(event.clientX) && Number.isFinite(event.clientY)) {
          active.trajectory.append(event.pointerId, samplesOf(event));
        }
        const eventTime = event && Number.isFinite(event.timeStamp) && event.timeStamp > 0
          && event.timeStamp <= performance.now() + 1 ? event.timeStamp / 1000 : seconds();
        active.end = Math.max(active.start, active.trajectory.committedTime, eventTime);
        active = null;
        if (press) press.release();
        wake();
      } catch (error) { fail(error); }
    }
    function forceAt(forces, time) {
      let index = 0;
      while (index + 1 < forces.length && forces[index + 1].time <= time) index += 1;
      return forces[index].force;
    }
    function averageForce(forces, from, to) {
      let time = from, force = forceAt(forces, from), impulse = 0;
      for (const sample of forces) {
        if (sample.time <= from) continue;
        if (sample.time >= to) break;
        impulse += force * (sample.time - time);
        time = sample.time;
        force = sample.force;
      }
      return (impulse + force * (to - time)) / (to - from);
    }
    function sampleAt(stroke, time) {
      const committed = stroke.trajectory.committedTime;
      // A boundary merged within TIME_EPSILON may precede the stroke's first committed sample.
      if (time < committed && committed - time <= TIME_EPSILON) time = committed;
      return stroke.trajectory.at(time);
    }
    function snapshotInput(stroke, start, end) {
      const samples = stroke.trajectory.samples;
      let first = 0, last;
      while (first + 1 < samples.length && samples[first + 1].time <= start) first += 1;
      last = first;
      while (last + 1 < samples.length && samples[last].time <= end) last += 1;
      return { samples: samples.slice(first, last + 1).map(item => ({ ...item })),
        forces: stroke.forces ? stroke.forces.map(item => ({ ...item })) : null };
    }
    if (press && press.onChange) press.onChange((force, time) => {
      if (logging()) diagnostics.record("press-change", { force, time });
      if (!active || paused) return;
      active.forces.push({ time: Math.max(time, active.forces[active.forces.length - 1].time), force });
      wake();
    });
    function prepare(now = seconds(), flush = false) {
      try {
        prepareFrame(now, flush);
      } catch (error) {
        fail(new Error(`无法处理物理输入：${error.message}`));
      }
    }
    function prepareFrame(now, flush) {
      if (paused || !ready) return;
      if (inFlight && seconds() - inFlight.sent > MAX_BACKLOG) {
        fail(new Error("物理计算延迟超过 250 毫秒。"));
        return;
      }
      let targetTime = flush ? now : now - inputDelay;
      if (clock === null) { clock = targetTime; gridOrigin = clock; }
      const state = getState();
      const release = upTo => {
        while (timedActions.length && timedActions[0].time <= upTo + TIME_EPSILON) queue.push({ action: timedActions.shift().action });
      };
      if (!state.omega && !(getMotor && getMotor()) && !active && !strokes.length && lastToken === null
        && !isBusy() && !hasPendingInjuries()) {
        clock = targetTime;
        gridOrigin = clock;
        release(Infinity);
        drain();
        return;
      }
      if (targetTime <= clock) {
        release(clock);
        drain();
        return;
      }
      if (targetTime - clock > MAX_BACKLOG) {
        const gap = targetTime - clock;
        if (gap <= 2 * MAX_BACKLOG && !active && !strokes.length && lastToken === null && !isBusy()) {
          if (logging()) diagnostics.record("animation-catchup", { clock, targetTime, gap });
          targetTime = clock + MAX_BACKLOG;
        } else {
          if (logging()) diagnostics.record("animation-gap", { clock, targetTime, gap,
            active: Boolean(active), strokes: strokes.length, lastToken, busy: isBusy() });
          fail(new Error("动画间隔超过 250 毫秒。"));
          return;
        }
      }
      if (fixedInputStep && !flush) {
        targetTime = gridOrigin + Math.floor((targetTime - gridOrigin + TIME_EPSILON) / stepDuration) * stepDuration;
        if (targetTime <= clock + TIME_EPSILON) {
          release(clock);
          drain();
          return;
        }
      }
      const boundaries = [clock, targetTime];
      const injuryCutoff = getInjuryCutoff ? getInjuryCutoff() : null;
      if (Number.isFinite(injuryCutoff) && injuryCutoff > clock && injuryCutoff < targetTime) {
        boundaries.push(injuryCutoff);
      }
      if (fixedInputStep) {
        const first = Math.floor((clock - gridOrigin + TIME_EPSILON) / stepDuration) + 1;
        for (let tick = first; gridOrigin + tick * stepDuration < targetTime - TIME_EPSILON; tick++) {
          boundaries.push(gridOrigin + tick * stepDuration);
        }
      }
      for (const stroke of strokes) {
        for (const time of [stroke.start, stroke.end,
          ...stroke.trajectory.samples.filter(item => !fixedInputStep || item.jump).map(item => item.time),
          ...(fixedInputStep ? [] : stroke.forces || []).map(item => item.time)]) {
          if (time !== null && time > clock && time < targetTime) boundaries.push(time);
        }
      }
      for (const item of timedActions) if (item.time > clock && item.time < targetTime) boundaries.push(item.time);
      boundaries.sort((a, b) => a - b);
      const times = [];
      for (const time of boundaries) {
        if (!times.length || time - times[times.length - 1] > TIME_EPSILON) times.push(time);
      }
      let steps = [], chunkStart = times[0];
      for (let boundary = 1; boundary < times.length; boundary += 1) {
        const from = times[boundary - 1], to = times[boundary];
        const count = fixedInputStep ? 1 : Math.max(1, Math.ceil((to - from) / stepDuration));
        const duration = (to - from) / count;
        for (let i = 0; i < count; i += 1) {
          const start = from + duration * i, finish = i === count - 1 ? to : start + duration;
          const middle = (start + finish) / 2;
          const stroke = strokes.find(item => middle >= item.start && (item.end === null || middle < item.end));
          const held = Boolean(stroke), nextToken = held ? stroke.token : null;
          let point = lastPoint, targetSpeed = 0, fingerStart = null, rootAverage = null;
          if (stroke) {
            const motion = sampleAt(stroke, middle);
            const endsWithJump = stroke.trajectory.samples.some(item => item.jump && Math.abs(item.time - finish) < TIME_EPSILON);
            const target = endsWithJump ? motion : sampleAt(stroke, finish);
            point = { x: target.x, y: target.y };
            targetSpeed = Math.hypot(motion.vx, motion.vy);
            if (fixedInputStep) {
              const average = stroke.trajectory.average(Math.max(start, stroke.trajectory.committedTime), finish);
              rootAverage = [average.x, average.y];
              targetSpeed = average.speed;
            }
            const jump = stroke.trajectory.samples.some(item => item.jump && Math.abs(item.time - start) < TIME_EPSILON);
            if (lastToken !== nextToken || jump) {
              const initial = sampleAt(stroke, start);
              fingerStart = { x: initial.x, y: initial.y, discontinuity: jump && lastToken === nextToken };
            }
            lastPoint = point;
          } else if (lastToken !== null) {
            fingerStart = { ...lastPoint, discontinuity: false };
          }
          lastToken = nextToken;
          // Avoid a rounded-up second native step for a full tick expressed as two large timestamps.
          const dt = fixedInputStep && Math.abs(finish - start - stepDuration) <= TIME_EPSILON
            ? stepDuration : finish - start;
          const step = { dt, root: [point.x, point.y],
            held, targetSpeed, fingerStart, pointerToken: nextToken };
          if (stroke && getInjuryCutoff) step._input = snapshotInput(stroke, start, finish);
          if (rootAverage) step.rootAverage = rootAverage;
          if (stroke && stroke.forces) step.pressForce = fixedInputStep
            ? averageForce(stroke.forces, start, finish) : forceAt(stroke.forces, middle);
          steps.push(step);
          if (timedActions.length && timedActions[0].time <= finish + TIME_EPSILON) {
            enqueue(steps, finish - chunkStart, finish);
            if (paused) return;
            release(finish);
            steps = [];
            chunkStart = finish;
          } else if (Number.isFinite(injuryCutoff) && Math.abs(finish - injuryCutoff) <= TIME_EPSILON) {
            enqueue(steps, finish - chunkStart, finish);
            if (paused) return;
            queue.push({ action: () => {} });
            steps = [];
            chunkStart = finish;
          }
        }
      }
      clock = targetTime;
      for (const stroke of strokes) {
        const through = Math.min(targetTime, stroke.end === null ? targetTime : stroke.end);
        if (through >= stroke.trajectory.committedTime) stroke.trajectory.commit(through);
        if (stroke.forces) {
          let keep = 0;
          while (keep + 1 < stroke.forces.length && stroke.forces[keep + 1].time <= through) keep += 1;
          if (keep) stroke.forces.splice(0, keep);
        }
      }
      strokes = strokes.filter(stroke => stroke.end === null || stroke.end > targetTime);
      enqueue(steps, targetTime - chunkStart, targetTime);
      if (paused) return;
      release(targetTime);
      drain();
    }
    function continueBarrierCatchup() {
      if (barrierTarget === null || paused || !ready || isBusy()) return;
      if (clock !== null && clock >= barrierTarget - TIME_EPSILON) {
        barrierTarget = null;
        return;
      }
      prepare(barrierTarget, true);
    }
    function afterPending(action, event = null) {
      if (logging()) diagnostics.record("queued-action", { type: event && event.type,
        control: event && event.target && event.target.id, value: event && event.target && event.target.value });
      if (paused || !ready) {
        action();
        return;
      }
      let through = seconds();
      if (event) {
        if (event.pointerId !== undefined && Number.isFinite(event.clientX) && Number.isFinite(event.clientY)) {
          try {
            const samples = samplesOf(event);
            if (!samples.length) throw new Error("无法读取触摸位置。");
            through = samples[samples.length - 1].time;
          } catch (error) {
            fail(new Error(`无法处理物理输入：${error.message}`));
            return;
          }
        } else if (Number.isFinite(event.timeStamp) && event.timeStamp > 0
          && event.timeStamp <= performance.now() + 1) {
          through = event.timeStamp / 1000;
        }
      }
      // Run the action once the delayed simulation clock reaches the event time. Flushing ahead to the
      // event would push the clock past the input delay and freeze the rotor until real time catches up.
      if (clock !== null && through <= clock) queue.push({ action });
      else {
        timedActions.push({ time: through, action });
        timedActions.sort((a, b) => a.time - b.time);
      }
      drain();
      wake();
    }
    function drainThroughNow() {
      if (paused || !ready) return Promise.reject(new Error(failure || "物理引擎尚未就绪。"));
      const time = performance.now();
      return new Promise((resolve, reject) => {
        pendingBarriers.add(reject);
        afterPending(() => {
          pendingBarriers.delete(reject);
          resolve();
        }, { timeStamp: time });
        barrierTarget = Math.max(barrierTarget === null ? -Infinity : barrierTarget, time / 1000);
        prepare(time / 1000, true);
        continueBarrierCatchup();
      });
    }
    function whenReady() {
      if (ready && !paused) return Promise.resolve();
      if (paused || !worker) return Promise.reject(new Error(failure || "物理引擎尚未就绪。"));
      return new Promise((resolve, reject) => pendingReady.add({ resolve, reject }));
    }
    function inspectMotor(motor) {
      if (paused || !ready || !worker) return Promise.reject(new Error("物理引擎尚未就绪。"));
      const requestId = ++motorInspectionId;
      return new Promise((resolve, reject) => {
        const timer = window.setTimeout(() => {
          motorInspections.delete(requestId);
          reject(new Error("电机负载检查超时。"));
        }, 5000);
        motorInspections.set(requestId, { resolve, reject, timer });
        try {
          worker.postMessage({ type: "inspectMotor", requestId, job: {
            campaign: getCampaign(),
            missing: getState().brokenBlades.map((blade, index) => blade ? index : null)
              .filter(index => index !== null),
            tuning: getTuning(), catalog: getCatalog ? getCatalog() : undefined, motor,
          } });
        } catch (error) {
          motorInspections.delete(requestId);
          window.clearTimeout(timer);
          reject(error);
        }
      });
    }
    function impellerChanged() {
      if (damageState) damageState = { ...damageState, broken: [], impactWindows: [],
        cutWindows: [], pressureRegions: [] };
      resetContact = true;
    }
    function restart({ preserveState = false } = {}) {
      if (logging()) diagnostics.record("restart", { preserveState });
      const canReuse = reuseWorker && worker && ready && !paused && !motorInspections.size;
      clearPending();
      if (!preserveState) physicsState = damageState = motorState = null;
      paused = false;
      failure = "";
      if (canReuse) {
        ready = false;
        previousPhysics = null;
        resetEpoch = epoch;
        const current = worker, requested = resetEpoch;
        startupTimer = window.setTimeout(() => {
          if (current === worker && resetEpoch === requested) startWorker({ preserveReadyWaiters: true });
        }, startupTimeoutMs);
        try {
          worker.postMessage({ type: "reset", epoch: requested });
        } catch (error) {
          startWorker({ preserveReadyWaiters: true });
        }
        return;
      }
      startWorker();
    }
    function suspend() {
      if (logging()) diagnostics.record("suspend", {});
      stopWorker();
      clearPending();
    }
    const controller = {
      begin, move, end, prepare, afterPending, drainThroughNow, whenReady, inspectMotor, impellerChanged, restart, suspend,
      resume() { restart({ preserveState: true }); },
      usable() { return ready && !paused; },
      paused() { return paused; },
      hasWork() { return !paused && (isBusy() || timedActions.length > 0 || Boolean(active) || strokes.length > 0
        || lastToken !== null || hasPendingInjuries()); },
      currentToken() { return active ? active.token : null; },
      snapshot() { return { ready, paused, failure, inFlight: Boolean(inFlight), queued: queue.length,
        omega: physicsState ? physicsState.omega : null, costs: [...costs], latencies: [...latencies],
        ...(fixedInputStep ? { fixedInputStep: stepDuration } : {}) }; },
    };
    startWorker();
    return controller;
  }

  window.FanGamePhysicsV2 = { create };
})();
