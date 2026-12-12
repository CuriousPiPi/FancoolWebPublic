(function (root, factory) {
  "use strict";
  const defaults = root?.fanGameClient?.catalog || (typeof module === "object" && module.exports
    ? require("./fan-game-demo-catalog.js") : root.FanGameDemoCatalog);
  function create(catalog) {
    const api = factory(catalog);
    api.create = create;
    return api;
  }
  const api = create(defaults);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanGameV2PressCurve = api;
})(typeof self !== "undefined" ? self : typeof window !== "undefined" ? window : null, function (defaults) {
  "use strict";

  const MIN_FORCE = .1, MAX_FORCE = defaults.physics.maxPressForce, LIMIT_FORCE = 20,
    MANUAL_DEFAULT = defaults.press.manualDefault, WHEEL_STEPS = defaults.press.wheelSteps,
    MAX_WHEEL_STEPS = 1000;
  // Default forces mapped to the light, medium and firm calibration presses; players may edit them.
  const CALIBRATION_FORCES = Object.freeze([...defaults.press.calibrationForces]);
  const FORCE_COLORS = Object.freeze([
    [1, [34, 197, 94]], [2, [234, 179, 8]], [3, [249, 115, 22]], [4, [239, 68, 68]],
  ]);
  const MIN_STEP_RATIO = 1.05;
  const clamp = (value, min, max) => Math.min(max, Math.max(min, value));

  function normalizeLevels(levels, max = LIMIT_FORCE) {
    if (!Array.isArray(levels) || levels.length !== CALIBRATION_FORCES.length
      || !levels.every(level => Number.isFinite(level))) throw new RangeError("三档下压力必须是数字。");
    const result = levels.map(level => Math.round(level * 100) / 100);
    if (result.some(level => level < MIN_FORCE || level > max)) {
      throw new RangeError(`三档下压力须在 ${MIN_FORCE}–${max} N 之间。`);
    }
    if (result[1] <= result[0] || result[2] <= result[1]) throw new RangeError("三档下压力须依次增大。");
    return result;
  }

  if (!Number.isFinite(MAX_FORCE) || MAX_FORCE <= MIN_FORCE || MAX_FORCE > LIMIT_FORCE
    || !Number.isFinite(MANUAL_DEFAULT) || MANUAL_DEFAULT < MIN_FORCE || MANUAL_DEFAULT > MAX_FORCE) {
    throw new RangeError("默认下压力超出范围。");
  }
  if (CALIBRATION_FORCES.length !== 3) throw new RangeError("必须设置三档下压力。");
  if (!Number.isInteger(WHEEL_STEPS) || WHEEL_STEPS < 1 || WHEEL_STEPS > MAX_WHEEL_STEPS) {
    throw new RangeError("默认滚轮级数无效。");
  }
  normalizeLevels(CALIBRATION_FORCES);

  // Touch contact size in CSS pixels, or null when the device does not report one.
  function sizeOf(event) {
    if (!event || event.pointerType !== "touch") return null;
    const width = Number(event.width), height = Number(event.height);
    if (!Number.isFinite(width) || !Number.isFinite(height) || Math.max(width, height) <= 1) return null;
    return (width + height) / 2;
  }

  function buildCurve(sizes, levels = CALIBRATION_FORCES) {
    if (!Array.isArray(sizes) || sizes.length !== CALIBRATION_FORCES.length
      || !sizes.every(size => Number.isFinite(size) && size > 0)) {
      throw new RangeError("校准数据无效。");
    }
    for (let i = 1; i < sizes.length; i += 1) {
      if (sizes[i] < sizes[i - 1] * MIN_STEP_RATIO) {
        throw new RangeError("三次按压的触控尺寸区别不足，请拉开轻、中、重的力度差异后重试。");
      }
    }
    return { sizes: [...sizes], forces: normalizeLevels([...levels]) };
  }

  // Piecewise linear in log-force between the calibrated presses, held at the light and firm levels outside them.
  function forceAt(curve, size, max = MAX_FORCE) {
    const { sizes, forces } = curve;
    const low = Math.min(max, forces[0]), high = Math.min(max, forces[forces.length - 1]);
    if (!(size > sizes[0])) return low;
    if (size >= sizes[sizes.length - 1]) return high;
    let i = 0;
    while (i < sizes.length - 2 && size > sizes[i + 1]) i += 1;
    const t = (size - sizes[i]) / (sizes[i + 1] - sizes[i]);
    const log = Math.log(forces[i]) + t * (Math.log(forces[i + 1]) - Math.log(forces[i]));
    return clamp(Math.exp(log), low, high);
  }

  function createSmoother(tau = .04) {
    let value = null, time = null;
    return {
      reset() { value = time = null; },
      push(at, next) {
        if (value === null || time === null) value = next;
        else {
          const dt = Math.max(0, at - time);
          value += (next - value) * (1 - Math.exp(-dt / tau));
        }
        time = time === null ? at : Math.max(time, at);
        return value;
      },
    };
  }

  function normalizeSaved(saved) {
    const result = { mode: "manual", manual: MANUAL_DEFAULT, manualDefault: MANUAL_DEFAULT,
      levels: [...CALIBRATION_FORCES], wheelSteps: WHEEL_STEPS, curve: null, prompted: false };
    if (!saved || typeof saved !== "object") return result;
    if (Number.isInteger(saved.wheelSteps) && saved.wheelSteps >= 1 && saved.wheelSteps <= MAX_WHEEL_STEPS) {
      result.wheelSteps = saved.wheelSteps;
    }
    try {
      if (saved.levels) result.levels = normalizeLevels(saved.levels);
    } catch (error) {
      result.levels = [...CALIBRATION_FORCES];
    }
    // A manual value still equal to the default it was saved under follows later default changes.
    const savedDefault = Number.isFinite(saved.manualDefault) ? saved.manualDefault : 1;
    if (Number.isFinite(saved.manual) && saved.manual !== savedDefault) {
      result.manual = clamp(saved.manual, MIN_FORCE, LIMIT_FORCE);
    }
    try {
      if (saved.curve) result.curve = buildCurve(saved.curve.sizes, result.levels);
    } catch (error) {
      result.curve = null;
    }
    result.prompted = saved.prompted === true;
    if (saved.mode === "auto" && result.curve) result.mode = "auto";
    return result;
  }

  function wheelStep(value, direction, min, max, steps) {
    if (max <= min) return min;
    const size = (max - min) / steps;
    const position = (clamp(value, min, max) - min) / size, nearest = Math.round(position);
    const index = Math.abs(position - nearest) < 1e-6 ? nearest + direction
      : direction > 0 ? Math.ceil(position) : Math.floor(position);
    return min + clamp(index, 0, steps) * size;
  }

  function forceColor(value) {
    const upper = FORCE_COLORS.findIndex(([force]) => value <= force);
    if (upper <= 0) return `rgb(${FORCE_COLORS[upper < 0 ? FORCE_COLORS.length - 1 : 0][1].join(", ")})`;
    const [high, highColor] = FORCE_COLORS[upper], [low, lowColor] = FORCE_COLORS[upper - 1];
    const ratio = (value - low) / (high - low);
    return `rgb(${lowColor.map((channel, i) => Number((channel + (highColor[i] - channel) * ratio).toFixed(4))).join(", ")})`;
  }

  return { MIN_FORCE, MAX_FORCE, LIMIT_FORCE, MANUAL_DEFAULT, WHEEL_STEPS, MAX_WHEEL_STEPS, CALIBRATION_FORCES, sizeOf, normalizeLevels, buildCurve,
    forceAt, forceColor, wheelStep, createSmoother, normalizeSaved };
});

(() => {
  "use strict";
  if (typeof window === "undefined" || typeof document === "undefined") return;
  let curves = window.FanGameV2PressCurve;
  const STORAGE_KEY = window.__FAN_GAME_PHYSX_DEMO === true
    ? window.__FAN_GAME_PHYSX_ANALYTIC_DEMO === true ? "fanGamePress.physxAnalyticV1" : "fanGamePress.physxCompliantV1"
    : "fanGamePress.physicsV2";
  const HOLD_START = .25, HOLD_END = 1.2;
  const LEVELS = ["轻微", "中等", "用力"];
  const PAD_LABELS = ["轻轻按住", "正常按住", "用力按住"];

  let settings;
  try {
    settings = curves.normalizeSaved(JSON.parse(window.localStorage.getItem(STORAGE_KEY) || "null"));
  } catch (error) {
    settings = curves.normalizeSaved(null);
  }
  const save = () => {
    try {
      window.localStorage.setItem(STORAGE_KEY, JSON.stringify(settings));
    } catch (error) {
      console.warn("无法保存下压力设置。", error);
    }
  };
  const smoother = curves.createSmoother();
  const forceListeners = new Set();
  let live = null, lastSize = null, frame = 0, calibration = null;
  let workshopDetails = null, maxForce = curves.MAX_FORCE, wheelDelta = 0, challengeActive = false;
  const bounds = () => [Math.min(settings.levels[0], maxForce), Math.min(settings.levels[2], maxForce)];
  const manualForce = () => {
    const [min, max] = bounds();
    return Math.min(max, Math.max(min, settings.manual));
  };

  const row = document.createElement("div");
  row.className = "press-row";
  row.innerHTML = '<label class="press-label" for="pressRange">下压力</label>'
    + '<span class="press-bound" id="pressMin"></span><span class="press-track"><input id="pressRange" class="press-range" type="range" step="any">'
    + '<span class="press-mark" id="pressMark" aria-hidden="true"></span></span>'
    + '<span class="press-bound" id="pressMax"></span>'
    + '<output class="press-value" id="pressValue" for="pressRange"></output>'
    + '<button class="press-chip" id="pressAuto" type="button" aria-pressed="false">自动</button>'
    + '<button class="press-chip" id="pressCalibrate" type="button">校准</button>';
  const range = row.querySelector("#pressRange"), output = row.querySelector("#pressValue");
  ["one", "two", "three", "four"].forEach((name, i) => {
    range.style.setProperty(`--press-${name}-color`, curves.forceColor(i + 1));
  });
  row.querySelector("#pressMark").title = `推荐 ${curves.MANUAL_DEFAULT} N`;
  const mark = row.querySelector("#pressMark");
  const autoButton = row.querySelector("#pressAuto"), calibrateButton = row.querySelector("#pressCalibrate");

  function render() {
    frame = 0;
    const auto = settings.mode === "auto";
    const value = auto ? live === null ? 0 : live : manualForce();
    const [min, max] = bounds();
    range.min = String(min);
    range.max = String(max);
    row.querySelector("#pressMin").textContent = min.toFixed(2);
    row.querySelector("#pressMax").textContent = max.toFixed(2);
    range.disabled = auto;
    range.value = String(Math.min(max, Math.max(min, value)));
    range.style.setProperty("--press-thumb-color", curves.forceColor(Number(range.value)));
    for (const [name, force] of [["one", 1], ["two", 2], ["three", 3], ["four", 4]]) {
      range.style.setProperty(`--press-${name}`, String(max > min ? (force - min) / (max - min) : 0));
    }
    mark.hidden = curves.MANUAL_DEFAULT < min || curves.MANUAL_DEFAULT > max || max === min;
    mark.style.setProperty("--press-mark", String(max > min ? (curves.MANUAL_DEFAULT - min) / (max - min) : 0));
    output.textContent = `${value.toFixed(2)} N`;
    autoButton.setAttribute("aria-pressed", String(auto));
    autoButton.classList.toggle("is-on", auto);
    row.classList.toggle("is-auto", auto);
    row.classList.toggle("is-auto-idle", auto && live === null);
    row.title = auto ? "按压越用力，下压力越大；滚轮切换为手动调节" : "拖动或滚轮调节下压力";
  }
  function setMax(value) {
    if (!Number.isFinite(value) || value <= curves.MIN_FORCE || value > curves.LIMIT_FORCE || value === maxForce) return;
    const previous = manualForce();
    maxForce = value;
    if (live !== null) live = Math.min(live, maxForce);
    if (settings.mode === "manual" && previous !== manualForce()) notifyManual();
    schedule();
  }
  const schedule = () => {
    if (!frame) frame = window.requestAnimationFrame(render);
  };

  function notifyManual() {
    smoother.reset();
    const force = manualForce();
    if (live !== null) live = force;
    const time = performance.now() / 1000;
    for (const listener of forceListeners) listener(force, time);
  }
  function setManual(value) {
    settings.mode = "manual";
    const [min, max] = bounds();
    settings.manual = Math.round(Math.min(max, Math.max(min, value)) * 1000000) / 1000000;
    notifyManual();
    save();
    render();
  }
  range.addEventListener("input", () => {
    if (settings.mode === "auto") return;
    setManual(Number(range.value));
  });
  autoButton.addEventListener("click", () => {
    if (settings.mode === "auto") {
      setManual(settings.manual);
      return;
    }
    else if (settings.curve) settings.mode = "auto";
    else {
      openCalibration();
      return;
    }
    save();
    render();
  });
  calibrateButton.addEventListener("click", () => openCalibration());

  const narrow = window.matchMedia("(max-width: 760px)");
  function place() {
    const actions = document.querySelector(".readout-actions");
    const stage = document.querySelector(".fan-viewport") || document.querySelector(".fan-stage");
    if (narrow.matches && actions) actions.insertAdjacentElement("afterend", row);
    else if (stage) stage.insertAdjacentElement("beforebegin", row);
    const fingers = document.getElementById("v2FingerStatus");
    if (fingers && row.parentElement) row.insertAdjacentElement("afterend", fingers);
  }
  if (narrow.addEventListener) narrow.addEventListener("change", place);
  else if (narrow.addListener) narrow.addListener(place);

  const overlay = document.createElement("dialog");
  overlay.className = "press-cal";
  overlay.setAttribute("aria-modal", "true");
  overlay.setAttribute("aria-labelledby", "pressCalTitle");
  overlay.innerHTML = '<div class="press-cal-card">'
    + '<strong id="pressCalTitle">下压力校准</strong>'
    + '<p class="press-cal-step" id="pressCalStep"></p>'
    + '<div class="press-cal-levels" id="pressCalLevels">'
    + LEVELS.map((name, i) => `<label>${name}<input type="number" data-level="${i}" min="0.1" step="0.1" inputmode="decimal"> N</label>`).join("")
    + '<button class="press-chip" id="pressCalLevelsReset" type="button" aria-label="恢复默认三档下压力">↺</button></div>'
    + '<div class="press-cal-levels"><label for="pressWheelSteps">滚轮级数（最小到最大分成多少级）<input id="pressWheelSteps" type="number" min="1" max="1000" step="1" inputmode="numeric"></label></div>'
    + '<div class="press-cal-pad" id="pressCalPad"><span class="press-cal-ring" id="pressCalRing"></span>'
    + '<span class="press-cal-pad-label" id="pressCalPadLabel"></span></div>'
    + '<p class="press-cal-size" id="pressCalSize">触控尺寸 —</p>'
    + '<p class="press-cal-note">压力档位和滚轮级数修改后立即保存；自动校准需完成三次按压。</p>'
    + '<p class="press-cal-message" id="pressCalMessage" role="status"></p>'
    + '<div class="press-cal-actions"><button class="press-chip" id="pressCalRestart" type="button">重新开始</button>'
    + '<button class="press-chip" id="pressCalConfirm" type="button">确认</button></div></div>';
  const pad = overlay.querySelector("#pressCalPad"), ring = overlay.querySelector("#pressCalRing");
  const padLabel = overlay.querySelector("#pressCalPadLabel");
  const stepText = overlay.querySelector("#pressCalStep"), sizeText = overlay.querySelector("#pressCalSize");
  const messageText = overlay.querySelector("#pressCalMessage");
  const levelInputs = [...overlay.querySelectorAll("#pressCalLevels input")];
  const wheelStepsInput = overlay.querySelector("#pressWheelSteps");
  let calibrationOpener = null;

  function showLevels() {
    levelInputs.forEach((input, i) => {
      input.max = String(maxForce);
      input.value = String(settings.levels[i]);
    });
    wheelStepsInput.value = String(settings.wheelSteps);
  }
  // Applies edited levels at once; an existing calibration keeps its touch sizes and maps onto the new forces.
  function applyLevels(levels) {
    const previous = manualForce();
    try {
      settings.levels = curves.normalizeLevels(levels, maxForce);
    } catch (error) {
      fail(error.message);
      return false;
    }
    if (settings.curve) settings.curve = { sizes: settings.curve.sizes, forces: [...settings.levels] };
    if (settings.mode === "manual" && previous !== manualForce()) notifyManual();
    messageText.textContent = "";
    messageText.classList.remove("is-error");
    save();
    if (calibration) showStep();
    schedule();
    return true;
  }
  for (const input of levelInputs) {
    input.addEventListener("change", () => {
      if (!applyLevels(levelInputs.map(item => Number(item.value)))) showLevels();
    });
  }
  overlay.querySelector("#pressCalLevelsReset").addEventListener("click", () => {
    applyLevels([...curves.CALIBRATION_FORCES]);
    showLevels();
  });
  wheelStepsInput.addEventListener("change", () => {
    const value = Number(wheelStepsInput.value);
    if (!wheelStepsInput.value.trim() || !Number.isInteger(value) || value < 1 || value > curves.MAX_WHEEL_STEPS) {
      wheelStepsInput.value = String(settings.wheelSteps);
      fail(`滚轮级数须为 1–${curves.MAX_WHEEL_STEPS} 的整数。`);
      return;
    }
    settings.wheelSteps = value;
    wheelDelta = 0;
    messageText.textContent = "";
    messageText.classList.remove("is-error");
    save();
  });

  function showStep() {
    const index = calibration.sizes.length;
    stepText.innerHTML = `第 ${index + 1}/3 步：用<b>${LEVELS[index]}</b>力度按住下方圆圈约 1 秒（映射 ${settings.levels[index]} N）`;
    padLabel.textContent = PAD_LABELS[index];
    ring.style.setProperty("--hold", "0");
  }
  function openCalibration() {
    calibration = { sizes: [], hold: null };
    settings.prompted = true;
    save();
    messageText.textContent = "";
    messageText.classList.remove("is-error");
    sizeText.textContent = "触控尺寸 —";
    showLevels();
    showStep();
    if (!overlay.open) {
      calibrationOpener = document.activeElement;
      overlay.showModal();
      levelInputs[0].focus();
    }
  }
  function closeCalibration() {
    if (calibration && calibration.hold && calibration.hold.raf) window.cancelAnimationFrame(calibration.hold.raf);
    calibration = null;
    if (overlay.open) overlay.close();
    if (calibrationOpener && calibrationOpener.isConnected) calibrationOpener.focus();
    calibrationOpener = null;
    render();
  }
  overlay.addEventListener("cancel", event => {
    event.preventDefault();
    closeCalibration();
  });
  function fail(text) {
    messageText.textContent = text;
    messageText.classList.add("is-error");
  }
  function finishHold() {
    const hold = calibration.hold;
    calibration.hold = null;
    ring.style.setProperty("--hold", "0");
    if (hold.samples.length < 3) {
      fail("没有读到稳定的触控尺寸，请保持按住约 1 秒。");
      return;
    }
    const sorted = hold.samples.sort((a, b) => a - b);
    calibration.sizes.push(sorted[Math.floor(sorted.length / 2)]);
    if (calibration.sizes.length < 3) {
      messageText.textContent = "";
      messageText.classList.remove("is-error");
      showStep();
      return;
    }
    try {
      settings.curve = curves.buildCurve(calibration.sizes, settings.levels);
    } catch (error) {
      calibration.sizes = [];
      showStep();
      fail(error.message);
      return;
    }
    settings.mode = "auto";
    save();
    closeCalibration();
  }
  function tick() {
    const hold = calibration && calibration.hold;
    if (!hold) return;
    const elapsed = (performance.now() - hold.start) / 1000;
    if (elapsed >= HOLD_START && hold.size !== null) hold.samples.push(hold.size);
    ring.style.setProperty("--hold", String(Math.min(1, elapsed / HOLD_END)));
    if (elapsed >= HOLD_END) finishHold();
    else hold.raf = window.requestAnimationFrame(tick);
  }
  function padSize(event) {
    const size = curves.sizeOf(event);
    if (size !== null) sizeText.textContent = `触控尺寸 ${size.toFixed(1)} px`;
    return size;
  }
  for (const type of ["pointerdown", "pointermove", "pointerup", "pointercancel"]) {
    overlay.addEventListener(type, event => event.stopPropagation());
  }
  overlay.addEventListener("contextmenu", event => event.preventDefault());
  pad.addEventListener("pointerdown", event => {
    event.preventDefault();
    if (!calibration || calibration.hold) return;
    if (event.pointerType !== "touch") {
      fail("请用手指按压。");
      return;
    }
    const size = padSize(event);
    if (size === null) {
      fail("当前设备没有提供触控尺寸，无法自动映射，请使用手动下压力。");
      return;
    }
    messageText.textContent = "";
    messageText.classList.remove("is-error");
    if (pad.setPointerCapture) pad.setPointerCapture(event.pointerId);
    calibration.hold = { id: event.pointerId, start: performance.now(), size, samples: [], raf: 0 };
    calibration.hold.raf = window.requestAnimationFrame(tick);
  });
  pad.addEventListener("pointermove", event => {
    const hold = calibration && calibration.hold;
    if (!hold || hold.id !== event.pointerId) return;
    const size = padSize(event);
    if (size !== null) hold.size = size;
  });
  const release = event => {
    const hold = calibration && calibration.hold;
    if (!hold || hold.id !== event.pointerId) return;
    window.cancelAnimationFrame(hold.raf);
    calibration.hold = null;
    ring.style.setProperty("--hold", "0");
    fail("松开太早，请按住直到圆环走满。");
  };
  pad.addEventListener("pointerup", release);
  pad.addEventListener("pointercancel", release);
  overlay.querySelector("#pressCalRestart").addEventListener("click", () => openCalibration());
  overlay.querySelector("#pressCalConfirm").addEventListener("click", closeCalibration);

  document.addEventListener("wheel", event => {
    if (calibration || event.ctrlKey || event.defaultPrevented
      || !Number.isFinite(event.deltaY) || event.deltaY === 0
      || Math.abs(event.deltaX) > Math.abs(event.deltaY)
      || !challengeActive && (narrow.matches || !workshopDetails || workshopDetails.open
        || document.documentElement.classList.contains("is-workshop-open"))) return;
    event.preventDefault();
    // Pixel deltas accumulate so that a trackpad needs a mouse-notch worth of travel per step.
    if (event.deltaMode === 0) {
      wheelDelta += event.deltaY;
      if (Math.abs(wheelDelta) < 50) return;
    } else wheelDelta = event.deltaY;
    const direction = wheelDelta > 0 ? -1 : 1;
    wheelDelta = 0;
    const base = settings.mode === "auto" && live !== null ? live : manualForce();
    const [min, max] = bounds();
    setManual(curves.wheelStep(base, direction, min, max, settings.wheelSteps));
  }, { passive: false });

  function mount() {
    place();
    const limit = document.getElementById("v2-maxPressForce");
    if (limit) setMax(Number(limit.value));
    const records = document.getElementById("v2ServerRecords");
    if (records) {
      workshopDetails = document.createElement("details");
      workshopDetails.className = "press-workshop-details";
      workshopDetails.open = records.dataset.workshopDefaultOpen === "true";
      workshopDetails.innerHTML = `<summary>${workshopDetails.open ? "装备" : "装备与调参"} <span>折叠后可通过滚轮控制下压力</span></summary>`;
      while (records.nextElementSibling) workshopDetails.appendChild(records.nextElementSibling);
      records.insertAdjacentElement("afterend", workshopDetails);
    }
    document.body.appendChild(overlay);
    render();
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", mount, { once: true });
  else mount();

  window.FanGameV2Press = {
    intercept() { return Boolean(calibration); },
    sample(event, time, restart = false) {
      if (restart) {
        smoother.reset();
        lastSize = null;
      }
      const size = curves.sizeOf(event);
      if (size !== null) lastSize = size;
      const target = settings.mode === "auto" && settings.curve && lastSize !== null
        ? curves.forceAt(settings.curve, lastSize, maxForce) : manualForce();
      live = smoother.push(time, target);
      schedule();
      return live;
    },
    release() {
      live = null;
      lastSize = null;
      smoother.reset();
      schedule();
    },
    onChange(listener) { forceListeners.add(listener); },
    setMax,
    setCatalog(catalog) {
      const next = curves.create(catalog);
      const previous = manualForce();
      if (settings.manual === settings.manualDefault) settings.manual = next.MANUAL_DEFAULT;
      settings.manualDefault = next.MANUAL_DEFAULT;
      curves = next;
      row.querySelector("#pressMark").title = `推荐 ${curves.MANUAL_DEFAULT} N`;
      if (settings.mode === "manual" && previous !== manualForce()) notifyManual();
      save();
      schedule();
    },
    setChallengeActive(active) {
      if (challengeActive !== active) wheelDelta = 0;
      challengeActive = active;
    },
    snapshot() { return { ...settings, manual: manualForce(), live, lastSize, maxForce }; },
  };
})();
