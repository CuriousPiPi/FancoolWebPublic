(function (root, factory) {
  "use strict";
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanGameV2Log = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  const STORAGE_KEY = "fanGameDebug.lastPause.v1";
  const WINDOW_MS = 10000, MAX_CHARACTERS = 512 * 1024;
  const RECORD_COLUMNS = ["dt", "startTime", "endTime", "finger", "omega", "physicalContact",
    "contactSummary", "injuries", "fractures", "frameSlipSpeed"];
  const CONTACT_COLUMNS = ["bodies", "maxConcurrent", "frameAtEnd", "normalImpulse", "verticalImpulse",
    "driveZ", "padOffset", "padVelocity", "tipVelocityZ"];
  const stringify = value => JSON.stringify(value, (_key, item) =>
    typeof item === "number" && !Number.isFinite(item) ? { nonfinite: String(item) } : item);

  function jobPatch(before, after, path = [], changes = []) {
    if (before === after) return changes;
    if (before && after && !Array.isArray(before) && !Array.isArray(after)
      && typeof before === "object" && typeof after === "object") {
      for (const key of Object.keys(before)) if (!Object.hasOwn(after, key)) changes.push([path.concat(key)]);
      for (const key of Object.keys(after)) jobPatch(before[key], after[key], path.concat(key), changes);
    } else if (JSON.stringify(before) !== JSON.stringify(after)) changes.push([path, after]);
    return changes;
  }

  function replayJobs(recording) {
    if (recording.format !== "fancool-fan-v2-recording" || recording.version !== 1) {
      throw new Error("手动录制格式不受支持");
    }
    let job = null;
    return recording.events.filter(event => event.type === "worker-submit").map(event => {
      const data = event.data;
      if (data.job) job = JSON.parse(stringify(data.job));
      else {
        if (!job || !Array.isArray(data.patch)) throw new Error("录制缺少回放检查点");
        for (const change of data.patch) {
          const [path, value] = change;
          if (!Array.isArray(path)
            || path.some(key => typeof key !== "string" || ["__proto__", "constructor", "prototype"].includes(key))) {
            throw new Error("无效的回放路径");
          }
          if (!path.length) job = value;
          else {
            let target = job;
            for (const key of path.slice(0, -1)) target = target[key];
            if (change.length === 1) delete target[path.at(-1)];
            else target[path.at(-1)] = JSON.parse(stringify(value));
          }
        }
      }
      return { time: event.time, epoch: data.epoch, sequence: data.sequence,
        job: JSON.parse(stringify(job), (_key, value) => value && typeof value === "object"
          && Object.keys(value).length === 1 && ["Infinity", "-Infinity", "NaN"].includes(value.nonfinite)
          ? Number(value.nonfinite) : value) };
    });
  }

  function recordingRecords(recording, data) {
    return data.records.map(row => Object.fromEntries(recording.recordColumns.map((key, index) =>
      [key, key === "contactSummary" && row[index] ? Object.fromEntries(recording.contactColumns
        .map((column, i) => [column, row[index][i]])) : row[index]])));
  }

  function createChunkStore(indexedDB, name) {
    let opening;
    function open() {
      if (!opening) opening = new Promise((resolve, reject) => {
        const request = indexedDB.open(`${name}.manual`, 1);
        let blocked = false;
        request.onupgradeneeded = () => request.result.createObjectStore("capture");
        request.onerror = () => reject(request.error || new Error("无法打开录制数据库"));
        request.onblocked = () => { blocked = true; reject(new Error("录制数据库被其他页面阻塞")); };
        request.onsuccess = () => {
          const db = request.result;
          if (blocked) { db.close(); return; }
          db.onversionchange = () => db.close();
          resolve(db);
        };
      });
      return opening;
    }
    return {
      async read() {
        const db = await open();
        return new Promise((resolve, reject) => {
          const transaction = db.transaction("capture", "readonly");
          const request = transaction.objectStore("capture").getAll();
          transaction.oncomplete = () => {
            const values = request.result, header = values.find(value => value.header)?.header;
            if (!header) {
              if (values.length) reject(new Error("录制缺少元数据"));
              else resolve(null);
              return;
            }
            const chunks = values.filter(value => Number.isInteger(value.index)).sort((a, b) => a.index - b.index);
            if (chunks.length !== header.chunkCount || chunks.some((chunk, index) => chunk.index !== index)) {
              reject(new Error("录制分块不完整")); return;
            }
            resolve({ header, entries: chunks.flatMap(chunk => chunk.entries) });
          };
          transaction.onabort = transaction.onerror = () => reject(transaction.error || new Error("读取录制失败"));
        });
      },
      async write(header, chunk, reset) {
        const db = await open();
        return new Promise((resolve, reject) => {
          const transaction = db.transaction("capture", "readwrite"), store = transaction.objectStore("capture");
          let failure;
          transaction.oncomplete = () => resolve();
          transaction.onabort = transaction.onerror = () => reject(failure || transaction.error || new Error("保存录制失败"));
          const previous = store.get("header");
          previous.onsuccess = () => {
            try {
              if (!reset && previous.result?.header.id !== header.id) throw new Error("此录制备份已被另一个页面替换或删除");
              if (reset) store.clear();
              if (chunk) store.put(chunk, chunk.index);
              store.put({ header }, "header");
            } catch (error) {
              failure = error;
              transaction.abort();
            }
          };
        });
      },
    };
  }

  function createManual({ store = null, now = Date.now, report = () => {}, onChange = () => {},
    maxDurationMs = 30000, maxBytes = 8 * 1024 * 1024 } = {}) {
    const encoder = new TextEncoder();
    const size = text => encoder.encode(text).length;
    let header = null, entries = [], buffered = [], bufferedBytes = 0, bytes = 0, chunkCount = 0;
    let active = false, previousJob = null, previousEpoch = null, checkpointAt = 0, pending = new Set(), pendingBytes = 0;
    let chain = Promise.resolve(), persistenceError = "", loaded = false, loading = null, pendingWrites = 0;
    const status = () => ({
      active, available: Boolean(header), durationMs: header ? Math.max(0, (active ? now() : header.endedAt) - header.startedAt) : 0,
      bytes, eventCount: entries.length, pendingResults: pending.size, reason: header?.reason,
      persistence: persistenceError ? "failed" : !store ? "memory" : pendingWrites ? "saving" : "saved",
      error: persistenceError, loaded,
    });
    const metadata = () => ({ ...header, bytes, eventCount: entries.length, chunkCount,
      pendingResults: [...pending], savedAt: now(), active });
    function persist(reset = false) {
      const chunk = buffered.length ? { index: chunkCount++, entries: buffered } : null;
      buffered = []; bufferedBytes = 0;
      if (!store || persistenceError) return;
      const snapshot = metadata();
      pendingWrites++;
      chain = chain.then(() => {
        if (!persistenceError) return store.write(snapshot, chunk, reset);
      }).catch(error => {
        persistenceError = error.message;
        report(`录制备份失败：${error.message}；本次内存记录仍可结束并导出，请勿刷新页面。`, true);
      }).finally(() => { pendingWrites--; onChange(status()); });
    }
    function stop(reason = "manual") {
      if (!active) return;
      active = false;
      header.endedAt = reason === "duration" ? Math.min(now(), header.startedAt + maxDurationMs) : now();
      header.reason = reason;
      persist();
      onChange(status());
    }
    function record(type, data) {
      if (!active) return;
      if (now() - header.startedAt >= maxDurationMs) { stop("duration"); return; }
      try {
        let payload = data, nextJob = null, checkpoint = false;
        if (type === "worker-submit") {
          nextJob = JSON.parse(stringify(data.replay.job));
          checkpoint = !previousJob || previousEpoch !== data.epoch || now() - checkpointAt >= 1000;
          payload = { epoch: data.epoch, sequence: data.sequence, queued: data.queued, inputDelay: data.inputDelay,
            ...(checkpoint ? { job: nextJob } : { patch: jobPatch(previousJob, nextJob) }) };
        } else if (type === "worker-result") {
          const result = data.result;
          payload = { epoch: data.epoch, sequence: data.sequence, cost: data.cost, elapsedMs: data.elapsedMs,
            hasInput: pending.has(`${data.epoch}:${data.sequence}`),
            type: data.type, message: data.message, status: result?.status, reason: result?.reason,
            state: result?.state ? { time: result.state.time, angle: result.state.pose.angle, omega: result.state.omega,
              root: result.state.pose.finger.root, activeBodies: result.state.activeBodies, pad: result.state.pad,
              rootVelocity: result.state.rootVelocity } : null,
            records: result?.records?.map(item => RECORD_COLUMNS.map(key =>
              key === "contactSummary" && item[key] ? CONTACT_COLUMNS.map(column => item[key][column]) : item[key])) };
        }
        const text = stringify({ time: now(), type, data: payload }), length = size(text);
        const key = `${data?.epoch}:${data?.sequence}`, keyBytes = size(stringify(key)) + 1;
        const pendingDelta = nextJob && !pending.has(key) ? keyBytes
          : type === "worker-result" && pending.has(key) ? -keyBytes : 0;
        if (bytes + length + entries.length + pendingBytes + pendingDelta + 2048 > maxBytes) { stop("capacity"); return; }
        entries.push(text); buffered.push(text); bytes += length; bufferedBytes += length;
        pendingBytes += pendingDelta;
        if (nextJob) {
          previousJob = nextJob; previousEpoch = data.epoch;
          if (checkpoint) checkpointAt = now();
          pending.add(`${data.epoch}:${data.sequence}`);
        } else if (type === "worker-result") pending.delete(`${data.epoch}:${data.sequence}`);
        if (bufferedBytes >= 64 * 1024) persist();
      } catch (error) {
        stop("encoding-error");
        report(`录制已因编码错误结束：${error.message}；此前记录仍可导出。`, true);
      }
    }
    return {
      enabled: () => active, status, record, stop,
      async load() {
        if (loading) return loading;
        loading = (async () => {
          try {
            const saved = store && await store.read();
            if (saved) {
              if (saved.header.format !== "fancool-fan-v2-recording" || saved.header.version !== 1
                || !Array.isArray(saved.entries) || saved.entries.length !== saved.header.eventCount
                || saved.entries.some(entry => typeof entry !== "string")
                || !Number.isFinite(saved.header.bytes) || saved.header.bytes > maxBytes
                || !Array.isArray(saved.header.pendingResults)
                || !Number.isFinite(saved.header.startedAt)
                || !Number.isFinite(saved.header.active ? saved.header.savedAt : saved.header.endedAt)) {
                throw new Error("已保存的录制格式或数量无效");
              }
              header = saved.header; entries = saved.entries; bytes = header.bytes; chunkCount = header.chunkCount;
              pending = new Set(header.pendingResults);
              pendingBytes = [...pending].reduce((sum, key) => sum + size(stringify(key)) + 1, 0);
              if (header.active) {
                header.endedAt = header.savedAt; header.reason = "interrupted";
                persist();
              }
            }
          } catch (error) {
            persistenceError = error.message;
            report(`无法恢复浏览器录制：${error.message}；新录制仅保留在内存，请结束后导出。`, true);
          } finally { loaded = true; onChange(status()); }
        })();
        return loading;
      },
      start(context) {
        if (!loaded || active) throw new Error("录制尚未就绪或正在进行");
        const next = { format: "fancool-fan-v2-recording", version: 1, encoding: "job-path-patch-v1",
          id: `${now()}-${Math.random().toString(36).slice(2)}`,
          startedAt: now(), endedAt: null, reason: null, context: JSON.parse(stringify(context)),
          limits: { maxDurationMs, maxBytes }, recordColumns: RECORD_COLUMNS, contactColumns: CONTACT_COLUMNS,
          contactSemantics: "Positive-impulse bodies per input substep; maxConcurrent is the largest contact-event group, a lower bound." };
        const initialBytes = size(stringify(next));
        if (initialBytes + 2048 >= maxBytes) throw new Error("录制初始参数超过容量上限");
        header = next;
        entries = []; buffered = []; bufferedBytes = 0; chunkCount = 0;
        bytes = initialBytes; previousJob = null; previousEpoch = null; pending = new Set(); pendingBytes = 0;
        active = true;
        persist(true);
        record("recording-start", {});
        onChange(status());
      },
      flush() { if (active) persist(); return chain; },
      settled: () => chain,
      text() {
        if (!header) return null;
        return `${stringify({ ...header, active, bytes, eventCount: entries.length, pendingResults: [...pending] }).slice(0, -1)},"events":[${entries.join(",")}]}`;
      },
    };
  }

  function create({ storage, storageKey = STORAGE_KEY, now = Date.now, report = () => {}, onPause = () => {} } = {}) {
    let enabled = false, entries = [], characters = 0, lastPause = null;
    let automatic = false;
    let context = {}, dropped = 0;
    try {
      const saved = storage && storage.getItem(storageKey);
      if (saved) {
        const parsed = JSON.parse(saved);
        if (parsed.format !== "fancool-fan-v2-debug" || parsed.version !== 1 || !parsed.failure) {
          throw new Error("暂停日志格式不受支持");
        }
        lastPause = saved;
      }
    } catch (error) { report(`读取上次暂停日志失败：${error.message}`, true); }

    function prune() {
      const cutoff = now() - WINDOW_MS;
      while (entries.length && (entries[0].time < cutoff || characters > MAX_CHARACTERS)) {
        characters -= entries.shift().text.length;
        dropped += 1;
      }
    }
    function record(type, data) {
      if (!enabled) return;
      try {
        const time = now(), text = stringify({ time, type, data });
        entries.push({ time, text });
        characters += text.length;
        prune();
      } catch (error) {
        enabled = false;
        report(`日志记录已停止：${error.message}`, true);
      }
    }
    function snapshotHeader() {
      prune();
      return { format: "fancool-fan-v2-debug", version: 1, capturedAt: new Date(now()).toISOString(),
        limits: { windowMs: WINDOW_MS, maxCharacters: MAX_CHARACTERS, dropped },
        context };
    }
    function snapshot() {
      return { ...snapshotHeader(), events: entries.map(entry => JSON.parse(entry.text)) };
    }
    function pause(data) {
      if (!enabled) return;
      try {
        record("pause", { message: data.message });
        const header = stringify(snapshotHeader()), failure = stringify(data);
        lastPause = `${header.slice(0, -1)},"events":[${entries.map(entry => entry.text).join(",")}],"failure":${failure}}`;
        onPause(lastPause);
        if (storage) storage.setItem(storageKey, lastPause);
        report(storage ? "暂停日志已冻结并保存在此浏览器，可导出“上次暂停”。"
          : "暂停日志已冻结在内存；请导出“上次暂停”或选择文件保存。", false);
      } catch (error) {
        report(`暂停日志仍在内存，但浏览器备份失败：${error.message}；请立即导出。`, true);
      }
    }
    return {
      enabled: () => enabled,
      enable(value, metadata) {
        if (metadata) context = JSON.parse(stringify(metadata));
        enabled = Boolean(value) || automatic;
        if (enabled) record("recording-start", {});
      },
      enableAutomatic(metadata) {
        automatic = true;
        this.enable(true, metadata);
      },
      record, pause,
      text: () => stringify({ ...snapshot(), lastPause: lastPause ? JSON.parse(lastPause) : null }),
      previous: () => lastPause,
    };
  }

  function createUploader({ window: win, storage, storageKey = STORAGE_KEY, getContext, report, config = null }) {
    let uploadConfig = config;
    const recorder = create({ storage, storageKey, report, onPause: text => {
      if (uploadConfig && uploadConfig.enabled) void upload(text);
    } });
    async function request(path, options = {}) {
      const controller = new win.AbortController();
      const timer = win.setTimeout(() => controller.abort(), 10000);
      try {
        const response = await win.fetch(`/api/fan-game/${path}`, {
          credentials: "same-origin", cache: "no-store", ...options, signal: controller.signal,
        });
        if (path === "debug-log-config" && response.status === 404) return { enabled: false };
        const result = await response.json();
        if (!response.ok || !result.success) {
          throw new Error(result.error && result.error.message || result.message || `HTTP ${response.status}`);
        }
        return result.data;
      } finally { win.clearTimeout(timer); }
    }
    async function upload(text) {
      try {
        const body = `{"source":"${config ? "production" : "demo"}","log":${text}}`;
        if (new win.Blob([body]).size > 2 * 1024 * 1024) throw new Error("暂停日志超过 2 MiB 上传上限");
        const csrf = typeof uploadConfig.csrf_token === "function"
          ? uploadConfig.csrf_token() : uploadConfig.csrf_token;
        const result = await request("debug-logs", {
          method: "POST", headers: { "Content-Type": "application/json", "X-CSRF-Token": csrf }, body,
        });
        if (!result || typeof result.log_id !== "string" || !result.log_id) throw new Error("服务器未返回日志编号");
        report(`暂停日志已上传，编号：${result.log_id}`, false);
      } catch (error) {
        report(`暂停日志上传失败：${error.message}；日志仍保留在当前浏览器。`, true);
      }
    }
    function enable() {
      if (uploadConfig && uploadConfig.enabled) {
        recorder.enableAutomatic(getContext());
      }
    }
    if (config) enable();
    else if (typeof win.fetch === "function") {
      void request("debug-log-config").then(value => {
        uploadConfig = value;
        enable();
      }).catch(error => report(`无法读取自动日志配置：${error.message}`, true));
    }
    return recorder;
  }

  function mount({ window: win, document: doc, getContext, storageKey = STORAGE_KEY, uploadConfig = { enabled: false } }) {
    const toggle = doc.getElementById("v2RecordLog");
    if (!toggle) return null;
    const status = doc.getElementById("v2LogStatus"), fileLabel = doc.getElementById("v2LogFile");
    const choose = doc.getElementById("v2LogChoose"), current = doc.getElementById("v2LogExport");
    const previous = doc.getElementById("v2LogPrevious");
    const controls = doc.getElementById("v2CaptureControls"), start = doc.getElementById("v2CaptureStart");
    const stop = doc.getElementById("v2CaptureStop"), captureExport = doc.getElementById("v2CaptureExport");
    const captureStatus = doc.getElementById("v2CaptureStatus");
    let handle = null, timer = null, writing = false, pending = null, choosing = false, lastError = "";
    let durationTimer = null, captureWasActive = false;
    const report = (message, error = false) => {
      status.textContent = message;
      status.setAttribute("data-error", String(error));
      if (error) { lastError = message; win.console.warn(message); }
    };
    let storage;
    try { storage = win.localStorage; }
    catch (error) { report(`浏览器存储不可用：${error.message}；日志只能导出或保存到所选文件。`, true); }
    const recorder = createUploader({ window: win, storage, storageKey, getContext, report, config: uploadConfig });
    recorder.enableAutomatic(getContext());
    const reasons = { manual: "已结束并冻结", duration: "已达 30 秒，自动冻结", capacity: "已达容量上限，自动冻结",
      hidden: "页面转入后台，已冻结", pagehide: "页面离开，已冻结", disabled: "已关闭并冻结",
      "physics-paused": "物理暂停，已冻结", interrupted: "已恢复中断前的分块，末尾可能不完整",
      "encoding-error": "编码失败，已保留此前记录" };
    function updateCapture(value) {
      start.disabled = !value.loaded || value.active;
      stop.disabled = !value.active;
      captureExport.disabled = current.disabled = !value.available || value.active;
      const progress = `${(value.durationMs / 1000).toFixed(1)} / 30 秒 · ${(value.bytes / 1024).toFixed(0)} KiB / 8192 KiB`;
      const persistence = { saved: "已备份到此浏览器", saving: "正在备份", failed: "备份失败，仅内存可导出", memory: "仅内存，请勿刷新" };
      captureStatus.textContent = !value.loaded ? "正在恢复上次录制…"
        : !value.available ? "准备就绪；开始后操作风扇，结束后导出。"
        : `${value.active ? "采集中" : reasons[value.reason] || "已冻结"} · ${progress} · ${persistence[value.persistence]}${value.pendingResults ? ` · ${value.pendingResults} 批提交尚无结果` : ""}`;
      captureStatus.setAttribute("data-error", String(value.persistence === "failed" || value.reason === "encoding-error"));
      if (!value.active && captureWasActive) {
        if (timer !== null) win.clearInterval(timer);
        if (durationTimer !== null) win.clearTimeout(durationTimer);
        timer = durationTimer = null;
        captureWasActive = false;
        report(captureStatus.textContent);
        if (handle) void save();
      }
    }
    let indexedDB;
    try { indexedDB = win.indexedDB; }
    catch (error) { report(`录制数据库不可用：${error.message}；手动记录仅保留在内存，请结束后导出。`, true); }
    const capture = createManual({
      store: indexedDB ? createChunkStore(indexedDB, storageKey) : null,
      report, onChange: updateCapture,
    });
    const fileSupported = typeof win.showSaveFilePicker === "function";
    choose.disabled = !fileSupported;
    fileLabel.textContent = fileSupported ? "未选择文件（可导出下载）" : "此浏览器不支持自选写入路径，请使用导出下载。";
    const name = (kind = "recording") => `fan-v2-${kind}-${new Date().toISOString().replace(/[:.]/g, "-")}.json`;
    const updateButtons = () => { previous.disabled = !recorder.previous(); };
    updateButtons();

    // At most one write and one replacement snapshot are pending, even on a slow disk.
    async function write(text) {
      if (!handle) return;
      pending = text;
      if (writing) return;
      writing = true;
      try {
        while (pending !== null && handle) {
          const value = pending, target = handle;
          pending = null;
          const stream = await target.createWritable();
          try {
            await stream.write(value);
            await stream.close();
          } catch (error) {
            try { await stream.abort(); }
            catch (abortError) { win.console.warn("关闭失败的日志写入流时出错。", abortError); }
            throw error;
          }
          report(`已保存冻结录制到 ${target.name}。`);
        }
      } catch (error) {
        handle = null;
        pending = null;
        fileLabel.textContent = "文件写入已中断；请重新选择位置或导出下载。";
        report(`日志写文件失败：${error.message}；内存日志仍可导出。`, true);
      } finally { writing = false; }
    }
    const save = () => write(capture.text());
    toggle.checked = false;
    controls.hidden = true;
    start.disabled = true;
    stop.disabled = true;
    current.disabled = captureExport.disabled = true;
    toggle.addEventListener("change", async () => {
      controls.hidden = !toggle.checked;
      if (toggle.checked) {
        updateCapture(capture.status());
        await capture.load();
        if (toggle.checked) {
          const error = capture.status().error;
          report(error ? `浏览器备份不可用：${error}；新录制仅保留在内存，请结束后导出。`
            : "手动录制已启用，请在风扇旁点击“开始采集”；再次开始会替换上次录制。", Boolean(error));
        }
      } else {
        capture.stop("disabled");
        report("手动录制已关闭；冻结记录仍可导出，自动暂停诊断不受影响。");
      }
    });
    start.addEventListener("click", () => {
      try {
        capture.start(getContext());
        captureWasActive = capture.status().active;
        if (!captureWasActive) return;
        durationTimer = win.setTimeout(() => capture.stop("duration"), 30000);
        timer = win.setInterval(() => { void capture.flush(); updateCapture(capture.status()); }, 1000);
        report("正在采集；完成操作后点击风扇旁“结束采集”，最长 30 秒。");
      } catch (error) { report(`无法开始采集：${error.message}`, true); }
    });
    stop.addEventListener("click", () => capture.stop());
    choose.addEventListener("click", async () => {
      if (choosing || writing) {
        report("正在选择或写入日志文件，请稍后再选位置。");
        return;
      }
      choosing = true;
      try {
        const selected = await win.showSaveFilePicker({ suggestedName: name(),
          types: [{ description: "Fan V2 debug JSON", accept: { "application/json": [".json"] } }] });
        handle = selected;
        fileLabel.textContent = selected.name;
        if (capture.status().available && !capture.status().active) await save();
      } catch (error) {
        if (error.name === "AbortError") report("已取消选择，原有日志保存方式不变。");
        else report(`无法选择日志文件：${error.message}；可改用导出下载。`, true);
      } finally { choosing = false; }
    });
    function download(text, suffix) {
      if (!text) { report("没有可导出的日志。", true); return; }
      try {
        const url = win.URL.createObjectURL(new win.Blob([text], { type: "application/json" }));
        const link = doc.createElement("a");
        link.href = url;
        link.download = name(suffix ? "debug" : "recording").replace(".json", `${suffix}.json`);
        doc.body.appendChild(link);
        try { link.click(); }
        finally {
          link.remove();
          win.setTimeout(() => win.URL.revokeObjectURL(url), 1000);
        }
        report("已发起日志下载；保存位置由浏览器下载设置决定。");
      } catch (error) { report(`导出日志失败：${error.message}`, true); }
    }
    const exportCapture = () => {
      if (capture.status().active) { report("请先结束采集，再导出冻结记录。", true); return; }
      download(capture.text(), "");
    };
    current.addEventListener("click", exportCapture);
    captureExport.addEventListener("click", exportCapture);
    previous.addEventListener("click", () => download(recorder.previous(), "-pause"));
    win.addEventListener("pagehide", () => {
      recorder.record("pagehide", {});
      capture.record("pagehide", {});
      capture.stop("pagehide");
      if (timer !== null) win.clearInterval(timer);
      timer = null;
    });
    doc.addEventListener("visibilitychange", () => {
      if (doc.visibilityState === "hidden") {
        capture.record("visibility", { state: "hidden" });
        capture.stop("hidden");
      }
    });
    win.addEventListener("error", event => {
      if (capture.status().active) capture.record("window-error", { message: event.message, stack: event.error && event.error.stack });
      if (recorder.enabled()) recorder.record("window-error", { message: event.message,
        filename: event.filename, line: event.lineno, column: event.colno, stack: event.error && event.error.stack });
    });
    win.addEventListener("unhandledrejection", event => {
      if (capture.status().active) capture.record("unhandled-rejection", { message: String(event.reason), stack: event.reason && event.reason.stack });
      if (recorder.enabled()) recorder.record("unhandled-rejection", {
        message: String(event.reason), stack: event.reason && event.reason.stack });
    });
    return {
      enabled: () => recorder.enabled() || capture.enabled(),
      captureContacts: capture.enabled,
      record(type, data) {
        recorder.record(type, data);
        capture.record(type, data);
      },
      pause(data) {
        if (recorder.enabled()) recorder.pause({ ...data, ui: getContext() });
        capture.record("pause", data);
        capture.stop("physics-paused");
        updateButtons();
      },
      status: () => ({ enabled: recorder.enabled() || capture.status().active, error: lastError, capture: capture.status() }),
    };
  }
  return { create, createUploader, createManual, createChunkStore, replayJobs, recordingRecords, mount };
});
