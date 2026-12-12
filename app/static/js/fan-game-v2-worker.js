"use strict";
// Paths resolve against this worker script; the version query is forwarded for cache busting.
const version = new URL(self.location.href).search;
importScripts(...["fan-blade-geometry.js", "fan-game-equipment.js", "fan-game-demo-catalog.js",
  "fan-physics-v2-shared.js", "fan-physics-v2-lite.js", "fan-aerodynamics.js", "fan-damage-v2.js",
  "fan-equipment-v2.js", "fan-game-v2-config.js", "fan-game-v2-core.js"].map(name => name + version));

let core = null;
self.onmessage = event => {
  const message = event.data;
  try {
    if (message.type === "initialize") {
      core = self.FanGameV2Core.create();
      self.postMessage({ type: "ready" });
    } else if (message.type === "inspectMotor") {
      if (!core) throw new Error("物理引擎尚未初始化。");
      const result = core.inspectMotor(message.job);
      self.postMessage({ type: "motorInspection", requestId: message.requestId, result });
    } else if (message.type === "frame") {
      if (!core) throw new Error("物理引擎尚未初始化。");
      const started = performance.now();
      const result = core.run(message.job);
      self.postMessage({ type: "result", epoch: message.epoch, sequence: message.sequence,
        result, cost: performance.now() - started });
    } else {
      throw new Error(`未知的物理任务：${message.type}`);
    }
  } catch (error) {
    self.postMessage({ type: "error", epoch: message.epoch, sequence: message.sequence,
      requestId: message.requestId, message: error.message,
      ...(message.job && message.job.debug ? { stack: error.stack } : {}) });
  }
};
