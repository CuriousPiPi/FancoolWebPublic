(function (root, factory) {
  "use strict";
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanPhysicsV2Input = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function () {
  "use strict";

  function finite(value, name) {
    if (!Number.isFinite(value)) throw new RangeError(`${name} must be finite.`);
    return value;
  }

  function sample(value) {
    finite(value.time, "Sample time");
    finite(value.x, "Sample x");
    finite(value.y, "Sample y");
    return { time: value.time, x: value.x, y: value.y, jump: Boolean(value.jump) };
  }

  class InputTrajectory {
    constructor() {
      this.release();
    }
    begin(pointerId, first) {
      if (pointerId === null || pointerId === undefined) throw new TypeError("A pointer ID is required.");
      const start = sample(first);
      this.pointerId = pointerId;
      this.samples = [start];
      this.committedTime = start.time;
      this.latestSourceTime = start.time;
      this.lateSamples = 0;
      this.discontinuities = 0;
      this.breakNext = false;
    }
    append(pointerId, batch) {
      if (this.pointerId === null || pointerId !== this.pointerId) return false;
      const ordered = [...new Map(batch.map(item => {
        const next = sample(item);
        return [next.time, next];
      })).values()].sort((a, b) => a.time - b.time);
      let correction = null;
      const future = [];
      for (const next of ordered) {
        if (next.time <= this.committedTime) {
          const existing = this.samples.find(old => old.time === next.time);
          if (existing && existing.x === next.x && existing.y === next.y) continue;
          this.lateSamples += 1;
          if (next.time >= this.latestSourceTime) correction = next;
        } else {
          future.push(next);
        }
      }
      if (correction) {
        // A late position is a visible discontinuity, never a retimed high-speed segment.
        this.samples = this.samples.filter(item => item.time > this.committedTime);
        this.samples.unshift({ ...correction, time: this.committedTime, jump: true });
        this.latestSourceTime = correction.time;
        this.discontinuities += 1;
        this.breakNext = true;
      }
      for (const next of future) {
        const existing = this.samples.findIndex(old => old.time === next.time);
        if (existing >= 0) {
          this.samples[existing] = { ...next, jump: this.samples[existing].jump };
        } else {
          next.jump = next.jump || this.breakNext;
          this.samples.push(next);
          this.breakNext = false;
        }
        this.latestSourceTime = Math.max(this.latestSourceTime, next.time);
      }
      this.samples.sort((a, b) => a.time - b.time);
      return true;
    }
    at(time) {
      finite(time, "Trajectory time");
      if (this.pointerId === null) return null;
      if (time < this.committedTime) throw new RangeError("Cannot sample before committed input.");
      const list = this.samples;
      let i = 0;
      while (i + 1 < list.length && list[i + 1].time <= time) i += 1;
      const a = list[i], b = list[i + 1];
      if (!b || time < a.time || b.jump) {
        return { x: a.x, y: a.y, vx: 0, vy: 0 };
      }
      const duration = b.time - a.time;
      const t = (time - a.time) / duration;
      return { x: a.x + (b.x - a.x) * t, y: a.y + (b.y - a.y) * t,
        vx: (b.x - a.x) / duration, vy: (b.y - a.y) / duration };
    }
    average(from, to) {
      finite(from, "Interval start");
      finite(to, "Interval end");
      if (!(to > from) || from < this.committedTime || this.pointerId === null) {
        throw new RangeError("Invalid trajectory averaging interval.");
      }
      const times = [from, ...this.samples.filter(item => item.time > from && item.time < to)
        .map(item => item.time), to];
      let x = 0, y = 0, distance = 0;
      for (let i = 1; i < times.length; i++) {
        const dt = times[i] - times[i - 1], motion = this.at((times[i] + times[i - 1]) / 2);
        x += motion.x * dt;
        y += motion.y * dt;
        distance += Math.hypot(motion.vx, motion.vy) * dt;
      }
      return { x: x / (to - from), y: y / (to - from), speed: distance / (to - from) };
    }
    commit(time) {
      if (this.pointerId === null) return;
      if (finite(time, "Committed time") < this.committedTime) throw new RangeError("Cannot rewind committed input.");
      this.committedTime = time;
      while (this.samples.length > 1 && this.samples[1].time <= time) this.samples.shift();
    }
    release(pointerId = this.pointerId) {
      if (this.pointerId !== undefined && pointerId !== this.pointerId) return false;
      this.pointerId = null;
      this.samples = [];
      this.committedTime = -Infinity;
      this.latestSourceTime = -Infinity;
      this.lateSamples = 0;
      this.discontinuities = 0;
      this.breakNext = false;
      return true;
    }
  }

  function pointerSamples(event, toWorld, nowMs, timeOriginMs = 0) {
    finite(nowMs, "Event receipt time");
    const events = event.getCoalescedEvents ? [...event.getCoalescedEvents(), event] : [event];
    return events.filter(item => item.pointerId === event.pointerId).map(item => {
      let stamp = finite(item.timeStamp, "Pointer timestamp");
      if (stamp > nowMs + 1000 && timeOriginMs > 0) stamp -= timeOriginMs;
      if (stamp < 0 || stamp > nowMs + 1) throw new RangeError("Unsupported pointer timestamp origin.");
      const point = toWorld(item);
      return sample({ time: stamp / 1000, x: point.x, y: point.y });
    });
  }

  return { InputTrajectory, pointerSamples };
});
