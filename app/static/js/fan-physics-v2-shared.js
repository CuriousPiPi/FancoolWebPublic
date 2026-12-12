(function (root, factory) {
  "use strict";
  const geometry = typeof module === "object" && module.exports
    ? require("./fan-blade-geometry.js") : root.FanBladeGeometry;
  const api = factory(geometry);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanPhysicsV2Shared = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function (geometry) {
  "use strict";

  const add = (a, b) => [a[0] + b[0], a[1] + b[1], a[2] + b[2]];
  const sub = (a, b) => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
  const mul = (a, k) => [a[0] * k, a[1] * k, a[2] * k];
  const dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
  const cross = (a, b) => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
  const norm = a => Math.hypot(a[0], a[1], a[2]);
  const dotGeneralized = (a, b) => {
    let result = 0;
    for (let i = 0; i < a.length; i += 1) result += a[i] * b[i];
    return result;
  };
  const clamp = (x, a, b) => Math.min(b, Math.max(a, x));
  const FINGER_POSE_MODELS = ["tilting", "vertical"];
  function finite(value, name) {
    if (!Number.isFinite(value)) throw new RangeError(`${name} must be finite.`);
    return value;
  }
  function positive(value, name) {
    if (finite(value, name) <= 0) throw new RangeError(`${name} must be positive.`);
    return value;
  }
  function vector(value, name) {
    if (!Array.isArray(value) || value.length !== 3 || !value.every(Number.isFinite)) {
      throw new RangeError(`${name} must be a finite three-dimensional vector.`);
    }
    return value;
  }
  function projectSwing(angularVelocity, axis) {
    return sub(angularVelocity, mul(axis, dot(angularVelocity, axis)));
  }
  function validateSwing(angularVelocity, axis) {
    vector(angularVelocity, "Finger angular velocity");
    vector(axis, "Finger axis");
    const unit = mul(axis, 1 / positive(norm(axis), "Finger axis length"));
    if (Math.abs(dot(angularVelocity, unit)) > 1e-10 * Math.max(1, norm(angularVelocity))) {
      throw new RangeError("Finger axis spin is not modeled.");
    }
    return projectSwing(angularVelocity, unit);
  }
  function makeFinger({ root, axis = [0, 0, 1], length = .06, radius = .007 }) {
    vector(root, "Finger root");
    vector(axis, "Finger axis");
    positive(length, "Finger length");
    positive(radius, "Finger radius");
    const magnitude = positive(norm(axis), "Finger axis length");
    const unit = mul(axis, 1 / magnitude);
    const center = add(root, mul(unit, length));
    return { root: [...root], axis: unit, length, radius, center, tip: add(center, mul(unit, radius)) };
  }

  function injuryWeight(point, finger, exemptRatio = .3, blendWidth = finger.radius * .2) {
    vector(point, "Finger contact point");
    const start = finger.radius * finite(exemptRatio, "Exempt ratio");
    if (start < 0 || positive(blendWidth, "Exempt blend") + start > finger.radius) {
      throw new RangeError("Exempt region and blend must fit on the fingertip hemisphere.");
    }
    const s = dot(sub(finger.tip, point), finger.axis);
    const t = clamp((s - start) / blendWidth, 0, 1);
    return { s, weight: t * t * (3 - 2 * t), part: s < finger.radius - 1e-9 ? "tip" : "shaft" };
  }

  const DEFAULTS = Object.freeze({
    bladeAxialHeightMm: 15, bladeAxialOffsetMm: 3, bladeThicknessMm: 1.5, radialStepMm: 1,
    chordSegments: 24, geometryToleranceMm: .03, bladeCount: 7,
    hubTopSurfaceZMm: 1, hubDepthMm: 17,
  });

  function createBaseScene(options = {}, outline = geometry.createBladeOutline()) {
    const config = { ...DEFAULTS, ...options };
    const frameEnabled = options.frameEnabled === undefined ? false : options.frameEnabled;
    if (typeof frameEnabled !== "boolean") throw new TypeError("Frame flag must be boolean.");
    const frameOpeningRadiusMm = options.frameOpeningRadiusMm === undefined ? 59 : options.frameOpeningRadiusMm;
    positive(frameOpeningRadiusMm, "Frame opening radius");
    for (const key of Object.keys(DEFAULTS)) {
      if (key === "hubTopSurfaceZMm" || key === "bladeAxialOffsetMm") finite(config[key], key);
      else positive(config[key], key);
    }
    if (!Number.isInteger(config.bladeCount) || !Number.isInteger(config.chordSegments)
      || config.bladeCount > 32 || config.chordSegments < 4 || config.chordSegments > 128
      || config.radialStepMm < .1 || config.geometryToleranceMm < .001) {
      throw new RangeError("Unsupported geometry resolution or blade count.");
    }
    if (options.leadingEdgeRadiusMm !== undefined
      && (!Number.isFinite(options.leadingEdgeRadiusMm)
        || Math.abs(options.leadingEdgeRadiusMm - config.bladeThicknessMm / 2) > 1e-9)) {
      throw new RangeError("Stage A supports semicircular edges only (radius = thickness / 2).");
    }
    const surfaceAt = (radiusMm, fraction) => {
      if (!Number.isFinite(fraction) || fraction < 0 || fraction > 1) {
        throw new RangeError("Surface chord fraction must be between zero and one.");
      }
      const section = geometry.radialSection(outline, radiusMm);
      if (!section) throw new RangeError("Surface radius lies outside the blade.");
      const angle = section.leading + fraction * (section.trailing - section.leading);
      return [radiusMm * Math.cos(angle) / 1000, radiusMm * Math.sin(angle) / 1000,
        (config.bladeAxialOffsetMm + config.bladeAxialHeightMm * fraction) / 1000];
    };
    const halfThickness = config.bladeThicknessMm / 2000;
    const hubTop = outline.rootRadiusMm <= outline.hubRadiusMm
      ? Math.min(config.hubTopSurfaceZMm / 1000, config.bladeAxialOffsetMm / 1000 - halfThickness)
      : config.hubTopSurfaceZMm / 1000;
    return { config, outline, surfaceAt, halfThickness, radius: outline.tipRadiusMm / 1000 + halfThickness,
      frame: frameEnabled ? { radius: frameOpeningRadiusMm / 1000, top: 0 } : null,
      hub: { radius: outline.hubRadiusMm / 1000, top: hubTop,
        bottom: (config.hubTopSurfaceZMm + config.hubDepthMm) / 1000 } };
  }

  function clonePhysicsState(value, path = "state") {
    const trail = [];
    const location = () => path + trail.map(key => typeof key === "number" ? `[${key}]` : `.${key}`).join("");
    const clone = item => {
      if (item === null || typeof item === "string" || typeof item === "boolean") return item;
      if (typeof item === "number") {
        if (!Number.isFinite(item)) throw new RangeError(`${location()} must be finite.`);
        return item;
      }
      if (Array.isArray(item)) return item.map((value, index) => {
        trail.push(index);
        const copy = clone(value);
        trail.pop();
        return copy;
      });
      if (typeof item !== "object" || (Object.getPrototypeOf(item) !== Object.prototype
        && Object.getPrototypeOf(item) !== null)) {
        throw new TypeError(`${location()} must contain only plain objects, arrays, and finite scalar values.`);
      }
      const copy = Object.create(Object.getPrototypeOf(item));
      for (const key of Object.keys(item)) {
        trail.push(key);
        copy[key] = clone(item[key]);
        trail.pop();
      }
      return copy;
    };
    return clone(value);
  }

  function contactRegions(query) {
    if (!query || !Array.isArray(query.contacts)) throw new TypeError("A contact query is required.");
    const groups = [];
    for (const contact of query.contacts) {
      if (!Number.isFinite(contact.gap)) throw new TypeError("Contact gap must be finite.");
      vector(contact.normal, "Contact normal");
      vector(contact.fingerPoint, "Finger contact point");
      vector(contact.bladePoint, "Blade contact point");
      if (Math.abs(norm(contact.normal) - 1) > 1e-5) {
        throw new TypeError("Contact geometry is incomplete.");
      }
      const region = contact.bladeIndex === null ? "hub"
        : contact.feature === "leading" || contact.feature === "trailing"
          || contact.feature === "root-edge" || contact.feature === "tip-edge"
          ? contact.feature : "face";
      let group = groups.find(item => item.bladeIndex === contact.bladeIndex && item.region === region
        && norm(sub(item.anchor, contact.bladePoint)) <= .003 && dot(item.normal, contact.normal) >= .9);
      if (!group) {
        group = { bladeIndex: contact.bladeIndex, region, anchor: contact.bladePoint,
          normal: contact.normal, contacts: [] };
        groups.push(group);
      }
      group.contacts.push(contact);
    }
    return groups.flatMap((group, index) => group.contacts.map(contact => ({
      ...contact, region: `${group.bladeIndex === null ? "hub" : group.bladeIndex}:${group.region}:${index}`,
      ...(Number.isFinite(contact.weight) ? { injuryWeight: contact.weight } : {}),
      weight: 1 / group.contacts.length,
    })));
  }

  function normalContactForces(query, {
    stiffness = 18000, damping = 8, relativeVelocity = null, bladeCompressionDepth = null,
  } = {}) {
    positive(stiffness, "Contact stiffness");
    if (bladeCompressionDepth !== null) positive(bladeCompressionDepth, "Blade contact compression depth");
    if (!(damping >= 0) || !Number.isFinite(damping)) throw new RangeError("Contact damping must be non-negative.");
    if (relativeVelocity !== null && typeof relativeVelocity !== "function") {
      throw new TypeError("Relative contact velocity must be a function.");
    }
    const contacts = contactRegions(query);
    const activeWeights = new Map();
    for (const contact of contacts) {
      if (contact.gap < 0) activeWeights.set(contact.region, (activeWeights.get(contact.region) || 0) + contact.weight);
    }
    return contacts.map(contact => {
      const velocity = relativeVelocity ? relativeVelocity(contact) : [0, 0, 0];
      vector(velocity, "Relative contact velocity");
      const closingSpeed = Math.max(0, -dot(velocity, contact.normal));
      const penetration = Math.max(0, -contact.gap);
      const weight = penetration > 0 ? contact.weight / activeWeights.get(contact.region) : 0;
      const compression = bladeCompressionDepth !== null && Number.isInteger(contact.bladeIndex)
        ? Math.max(0, penetration - bladeCompressionDepth) : 0;
      return { ...contact, weight, normalForce: penetration > 0
        ? weight * Math.max(0, stiffness * (penetration + 8 * compression) + damping * closingSpeed) : 0 };
    });
  }

  function tangentBasis(axis) {
    const reference = Math.abs(axis[2]) < .8 ? [0, 0, 1] : [1, 0, 0];
    const first = mul(cross(axis, reference), 1 / norm(cross(axis, reference)));
    return [first, cross(axis, first)];
  }

  function solveLinear(matrix, values, scratch = null, result = null) {
    const n = values.length, a = scratch || Array.from({ length: n }, () => Array(n + 1).fill(0));
    for (let i = 0; i < n; i += 1) {
      for (let j = 0; j < n; j += 1) a[i][j] = matrix[i][j];
      a[i][n] = values[i];
    }
    for (let column = 0; column < n; column += 1) {
      let pivot = column;
      for (let row = column + 1; row < n; row += 1) {
        if (Math.abs(a[row][column]) > Math.abs(a[pivot][column])) pivot = row;
      }
      if (Math.abs(a[pivot][column]) < 1e-14) throw new RangeError("Finger mass matrix is singular.");
      [a[column], a[pivot]] = [a[pivot], a[column]];
      const divisor = a[column][column];
      for (let j = column; j <= n; j += 1) a[column][j] /= divisor;
      for (let row = 0; row < n; row += 1) {
        if (row === column) continue;
        const factor = a[row][column];
        for (let j = column; j <= n; j += 1) a[row][j] -= factor * a[column][j];
      }
    }
    if (result) {
      for (let i = 0; i < n; i += 1) result[i] = a[i][n];
      return result;
    }
    return a.map(row => row[n]);
  }

  function fingerPoseModelOf(options) {
    const model = options && options.fingerPoseModel !== undefined ? options.fingerPoseModel : "tilting";
    if (!FINGER_POSE_MODELS.includes(model)) throw new RangeError("Finger pose model must be tilting or vertical.");
    return model;
  }

  function padConfig(options) {
    if (options.padMass === undefined || options.padMass === null) return null;
    const mass = positive(options.padMass, "Finger pad mass");
    const total = positive(options.fingerMass === undefined ? .025 : options.fingerMass, "Finger mass")
      + positive(options.supportMass === undefined ? .08 : options.supportMass, "Hand support mass");
    if (!(mass < total)) throw new RangeError("Finger pad mass must be less than the total hand mass.");
    const stiffness = positive(options.padStiffness === undefined ? 1200 : options.padStiffness, "Finger pad stiffness");
    const damping = options.padDamping === undefined ? 1 : options.padDamping;
    if (!(damping >= 0) || !Number.isFinite(damping)) throw new RangeError("Finger pad damping must be non-negative.");
    const travel = positive(options.padTravel === undefined ? .0025 : options.padTravel, "Finger pad travel");
    return { mass, total, stiffness, damping, travel };
  }

  function preparePadState(state, config) {
    if (!config) {
      if (!state.pad && state.padExcess === undefined) return state;
      const next = clonePhysicsState(state);
      delete next.pad;
      delete next.padExcess;
      return next;
    }
    if (!state.pad) {
      const next = clonePhysicsState(state);
      next.pad = { restLength: state.pose.finger.length, offset: 0, velocity: 0 };
      delete next.padExcess;
      return next;
    }
    const pad = state.pad, finger = state.pose.finger;
    positive(pad.restLength, "Finger pad rest length");
    finite(pad.offset, "Finger pad displacement");
    finite(pad.velocity, "Finger pad velocity");
    if (Math.abs(finger.length - pad.restLength - pad.offset) > 1e-9) {
      throw new RangeError("Finger pad displacement must match the contact geometry.");
    }
    return state;
  }

  function fingerMassMatrix(finger, options = {}, padState = null) {
    const { fingerMass = .025, supportMass = .08, fingerPoseModel = "tilting" } = options;
    positive(fingerMass, "Finger mass");
    positive(supportMass, "Hand support mass");
    const locked = fingerPoseModelOf({ fingerPoseModel }) === "vertical";
    const basis = tangentBasis(finger.axis);
    const total = fingerMass + supportMass;
    const pad = padState ? padConfig(options) : null;
    const restLength = padState ? padState.restLength : finger.length;
    const handFingerMass = fingerMass * (pad ? (total - pad.mass) / total : 1);
    const firstMoment = handFingerMass * restLength / 2 + (pad ? pad.mass * finger.length : 0);
    const centerRatio = firstMoment / total;
    const matrix = Array.from({ length: pad ? 6 : 5 }, () => Array(pad ? 6 : 5).fill(0));
    for (let i = 0; i < 3; i += 1) matrix[i][i] = total;
    for (let j = 0; j < 2; j += 1) {
      // A vertical finger translates rigidly; decoupled swing rows receive no force and stay at rest.
      if (!locked) {
        const coupling = mul(cross(finger.axis, basis[j]), -firstMoment);
        for (let i = 0; i < 3; i += 1) matrix[i][3 + j] = matrix[3 + j][i] = coupling[i];
      }
      matrix[3 + j][3 + j] = handFingerMass * restLength * restLength / 3
        + (pad ? pad.mass * finger.length * finger.length : 0);
    }
    if (pad) {
      for (let i = 0; i < 3; i += 1) matrix[i][5] = matrix[5][i] = pad.mass * finger.axis[i];
      matrix[5][5] = pad.mass;
    }
    return { matrix, basis, locked, totalMass: total, centerRatio, pad, axis: finger.axis };
  }

  function solveFingerMass(matrixData, values, scratch = null) {
    if (!matrixData.locked) return solveLinear(matrixData.matrix, values, scratch);
    if (matrixData.pad) {
      const { mass } = matrixData.pad, total = matrixData.totalMass, axis = matrixData.axis;
      const relative = (values[5] - mass / total * dot(axis, values))
        / (mass * (1 - mass / total));
      const result = values.map((value, i) => i < 3 ? (value - mass * axis[i] * relative) / total
        : i === 5 ? relative : value / matrixData.matrix[i][i]);
      return result;
    }
    return values.map((value, i) => {
      const diagonal = matrixData.matrix[i][i];
      if (Math.abs(diagonal) < 1e-14) throw new RangeError("Finger mass matrix is singular.");
      return value / diagonal;
    });
  }

  // Overlap and speculative gaps separate the surface points; a shared point avoids a spurious friction couple.
  function interactionPoint(contact) {
    return mul(add(contact.fingerPoint, contact.bladePoint), .5);
  }

  function isPadContact(finger, contact) {
    if (contact.tipSphere) return true;
    const axisPoint = contact.axisPoint || add(contact.fingerPoint, mul(contact.normal, finger.radius));
    return dot(sub(axisPoint, finger.root), finger.axis) >= finger.length - 1e-8;
  }

  function contactJacobian(finger, point, direction, basis, locked = false, contact = null, hasPad = false) {
    const angular = locked ? [0, 0, 0] : cross(sub(point, finger.root), direction);
    const jacobian = [...direction, dot(angular, basis[0]), dot(angular, basis[1])];
    if (hasPad) jacobian.push(contact && isPadContact(finger, contact) ? dot(direction, finger.axis) : 0);
    return jacobian;
  }

  function relativeContactVelocity(state, point, contact) {
    const root = state.pose.finger.root, v = state.rootVelocity, w = state.angularVelocity;
    const omega = contact && contact.bladeIndex === "frame" ? 0 : state.omega;
    const x = point[0] - root[0], y = point[1] - root[1], z = point[2] - root[2];
    const relative = [v[0] + (w[1] * z - w[2] * y) + omega * point[1],
      v[1] + (w[2] * x - w[0] * z) - omega * point[0],
      v[2] + (w[0] * y - w[1] * x)];
    if (state.pad && contact && isPadContact(state.pose.finger, contact)) {
      return add(relative, mul(state.pose.finger.axis, state.pad.velocity));
    }
    return relative;
  }

  function contactLoadEvent(type, state, duration, items) {
    const contacts = items.filter(item => item.contact.bladeIndex !== "frame"
      && (item.normalImpulse > 0 || norm(item.tangentImpulse) > 0))
      .map(({ contact, point, normalImpulse, tangentImpulse, normalSpeedBefore, normalSpeedAfter,
        relativeSpeedBefore, newImpact }) => ({
        bladeIndex: contact.bladeIndex, feature: contact.feature, gap: contact.gap,
        point: [...point], fingerPoint: [...contact.fingerPoint], bladePoint: [...contact.bladePoint],
        normal: [...contact.normal], normalImpulse, tangentImpulse: [...tangentImpulse],
        normalSpeedBefore, normalSpeedAfter, ...(type === "impact" ? { relativeSpeedBefore, newImpact } : {}),
      }));
    if (!contacts.length) return null;
    const finger = state.pose.finger;
    return { type, startTime: state.time, endTime: state.time + duration, rotorAngle: state.pose.angle,
      finger: { root: [...finger.root], axis: [...finger.axis], length: finger.length, radius: finger.radius },
      contacts };
  }

  function clipContactLoad(event, fraction) {
    if (!event || fraction <= 0) return [];
    if (fraction >= 1) return [event];
    // The event state interpolates the predicted velocities, so only this fraction of the frozen impulse commits.
    return [{ ...event, endTime: event.startTime + (event.endTime - event.startTime) * fraction,
      clipped: true, contacts: event.contacts.map(contact => ({ ...contact,
        normalImpulse: contact.normalImpulse * fraction, tangentImpulse: mul(contact.tangentImpulse, fraction),
        normalSpeedAfter: contact.normalSpeedBefore + fraction * (contact.normalSpeedAfter - contact.normalSpeedBefore) })) }];
  }

  function rotateAxis(axis, angularVelocity, dt) {
    const speed = norm(angularVelocity);
    if (speed < 1e-12 || dt === 0) return [...axis];
    const turn = speed * dt, unit = mul(angularVelocity, 1 / speed);
    return add(add(mul(axis, Math.cos(turn)), mul(cross(unit, axis), Math.sin(turn))),
      mul(unit, dot(unit, axis) * (1 - Math.cos(turn))));
  }

  function makePhysicsState({ finger, angle = 0, omega = 0, time = 0, rootVelocity = [0, 0, 0],
    angularVelocity = [0, 0, 0], targetRoot = finger.root, targetAxis = finger.axis, activeBodies = [],
    recontactBodies = [], contactGaps = [] } = {}) {
    if (!finger) throw new TypeError("A finger pose is required.");
    vector(targetAxis, "Target axis");
    const targetAxisUnit = mul(targetAxis, 1 / positive(norm(targetAxis), "Target axis length"));
    if (!Array.isArray(activeBodies) || new Set(activeBodies).size !== activeBodies.length
      || activeBodies.some(body => body !== null && body !== "frame" && (!Number.isInteger(body) || body < 0))) {
      throw new RangeError("Active contact bodies must be unique blade indices or null for the HUB.");
    }
    if (!Array.isArray(recontactBodies) || new Set(recontactBodies).size !== recontactBodies.length
      || recontactBodies.some(body => !activeBodies.includes(body))) {
      throw new RangeError("Recontact bodies must be unique active contact bodies.");
    }
    if (!Array.isArray(contactGaps) || new Set(contactGaps.map(item => item && item.body)).size !== contactGaps.length
      || contactGaps.some(item => !item || !activeBodies.includes(item.body)
        || !(item.gap >= 0) || !Number.isFinite(item.gap))) {
      throw new RangeError("Contact gaps must be non-negative finite values for unique active bodies.");
    }
    return { time: finite(time, "Physics time"), pose: { finger, angle: finite(angle, "Rotor angle") },
      omega: finite(omega, "Rotor speed"), rootVelocity: [...vector(rootVelocity, "Root velocity")],
      angularVelocity: validateSwing(angularVelocity, finger.axis),
      targetRoot: [...vector(targetRoot, "Target root")], targetAxis: targetAxisUnit, activeBodies: [...activeBodies],
      recontactBodies: [...recontactBodies], contactGaps: contactGaps.map(item => ({ body: item.body, gap: item.gap })) };
  }

  function restartFinger(state, finger) {
    return makePhysicsState({ finger, angle: state.pose.angle, omega: state.omega, time: state.time });
  }

  function kineticEnergy(state, matrixData, rotorInertia) {
    const velocity = [...state.rootVelocity, ...matrixData.basis.map(axis => dot(state.angularVelocity, axis))];
    if (matrixData.pad) velocity.push(state.pad.velocity);
    let energy = .5 * rotorInertia * state.omega * state.omega;
    for (let i = 0; i < velocity.length; i += 1) for (let j = 0; j < velocity.length; j += 1) {
      energy += .5 * velocity[i] * matrixData.matrix[i][j] * velocity[j];
    }
    return finite(energy, "Kinetic energy");
  }

  function applyVelocityImpulse(state, response, rotorArm, basis, rotorInertia, impulse) {
    for (let i = 0; i < 3; i += 1) state.rootVelocity[i] += response[i] * impulse;
    const w = state.angularVelocity, first = response[3] * impulse, second = response[4] * impulse;
    state.angularVelocity = [w[0] + basis[0][0] * first + basis[1][0] * second,
      w[1] + basis[0][1] * first + basis[1][1] * second,
      w[2] + basis[0][2] * first + basis[1][2] * second];
    if (state.pad) state.pad.velocity += response[5] * impulse;
    state.omega -= rotorArm * impulse / rotorInertia;
  }

  function projectTangentialImpulse(effective, desired, limit, minIterations = 32) {
    if (!Number.isInteger(minIterations) || minIterations < 1 || minIterations > 32) {
      throw new RangeError("Tangential projection iteration count is invalid.");
    }
    // Squared lengths avoid repeated square roots in the persistent-contact bisection.
    const squared = minIterations === 12 && limit > 1e-140 && limit < 1e140;
    const boundary = squared ? limit * limit : limit;
    const nearBoundary = squared ? (limit * .999) ** 2 : limit * .999;
    const result = [0, 0];
    const at = lambda => {
      const a = effective[0][0] + lambda, b = effective[0][1], c = effective[1][0], d = effective[1][1] + lambda;
      const determinant = a * d - b * c;
      if (!(determinant > 0) || !Number.isFinite(determinant)) throw new RangeError("Tangential effective mass is invalid.");
      result[0] = (d * desired[0] - b * desired[1]) / determinant;
      result[1] = (a * desired[1] - c * desired[0]) / determinant;
      return squared ? result[0] * result[0] + result[1] * result[1] : Math.hypot(result[0], result[1]);
    };
    if (at(0) <= boundary && (!squared || Math.hypot(result[0], result[1]) <= limit)) return result;
    if (limit === 0) return [0, 0];
    let low = 0, high = Math.max(effective[0][0], effective[1][1]);
    let highMagnitude = at(high);
    while (highMagnitude > boundary) {
      high *= 2;
      if (!Number.isFinite(high)) throw new RangeError("Tangential friction projection did not converge.");
      highMagnitude = at(high);
    }
    for (let iteration = 0; iteration < 32; iteration += 1) {
      const midpoint = (low + high) / 2;
      const magnitude = at(midpoint);
      if (magnitude > boundary) low = midpoint;
      else { high = midpoint; highMagnitude = magnitude; }
      if (iteration + 1 >= minIterations && highMagnitude >= nearBoundary) break;
    }
    at(high);
    if (squared) {
      const length = Math.hypot(result[0], result[1]);
      if (length > limit) {
        const scale = limit / length * (1 - 4 * Number.EPSILON);
        result[0] *= scale;
        result[1] *= scale;
      }
    }
    return result;
  }

  function solveContactImpulses(state, query, scene, options = {}, inelasticBodies = null) {
    state = preparePadState(state, padConfig(options));
    validateSwing(state.angularVelocity, state.pose.finger.axis);
    if (options.rotorLocked !== undefined && typeof options.rotorLocked !== "boolean") {
      throw new TypeError("Rotor lock flag must be boolean.");
    }
    if (options.rotorLocked) state.omega = 0;
    if (options.collectContactLoads !== undefined && typeof options.collectContactLoads !== "boolean") {
      throw new TypeError("Contact load collection flag must be boolean.");
    }
    const automaticIterations = options.iterations === undefined;
    const { restitution = .05, bladeFriction = .35, hubFriction = .22, iterations = 1024,
      rotorInertia = .00006, velocityTolerance = .001 } = options;
    const { leadingFriction = bladeFriction } = options;
    const approximateTolerance = options.approximateImpulseTolerance === undefined
      ? velocityTolerance : options.approximateImpulseTolerance;
    if (!(restitution >= 0 && restitution <= 1) || !Number.isFinite(restitution)
      || !(approximateTolerance >= 0) || !Number.isFinite(approximateTolerance)
      || !(bladeFriction >= 0) || !Number.isFinite(bladeFriction)
      || !(leadingFriction >= 0) || !Number.isFinite(leadingFriction)
      || !(hubFriction >= 0) || !Number.isFinite(hubFriction)
      || !(velocityTolerance >= 0) || !Number.isFinite(velocityTolerance)
      || !Number.isInteger(iterations) || iterations < 1) {
      throw new RangeError("Invalid contact solver parameters.");
    }
    positive(rotorInertia, "Rotor inertia");
    const maxIterations = automaticIterations ? iterations + 1024 : iterations;
    const contacts = contactRegions(query);
    if (!contacts.length) return { resolution: "resolved", state, impulses: [],
      residual: 0, tangentResidual: 0, energyExcess: 0, iterationsUsed: 0 };
    const matrixData = fingerMassMatrix(state.pose.finger, options, state.pad);
    const energyBefore = kineticEnergy(state, matrixData, rotorInertia);
    // Contact geometry and the mass matrix stay fixed throughout this impulse solve.
    const prepared = contacts.map(contact => {
      const point = interactionPoint(contact), tangents = tangentBasis(contact.normal);
      const directions = [contact.normal, ...tangents];
      const jacobians = directions.map(direction =>
        contactJacobian(state.pose.finger, point, direction, matrixData.basis, matrixData.locked, contact, !!state.pad));
      const responses = jacobians.map(jacobian => solveFingerMass(matrixData, jacobian));
      const arms = directions.map(direction => options.rotorLocked || contact.bladeIndex === "frame"
        ? 0 : cross(point, direction)[2]);
      const inverseMass = dotGeneralized(jacobians[0], responses[0]) + arms[0] * arms[0] / rotorInertia;
      if (!(inverseMass > 0) || !Number.isFinite(inverseMass)) {
        throw new RangeError(`Contact effective inverse mass must be positive and finite (got ${inverseMass}).`);
      }
      const effective = tangents.map((_, i) => tangents.map((__, j) =>
        dotGeneralized(jacobians[i + 1], responses[j + 1]) + arms[i + 1] * arms[j + 1] / rotorInertia));
      return { contact, point, tangents, responses, arms, inverseMass, effective };
    });
    const speedsBefore = options.collectContactLoads ? prepared.map(({ contact, point }) => {
      const velocity = relativeContactVelocity(state, point, contact);
      return { normal: dot(velocity, contact.normal), relative: norm(velocity) };
    }) : null;
    const accumulated = prepared.map(({ contact, point }) => ({ normal: 0, tangent: [0, 0, 0],
      target: Math.max(0, -(inelasticBodies && inelasticBodies.has(contact.bladeIndex) ? 0 : restitution)
        * dot(relativeContactVelocity(state, point, contact), contact.normal)) }));
    const tangentProjection = (item, total) => {
      const { contact, point, tangents, effective } = item;
      const velocity = relativeContactVelocity(state, point, contact);
      const previous = tangents.map(direction => dot(total.tangent, direction));
      const desired = effective.map((row, i) => row[0] * previous[0] + row[1] * previous[1]
        - dot(velocity, tangents[i]));
      const limit = (contact.bladeIndex === "frame" ? 0 : contact.bladeIndex === null ? hubFriction
        : contact.feature === "leading" ? leadingFriction : bladeFriction) * total.normal;
      const next = projectTangentialImpulse(effective, desired, limit);
      return { tangents, effective, previous, next };
    };
    const measureResiduals = () => {
      let normal = 0, tangent = 0;
      for (let index = 0; index < contacts.length; index += 1) {
        const item = prepared[index], { contact } = item, total = accumulated[index];
        const error = total.target - dot(relativeContactVelocity(state, item.point, contact), contact.normal);
        normal = Math.max(normal, total.normal > 1e-12 ? Math.abs(error) : Math.max(0, error));
        const { effective, previous, next } = tangentProjection(item, total);
        const delta = next.map((value, i) => value - previous[i]);
        tangent = Math.max(tangent, Math.hypot(...effective.map(row =>
          row[0] * delta[0] + row[1] * delta[1])));
      }
      return { normal, tangent };
    };
    let iterationsUsed = 0;
    for (let pass = 0; pass < maxIterations; pass += 1) {
      for (let index = 0; index < contacts.length; index += 1) {
        const item = prepared[index], { contact } = item, total = accumulated[index];
        const relative = relativeContactVelocity(state, item.point, contact);
        const normalSpeed = dot(relative, contact.normal);
        // After the damped budget, retry with an undamped update; acceptance stays unchanged.
        const relaxation = pass < 32 || pass >= iterations ? 1 : .5;
        const nextNormal = Math.max(0, total.normal + relaxation * (total.target - normalSpeed) / item.inverseMass);
        const deltaNormal = nextNormal - total.normal;
        if (Math.abs(deltaNormal) > 1e-14) {
          applyVelocityImpulse(state, item.responses[0], item.arms[0], matrixData.basis, rotorInertia, deltaNormal);
        }
        total.normal = nextNormal;
        const { tangents, previous, next } = tangentProjection(item, total);
        for (let i = 0; i < 2; i += 1) {
          const delta = next[i] - previous[i];
          if (Math.abs(delta) > 1e-14) {
            applyVelocityImpulse(state, item.responses[i + 1], item.arms[i + 1], matrixData.basis, rotorInertia, delta);
          }
        }
        total.tangent = add(mul(tangents[0], next[0]), mul(tangents[1], next[1]));
      }
      iterationsUsed += 1;
      if (iterationsUsed % 4 === 0 && iterationsUsed < maxIterations) {
        const convergence = measureResiduals();
        // Preserve the initial 32-pass accuracy; only difficult default solves continue to the acceptance threshold.
        const threshold = automaticIterations && iterationsUsed >= 32 ? velocityTolerance : velocityTolerance * .01;
        if (convergence.normal <= threshold && convergence.tangent <= threshold) break;
      }
    }
    const { normal: residual, tangent: tangentResidual } = measureResiduals();
    const energyAfter = kineticEnergy(state, matrixData, rotorInertia);
    const energyExcess = Math.max(0, energyAfter - energyBefore);
    const energyBounded = energyExcess <= 1e-10 + energyBefore * 1e-8;
    const exact = residual <= velocityTolerance && tangentResidual <= velocityTolerance;
    // Frictional wedges (e.g. a fingertip between one blade face and the next leading edge) can make
    // projected Gauss-Seidel cycle a few mm/s short of convergence. Such residuals are imperceptible,
    // so accept them as an approximation when energy stays bounded instead of pausing the simulation.
    const approximate = !exact && energyBounded && residual <= approximateTolerance
      && tangentResidual <= approximateTolerance;
    const resolved = energyBounded && (exact || approximate);
    const result = { resolution: resolved ? "resolved" : "unresolved", state,
      impulses: accumulated.map(item => ({ ...item, tangent: [...item.tangent] })),
      residual, tangentResidual, energyExcess, iterationsUsed, ...(approximate ? { approximate: true } : {}) };
    if (options.collectContactLoads && resolved) {
      result.contactLoad = contactLoadEvent("impact", state, 0, prepared.map((item, index) => ({
        contact: item.contact, point: item.point, normalImpulse: accumulated[index].normal,
        tangentImpulse: accumulated[index].tangent,
        normalSpeedBefore: speedsBefore[index].normal, relativeSpeedBefore: speedsBefore[index].relative,
        normalSpeedAfter: dot(relativeContactVelocity(state, item.point, item.contact), item.contact.normal),
        newImpact: !inelasticBodies || !inelasticBodies.has(item.contact.bladeIndex),
      })));
    }
    return result;
  }


  return { DEFAULTS, FINGER_POSE_MODELS, createBaseScene, makeFinger, injuryWeight,
    projectSwing, validateSwing, clonePhysicsState, contactRegions, normalContactForces, tangentBasis,
    solveLinear, fingerPoseModelOf, padConfig, preparePadState, fingerMassMatrix, solveFingerMass,
    interactionPoint, isPadContact, contactJacobian, relativeContactVelocity, contactLoadEvent,
    clipContactLoad, rotateAxis, makePhysicsState, restartFinger, kineticEnergy, applyVelocityImpulse,
    projectTangentialImpulse, solveContactImpulses };
});
