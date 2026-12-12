(function (root, factory) {
  "use strict";
  const physics = typeof module === "object" && module.exports
    ? require("./fan-physics-v2-shared.js") : root.FanPhysicsV2Shared;
  const api = factory(physics);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanDamageV2 = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function (physics) {
  "use strict";

  const TAU = Math.PI * 2;
  const add = (a, b) => [a[0] + b[0], a[1] + b[1], a[2] + b[2]];
  const sub = (a, b) => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
  const mul = (a, k) => [a[0] * k, a[1] * k, a[2] * k];
  const dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
  const cross = (a, b) => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
  const norm = a => Math.hypot(a[0], a[1], a[2]);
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
  function unit(value, name) {
    const length = norm(value);
    if (!(length > 1e-12) || !Number.isFinite(length)) throw new RangeError(`${name} is degenerate.`);
    return mul(value, 1 / length);
  }
  function rotate(point, angle) {
    const c = Math.cos(angle), s = Math.sin(angle);
    return [c * point[0] - s * point[1], s * point[0] + c * point[1], point[2]];
  }
  function bladeIndices(indices, count, name) {
    if (!Array.isArray(indices) || new Set(indices).size !== indices.length
      || indices.some(index => !Number.isInteger(index) || index < 0 || index >= count)) {
      throw new RangeError(`${name} must contain unique blade indices.`);
    }
    return indices;
  }

  function createModel(scene, { weakStrength = .3, strongStrength = 1.8, impactDuration = .002,
    injuryImpulse = .08, injurySpeed = 2, injuryDepth = .0015, velocityTolerance = .001,
    cutResistance = 1, fingerDamageFactor = 1, gearEquipped = false, cutToughness = .08, cutResetTime = .03,
    injuryMode = "legacy", pressure = null, tipInjuryExemption = false } = {}) {
    if (!scene || !scene.outline || !scene.config || !scene.hub || typeof scene.surfaceAt !== "function"
      || !Number.isInteger(scene.config.bladeCount) || scene.config.bladeCount < 1) {
      throw new TypeError("A blade geometry scene is required.");
    }
    if (!physics || typeof physics.makeFinger !== "function" || typeof physics.injuryWeight !== "function") {
      throw new TypeError("The finger geometry module is required.");
    }
    positive(weakStrength, "Weak-axis strength");
    positive(strongStrength, "Strong-axis strength");
    positive(impactDuration, "Impact duration");
    positive(injuryImpulse, "Injury impulse threshold");
    positive(injurySpeed, "Injury speed threshold");
    positive(injuryDepth, "Injury leading-edge depth threshold");
    positive(velocityTolerance, "Injury velocity tolerance");
    positive(cutToughness, "Cut toughness");
    if (!(cutResetTime >= 0) || !Number.isFinite(cutResetTime)) {
      throw new RangeError("Cut reset time must be non-negative.");
    }
    if (!(cutResistance >= 1) || !Number.isFinite(cutResistance)) {
      throw new RangeError("Cut resistance must be at least 1.");
    }
    if (!(fingerDamageFactor >= 0 && fingerDamageFactor <= 1) || !Number.isFinite(fingerDamageFactor)) {
      throw new RangeError("Finger damage factor must be between 0 and 1.");
    }
    if (typeof gearEquipped !== "boolean") {
      throw new TypeError("Hand gear state must be boolean.");
    }
    if (typeof tipInjuryExemption !== "boolean") throw new TypeError("Fingertip injury exemption must be boolean.");
    if (injuryMode !== "legacy" && injuryMode !== "pressure") throw new RangeError("Invalid injury mode.");
    let pressureModel = null;
    if (injuryMode === "pressure") {
      if (!pressure || typeof pressure !== "object") throw new TypeError("Pressure injury settings are required.");
      const { bruise, cut, buffer, gearBuffer, sharpness, sharpnessLength, slicing, gearWearThreshold,
        injuryProtectionMs = 50 } = pressure;
      positive(bruise, "Bruise pressure");
      positive(cut, "Cut pressure");
      if (!(cut > bruise)) throw new RangeError("Cut pressure must exceed bruise pressure.");
      if (!(injuryProtectionMs >= 0) || !Number.isFinite(injuryProtectionMs)) {
        throw new RangeError("Injury protection time must be non-negative.");
      }
      positive(buffer, "Injury buffer");
      if (!(gearBuffer >= 0) || !Number.isFinite(gearBuffer)) throw new RangeError("Invalid gear buffer.");
      if (!(sharpness >= 1) || !Number.isFinite(sharpness)) throw new RangeError("Invalid edge sharpness.");
      positive(sharpnessLength, "Sharpness length");
      if (!(slicing >= 0) || !Number.isFinite(slicing)) throw new RangeError("Invalid slicing multiplier.");
      if (gearWearThreshold !== undefined && (!(gearWearThreshold >= 0) || !Number.isFinite(gearWearThreshold))) {
        throw new RangeError("Invalid gear wear pressure threshold.");
      }
      pressureModel = { bruise, cut, buffer, gearBuffer, sharpness, sharpnessLength, slicing, gearWearThreshold,
        injuryProtectionMs };
    }
    const rootRadius = Math.max(finite(scene.outline.rootRadiusMm, "Blade root radius"),
      positive(scene.hub.radius, "HUB radius") * 1000);
    const span = positive(scene.outline.tipRadiusMm - rootRadius, "Blade span");
    const origin = vector(scene.surfaceAt(rootRadius, .5), "Blade root");
    const outward = unit(sub(scene.surfaceAt(rootRadius + Math.min(.1, span / 100), .5), origin), "Root radial axis");
    const chord = sub(scene.surfaceAt(rootRadius, 1), scene.surfaceAt(rootRadius, 0));
    const weakAxis = unit(sub(chord, mul(outward, dot(chord, outward))), "Root weak axis");
    const strongAxis = unit(cross(outward, weakAxis), "Root strong axis");
    return { bladeCount: scene.config.bladeCount, origin: [...origin], outward, weakAxis, strongAxis,
      weakStrength, strongStrength, impactDuration, injuryImpulse, injurySpeed, injuryDepth, velocityTolerance,
      cutResistance, fingerDamageFactor, gearEquipped, cutToughness, cutResetTime, injuryMode, pressure: pressureModel,
      tipInjuryExemption };
  }

  function createState() {
    return { broken: [], impactWindows: [], cutWindows: [], pressureRegions: [],
      rootResponses: [], cutLatched: false, cutGestures: [], gestureId: 0, injury: null,
      pendingImpacts: [], nextImpactId: 1,
      injuryProtectionUntil: 0, cutProtectionUntil: 0, lastTime: null };
  }

  // The reference area is 1 mm² and the buffer stiffness is calibrated at 5 N.
  const PRESSURE_AREA = 1e-6, BUFFER_REFERENCE_FORCE = 5, SLIP_REFERENCE_SPEED = .1;
  const REGION_DISTANCE = .003, REGION_NORMAL = .9;
  function pressureEvent(model, regions, event, contacts, finger, diagnostics, pendingImpacts, nextImpactId, gestureId) {
    const groups = [];
    for (const contact of contacts) {
      const impulse = contact.normalImpulse;
      if (!(impulse > 0)) continue;
      const arc = finite(contact.edgeArc, "Leading edge arc");
      if (arc < 0 || typeof contact.tipFillet !== "boolean") throw new RangeError("Invalid leading edge location.");
      const mass = positive(contact.normalEffectiveMass, "Normal effective mass");
      const slipBefore = finite(contact.edgeSpeedBefore, "Initial edge slip");
      const slipAfter = finite(contact.edgeSpeedAfter, "Final edge slip");
      const site = physics.injuryWeight(contact.fingerPoint, finger);
      const injuryWeight = model.tipInjuryExemption ? site.weight : 1;
      const covered = model.gearEquipped;
      const sharpness = contact.feature === "leading-rim" ? 1
        : 1 + (model.pressure.sharpness - 1) * Math.max(0, 1 - arc / model.pressure.sharpnessLength);
      const slip = Math.abs((slipBefore + slipAfter) / 2);
      const normalSpeed = Math.abs((contact.normalSpeedBefore + contact.normalSpeedAfter) / 2);
      const slicing = contact.tipFillet ? 1 : 1 + model.pressure.slicing * slip
        / (slip + normalSpeed + SLIP_REFERENCE_SPEED);
      const factor = injuryWeight * sharpness * slicing * (covered ? model.fingerDamageFactor : 1);
      if (diagnostics) {
        diagnostics.leadingJ += impulse;
        if (factor === 0) diagnostics.exemptLeadingJ += impulse;
      }
      const angle = -(event.rotorAngle + contact.bladeIndex * TAU / model.bladeCount);
      const anchor = rotate(contact.point, angle), normal = rotate(contact.normal, angle);
      let group = groups.find(item => item.index === contact.bladeIndex
        && norm(sub(item.anchor, anchor)) <= REGION_DISTANCE && dot(item.normal, normal) >= REGION_NORMAL);
      if (!group) {
        group = { index: contact.bladeIndex, anchor, normal, impulse: 0, weighted: 0, totalWeighted: 0, mass: 0,
          buffer: 0, representative: null, newImpact: false };
        groups.push(group);
      }
      group.impulse += impulse;
      group.weighted += impulse * factor;
      if (covered || diagnostics) group.totalWeighted += impulse * sharpness * slicing;
      group.mass += impulse * mass;
      group.buffer += impulse * (model.pressure.buffer + (covered ? model.pressure.gearBuffer : 0));
      group.newImpact = group.newImpact || contact.newImpact === true;
      const contribution = impulse * factor;
      if (!group.representative || contribution > group.representative.contribution) {
        group.representative = { contribution, point: [...contact.point], sharpness, slip, weight: injuryWeight,
          covered, arc, tipFillet: contact.tipFillet };
      }
    }
    const used = new Set(), candidates = [], impacts = [];
    let gearPressureExposure = 0, gearSustainedPressureExposure = 0;
    for (const group of groups) {
      if (diagnostics && group.newImpact) diagnostics.injuryImpactGroups++;
      let region = regions.find(item => !used.has(item) && item.index === group.index
        && norm(sub(item.anchor, group.anchor)) <= REGION_DISTANCE && dot(item.normal, group.normal) >= REGION_NORMAL);
      if (!region) {
        region = { index: group.index, anchor: group.anchor, normal: group.normal, force: 0,
          lastTime: event.startTime, severity: 0 };
        regions.push(region);
      }
      used.add(region);
      const mass = group.mass / group.impulse, buffer = group.buffer / group.impulse;
      const responseTime = Math.sqrt(mass * buffer / BUFFER_REFERENCE_FORCE);
      positive(responseTime, "Pressure response time");
      const elapsed = Math.max(0, event.startTime - region.lastTime);
      const decay = Math.exp(-elapsed / responseTime);
      const before = region.force * decay;
      const sampled = event.sampleDuration !== undefined;
      const duration = sampled ? event.sampleDuration : event.endTime - event.startTime;
      const instantaneous = !sampled && event.type === "impact";
      if (!sampled && group.newImpact && event.startTime > region.lastTime + 1e-12) region.severity = 0;
      const skinScale = group.weighted / group.impulse;
      // Old snapshots only saved unweighted force; new samples retain skin weighting history.
      const skinBefore = (region.skinForce === undefined ? region.force * skinScale : region.skinForce) * decay;
      const sampleGain = instantaneous ? 0 : -Math.expm1(-duration / responseTime);
      const response = (initial, impulse, time) => {
        if (instantaneous) return initial + impulse / responseTime;
        const gain = time === duration ? sampleGain : -Math.expm1(-time / responseTime);
        return initial + (impulse / duration - initial) * gain;
      };
      const force = response(before, group.impulse, duration);
      const skinForce = response(skinBefore, group.weighted, duration);
      const peak = instantaneous ? force : Math.max(before, force);
      const pressure = (instantaneous ? skinForce : Math.max(skinBefore, skinForce)) / PRESSURE_AREA / 1e6;
      finite(pressure, "Effective pressure");
      const totalScale = group.totalWeighted > 0 ? group.totalWeighted / group.impulse / PRESSURE_AREA / 1e6 : 0;
      if (diagnostics) diagnostics.totalPressure = Math.max(diagnostics.totalPressure,
        finite(peak * totalScale, "Total effective pressure"));
      if (diagnostics && (diagnostics.responseMs === 0 || pressure > diagnostics.pressure)) Object.assign(diagnostics, {
        pressure, bufferedForce: peak, responseMs: responseTime * 1000,
        sharpness: group.representative.sharpness, injuryWeight: group.representative.weight,
      });
      if (sampled && group.newImpact) {
        if (region.impactUntil === undefined || event.startTime > region.impactUntil + 1e-12) {
          region.severity = 0;
        }
        region.impactUntil = Math.max(region.impactUntil || event.startTime, event.startTime + responseTime);
      }
      const eligibleTime = sampled
        ? Math.max(0, Math.min(duration, (region.impactUntil ?? event.startTime) - event.startTime)) : 0;
      if (model.pressure.gearWearThreshold !== undefined && model.gearEquipped && group.totalWeighted > 0) {
        const scale = totalScale;
        const threshold = model.pressure.gearWearThreshold;
        const impactForce = sampled ? response(before, group.impulse, eligibleTime) : force;
        if (sampled ? eligibleTime > 0 : event.type === "impact") {
          const startExcess = Math.max(0, before * scale - threshold);
          const endExcess = Math.max(0, impactForce * scale - threshold);
          gearPressureExposure += Math.max(0, endExcess - startExcess) * responseTime;
        }
        const sustainedTime = sampled ? duration - eligibleTime : event.type === "persistent" ? duration : 0;
        if (sustainedTime > 0) {
          const initial = (sampled ? impactForce : before) * scale, steady = group.impulse / duration * scale;
          const integral = steady * sustainedTime
            + (initial - steady) * responseTime * -Math.expm1(-sustainedTime / responseTime);
          gearSustainedPressureExposure += Math.max(0, integral);
        }
      }
      region.anchor = group.anchor;
      region.normal = group.normal;
      region.force = force;
      region.skinForce = skinForce;
      region.lastTime = event.startTime + duration;
      const eligibleSkin = sampled ? response(skinBefore, group.weighted, eligibleTime) : skinForce;
      const injuryPressure = sampled ? Math.max(skinBefore, eligibleSkin)
        / PRESSURE_AREA / 1e6 : pressure;
      const eligible = sampled ? eligibleTime > 0 : event.type === "impact";
      const severity = injuryPressure >= model.pressure.cut ? 2 : injuryPressure >= model.pressure.bruise ? 1 : 0;
      if (sampled && group.newImpact) {
        const impact = { id: nextImpactId.value++, gestureId, startTime: event.startTime,
          endTime: event.startTime + responseTime, pressure: 0, impulse: 0, severity: 0 };
        pendingImpacts.push(impact);
        region.pendingImpactIds = [...(region.pendingImpactIds || []), impact.id];
      }
      if (sampled && region.pendingImpactIds) {
        region.pendingImpactIds = region.pendingImpactIds.filter(id => pendingImpacts.some(item => item.id === id));
        for (const id of region.pendingImpactIds) {
          const impact = pendingImpacts.find(item => item.id === id);
          const sampleTime = Math.max(0, Math.min(duration, impact.endTime - event.startTime));
          if (sampleTime > 0) {
            const finalSkin = response(skinBefore, group.weighted, sampleTime);
            const impactPressure = Math.max(skinBefore, finalSkin) / PRESSURE_AREA / 1e6;
            const info = group.representative;
            impact.impulse += group.impulse * sampleTime / duration;
            if (impactPressure > impact.pressure) {
              Object.assign(impact, { pressure: impactPressure,
                force: skinBefore > finalSkin ? before : response(before, group.impulse, sampleTime),
                responseTime, mass, sharpness: info.sharpness, edgeSlip: info.slip, injuryWeight: info.weight,
                covered: info.covered, edgeArc: info.arc, tipFillet: info.tipFillet,
                point: info.point, index: group.index });
            }
            impact.severity = Math.max(impact.severity, impactPressure >= model.pressure.cut ? 2
              : impactPressure >= model.pressure.bruise ? 1 : 0);
            if (diagnostics) {
              diagnostics.singleImpactPressure = Math.max(diagnostics.singleImpactPressure, impactPressure);
            }
          }
        }
      }
      if (diagnostics && eligible && group.newImpact) {
        diagnostics.singleImpactPressure = Math.max(diagnostics.singleImpactPressure, injuryPressure);
      }
      if (eligible && !sampled && group.newImpact) {
        const info = group.representative;
        impacts.push({ pressure: injuryPressure, impulse: group.impulse, skinImpulse: group.weighted,
          responseTime, mass, sharpness: info.sharpness, edgeSlip: info.slip, injuryWeight: info.weight,
          covered: info.covered, edgeArc: info.arc, tipFillet: info.tipFillet, index: group.index,
          point: info.point, sourceTime: event.startTime, gestureId });
      }
      if (eligible && !sampled && severity > region.severity) {
        const info = group.representative;
        candidates.push({ severity, pressure: injuryPressure,
          force: sampled ? skinBefore > eligibleSkin ? before : response(before, group.impulse, eligibleTime) : peak,
          impulse: group.impulse, responseTime, mass,
          sharpness: info.sharpness, edgeSlip: info.slip, injuryWeight: info.weight,
          covered: info.covered, edgeArc: info.arc, tipFillet: info.tipFillet,
          point: info.point, index: group.index, gestureId,
          sourceTime: instantaneous || sampled && skinBefore > eligibleSkin ? event.startTime
            : event.startTime + (sampled ? eligibleTime : duration) });
        region.severity = severity;
      }
    }
    candidates.sort((a, b) => b.severity - a.severity || b.pressure - a.pressure);
    return { candidates, impacts, gearPressureExposure, gearSustainedPressureExposure };
  }

  function retainPressureRegions(regions, result, model, missing, pending) {
    const query = result.query;
    return regions.filter(region => {
      if (missing.includes(region.index) || pending.has(region.index)
        || !result.state.activeBodies.includes(region.index)) return false;
      if (!query || !Array.isArray(query.contacts) || !result.state.pose) return true;
      const angle = -(result.state.pose.angle + region.index * TAU / model.bladeCount);
      return query.contacts.some(contact => {
        if (contact.bladeIndex !== region.index
          || contact.feature !== "leading" && contact.feature !== "leading-rim"
          || !Array.isArray(contact.fingerPoint) || !Array.isArray(contact.bladePoint)) return false;
        const point = mul(add(contact.fingerPoint, contact.bladePoint), .5);
        return norm(sub(rotate(point, angle), region.anchor)) <= REGION_DISTANCE
          && dot(rotate(contact.normal, angle), region.normal) >= REGION_NORMAL;
      });
    });
  }

  function advance(model, state, result, missing = [], collectDiagnostics = false, injuryCutoff = null) {
    if (!model || !Number.isInteger(model.bladeCount) || !state || !Array.isArray(state.broken)
      || !Array.isArray(state.impactWindows)
      || !result || !["advanced", "paused"].includes(result.status)) {
      throw new TypeError("A damage model, state and physics result are required.");
    }
    const previous = bladeIndices(state.broken.map(item => item && item.index), model.bladeCount, "Broken blades");
    bladeIndices(state.impactWindows.map(item => item && item.index), model.bladeCount, "Impact windows");
    if (state.impactWindows.some(item => !(item.impulse >= 0) || !Number.isFinite(item.impulse)
      || !Number.isFinite(item.endTime))
      || (state.lastTime !== null && !Number.isFinite(state.lastTime))) {
      throw new RangeError("Invalid damage timing state.");
    }
    bladeIndices(missing, model.bladeCount, "Missing blades");
    if (!Array.isArray(result.contactLoads)) throw new TypeError("Committed contact loads are required.");
    if (result.status === "paused") {
      if (result.contactLoads.length) throw new RangeError("A rolled-back step cannot contain contact loads.");
      return { state, fractures: [], injuries: [], loads: [] };
    }
    if (!result.state || !Array.isArray(result.state.activeBodies)) {
      throw new TypeError("An advanced physics state with contact identities is required.");
    }
    const endTime = finite(result.state.time, "Physics time");
    if (injuryCutoff !== null && !Number.isFinite(injuryCutoff)) {
      throw new RangeError("Invalid injury cutoff.");
    }
    if (state.lastTime !== null && endTime < state.lastTime - 1e-12) {
      throw new RangeError("Damage state cannot move backward in time.");
    }
    const fractures = [], injuries = [], loads = [], pending = new Set(previous);
    const diagnostics = collectDiagnostics ? { pressure: 0, totalPressure: 0, singleImpactPressure: 0,
      bruiseThreshold: model.pressure ? model.pressure.bruise : 0,
      cutThreshold: model.pressure ? model.pressure.cut : 0, bufferedForce: 0, responseMs: 0,
      sharpness: 0, injuryWeight: 0, leadingJ: 0, exemptLeadingJ: 0, injuryImpactGroups: 0 } : null;
    let gearPressureExposure = 0, gearSustainedPressureExposure = 0;
    const windows = new Map(state.impactWindows.map(item => [item.index, { ...item }]));
    if (state.rootResponses !== undefined && !Array.isArray(state.rootResponses)) {
      throw new RangeError("Invalid root response state.");
    }
    const rootResponses = new Map((state.rootResponses || []).map(item => [item.index, { ...item }]));
    bladeIndices([...rootResponses.keys()], model.bladeCount, "Root responses");
    if (rootResponses.size !== (state.rootResponses || []).length || [...rootResponses.values()].some(item =>
      ![item.weak, item.strong, item.time].every(Number.isFinite)
      || state.lastTime !== null && item.time > state.lastTime + 1e-12)) {
      throw new RangeError("Invalid root response state.");
    }
    let injury = state.injury;
    const pressureMode = model.injuryMode === "pressure";
    const gestureId = state.gestureId === undefined ? 0 : state.gestureId;
    if (!Number.isSafeInteger(gestureId) || gestureId < 0
      || state.cutGestures !== undefined && (!Array.isArray(state.cutGestures)
        || state.cutGestures.some(item => !Number.isSafeInteger(item) || item < 0))) {
      throw new RangeError("Invalid injury gesture state.");
    }
    const cutGestures = new Set(state.cutGestures || []);
    let cutLatched = state.cutLatched === true;
    if (cutLatched) cutGestures.add(gestureId);
    const pendingImpacts = (state.pendingImpacts || []).map(item => ({ ...item }));
    if (pendingImpacts.some(item => !Number.isSafeInteger(item.id) || item.id < 1
      || !Number.isFinite(item.startTime) || !Number.isFinite(item.endTime) || item.endTime < item.startTime
      || !Number.isSafeInteger(item.gestureId) || item.gestureId < 0
      || !Number.isFinite(item.pressure) || item.pressure < 0
      || !Number.isFinite(item.impulse) || item.impulse < 0 || ![0, 1, 2].includes(item.severity))) {
      throw new RangeError("Invalid pending impact state.");
    }
    const nextImpactId = { value: state.nextImpactId === undefined
      ? Math.max(0, ...pendingImpacts.map(item => item.id)) + 1 : state.nextImpactId };
    if (!Number.isSafeInteger(nextImpactId.value) || nextImpactId.value < 1
      || pendingImpacts.some(item => item.id >= nextImpactId.value)) {
      throw new RangeError("Invalid next impact identity.");
    }
    let injuryProtectionUntil = state.injuryProtectionUntil === undefined ? 0 : state.injuryProtectionUntil;
    let cutProtectionUntil = state.cutProtectionUntil === undefined
      ? state.injury?.reason === "leading-cut" ? injuryProtectionUntil : 0 : state.cutProtectionUntil;
    if (!Number.isFinite(injuryProtectionUntil) || injuryProtectionUntil < 0
      || !Number.isFinite(cutProtectionUntil) || cutProtectionUntil < 0) {
      throw new RangeError("Invalid injury protection state.");
    }
    let regions = pressureMode ? (state.pressureRegions || []).map(item => ({ ...item,
      anchor: vector(item.anchor, "Pressure region anchor").slice(),
      normal: vector(item.normal, "Pressure region normal").slice() })) : [];
    if (pressureMode && regions.some(item => !Number.isInteger(item.index) || item.index < 0
      || item.index >= model.bladeCount || !(item.force >= 0) || !Number.isFinite(item.force)
      || !Number.isFinite(item.lastTime) || ![0, 1, 2].includes(item.severity)
      || item.skinForce !== undefined && (!(item.skinForce >= 0) || !Number.isFinite(item.skinForce))
      || item.pendingImpactIds !== undefined && (!Array.isArray(item.pendingImpactIds)
        || item.pendingImpactIds.some(id => !Number.isSafeInteger(id) || id < 1))
      || item.impactUntil !== undefined && !Number.isFinite(item.impactUntil))) {
      throw new RangeError("Invalid pressure region state.");
    }
    const injure = details => {
      if (!injury) {
        injury = { ...details, time: endTime };
        injuries.push(injury);
      }
    };
    let lastTime = -Infinity;
    for (const event of result.contactLoads) {
      if (!event || !["impact", "persistent"].includes(event.type) || !Array.isArray(event.contacts)) {
        throw new TypeError("Invalid contact load event.");
      }
      const start = finite(event.startTime, "Contact start time"), end = finite(event.endTime, "Contact end time");
      finite(event.rotorAngle, "Contact rotor angle");
      if (start < lastTime - 1e-12 || (state.lastTime !== null && start < state.lastTime - 1e-12)
        || end < start || end > endTime + 1e-12
        || (event.type === "impact" && end !== start)) {
        throw new RangeError("Contact load event times must be ordered within the committed step.");
      }
      lastTime = end;
      if (event.sampleDuration !== undefined) {
        positive(event.sampleDuration, "Native contact sample duration");
        if (start + event.sampleDuration > endTime + 1e-12
          || event.type === "persistent" && Math.abs(end - start - event.sampleDuration) > 1e-12) {
          throw new RangeError("Native contact sample must fit the committed step.");
        }
      }
      const duration = event.type === "impact" ? model.impactDuration : positive(end - start, "Contact duration");
      const finger = physics.makeFinger(event.finger);
      const moments = new Map(), groups = new Map(), pressureContacts = [];
      for (const contact of event.contacts) {
        if (!contact || (contact.bladeIndex !== null && (!Number.isInteger(contact.bladeIndex)
          || contact.bladeIndex < 0 || contact.bladeIndex >= model.bladeCount))) {
          throw new RangeError("Contact body must be the HUB or a valid blade index.");
        }
        const point = vector(contact.point, "Contact point"), normal = vector(contact.normal, "Contact normal");
        const tangent = vector(contact.tangentImpulse, "Tangential impulse");
        const impulse = finite(contact.normalImpulse, "Normal impulse");
        const speedBefore = finite(contact.normalSpeedBefore, "Initial normal speed");
        const speedAfter = finite(contact.normalSpeedAfter, "Final normal speed");
        const relativeSpeed = event.type === "impact"
          ? finite(contact.relativeSpeedBefore, "Initial relative speed") : null;
        if (typeof contact.feature !== "string"
          || (event.type === "impact" && typeof contact.newImpact !== "boolean")) {
          throw new TypeError("Contact feature and impact identity are required.");
        }
        if (impulse < 0 || Math.abs(norm(normal) - 1) > 1e-5
          || (relativeSpeed !== null && (relativeSpeed < 0 || relativeSpeed + 1e-9 < Math.abs(speedBefore)))) {
          throw new RangeError("Invalid contact impulse, normal or relative speed.");
        }
        const site = physics.injuryWeight(vector(contact.fingerPoint, "Finger contact point"), finger);
        // Covered skin receives the edge impulse through the gear layer, raising its threshold by R.
        const injuryWeight = model.tipInjuryExemption ? site.weight : 1;
        const weight = model.gearEquipped ? injuryWeight / model.cutResistance : injuryWeight;
        if (contact.bladeIndex === null) continue;
        if (missing.includes(contact.bladeIndex) || previous.includes(contact.bladeIndex)) {
          throw new RangeError("A missing blade cannot receive a committed contact load.");
        }
        let group = groups.get(contact.bladeIndex);
        if (!pressureMode && !group) {
          group = { starts: false, closed: true, impulse: 0 };
          groups.set(contact.bladeIndex, group);
        }
        const leading = contact.feature === "leading" || contact.feature === "leading-rim";
        if (pressureMode && leading) {
          pressureContacts.push(contact);
        } else if (leading && group) {
          if (event.type === "impact" && contact.newImpact
            && speedBefore < -model.velocityTolerance && relativeSpeed >= model.injurySpeed) group.starts = true;
          if (speedAfter < -model.velocityTolerance) group.closed = false;
          let fraction = 1;
          if (event.type === "persistent") {
            if (speedBefore >= 0) fraction = 0;
            else if (speedAfter > 0) fraction = -speedBefore / (speedAfter - speedBefore);
          }
          const contribution = weight * impulse * fraction;
          group.impulse += contribution;
          if (contribution > (group.pointImpulse || 0)) {
            group.point = [...point];
            group.pointImpulse = contribution;
          }
        }
        const angle = -(event.rotorAngle + contact.bladeIndex * TAU / model.bladeCount);
        const lever = sub(rotate(point, angle), model.origin);
        const force = rotate(mul(add(mul(normal, impulse), tangent),
          event.sampleDuration === undefined ? -1 / duration : -1), angle);
        moments.set(contact.bladeIndex, add(moments.get(contact.bladeIndex) || [0, 0, 0], cross(lever, force)));
      }
      if (pressureMode && pressureContacts.length) {
        const pressureResult = pressureEvent(model, regions, event, pressureContacts, finger, diagnostics,
          pendingImpacts, nextImpactId, gestureId);
        gearPressureExposure += pressureResult.gearPressureExposure;
        gearSustainedPressureExposure += pressureResult.gearSustainedPressureExposure;
        for (const candidate of pressureResult.candidates) {
          if (candidate.severity !== 2 || cutLatched
            || injuryCutoff !== null && candidate.sourceTime > injuryCutoff + 1e-12
            || candidate.sourceTime < cutProtectionUntil - 1e-12) continue;
          const { severity, ...details } = candidate;
          injury = { ...details, reason: "leading-cut", time: endTime };
          injuries.push(injury);
          cutLatched = true;
          cutGestures.add(gestureId);
          injuryProtectionUntil = candidate.sourceTime + model.pressure.injuryProtectionMs / 1000;
          cutProtectionUntil = injuryProtectionUntil;
          break;
        }
        for (const impact of pressureResult.impacts) {
          if (cutLatched) break;
          if (injuryCutoff !== null && impact.sourceTime > injuryCutoff + 1e-12) continue;
          if (impact.pressure >= model.pressure.cut) continue;
          const pressure = impact.pressure;
          if (diagnostics) diagnostics.singleImpactPressure = Math.max(diagnostics.singleImpactPressure, pressure);
          if (pressure >= model.pressure.bruise
            && impact.sourceTime >= injuryProtectionUntil - 1e-12) {
            injury = { ...impact, pressure, force: pressure * PRESSURE_AREA * 1e6,
              reason: "impact", time: endTime };
            injuries.push(injury);
            injuryProtectionUntil = impact.sourceTime + model.pressure.injuryProtectionMs / 1000;
          }
        }
      }
      for (const [index, group] of groups) {
        const previousWindow = windows.get(index);
        if (previousWindow && start > previousWindow.endTime + 1e-12) windows.delete(index);
        if (group.starts) windows.set(index, { index, impulse: 0, endTime: start });
        const window = windows.get(index);
        if (!window) continue;
        window.impulse += group.impulse;
        if (group.point) window.point = group.point;
        finite(window.impulse, "Impact-window impulse");
        window.endTime = end;
        if (window.impulse >= model.injuryImpulse) {
          injure({ reason: "impact", index, sourceTime: end, impulse: window.impulse,
            ...(window.point ? { point: [...window.point] } : {}) });
        }
        if (group.closed) windows.delete(index);
      }
      for (const [index, moment] of moments) {
        let weak = dot(moment, model.weakAxis), strong = dot(moment, model.strongAxis);
        if (event.sampleDuration !== undefined) {
          const prior = rootResponses.get(index) || { weak: 0, strong: 0, time: start };
          if (prior.time > start + 1e-12) throw new RangeError("Root contact samples cannot overlap.");
          const gapDecay = Math.exp(-Math.max(0, start - prior.time) / model.impactDuration);
          const beforeWeak = prior.weak * gapDecay, beforeStrong = prior.strong * gapDecay;
          const fraction = -Math.expm1(-event.sampleDuration / model.impactDuration);
          weak = beforeWeak + (weak / event.sampleDuration - beforeWeak) * fraction;
          strong = beforeStrong + (strong / event.sampleDuration - beforeStrong) * fraction;
          rootResponses.set(index, { index, weak, strong, time: start + event.sampleDuration });
          // With a shared time constant, the elliptical load norm peaks at one endpoint.
          if ((beforeWeak / model.weakStrength) ** 2 + (beforeStrong / model.strongStrength) ** 2
            > (weak / model.weakStrength) ** 2 + (strong / model.strongStrength) ** 2) {
            weak = beforeWeak;
            strong = beforeStrong;
          }
        }
        const utilization = (weak / model.weakStrength) ** 2 + (strong / model.strongStrength) ** 2;
        finite(utilization, "Root load utilization");
        const load = { index, type: event.type, startTime: start, endTime: end, weak, strong, utilization };
        loads.push(load);
        if (utilization >= 1 && !pending.has(index)) {
          pending.add(index);
          fractures.push({ ...load, time: endTime, reason: event.type === "impact" ? "impact" : "overload" });
        }
      }
    }
    const cutWindows = new Map((Array.isArray(state.cutWindows) ? state.cutWindows : [])
      .map(item => [item.index, { ...item }]));
    const cut = result.leadingPenetration;
    if (pressureMode) {
      pendingImpacts.sort((a, b) => a.endTime - b.endTime || a.id - b.id);
      while (pendingImpacts.length && pendingImpacts[0].endTime <= endTime + 1e-12) {
        const impact = pendingImpacts.shift();
        if (injuryCutoff !== null && impact.endTime > injuryCutoff + 1e-12) continue;
        if (!impact.severity || cutGestures.has(impact.gestureId)) continue;
        const protection = impact.severity === 2 ? cutProtectionUntil : injuryProtectionUntil;
        if (impact.endTime < protection - 1e-12) continue;
        const { id, startTime, endTime: responseEnd, severity, ...details } = impact;
        injury = { ...details, reason: severity === 2 ? "leading-cut" : "impact",
          sourceTime: responseEnd, impactStartTime: startTime, time: endTime };
        injuries.push(injury);
        injuryProtectionUntil = responseEnd + model.pressure.injuryProtectionMs / 1000;
        if (severity === 2) {
          cutGestures.add(impact.gestureId);
          if (impact.gestureId === gestureId) cutLatched = true;
          cutProtectionUntil = injuryProtectionUntil;
        }
      }
      if (injuryCutoff !== null && endTime >= injuryCutoff - 1e-12) pendingImpacts.length = 0;
      regions = retainPressureRegions(regions, result, model, missing, pending);
      cutWindows.clear();
    } else if (Array.isArray(result.leadingCut)) {
      // Energy model: depth-gated contact work accumulates per blade until the finger has been
      // separated from that blade for cutResetTime. Gear-covered work is divided by its cut resistance.
      for (const entry of result.leadingCut) {
        if (!entry || !Number.isInteger(entry.bladeIndex) || entry.bladeIndex < 0
          || entry.bladeIndex >= model.bladeCount || !(entry.work >= 0) || !(entry.coveredWork >= 0)
          || !Number.isFinite(entry.work + entry.coveredWork)) {
          throw new RangeError("Invalid leading-edge cut report.");
        }
        const index = entry.bladeIndex;
        const window = cutWindows.get(index) || { index, energy: 0, lastTime: endTime };
        window.energy += entry.work + entry.coveredWork / model.cutResistance;
        window.lastTime = endTime;
        if (entry.skinDepth >= (window.depth || 0)) {
          window.depth = entry.skinDepth;
          if (entry.point) window.point = [...entry.point];
          if (Number.isFinite(entry.edgeArc)) window.edgeArc = entry.edgeArc;
        }
        cutWindows.set(index, window);
        if (window.energy >= model.cutToughness) {
          injure({ reason: "leading-cut", index, sourceTime: endTime, energy: window.energy, depth: window.depth,
            ...(window.point ? { point: vector(window.point, "Injury contact point") } : {}) });
        }
      }
      for (const [index, window] of cutWindows) {
        if (missing.includes(index) || pending.has(index)) cutWindows.delete(index);
        else if (result.state.activeBodies.includes(index)) window.lastTime = endTime;
        else if (endTime - window.lastTime > model.cutResetTime + 1e-12) cutWindows.delete(index);
      }
    } else if (cut) {
      if (!Number.isInteger(cut.bladeIndex) || cut.bladeIndex < 0 || cut.bladeIndex >= model.bladeCount
        || !(cut.depth > 0) || !Number.isFinite(cut.depth) || !Number.isFinite(cut.time)
        || (cut.skinDepth !== undefined && !(cut.skinDepth >= 0 && Number.isFinite(cut.skinDepth)))) {
        throw new RangeError("Invalid leading-edge penetration report.");
      }
      // skinDepth already excludes the gear layer and applies the fingertip exemption weight.
      const depth = cut.skinDepth === undefined ? cut.depth : cut.skinDepth;
      if (Number.isFinite(model.injuryDepth) && depth >= model.injuryDepth) {
        injure({ reason: "leading-depth", index: cut.bladeIndex, sourceTime: cut.time, depth,
          ...(cut.point ? { point: vector(cut.point, "Injury contact point") } : {}) });
      }
    }
    for (const [index, window] of windows) {
      if (!result.state.activeBodies.includes(index) || pending.has(index)
        || window.endTime < endTime - 1e-12) windows.delete(index);
    }
    return { state: { broken: [...state.broken, ...fractures], impactWindows: [...windows.values()],
      rootResponses: [...rootResponses.values()].filter(item => !pending.has(item.index) && !missing.includes(item.index)),
      cutWindows: [...cutWindows.values()], ...(pressureMode ? { pressureRegions: regions, pendingImpacts,
        nextImpactId: nextImpactId.value, gestureId, cutLatched,
        cutGestures: [...cutGestures].filter(id => id === gestureId || pendingImpacts.some(item => item.gestureId === id)) } : {}),
      injuryProtectionUntil, cutProtectionUntil, injury, lastTime: endTime }, fractures, injuries, loads,
      gearPressureExposure, gearSustainedPressureExposure,
      ...(diagnostics ? { diagnostics } : {}) };
  }

  return { createModel, createState, advance };
});
