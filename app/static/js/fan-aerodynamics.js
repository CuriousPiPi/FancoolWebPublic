(function (root, factory) {
  "use strict";
  const geometry = typeof module === "object" && module.exports
    ? require("./fan-blade-geometry.js") : root.FanBladeGeometry;
  const api = factory(geometry);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanAerodynamics = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function (geometry) {
  "use strict";

  const DEFAULT_REFERENCE = Object.freeze({
    geometry: Object.freeze({ edgeRadiusMm: 36, hubRadiusMm: 22.5, tipRadiusMm: 57.5,
      edgeOffset: 40 * Math.PI / 180, leadingTipRadiusMm: 1, trailingTipRadiusMm: 5 }),
    bladeCount: 7, axialHeightMm: 15, density: 1.225, areaMultiplier: 1, segments: 32,
    rpm: 2000, airPower: .72, hubCoefficient: 0,
    polar: Object.freeze({ stallStart: 12 * Math.PI / 180, stallEnd: 20 * Math.PI / 180,
      plateLift: 1, baseDrag: .02, plateDrag: 1.5 }),
  });
  // This contour and scale are the frozen reference, not the current live blade generator.
  const referenceCurve = (center, radius, start, sweep) =>
    Object.freeze({ center: Object.freeze(center), radius, start, sweep });
  const DEFAULT_REFERENCE_OUTLINE = Object.freeze({
    rootRadiusMm: 21, hubRadiusMm: 22.5, tipRadiusMm: 57.5,
    curves: Object.freeze([
      referenceCurve([-31.176914536239792, -17.999999999999996], 36, -.06833883111956382, -1.1780908073222045),
      referenceCurve([-19.38469768229419, -53.07055205823714], 1, 1.89516301514802, 2.4670192376542586),
      referenceCurve([0, 0], 57.5, -1.9210030543773087, .6143750095385765),
      referenceCurve([13.708090872346995, -50.67877509012502], 5, -1.3066280448387326, .7319754123508583),
      referenceCurve([-12.312725159724074, -33.828934348292705], 36, -.5746526324878743, 1.2044455021660425),
      referenceCurve([0, 0], 21, -.6450346537577973, -.6981317007977317),
    ]),
  });
  const DEFAULT_REFERENCE_SCALE = .583542132412604;
  const calibrations = new WeakSet();

  function number(value, name, minimum = 0, inclusive = false) {
    if (!Number.isFinite(value) || (inclusive ? value < minimum : value <= minimum)) {
      throw new RangeError(`${name} must be finite and ${inclusive ? "at least" : "greater than"} ${minimum}.`);
    }
    return value;
  }

  function count(value, name, minimum, maximum) {
    if (!Number.isInteger(value) || value < minimum || value > maximum) {
      throw new RangeError(`${name} must be an integer from ${minimum} to ${maximum}.`);
    }
    return value;
  }

  function settings(input, defaults, name) {
    if (input === undefined) return { ...defaults };
    if (!input || typeof input !== "object" || Array.isArray(input)) throw new TypeError(`${name} must be an object.`);
    const unknown = Object.keys(input).filter(key => !Object.prototype.hasOwnProperty.call(defaults, key));
    if (unknown.length) throw new RangeError(`${name} contains unsupported settings: ${unknown.join(", ")}.`);
    return { ...defaults, ...input };
  }

  function snapshotReference(reference) {
    const snapshot = settings(reference, DEFAULT_REFERENCE, "Air reference");
    snapshot.geometry = settings(reference.geometry, DEFAULT_REFERENCE.geometry, "Reference geometry");
    snapshot.polar = settings(reference.polar, DEFAULT_REFERENCE.polar, "Reference polar");
    count(snapshot.bladeCount, "Reference blade count", 1, 32);
    count(snapshot.segments, "Reference segment count", 8, 128);
    for (const key of ["axialHeightMm", "density", "areaMultiplier", "rpm"]) number(snapshot[key], key);
    for (const key of ["airPower", "hubCoefficient"]) number(snapshot[key], key, 0, true);
    const polar = snapshot.polar;
    number(polar.stallStart, "Stall start");
    number(polar.stallEnd, "Stall end", polar.stallStart);
    if (polar.stallEnd >= Math.PI / 2) throw new RangeError("Stall end must be below 90 degrees.");
    for (const key of ["plateLift", "baseDrag", "plateDrag"]) number(polar[key], key, 0, true);
    return Object.freeze({ ...snapshot, geometry: Object.freeze(snapshot.geometry), polar: Object.freeze(polar) });
  }

  function bladeSections(outline, heightMm, segments) {
    if (!outline || !Number.isFinite(outline.hubRadiusMm) || !Number.isFinite(outline.tipRadiusMm)
      || outline.hubRadiusMm <= 0 || outline.tipRadiusMm <= outline.hubRadiusMm) {
      throw new RangeError("Blade outline must have a positive exposed radial span.");
    }
    number(heightMm, "Blade axial height");
    count(segments, "Blade segment count", 8, 128);
    const widthMm = (outline.tipRadiusMm - outline.hubRadiusMm) / segments;
    const height = heightMm / 1000;
    return Array.from({ length: segments }, (_, index) => {
      const radiusMm = outline.hubRadiusMm + (index + .5) * widthMm;
      const section = geometry.radialSection(outline, radiusMm);
      if (!section) throw new RangeError(`Blade section ${index} is outside the outline.`);
      const angle = section.trailing - section.leading;
      if (!(angle > 0 && angle < Math.PI)) throw new RangeError(`Blade section ${index} has an invalid chord.`);
      const radius = radiusMm / 1000, circumferentialChord = radius * angle;
      return { radius, width: widthMm / 1000, chord: Math.hypot(circumferentialChord, height),
        pitch: Math.atan2(height, circumferentialChord) };
    });
  }

  function polarCoefficients(alpha, polar) {
    const magnitude = Math.abs(alpha);
    const blend = Math.max(0, Math.min(1, (magnitude - polar.stallStart) / (polar.stallEnd - polar.stallStart)));
    const smooth = blend * blend * (3 - 2 * blend);
    return { lift: (1 - smooth) * 2 * Math.PI * alpha + smooth * polar.plateLift * Math.sin(2 * alpha),
      drag: polar.baseDrag + polar.plateDrag * Math.sin(alpha) ** 2 };
  }

  function bladeLoads(sections, omega, induced, density, polar) {
    let thrust = 0, torque = 0;
    for (const section of sections) {
      const tangential = omega * section.radius;
      const speed = Math.hypot(tangential, induced), flowAngle = Math.atan2(induced, tangential);
      const { lift, drag } = polarCoefficients(section.pitch - flowAngle, polar);
      const magnitude = .5 * density * speed * speed * section.chord * section.width;
      thrust += magnitude * (lift * Math.cos(flowAngle) - drag * Math.sin(flowAngle));
      torque += magnitude * section.radius * (drag * Math.cos(flowAngle) + lift * Math.sin(flowAngle));
    }
    if (!Number.isFinite(thrust) || !Number.isFinite(torque)) throw new RangeError("Air loads are not finite.");
    return { thrust, torque };
  }

  function solveFlow(sections, blades, omega, density, area, scale, polar) {
    if (blades === 0 || scale === 0) return { induced: 0, torque: 0, roots: 0, residual: 0 };
    const evaluate = induced => {
      const loads = bladeLoads(sections, omega, induced, density, polar);
      const thrust = scale * blades * loads.thrust;
      const momentum = 2 * density * area * induced * induced;
      const torque = scale * blades * loads.torque, residual = thrust - momentum;
      if (![thrust, momentum, torque, residual].every(Number.isFinite)) {
        throw new RangeError("Induced-flow loads are not finite.");
      }
      return { residual, thrust, momentum, torque };
    };
    const characteristic = omega * sections[sections.length - 1].radius * 1.5;
    // Above this axial speed every section has non-positive angle of attack and thrust.
    const limit = Math.max(characteristic, ...sections.map(section =>
      omega * section.radius * Math.tan(section.pitch)));
    number(characteristic, "Induced-flow speed scale");
    number(limit, "Induced-flow search limit");
    const scanSteps = Math.ceil(256 * limit / characteristic);
    if (!Number.isSafeInteger(scanSteps) || scanSteps > 4096) {
      throw new RangeError("Induced-flow search range exceeds the scan budget.");
    }
    if (evaluate(limit).residual > 0) throw new RangeError("Could not bound the induced-flow root.");
    const roots = [];
    let left = 0, previous = evaluate(left);
    if (previous.residual < 0) throw new RangeError("Zero-flow thrust is negative.");
    for (let index = 1; index <= scanSteps; index += 1) {
      const right = limit * index / scanSteps, current = evaluate(right);
      if (previous.residual >= 0 && current.residual <= 0
        && (previous.residual > 0 || current.residual < 0)) {
        let low = left, high = right, lowResidual = previous.residual;
        for (let iteration = 0; iteration < 64; iteration += 1) {
          const middle = (low + high) / 2, sample = evaluate(middle);
          if (sample.residual > 0) { low = middle; lowResidual = sample.residual; }
          else high = middle;
        }
        const induced = (low + high) / 2, sample = evaluate(induced);
        const allowance = 1e-11 + 1e-8 * Math.max(Math.abs(sample.thrust), Math.abs(sample.momentum));
        if (Math.abs(sample.residual) > allowance || lowResidual < 0) {
          throw new RangeError("Induced-flow root did not converge.");
        }
        if (sample.torque < 0) throw new RangeError("Induced-flow solution produces driving air torque.");
        if (!roots.length || induced - roots[roots.length - 1].induced > 1e-12 * (1 + limit)) {
          roots.push({ induced, torque: sample.torque, residual: sample.residual });
        }
      }
      left = right;
      previous = current;
    }
    if (!roots.length) throw new RangeError("No stable induced-flow root was found.");
    return { ...roots[0], roots: roots.length };
  }

  function defaultCalibration() {
    const calibration = Object.freeze({ reference: snapshotReference(DEFAULT_REFERENCE), scale: DEFAULT_REFERENCE_SCALE });
    calibrations.add(calibration);
    return calibration;
  }

  function calibrateReference(reference = DEFAULT_REFERENCE) {
    const snapshot = snapshotReference(reference);
    const outline = reference === DEFAULT_REFERENCE || reference.geometry === undefined
      ? DEFAULT_REFERENCE_OUTLINE : geometry.createBladeOutline(snapshot.geometry);
    const sections = bladeSections(outline, snapshot.axialHeightMm, snapshot.segments);
    const omega = snapshot.rpm * Math.PI / 30;
    const area = Math.PI * ((outline.tipRadiusMm / 1000) ** 2 - (outline.hubRadiusMm / 1000) ** 2)
      * snapshot.areaMultiplier;
    number(omega ** 3, "Reference angular speed cubed");
    number(area, "Reference effective area");
    const hubPower = snapshot.hubCoefficient * omega ** 3;
    number(hubPower, "Reference HUB air power", 0, true);
    if (snapshot.airPower < hubPower) throw new RangeError("Reference air power is below the HUB air power.");
    const target = snapshot.airPower - hubPower;
    const finish = (scale, residual) => {
      const calibration = Object.freeze({ reference: snapshot, scale, residual });
      calibrations.add(calibration);
      return calibration;
    };
    if (target === 0) return finish(0, 0);
    const sample = scale => {
      const flow = solveFlow(sections, snapshot.bladeCount, omega, snapshot.density, area, scale, snapshot.polar);
      return { flow, power: flow.torque * omega };
    };
    let low = 0, high = 1, highSample = sample(high), expansions = 0;
    while (highSample.power < target && expansions < 30) {
      high *= 2;
      highSample = sample(high);
      expansions += 1;
    }
    if (!(highSample.power >= target)) throw new RangeError("Could not bound the reference air calibration.");
    for (let iteration = 0; iteration < 64; iteration += 1) {
      const middle = (low + high) / 2, result = sample(middle);
      if (result.power < target) low = middle;
      else high = middle;
    }
    const scale = (low + high) / 2, result = sample(scale);
    const residual = result.power - target;
    if (Math.abs(residual) > 1e-10 + snapshot.airPower * 1e-8) {
      throw new RangeError("Reference air calibration did not converge.");
    }
    return finish(scale, residual);
  }

  function buildTable(scene, calibration, options = {}) {
    if (!scene || !scene.outline || !scene.config) throw new TypeError("A blade scene is required.");
    if (!calibrations.has(calibration)) {
      throw new TypeError("A valid frozen air calibration is required.");
    }
    const reference = calibration.reference, blades = count(scene.config.bladeCount, "Blade count", 1, 32);
    const { density, areaMultiplier, segments } = settings(options,
      { density: reference.density, areaMultiplier: reference.areaMultiplier, segments: reference.segments }, "Air table options");
    number(density, "Air density");
    number(areaMultiplier, "Effective area multiplier");
    const sections = bladeSections(scene.outline, scene.config.bladeAxialHeightMm, segments);
    const area = Math.PI * ((scene.outline.tipRadiusMm / 1000) ** 2 - (scene.outline.hubRadiusMm / 1000) ** 2)
      * areaMultiplier;
    number(area, "Effective area");
    const omega = reference.rpm * Math.PI / 30;
    const entries = Array.from({ length: blades + 1 }, (_, intact) => {
      const flow = solveFlow(sections, intact, omega, density, area, calibration.scale, reference.polar);
      return Object.freeze({ coefficient: number(flow.torque / omega ** 2, "Blade air coefficient", 0, true),
        induced: flow.induced,
        roots: flow.roots, residual: flow.residual });
    });
    const coefficients = Object.freeze(entries.map(entry => entry.coefficient));
    const hubCoefficient = number(reference.hubCoefficient * density / reference.density, "HUB air coefficient", 0, true);
    // Both local tangential and axial directions reverse; the symmetric plate polar is unchanged.
    return Object.freeze({ bladeCount: blades, hubCoefficient,
      forward: coefficients, reverse: Object.freeze([...coefficients]), diagnostics: Object.freeze(entries) });
  }

  function coefficient(table, omega, intact) {
    if (!table || !Array.isArray(table.forward) || !Array.isArray(table.reverse)) {
      throw new TypeError("A precomputed air table is required.");
    }
    if (!Number.isFinite(omega)) throw new RangeError("Rotor speed must be finite.");
    count(table.bladeCount, "Table blade count", 1, 32);
    count(intact, "Intact blade count", 0, table.bladeCount);
    const hub = number(table.hubCoefficient, "HUB air coefficient", 0, true);
    const blade = number(omega > 0 ? table.reverse[intact] : table.forward[intact], "Blade air coefficient", 0, true);
    const value = hub + blade;
    return number(value, "Air coefficient", 0, true);
  }

  function torque(table, omega, intact) {
    const drag = coefficient(table, omega, intact);
    const result = omega === 0 || drag === 0 ? 0 : -drag * omega * Math.abs(omega);
    if (!Number.isFinite(result)) throw new RangeError("Air torque is not finite.");
    return result;
  }

  return { DEFAULT_REFERENCE, defaultCalibration, calibrateReference, buildTable, coefficient, torque };
});
