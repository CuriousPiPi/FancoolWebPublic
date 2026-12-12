(function (root, factory) {
  "use strict";
  const physics = typeof module === "object" && module.exports
    ? require("./fan-physics-v2-shared.js") : root.FanPhysicsV2Shared;
  const geometry = typeof module === "object" && module.exports
    ? require("./fan-blade-geometry.js") : root.FanBladeGeometry;
  const api = factory(physics, geometry);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanPhysicsV2Lite = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function (physics, geometry) {
  "use strict";

  const TAU = 2 * Math.PI;
  const EPS = 1e-12;
  const clamp = (x, low, high) => Math.min(high, Math.max(low, x));
  const add = (a, b) => [a[0] + b[0], a[1] + b[1], a[2] + b[2]];
  const sub = (a, b) => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
  const mul = (a, k) => [a[0] * k, a[1] * k, a[2] * k];
  const dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
  const norm = a => Math.hypot(a[0], a[1], a[2]);
  const wrap = angle => Math.atan2(Math.sin(angle), Math.cos(angle));

  function finite(value, name) {
    if (!Number.isFinite(value)) throw new RangeError(`${name} must be finite.`);
    return value;
  }
  function positive(value, name) {
    if (!(finite(value, name) > 0)) throw new RangeError(`${name} must be positive.`);
    return value;
  }
  function nonnegative(value, name) {
    if (!(finite(value, name) >= 0)) throw new RangeError(`${name} must be non-negative.`);
    return value;
  }
  function vertical(finger) {
    if (!finger || !Array.isArray(finger.axis) || finger.axis.length !== 3 || !finger.axis.every(Number.isFinite)
      || Math.abs(finger.axis[0]) > 1e-9
      || Math.abs(finger.axis[1]) > 1e-9 || Math.abs(finger.axis[2] - 1) > 1e-9) {
      throw new RangeError("The lite engine requires a vertical finger.");
    }
  }

  function createScene(scene, { hubFillet = .001, frameFillet = .001 } = {}) {
    if (!scene || !scene.outline || !scene.config || !scene.hub
      || !Number.isFinite(scene.halfThickness) || typeof scene.surfaceAt !== "function") {
      throw new TypeError("A V2 scene is required.");
    }
    nonnegative(hubFillet, "HUB fillet");
    nonnegative(frameFillet, "Frame fillet");
    if (hubFillet > Math.min(scene.hub.radius, scene.hub.bottom - scene.hub.top)
      || (scene.frame && frameFillet > scene.frame.radius)) {
      throw new RangeError("Fillet radius exceeds the corresponding solid.");
    }
    const minRadius = scene.hub.radius + scene.halfThickness + .00002;
    const maxRadius = scene.outline.tipRadiusMm / 1000;
    if (!(minRadius < maxRadius)) throw new RangeError("The exposed blade span must be positive.");
    const count = Math.ceil((maxRadius - minRadius) / .00025);
    const step = (maxRadius - minRadius) / count;
    const sections = [];
    for (let i = 0; i <= count; i += 1) {
      const section = geometry.radialSection(scene.outline, (minRadius + i * step) * 1000);
      if (!section) throw new RangeError("Unable to tabulate the exposed blade.");
      const previous = sections[i - 1];
      let leading = section.leading, trailing = section.trailing;
      if (previous) {
        leading = previous.leading + wrap(leading - previous.leading);
        trailing = previous.trailing + wrap(trailing - previous.trailing);
      }
      if (!(trailing > leading)) throw new RangeError("Invalid tabulated blade section.");
      sections.push({ leading, trailing, arc: 0 });
    }
    // Leading-edge arc length measured inward from the tip; the leading tip fillet's inner tangent
    // point is the zero of the sharpness/bite scale, and the whole fillet stays at zero.
    for (let i = count - 1; i >= 0; i -= 1) {
      const radius = minRadius + (i + .5) * step;
      sections[i].arc = sections[i + 1].arc
        + Math.hypot(step, radius * (sections[i + 1].leading - sections[i].leading));
    }
    const fillet = (scene.outline.curves || []).find(curve => curve.feature === "tip-leading");
    const filletRadius = fillet ? Math.hypot(fillet.center[0] + fillet.radius * Math.cos(fillet.start),
      fillet.center[1] + fillet.radius * Math.sin(fillet.start)) / 1000 : maxRadius;
    const position = clamp((clamp(filletRadius, minRadius, maxRadius) - minRadius) / step, 0, count);
    const index = Math.min(count - 1, Math.floor(position));
    const tipArc = sections[index].arc + (position - index) * (sections[index + 1].arc - sections[index].arc);
    const tipStart = Math.max(0, Math.floor((filletRadius - minRadius) / step));
    const tipSections = fillet ? sections.slice(tipStart).map((section, offset) => {
      const radius = minRadius + (tipStart + offset) * step;
      return { radius, x: radius * Math.cos(section.leading), y: radius * Math.sin(section.leading) };
    }) : [];
    const tipCenter = fillet ? [fillet.center[0] / 1000, fillet.center[1] / 1000] : null;
    let tipBound = 0;
    for (let i = 0; i < tipSections.length; i += 1) {
      const point = tipSections[i];
      tipBound = Math.max(tipBound, Math.hypot(point.x - tipCenter[0], point.y - tipCenter[1]));
    }
    if (tipSections.length > 1) {
      let segmentBound = 0;
      for (let i = tipStart; i < count; i += 1) {
        segmentBound = Math.max(segmentBound,
          step + maxRadius * Math.abs(sections[i + 1].leading - sections[i].leading));
      }
      tipBound += segmentBound;
    }
    // Every tabulated surface lies in this angular wedge, including its leading edge.
    const minAngle = Math.min(...sections.map(section => section.leading));
    const maxAngle = Math.max(...sections.map(section => section.trailing));
    const bladeBounds = maxAngle - minAngle < Math.PI
      ? Array.from({ length: scene.config.bladeCount }, (_, index) => {
        const offset = index * TAU / scene.config.bladeCount;
        return [Math.cos(minAngle + offset), Math.sin(minAngle + offset),
          Math.cos(maxAngle + offset), Math.sin(maxAngle + offset)];
      }) : null;
    return { base: scene, minRadius, maxRadius, step, sections, hubFillet, frameFillet,
      leadingFilletRadius: filletRadius, leadingTipArc: tipArc, tipSections, tipCenter, tipBound,
      bladeBounds,
      bladeTop: scene.config.bladeAxialOffsetMm / 1000,
      bladeHeight: scene.config.bladeAxialHeightMm / 1000 };
  }

  function sectionAt(scene, radius) {
    const position = clamp((radius - scene.minRadius) / scene.step, 0, scene.sections.length - 1);
    const index = Math.min(scene.sections.length - 2, Math.floor(position));
    const t = position - index, a = scene.sections[index], b = scene.sections[index + 1];
    return { leading: a.leading + t * (b.leading - a.leading),
      trailing: a.trailing + t * (b.trailing - a.trailing),
      leadingRate: (b.leading - a.leading) / scene.step,
      trailingRate: (b.trailing - a.trailing) / scene.step };
  }

  // Arc length along the leading edge from the inner end of the leading tip fillet (0 on the fillet).
  function leadingArc(scene, radius) {
    if (!Number.isFinite(scene.leadingTipArc)) return Infinity;
    const position = clamp((radius - scene.minRadius) / scene.step, 0, scene.sections.length - 1);
    const index = Math.min(scene.sections.length - 2, Math.floor(position));
    const a = scene.sections[index].arc, b = scene.sections[index + 1].arc;
    return Math.max(0, a + (position - index) * (b - a) - scene.leadingTipArc);
  }

  function withEdgeArc(scene, result, radius) {
    if (result.contact && result.contact.feature === "leading") {
      result.contact.edgeRadius = radius;
      result.contact.edgeArc = leadingArc(scene, radius);
      result.contact.tipFillet = radius >= scene.leadingFilletRadius;
    }
    return result;
  }

  function surfaceAt(scene, radius, fraction, rotation) {
    const section = sectionAt(scene, radius);
    const width = section.trailing - section.leading;
    const angle = rotation + section.leading + fraction * width;
    const rate = section.leadingRate + fraction * (section.trailingRate - section.leadingRate);
    const cosine = Math.cos(angle), sine = Math.sin(angle);
    return {
      point: [radius * cosine, radius * sine, scene.bladeTop + scene.bladeHeight * fraction],
      radial: [cosine - radius * sine * rate, sine + radius * cosine * rate, 0],
      chord: [-radius * sine * width, radius * cosine * width, scene.bladeHeight],
    };
  }

  function makeContact(finger, bladeIndex, feature, axisPoint, surface, distance, radius, tipSphere) {
    if (!(distance > EPS)) return null;
    const normal = mul(sub(axisPoint, surface), 1 / distance);
    const contact = { bladeIndex, feature, normal, axisPoint,
      bladePoint: add(surface, mul(normal, radius)),
      fingerPoint: sub(axisPoint, mul(normal, finger.radius)),
      gap: distance - radius - finger.radius, ...(tipSphere ? { tipSphere: true } : {}) };
    return { ...contact, ...physics.injuryWeight(contact.fingerPoint, finger) };
  }

  // Bounded Gauss-Newton updates approximate the nearest point on the tabulated polar surface.
  function bladeFace(scene, finger, rotation, index, contactMargin = Infinity) {
    const rho = Math.hypot(finger.center[0], finger.center[1]);
    let radius = clamp(rho, scene.minRadius, scene.maxRadius);
    const section = sectionAt(scene, radius), width = section.trailing - section.leading;
    const angle = wrap(Math.atan2(finger.center[1], finger.center[0]) - rotation - section.leading);
    const chord = radius * width;
    let fraction = clamp((radius * angle * chord
      + (finger.center[2] - scene.bladeTop) * scene.bladeHeight)
      / (chord * chord + scene.bladeHeight * scene.bladeHeight), 0, 1);
    let surface = surfaceAt(scene, radius, fraction, rotation);
    for (let iteration = 0; iteration < 3; iteration += 1) {
      const delta = sub(surface.point, finger.center);
      const chordDerivative = surface.chord;
      const a = dot(surface.radial, surface.radial), b = dot(surface.radial, chordDerivative);
      const c = dot(chordDerivative, chordDerivative), determinant = a * c - b * b;
      if (!(determinant > EPS)) break;
      const x = dot(surface.radial, delta), y = dot(chordDerivative, delta);
      // Section slopes change at table boundaries; reject Newton steps that increase distance.
      const dr = (b * y - c * x) / determinant, df = (b * x - a * y) / determinant;
      const before = dot(delta, delta);
      let accepted = false;
      for (let scale = 1; scale >= 1 / 64; scale /= 2) {
        const nextRadius = clamp(radius + dr * scale, scene.minRadius, scene.maxRadius);
        const nextFraction = clamp(fraction + df * scale, 0, 1);
        if (nextRadius === radius && nextFraction === fraction) break;
        const nextSurface = surfaceAt(scene, nextRadius, nextFraction, rotation);
        const nextDelta = sub(nextSurface.point, finger.center);
        if (dot(nextDelta, nextDelta) < before - 1e-18) {
          radius = nextRadius;
          fraction = nextFraction;
          surface = nextSurface;
          accepted = true;
          break;
        }
      }
      if (!accepted) break;
    }
    const point = surface.point;
    const distance = norm(sub(finger.center, point));
    const gap = distance - finger.radius - scene.base.halfThickness;
    if (gap > contactMargin) return { distance: gap, contact: null };
    const feature = fraction < 1e-5 ? "leading" : fraction > 1 - 1e-5 ? "trailing"
      : radius >= scene.maxRadius - 1e-8 ? "tip-edge" : "face";
    return withEdgeArc(scene, { distance: gap,
      contact: makeContact(finger, index, feature, [finger.center[0], finger.center[1], finger.center[2]],
        point, distance, scene.base.halfThickness, true) }, radius);
  }

  function tipLeadingRadius(scene, finger, rotation, contactMargin) {
    const points = scene.tipSections, reach = finger.radius + scene.base.halfThickness
      + (Number.isFinite(contactMargin) ? Math.max(0, contactMargin) : 0);
    if (points.length < 2 || Math.hypot(finger.center[0], finger.center[1]) + reach < points[0].radius) return null;
    const cosine = Math.cos(rotation), sine = Math.sin(rotation);
    const x = cosine * finger.center[0] + sine * finger.center[1];
    const y = -sine * finger.center[0] + cosine * finger.center[1];
    if (Math.hypot(x - scene.tipCenter[0], y - scene.tipCenter[1]) > scene.tipBound + reach) return null;
    let best = Infinity, radius = 0, lower = 0, upper = 0;
    for (let i = 0; i < points.length - 1; i += 1) {
      const a = points[i], b = points[i + 1], dx = b.x - a.x, dy = b.y - a.y;
      const fraction = clamp(((x - a.x) * dx + (y - a.y) * dy) / (dx * dx + dy * dy), 0, 1);
      const distance = (a.x + fraction * dx - x) ** 2 + (a.y + fraction * dy - y) ** 2;
      if (distance < best) {
        best = distance;
        lower = a.radius;
        upper = b.radius;
        radius = lower + fraction * (upper - lower);
      }
    }
    let bestRadius = radius, bestDistance = Infinity;
    for (let i = 0; i < 5; i += 1) {
      const surface = surfaceAt(scene, radius, 0, 0);
      const dx = surface.point[0] - x, dy = surface.point[1] - y, distance = dx * dx + dy * dy;
      if (distance < bestDistance) { bestDistance = distance; bestRadius = radius; }
      const denominator = surface.radial[0] ** 2 + surface.radial[1] ** 2;
      if (!(denominator > EPS)) break;
      radius = clamp(radius - (dx * surface.radial[0] + dy * surface.radial[1]) / denominator, lower, upper);
    }
    return { radius: bestRadius, distance: bestDistance };
  }

  function bladeLeading(scene, finger, rotation, index, contactMargin = Infinity) {
    let radius = clamp(Math.hypot(finger.center[0], finger.center[1]), scene.minRadius, scene.maxRadius);
    for (let iteration = 0; iteration < 3; iteration += 1) {
      const surface = surfaceAt(scene, radius, 0, rotation);
      const dx = surface.point[0] - finger.center[0], dy = surface.point[1] - finger.center[1];
      const denominator = surface.radial[0] ** 2 + surface.radial[1] ** 2;
      if (!(denominator > EPS)) break;
      radius = clamp(radius - (dx * surface.radial[0] + dy * surface.radial[1]) / denominator,
        scene.minRadius, scene.maxRadius);
    }
    let surface = surfaceAt(scene, radius, 0, rotation).point;
    const tip = tipLeadingRadius(scene, finger, rotation, contactMargin);
    if (tip && tip.distance < (surface[0] - finger.center[0]) ** 2 + (surface[1] - finger.center[1]) ** 2) {
      radius = tip.radius;
      surface = surfaceAt(scene, radius, 0, rotation).point;
    }
    const z = clamp(surface[2], finger.root[2], finger.center[2]);
    const axis = [finger.center[0], finger.center[1], z], distance = norm(sub(axis, surface));
    const gap = distance - finger.radius - scene.base.halfThickness;
    if (gap > contactMargin) return { distance: gap, contact: null };
    return withEdgeArc(scene, { distance: gap,
      contact: makeContact(finger, index, "leading", [finger.center[0], finger.center[1], z],
        surface, distance, scene.base.halfThickness,
        Math.abs(z - finger.center[2]) < 1e-9) }, radius);
  }

  function roundedCorner(radial, vertical) {
    const x = Math.max(radial, 0), y = Math.max(vertical, 0), outside = Math.hypot(x, y);
    if (outside > EPS) return { distance: outside, radial: x / outside, vertical: y / outside };
    return radial > vertical
      ? { distance: radial, radial: 1, vertical: 0 }
      : { distance: vertical, radial: 0, vertical: 1 };
  }

  // The rounded edge is a quarter-circle in an axisymmetric (radius, depth) section.
  function solidPoint(scene, point, body) {
    const rho = Math.hypot(point[0], point[1]);
    const er = rho > EPS ? [point[0] / rho, point[1] / rho, 0] : [1, 0, 0];
    const hub = body === null, shape = hub ? scene.base.hub : scene.base.frame;
    const fillet = hub ? scene.hubFillet : scene.frameFillet;
    const radial = hub ? rho - (shape.radius - fillet) : shape.radius + fillet - rho;
    const vertical = shape.top + fillet - point[2];
    const corner = roundedCorner(radial, vertical);
    let distance = corner.distance - fillet;
    let normal = [er[0] * corner.radial * (hub ? 1 : -1),
      er[1] * corner.radial * (hub ? 1 : -1), -corner.vertical];
    if (hub) {
      const bottom = point[2] - shape.bottom;
      const intersection = roundedCorner(distance, bottom);
      normal = add(mul(normal, intersection.radial), [0, 0, intersection.vertical]);
      distance = intersection.distance;
    }
    return { distance, normal, surface: sub(point, mul(normal, distance)) };
  }

  function solidContact(scene, finger, body) {
    const shape = body === null ? scene.base.hub : scene.base.frame;
    const fillet = body === null ? scene.hubFillet : scene.frameFillet;
    const rho = Math.hypot(finger.center[0], finger.center[1]);
    const wall = body === null ? rho >= shape.radius - fillet : rho <= shape.radius + fillet;
    const z = wall ? clamp(shape.top + fillet, finger.root[2], finger.center[2]) : finger.center[2];
    const axis = [finger.center[0], finger.center[1], z], result = solidPoint(scene, axis, body);
    const contact = { bladeIndex: body, feature: body === null ? "hub" : "frame", normal: result.normal,
      axisPoint: axis, bladePoint: result.surface,
      fingerPoint: sub(axis, mul(result.normal, finger.radius)), gap: result.distance - finger.radius,
      ...(Math.abs(z - finger.center[2]) < 1e-9 ? { tipSphere: true } : {}) };
    return { distance: contact.gap, inside: result.distance < 0,
      contact: { ...contact, ...physics.injuryWeight(contact.fingerPoint, finger) } };
  }

  function queryScene(scene, finger, angle = 0, missing = [], { contactMargin = 0, ignoreFrame = false } = {}) {
    vertical(finger);
    finite(angle, "Rotor angle");
    if (!Array.isArray(missing) || new Set(missing).size !== missing.length
      || missing.some(index => !Number.isInteger(index) || index < 0 || index >= scene.base.config.bladeCount)) {
      throw new RangeError("Missing blade indices are invalid.");
    }
    if (!(contactMargin >= 0 && contactMargin < .05) || !Number.isFinite(contactMargin)) {
      throw new RangeError("Contact margin must lie in [0, 50 mm).");
    }
    const contacts = [], diagnostics = [];
    let clearance = Infinity, candidateTriangles = 0;
    const consider = result => {
      clearance = Math.min(clearance, result.distance);
      if (result.inside) diagnostics.push({ code: "axis_inside_solid" });
      if (result.distance <= contactMargin) {
        if (!result.contact) diagnostics.push({ code: "axis_inside_blade" });
        else {
          const item = result.contact;
          const duplicate = contacts.some(old => old.bladeIndex === item.bladeIndex
            && norm(sub(old.bladePoint, item.bladePoint)) < .001 && dot(old.normal, item.normal) > .98);
          if (!duplicate) contacts.push(item);
        }
      }
    };
    consider(solidContact(scene, finger, null));
    if (scene.base.frame && !ignoreFrame && !scene.ignoreFrame) consider(solidContact(scene, finger, "frame"));
    const rho = Math.hypot(finger.center[0], finger.center[1]);
    // Every blade surface is below bladeTop; the capsule ends at center + radius.
    const bladeClearance = scene.bladeTop - finger.center[2] - finger.radius - scene.base.halfThickness;
    if (rho + finger.radius + scene.base.halfThickness + contactMargin >= scene.minRadius
      && rho - finger.radius - scene.base.halfThickness - contactMargin <= scene.maxRadius
      && bladeClearance <= Math.max(clearance, contactMargin) + 1e-10) {
      const cosine = Math.cos(angle), sine = Math.sin(angle);
      const x = cosine * finger.center[0] + sine * finger.center[1];
      const y = -sine * finger.center[0] + cosine * finger.center[1];
      for (let index = 0; index < scene.base.config.bladeCount; index += 1) {
        if (missing.includes(index)) continue;
        const rotation = angle + index * TAU / scene.base.config.bladeCount;
        if (scene.bladeBounds) {
          const [ax, ay, bx, by] = scene.bladeBounds[index];
          // Distance to either bounding half-plane cannot exceed distance to the blade.
          const lowerBound = Math.max(0, ay * x - ax * y, bx * y - by * x)
            - finger.radius - scene.base.halfThickness;
          if (lowerBound > Math.max(clearance, contactMargin) + 1e-10) continue;
        }
        // Face and edge searches may describe the same blade contact.
        const face = bladeFace(scene, finger, rotation, index, contactMargin);
        const leading = bladeLeading(scene, finger, rotation, index, contactMargin);
        consider(face.distance <= leading.distance ? face : leading);
      }
    }
    return { contacts, clearance, diagnostics, candidateTriangles,
      resolution: diagnostics.length ? "unresolved" : "resolved" };
  }

  function intervalForLinear(value, delta, low, high) {
    if (Math.abs(delta) < EPS) return value >= low && value <= high ? [0, 1] : null;
    const a = (low - value) / delta, b = (high - value) / delta;
    const start = Math.max(0, Math.min(a, b)), end = Math.min(1, Math.max(a, b));
    return start <= end ? [start, end] : null;
  }

  function circleInterval(x, y, dx, dy, radius) {
    const a = dx * dx + dy * dy, b = 2 * (x * dx + y * dy), c = x * x + y * y - radius * radius;
    if (a < EPS) return c <= 0 ? [0, 1] : null;
    const discriminant = b * b - 4 * a * c;
    if (discriminant < 0) return null;
    const root = Math.sqrt(discriminant);
    const start = Math.max(0, (-b - root) / (2 * a)), end = Math.min(1, (-b + root) / (2 * a));
    return start <= end ? [start, end] : null;
  }

  // Intersection of a linearly moving point with the rectangle and end-circles of a 2-D capsule.
  function capsuleIntervals(x, y, dx, dy, width, height, radius) {
    const squared = width * width + height * height, length = Math.sqrt(squared);
    const across = intervalForLinear((height * x - width * y) / length,
      (height * dx - width * dy) / length, -radius, radius);
    const along = intervalForLinear((width * x + height * y) / squared,
      (width * dx + height * dy) / squared, 0, 1);
    const intervals = [circleInterval(x, y, dx, dy, radius),
      circleInterval(x - width, y - height, dx, dy, radius)];
    if (across && along) {
      const start = Math.max(across[0], along[0]), end = Math.min(across[1], along[1]);
      if (start <= end) intervals.push([start, end]);
    }
    return intervals.filter(Boolean).sort((a, b) => a[0] - b[0]);
  }

  function interpolatePose(from, to, fraction) {
    const a = from.finger, b = to.finger;
    const root = a.root.map((value, i) => value + (b.root[i] - value) * fraction);
    return { finger: physics.makeFinger({ root, axis: [0, 0, 1],
      length: a.length + (b.length - a.length) * fraction, radius: a.radius }),
    angle: from.angle + (to.angle - from.angle) * fraction };
  }

  function interpolatePoseInto(from, to, fraction, pose) {
    const a = from.finger, b = to.finger, finger = pose.finger;
    finger.root[0] = a.root[0] + (b.root[0] - a.root[0]) * fraction;
    finger.root[1] = a.root[1] + (b.root[1] - a.root[1]) * fraction;
    finger.root[2] = a.root[2] + (b.root[2] - a.root[2]) * fraction;
    finger.length = a.length + (b.length - a.length) * fraction;
    finger.radius = a.radius;
    finger.center[0] = finger.root[0];
    finger.center[1] = finger.root[1];
    finger.center[2] = finger.root[2] + finger.length;
    finger.tip[0] = finger.center[0];
    finger.tip[1] = finger.center[1];
    finger.tip[2] = finger.center[2] + finger.radius;
    pose.angle = from.angle + (to.angle - from.angle) * fraction;
    return pose;
  }

  function solidIntervalClearance(scene, a, b, body, stats = null) {
    if (stats) stats.iterations += 1;
    const start = solidContact(scene, a, body);
    if (start.distance > 0) {
      const n = start.contact.normal;
      let first, last;
      if (body === null) {
        first = Math.min(dot(n, a.root), dot(n, a.center));
        last = Math.min(dot(n, b.root), dot(n, b.center));
      } else {
        const rho = Math.hypot(a.root[0], a.root[1]);
        const radial = rho > EPS ? (n[0] * a.root[0] + n[1] * a.root[1]) / rho : 0;
        const projection = finger => radial * Math.hypot(finger.root[0], finger.root[1])
          + Math.min(n[2] * finger.root[2], n[2] * finger.center[2]);
        first = projection(a);
        last = projection(b);
      }
      // The HUB is convex. For the frame, radius is convex along a straight path,
      // so its endpoint chord bounds the inward-facing radial support plane.
      const plane = start.distance + Math.min(0, last - first);
      if (plane > 0) return plane;
    }
    // Enclose the whole swept capsule in radius and height, independently.
    const dx = b.root[0] - a.root[0], dy = b.root[1] - a.root[1];
    const squared = dx * dx + dy * dy;
    const closest = squared > 0 ? clamp(-(a.root[0] * dx + a.root[1] * dy) / squared, 0, 1) : 0;
    const radius = body === null ? Math.hypot(a.root[0] + closest * dx, a.root[1] + closest * dy)
      : Math.max(Math.hypot(a.root[0], a.root[1]), Math.hypot(b.root[0], b.root[1]));
    const root = Math.min(a.root[2], b.root[2]);
    const center = Math.max(a.center[2], b.center[2]);
    const enclosing = physics.makeFinger({ root: [radius, 0, root], length: center - root, radius: a.radius });
    if (stats) stats.iterations += 1;
    return solidContact(scene, enclosing, body).distance;
  }

  function sweepKindStats(profile, kind) {
    if (!profile) return null;
    const kinds = profile.sweepKinds || (profile.sweepKinds = {});
    return kinds[kind] || (kinds[kind] = { calls: 0, elapsed: 0, iterations: 0, unresolved: 0 });
  }

  function sweepSolid(scene, from, to, body, stats) {
    const a = from.finger, b = to.finger;
    const travel = Math.hypot(b.root[0] - a.root[0], b.root[1] - a.root[1])
      + Math.abs(b.root[2] - a.root[2]) + Math.abs(b.length - a.length);
    let result = solidContact(scene, a, body);
    if (stats) stats.iterations += 1;
    if (result.distance <= 1e-10 || !(travel > EPS) || result.distance > travel) return null;
    if (result.distance <= .00002) {
      const threshold = Math.min(1e-10, result.distance / 2);
      const pending = [{ start: 0, end: 1, a, b }];
      let iterations = 0;
      while (pending.length && iterations++ < 512) {
        const segment = pending.pop();
        if (solidIntervalClearance(scene, segment.a, segment.b, body, stats) > 0) continue;
        const middle = (segment.start + segment.end) / 2;
        const pose = interpolatePose(from, to, middle);
        const contact = solidContact(scene, pose.finger, body);
        if (stats) stats.iterations += 1;
        if (travel * (segment.end - segment.start) <= threshold) {
          if (contact.distance <= threshold) return { fraction: middle, pose, contact: contact.contact };
          return { unresolved: true, reason: "lite-solid-sweep-unresolved" };
        }
        pending.push({ start: middle, end: segment.end, a: pose.finger, b: segment.b });
        pending.push({ start: segment.start, end: middle, a: segment.a, b: pose.finger });
      }
      return pending.length ? { unresolved: true, reason: "lite-solid-sweep-unresolved" } : null;
    }
    let fraction = 0;
    for (let iteration = 0; iteration < 48; iteration += 1) {
      const step = Math.max(1e-7, .9 * result.distance / travel);
      fraction = Math.min(1, fraction + step);
      const pose = interpolatePose(from, to, fraction);
      result = solidContact(scene, pose.finger, body);
      if (stats) stats.iterations += 1;
      if (result.distance <= .00002) return { fraction, pose, contact: result.contact };
      if (fraction >= 1 || result.distance > travel * (1 - fraction)) return null;
    }
    return { unresolved: true, reason: "lite-solid-sweep-unresolved" };
  }

  function sweepBlades(scene, from, to, missing, stats) {
    const a = from.finger, b = to.finger;
    // The interpolated tip center is linear, so its endpoint maximum bounds the whole sweep.
    if (Math.max(a.center[2], b.center[2]) + a.radius + scene.base.halfThickness + .00002 + 1e-10
      < scene.bladeTop) return null;
    const r0 = Math.hypot(a.center[0], a.center[1]), r1 = Math.hypot(b.center[0], b.center[1]);
    const reach = a.radius + scene.base.halfThickness;
    const dx = b.center[0] - a.center[0], dy = b.center[1] - a.center[1];
    const squared = dx * dx + dy * dy;
    const closest = squared > EPS ? clamp(-(a.center[0] * dx + a.center[1] * dy) / squared, 0, 1) : 0;
    const minRadius = Math.hypot(a.center[0] + closest * dx, a.center[1] + closest * dy);
    if (Math.max(r0, r1) + reach < scene.minRadius || minRadius - reach > scene.maxRadius) return null;
    const r = clamp((r0 + r1) / 2, scene.minRadius, scene.maxRadius);
    const s0 = sectionAt(scene, clamp(r0, scene.minRadius, scene.maxRadius));
    const s1 = sectionAt(scene, clamp(r1, scene.minRadius, scene.maxRadius));
    const width = r * ((s0.trailing - s0.leading) + (s1.trailing - s1.leading)) / 2;
    const phi0 = Math.atan2(a.center[1], a.center[0]), phi1 = Math.atan2(b.center[1], b.center[0]);
    const change = r * (wrap(phi1 - phi0) - (to.angle - from.angle) - (s1.leading - s0.leading));
    const period = TAU * r;
    const slope = r * Math.max(Math.abs(s0.leadingRate), Math.abs(s1.leadingRate),
      Math.abs(s0.trailingRate), Math.abs(s1.trailingRate));
    const expansion = .00008 + reach * (Math.hypot(1, slope) - 1) + Math.abs(r1 - r0) * 2;
    const radius = reach + expansion;
    const poseScratch = { angle: 0, finger: { root: [0, 0, 0], axis: [0, 0, 1], length: 0,
      radius: a.radius, center: [0, 0, 0], tip: [0, 0, 0] } };
    let earliest = null;
    for (let index = 0; index < scene.base.config.bladeCount; index += 1) {
      if (missing.includes(index)) continue;
      const rotation0 = from.angle + index * TAU / scene.base.config.bladeCount;
      const x0 = r * wrap(phi0 - rotation0 - s0.leading), x1 = x0 + change;
      const first = Math.ceil((Math.min(x0, x1) - width - radius) / period);
      const last = Math.floor((Math.max(x0, x1) + radius) / period);
      if (last - first > 8) return { unresolved: true, reason: "lite-blade-sweep-budget" };
      for (let turn = first; turn <= last; turn += 1) {
        const x = x0 - turn * period;
        const candidates = [{
          intervals: capsuleIntervals(x, a.center[2] - scene.bladeTop, change,
            b.center[2] - a.center[2], width, scene.bladeHeight, radius),
          at: (pose, rotation, margin) => bladeFace(scene, pose.finger, rotation, index, margin),
        }];
        const za = clamp(scene.bladeTop, a.root[2], a.center[2]) - scene.bladeTop;
        const zb = clamp(scene.bladeTop, b.root[2], b.center[2]) - scene.bladeTop;
        const interval = circleInterval(x, za, change, zb - za, radius);
        candidates.push({ intervals: interval ? [interval] : [],
          at: (pose, rotation, margin) => bladeLeading(scene, pose.finger, rotation, index, margin) });
        for (const candidate of candidates) {
          if (!candidate.intervals.length) continue;
          const evaluate = stats
            ? (pose, rotation, margin) => {
              stats.iterations += 1;
              return candidate.at(pose, rotation, margin);
            }
            : candidate.at;
          const initial = evaluate(from, rotation0, -Infinity);
          if (initial.distance <= 1e-10) continue;
          const threshold = initial.distance <= .00002 ? Math.min(1e-10, initial.distance / 2) : .00002;
          for (const interval of candidate.intervals) {
            if (earliest && interval[0] >= earliest.fraction) continue;
            let previous = interval[0], previousDistance = Infinity;
            for (let sample = 0; sample <= 8; sample += 1) {
              const fraction = interval[0] + (interval[1] - interval[0]) * sample / 8;
              if (earliest && fraction >= earliest.fraction) break;
              const pose = interpolatePoseInto(from, to, fraction, poseScratch);
              const rotation = pose.angle + index * TAU / scene.base.config.bladeCount;
              const current = evaluate(pose, rotation, threshold);
              if (current.distance <= threshold && current.contact) {
                let low = previous, high = fraction,
                  hit = { fraction, pose: interpolatePose(from, to, fraction), contact: current.contact };
                if (previousDistance > threshold) {
                  for (let iteration = 0; iteration < 8; iteration += 1) {
                    const middle = (low + high) / 2;
                    const middlePose = interpolatePoseInto(from, to, middle, poseScratch);
                    const middleRotation = middlePose.angle + index * TAU / scene.base.config.bladeCount;
                    const test = evaluate(middlePose, middleRotation, threshold);
                    if (test.distance <= threshold && test.contact) {
                      high = middle;
                      hit = { fraction: middle, pose: interpolatePose(from, to, middle), contact: test.contact };
                    } else low = middle;
                  }
                }
                earliest = hit;
                break;
              }
              previous = fraction;
              previousDistance = current.distance;
            }
          }
        }
      }
    }
    return earliest;
  }

  function sweepScene(scene, from, to, missing = [], profile = null) {
    vertical(from.finger);
    vertical(to.finger);
    if (!profile) {
      let earliest = sweepBlades(scene, from, to, missing);
      if (earliest && earliest.unresolved) return earliest;
      for (const body of scene.base.frame && !scene.ignoreFrame ? [null, "frame"] : [null]) {
        const hit = sweepSolid(scene, from, to, body);
        if (hit && hit.unresolved) return hit;
        if (hit && (!earliest || hit.fraction < earliest.fraction)) earliest = hit;
      }
      return earliest;
    }
    const run = (kind, callback) => {
      const stats = sweepKindStats(profile, kind);
      const iterations = stats ? stats.iterations : 0;
      const started = profile ? performance.now() : 0;
      const hit = callback(stats);
      if (profile) {
        stats.calls += 1;
        stats.elapsed += performance.now() - started;
        profile.sweepIterations = (profile.sweepIterations || 0) + stats.iterations - iterations;
        if (hit && hit.unresolved) {
          stats.unresolved += 1;
          profile.sweepFailures = (profile.sweepFailures || 0) + 1;
        }
      }
      return hit;
    };
    let earliest = run("blade", stats => sweepBlades(scene, from, to, missing, stats));
    if (earliest && earliest.unresolved) return earliest;
    for (const body of scene.base.frame && !scene.ignoreFrame ? [null, "frame"] : [null]) {
      const kind = body === null ? "hub" : "frame";
      const hit = run(kind, stats => sweepSolid(scene, from, to, body, stats));
      if (hit && hit.unresolved) return hit;
      if (hit && (!earliest || hit.fraction < earliest.fraction)) earliest = hit;
    }
    return earliest;
  }

  function copyState(state) {
    if (!state || !state.pose || !state.pose.finger) throw new TypeError("A physics state is required.");
    vertical(state.pose.finger);
    const vector = (value, name) => {
      if (!Array.isArray(value) || value.length !== 3 || !value.every(Number.isFinite)) {
        throw new RangeError(`${name} must be a finite vector.`);
      }
      return [...value];
    };
    const copy = { ...state, time: finite(state.time, "Physics time"),
      pose: { angle: finite(state.pose.angle, "Rotor angle"), finger: physics.makeFinger(state.pose.finger) },
      omega: finite(state.omega, "Rotor speed"), rootVelocity: vector(state.rootVelocity, "Root velocity"),
      angularVelocity: vector(state.angularVelocity, "Angular velocity"),
      targetRoot: vector(state.targetRoot, "Target root"), targetAxis: vector(state.targetAxis, "Target axis"),
      activeBodies: [...(state.activeBodies || [])], recontactBodies: [...(state.recontactBodies || [])],
      contactGaps: (state.contactGaps || []).map(item => ({ ...item })),
      ...(state.pad ? { pad: { ...state.pad } } : {}),
      ...(state.targetTrack ? { targetTrack: { root: [...state.targetTrack.root],
        velocity: [...state.targetTrack.velocity] } } : {}) };
    vertical({ axis: copy.targetAxis });
    if (norm(copy.angularVelocity) > 1e-9) throw new RangeError("The lite engine does not model finger swing.");
    return copy;
  }

  function parameters(options) {
    const value = (name, fallback) => options[name] === undefined ? fallback : options[name];
    if (options.fingerPoseModel !== undefined && options.fingerPoseModel !== "vertical") {
      throw new RangeError("The lite engine requires the vertical finger model.");
    }
    const fingerMass = positive(value("fingerMass", .025), "Finger mass");
    const supportMass = positive(value("supportMass", .08), "Support mass");
    const total = fingerMass + supportMass;
    const padMass = options.padMass == null ? 0 : positive(options.padMass, "Pad mass");
    if (padMass >= total) throw new RangeError("Pad mass must be less than the hand mass.");
    const pad = padMass ? { mass: padMass, stiffness: positive(value("padStiffness", 1200), "Pad stiffness"),
      damping: nonnegative(value("padDamping", 1), "Pad damping"),
      travel: positive(value("padTravel", .0025), "Pad travel") } : null;
    const bladeFriction = nonnegative(value("bladeFriction", .35), "Blade friction");
    const hubFriction = nonnegative(value("hubFriction", .22), "HUB friction");
    const leadingFriction = nonnegative(value("leadingFriction", bladeFriction), "Leading friction");
    const bladeStatic = nonnegative(value("bladeStaticFriction", bladeFriction * 1.2), "Blade static friction");
    const hubStatic = nonnegative(value("hubStaticFriction", hubFriction * 1.2), "HUB static friction");
    const leadingStatic = nonnegative(value("leadingStaticFriction", leadingFriction * 1.2), "Leading static friction");
    const leadingLateralFriction = nonnegative(value("leadingLateralFriction", 0), "Leading lateral friction");
    const leadingLateralStatic = nonnegative(value("leadingLateralStaticFriction", leadingLateralFriction * 1.2),
      "Leading lateral static friction");
    const tipLateralFriction = nonnegative(value("tipLateralFriction", leadingLateralFriction),
      "Tip lateral friction");
    const tipLateralStatic = nonnegative(value("tipLateralStaticFriction", tipLateralFriction * 1.2),
      "Tip lateral static friction");
    if (bladeStatic < bladeFriction || hubStatic < hubFriction || leadingStatic < leadingFriction
      || leadingLateralStatic < leadingLateralFriction || tipLateralStatic < tipLateralFriction) {
      throw new RangeError("Static friction must not be less than dynamic friction.");
    }
    const restitution = finite(value("restitution", .05), "Restitution");
    if (restitution < 0 || restitution > 1) throw new RangeError("Restitution must lie in [0, 1].");
    const floor = options.depthFloor == null ? null : options.depthFloor;
    if (floor && typeof floor !== "object") throw new TypeError("Depth floor must be an object.");
    if (floor) for (const key of ["blade", "hub", "frame"]) nonnegative(floor[key], `Depth floor ${key}`);
    const missing = value("missing", []);
    if (!Array.isArray(missing)) throw new TypeError("Missing blade indices must be an array.");
    if (options.collectContactLoads !== undefined && typeof options.collectContactLoads !== "boolean") {
      throw new TypeError("Contact load collection flag must be boolean.");
    }
    if (options.rotorLocked !== undefined && typeof options.rotorLocked !== "boolean") {
      throw new TypeError("Rotor lock flag must be boolean.");
    }
    if (options.frameEntryOnly !== undefined && typeof options.frameEntryOnly !== "boolean") {
      throw new TypeError("Frame entry-only flag must be boolean.");
    }
    if (options.frameDistanceRelease !== undefined && typeof options.frameDistanceRelease !== "boolean") {
      throw new TypeError("Frame distance-release flag must be boolean.");
    }
    if (options.frameEntryOnly && options.frameDistanceRelease) {
      throw new RangeError("Frame modes are mutually exclusive.");
    }
    const maxPenetration = nonnegative(value("maxPenetration", .002), "Maximum penetration");
    const gearThickness = nonnegative(value("gearThickness", 0), "Hand gear thickness");
    const gearEquipped = value("gearEquipped", false);
    if (typeof gearEquipped !== "boolean") throw new TypeError("Hand gear state must be boolean.");
    const cutSharpness = finite(value("cutSharpness", 1), "Tip sharpness");
    if (cutSharpness < 1) throw new RangeError("Tip sharpness must be at least 1.");
    const bearingTorque = nonnegative(value("bearingTorque", .00015), "Bearing torque");
    const bearingLinearDrag = nonnegative(value("bearingLinearDrag", 0), "Linear bearing drag");
    const airDrag = value("airDrag", 7.8e-8);
    let motor = null;
    if (options.motor != null) {
      if (typeof options.motor !== "object" || Array.isArray(options.motor)) {
        throw new TypeError("Motor settings must be an object.");
      }
      const maxTorque = positive(options.motor.maxTorque, "Maximum motor torque");
      let power;
      if (options.motor.power !== undefined) {
        power = nonnegative(options.motor.power, "Motor power");
      } else {
        const target = positive(options.motor.targetOmega, "Motor target speed");
        const targetDrag = nonnegative(typeof airDrag === "function" ? airDrag(-target) : airDrag, "Air drag");
        const targetTorque = nonnegative(
          bearingTorque + bearingLinearDrag * target + targetDrag * target * target, "Target resistance");
        if (targetTorque > maxTorque) throw new RangeError("Motor torque cannot sustain the target speed.");
        power = nonnegative(targetTorque * target, "Motor power");
      }
      motor = { power, maxTorque };
    }
    return { total, fingerMass, supportMass, handMass: total - padMass, pad, floor, missing,
      rootStiffness: positive(value("rootStiffness", 180), "Root stiffness"),
      rootDamping: nonnegative(value("rootDamping", 8), "Root damping"),
      rootVerticalDamping: nonnegative(value("rootVerticalDamping", value("rootDamping", 8)), "Vertical damping"),
      maxDriveForce: positive(value("maxDriveForce", 3), "Maximum hand force"),
      maxPressForce: positive(value("maxPressForce", value("maxDriveForce", 3)), "Maximum press force"),
      maxHorizontalTravel: positive(value("maxHorizontalTravel", .01), "Horizontal spring travel"),
      depthBuffer: positive(value("depthBuffer", .002), "Depth buffer"),
      frameLift: nonnegative(value("frameLift", .7), "Frame lift"),
      hubLift: nonnegative(value("hubLift", .3), "HUB lift"),
      rotorInertia: positive(value("rotorInertia", .00006), "Rotor inertia"),
      rotorLocked: options.rotorLocked === true,
      bearingTorque, bearingLinearDrag,
      coggingStrength: nonnegative(value("coggingStrength", 0), "Cogging strength"),
      airDrag, motor,
      contactStiffness: positive(value("contactStiffness", 18000), "Contact stiffness"),
      contactDamping: nonnegative(value("contactDamping", 8), "Contact damping"),
      frameStiffnessScale: positive(value("frameStiffnessScale", 4), "Frame stiffness scale"),
      compression: options.bladeCompressionDepth == null ? Infinity
        : positive(options.bladeCompressionDepth, "Blade compression depth"),
      bladeFriction, hubFriction, leadingFriction, bladeStatic, hubStatic, leadingStatic, restitution,
      leadingLateralFriction, leadingLateralStatic, tipLateralFriction, tipLateralStatic,
      maxPenetration,
      maxSolidPenetration: nonnegative(value("maxSolidPenetration", Math.max(maxPenetration, .003)),
        "Maximum solid penetration"),
      frameEntryOnly: options.frameEntryOnly === true,
      frameDistanceRelease: options.frameDistanceRelease === true,
      frameEscapeDistance: positive(value("frameEscapeDistance", .02), "Frame escape distance"),
      frameMaxDrop: nonnegative(value("frameMaxDrop", .018), "Maximum frame drop"),
      frameOutsideMaxDrop: nonnegative(value("frameOutsideMaxDrop", .003), "Maximum outside frame drop"),
      gearThickness, gearEquipped,
      cutSharpness,
      cutSharpnessLength: positive(value("cutSharpnessLength", .01), "Tip sharpness length"),
      cutDepthGate: options.cutDepthGate == null ? null : positive(options.cutDepthGate, "Cut depth gate"),
      biteStrength: nonnegative(value("biteStrength", 0), "Tip bite strength"),
      biteDepth: positive(value("biteDepth", .001), "Tip bite depth"),
      maxLeadingPenetration: nonnegative(value("maxLeadingPenetration", .004 + gearThickness),
        "Maximum leading-edge penetration"),
      targetVelocityFilter: nonnegative(value("targetVelocityFilter", .005), "Target velocity filter"),
      collect: !!options.collectContactLoads, profile: options.profile };
  }

  function prepareState(state, config, dt) {
    const next = copyState(state), finger = next.pose.finger;
    if (config.pad) {
      if (!next.pad) next.pad = { restLength: finger.length, offset: 0, velocity: 0 };
      positive(next.pad.restLength, "Pad rest length");
      finite(next.pad.offset, "Pad displacement");
      finite(next.pad.velocity, "Pad velocity");
      if (Math.abs(finger.length - next.pad.restLength - next.pad.offset) > 1e-9) {
        throw new RangeError("Pad displacement must match the finger length.");
      }
    } else {
      delete next.pad;
      delete next.padExcess;
    }
    const root = next.targetRoot, track = next.targetTrack;
    let velocity = [0, 0];
    if (track) {
      const alpha = config.targetVelocityFilter > 0 ? 1 - Math.exp(-dt / config.targetVelocityFilter) : 1;
      velocity = [0, 1].map(i => track.velocity[i] + ((root[i] - track.root[i]) / dt - track.velocity[i]) * alpha);
    }
    next.targetTrack = { root: [root[0], root[1]], velocity };
    return next;
  }

  function rebuildFinger(state) {
    const finger = state.pose.finger;
    state.pose.finger = physics.makeFinger({ root: finger.root, axis: [0, 0, 1],
      length: state.pad ? state.pad.restLength + state.pad.offset : finger.length, radius: finger.radius });
  }

  function driveForce(state, query, config) {
    const delta = sub(state.targetRoot, state.pose.finger.root), v = state.rootVelocity;
    const force = [0, 0, 0];
    let horizontalDamping = config.rootDamping, verticalDamping = config.rootVerticalDamping;
    const extension = Math.hypot(delta[0], delta[1]);
    const scale = extension > config.maxHorizontalTravel ? config.maxHorizontalTravel / extension : 1;
    const target = state.targetTrack.velocity;
    force[0] = delta[0] * scale * config.rootStiffness + (target[0] - v[0]) * config.rootDamping;
    force[1] = delta[1] * scale * config.rootStiffness + (target[1] - v[1]) * config.rootDamping;
    let limitedAxis = null;
    if (extension > 0 && force[0] * delta[0] + force[1] * delta[1] < 0) {
      const axis = [delta[0] / extension, delta[1] / extension];
      const radial = force[0] * axis[0] + force[1] * axis[1];
      force[0] -= radial * axis[0];
      force[1] -= radial * axis[1];
      limitedAxis = axis;
    }
    const horizontal = Math.hypot(force[0], force[1]);
    if (horizontal > config.maxDriveForce) {
      force[0] *= config.maxDriveForce / horizontal;
      force[1] *= config.maxDriveForce / horizontal;
      horizontalDamping = 0;
    }
    const t = clamp(delta[2] / config.depthBuffer, 0, 1), blend = t * t * (3 - 2 * t);
    const stopDamping = 2 * Math.sqrt(config.total * config.maxPressForce / config.depthBuffer);
    verticalDamping = config.rootVerticalDamping * blend + stopDamping * (1 - blend);
    force[2] = delta[2] >= 0 ? config.maxPressForce * blend : config.maxPressForce / config.depthBuffer * delta[2];
    force[2] = Math.min(config.maxPressForce, force[2] - verticalDamping * v[2]);
    let lift = 0;
    for (const contact of query.contacts) {
      const k = contact.bladeIndex === "frame"
        ? (config.frameDistanceRelease || state.frameEffectiveTop !== undefined ? 0 : config.frameLift)
        : contact.bladeIndex === null ? config.hubLift : 0;
      const n = contact.normal, horizontal = Math.hypot(n[0], n[1]);
      if (!(k > 0) || contact.gap >= 0 || horizontal < 1e-9) continue;
      const p = contact.bladePoint, rho = Math.hypot(p[0], p[1]);
      const deficit = k - Math.max(0, -n[2]) / horizontal;
      if (!(deficit > 0) || rho < 1e-9) continue;
      const rx = p[0] / rho, ry = p[1] / rho;
      const blocked = Math.max(0, -(force[0] * rx + force[1] * ry) * (n[0] * rx + n[1] * ry) / horizontal);
      const x = clamp(-contact.gap / .0001, 0, 1);
      lift = Math.max(lift, deficit * blocked * x * x * (3 - 2 * x));
    }
    force[2] -= lift;
    return { force, horizontalDamping, verticalDamping, limitedAxis };
  }

  function dampedIncrement(velocity, force, damping, mass, dt) {
    const rate = damping / mass, x = rate * dt;
    if (x < 1e-7) return { velocity: velocity + force * dt / mass,
      distance: velocity * dt + .5 * force * dt * dt / mass };
    const factor = -Math.expm1(-x);
    return { velocity: velocity + force / mass * factor / rate,
      distance: velocity * dt + force / mass * (dt / rate - factor / (rate * rate)) };
  }

  function horizontalIncrement(velocity, drive, mass, dt) {
    if (!drive.limitedAxis) return [0, 1].map(i =>
      dampedIncrement(velocity[i], drive.force[i], drive.horizontalDamping, mass, dt));
    // Keep the clamped radial force at zero within this frozen solver interval.
    const [x, y] = drive.limitedAxis;
    const radial = dampedIncrement(velocity[0] * x + velocity[1] * y,
      drive.force[0] * x + drive.force[1] * y, 0, mass, dt);
    const tangent = dampedIncrement(-velocity[0] * y + velocity[1] * x,
      -drive.force[0] * y + drive.force[1] * x, drive.horizontalDamping, mass, dt);
    return [{ velocity: x * radial.velocity - y * tangent.velocity,
      distance: x * radial.distance - y * tangent.distance },
    { velocity: y * radial.velocity + x * tangent.velocity,
      distance: y * radial.distance + x * tangent.distance }];
  }

  // Exact damped oscillator for a frozen spring branch and constant external hand force.
  function oscillator(offset, velocity, force, config, dt, branch) {
    const pad = config.pad, inverse = 1 / pad.mass + 1 / config.handMass;
    const stiffness = pad.stiffness * (branch ? 9 : 1);
    const shifted = branch * 8 * pad.stiffness * pad.travel;
    const omega2 = stiffness * inverse, gamma = pad.damping * inverse / 2;
    const equilibrium = (shifted * inverse - force / config.handMass) / omega2;
    const y = offset - equilibrium, discriminant = omega2 - gamma * gamma;
    let position, speed;
    if (discriminant > 1e-8) {
      const omega = Math.sqrt(discriminant), decay = Math.exp(-gamma * dt);
      const c = Math.cos(omega * dt), s = Math.sin(omega * dt);
      position = decay * (y * c + (velocity + gamma * y) / omega * s);
      speed = decay * (velocity * c - (gamma * velocity + omega2 * y) / omega * s);
    } else if (discriminant < -1e-8) {
      const root = Math.sqrt(-discriminant), first = -gamma + root, second = -gamma - root;
      const a = (velocity - second * y) / (first - second), b = y - a;
      const x = a * Math.exp(first * dt), z = b * Math.exp(second * dt);
      position = x + z;
      speed = first * x + second * z;
    } else {
      const decay = Math.exp(-gamma * dt), q = velocity + gamma * y;
      position = decay * (y + q * dt);
      speed = decay * (velocity - gamma * q * dt);
    }
    return { offset: equilibrium + position, velocity: speed };
  }

  function motorTorque(motor, omega) {
    if (!motor || motor.power <= 0) return 0;
    return omega < 0 ? Math.min(motor.maxTorque, motor.power / -omega) : motor.maxTorque;
  }

  function motorOutputPower(motor, omega) {
    const torque = motorTorque(motor, omega);
    return torque && omega ? -omega * torque : 0;
  }

  function rotorAfterDrag(omega, dt, config) {
    if (config.rotorLocked) return 0;
    const drag = typeof config.airDrag === "function" ? config.airDrag(omega) : config.airDrag;
    nonnegative(drag, "Air drag");
    const speed = Math.abs(omega);
    const resistance = config.bearingTorque + config.bearingLinearDrag * speed + drag * speed * speed;
    if (config.motor && config.motor.power > 0) {
      // Forward rotation is negative in canvas coordinates; reverse and stall use peak torque.
      const torque = motorTorque(config.motor, omega);
      if (omega === 0) return torque > config.bearingTorque
        ? -(torque - config.bearingTorque) * dt / config.rotorInertia : 0;
      const next = omega + (-torque - Math.sign(omega) * resistance) * dt / config.rotorInertia;
      if (omega < 0 && next > 0) return 0;
      if (omega > 0 && next < 0) {
        if (torque <= config.bearingTorque) return 0;
        const remaining = dt * -next / (omega - next);
        return -(torque - config.bearingTorque) * remaining / config.rotorInertia;
      }
      return next;
    }
    const lost = resistance * dt / config.rotorInertia;
    return Math.sign(omega) * Math.max(0, speed - lost);
  }

  // Magnetic cogging acts on the rotor regardless of finger or frame contact.
  function cogged(state, dt, config) {
    if (config.rotorLocked) return 0;
    const coggingTorque = -config.coggingStrength * Math.sin(12 * state.pose.angle);
    return state.omega + coggingTorque * dt / config.rotorInertia;
  }

  function freePrediction(state, dt, query, config) {
    const next = copyState(state), drive = driveForce(state, query, config);
    next.driveForce = [...drive.force];
    const horizontal = horizontalIncrement(state.rootVelocity, drive, config.total, dt);
    for (let i = 0; i < 2; i += 1) {
      const moved = horizontal[i];
      next.rootVelocity[i] = moved.velocity;
      next.pose.finger.root[i] += moved.distance;
    }
    const vertical = dampedIncrement(state.rootVelocity[2], drive.force[2], drive.verticalDamping, config.total, dt);
    const effectiveForce = (vertical.velocity - state.rootVelocity[2]) * config.total / dt;
    if (config.pad) {
      const pad = state.pad, fraction = config.pad.mass / config.total;
      let branch = pad.offset < -config.pad.travel ? -1 : pad.offset > config.pad.travel ? 1 : 0;
      let evolved, converged = false;
      for (let iteration = 0; iteration < 3; iteration += 1) {
        evolved = oscillator(pad.offset, pad.velocity, effectiveForce, config, dt, branch);
        const middle = (pad.offset + evolved.offset) / 2;
        const nextBranch = middle < -config.pad.travel ? -1 : middle > config.pad.travel ? 1 : 0;
        if (nextBranch === branch) { converged = true; break; }
        branch = nextBranch;
      }
      if (!converged) return { unresolved: true, reason: "lite-pad-branch-unresolved" };
      next.pad.offset = evolved.offset;
      next.pad.velocity = evolved.velocity;
      next.pose.finger.root[2] += (state.rootVelocity[2] + fraction * pad.velocity) * dt
        + .5 * effectiveForce / config.total * dt * dt - fraction * (evolved.offset - pad.offset);
      next.rootVelocity[2] = state.rootVelocity[2] + fraction * pad.velocity
        + effectiveForce / config.total * dt - fraction * evolved.velocity;
    } else {
      next.pose.finger.root[2] += vertical.distance;
      next.rootVelocity[2] = vertical.velocity;
    }
    next.omega = rotorAfterDrag(cogged(state, dt, config), dt, config);
    next.pose.angle += (state.omega + next.omega) * dt / 2;
    next.time += dt;
    rebuildFinger(next);
    return next;
  }

  function contactPoint(contact) {
    return mul(add(contact.fingerPoint, contact.bladePoint), .5);
  }
  function padContact(state, contact) {
    return !!state.pad && (contact.tipSphere || contact.axisPoint[2] >= state.pose.finger.center[2] - 1e-8);
  }
  function relativeVelocity(state, contact, point) {
    const omega = contact.bladeIndex === "frame" ? 0 : state.omega;
    return [state.rootVelocity[0] + omega * point[1], state.rootVelocity[1] - omega * point[0],
      state.rootVelocity[2] + (padContact(state, contact) ? state.pad.velocity : 0)];
  }
  function inverseMass(state, contact, point, direction, config) {
    const axialMass = config.pad ? (padContact(state, contact) ? config.pad.mass : config.handMass) : config.total;
    const arm = config.rotorLocked || contact.bladeIndex === "frame"
      ? 0 : point[0] * direction[1] - point[1] * direction[0];
    return (direction[0] ** 2 + direction[1] ** 2) / config.total + direction[2] ** 2 / axialMass
      + arm * arm / config.rotorInertia;
  }
  function impulse(state, contact, point, value, config) {
    state.rootVelocity[0] += value[0] / config.total;
    state.rootVelocity[1] += value[1] / config.total;
    if (!config.pad) state.rootVelocity[2] += value[2] / config.total;
    else if (padContact(state, contact)) state.pad.velocity += value[2] / config.pad.mass;
    else {
      const change = value[2] / config.handMass;
      state.rootVelocity[2] += change;
      state.pad.velocity -= change;
    }
    if (!config.rotorLocked && contact.bladeIndex !== "frame") {
      state.omega -= (point[0] * value[1] - point[1] * value[0]) / config.rotorInertia;
    }
  }
  function coupling(state, contact, point, a, b, config) {
    const axialMass = config.pad ? (padContact(state, contact) ? config.pad.mass : config.handMass) : config.total;
    const arm = direction => config.rotorLocked || contact.bladeIndex === "frame"
      ? 0 : point[0] * direction[1] - point[1] * direction[0];
    return (a[0] * b[0] + a[1] * b[1]) / config.total + a[2] * b[2] / axialMass
      + arm(a) * arm(b) / config.rotorInertia;
  }
  // The axial and along-edge tangents use independent friction limits.
  function axialTangent(normal) {
    const direction = [-normal[2] * normal[0], -normal[2] * normal[1], 1 - normal[2] * normal[2]];
    const length = norm(direction);
    return length > 1e-6 ? mul(direction, 1 / length) : null;
  }

  function lateralTangent(normal, axial) {
    return [normal[1] * axial[2] - normal[2] * axial[1], normal[2] * axial[0] - normal[0] * axial[2],
      normal[0] * axial[1] - normal[1] * axial[0]];
  }

  function lateralFriction(contact, config) {
    const tip = contact.tipFillet === true;
    return { dynamic: tip ? config.tipLateralFriction : config.leadingLateralFriction,
      static: tip ? config.tipLateralStatic : config.leadingLateralStatic };
  }

  // 1 at the leading tip fillet, falling linearly to 0 at cutSharpnessLength of leading-edge arc.
  function tipWeight(contact, config) {
    return Number.isFinite(contact.edgeArc) ? Math.max(0, 1 - contact.edgeArc / config.cutSharpnessLength) : 0;
  }

  // Leading-edge cut energy: contact work (J) done on the finger while the skin depth reaches the gate,
  // scaled by tip sharpness and the fingertip exemption weight. Gear-covered work is reported separately
  // so the damage model can divide it by the gear's cut resistance.
  function addCutWork(cut, contact, point, work, depth, config) {
    if (config.cutDepthGate === null || !cut || !Number.isInteger(contact.bladeIndex)
      || contact.feature !== "leading" || !(work > 0)) return;
    const covered = config.gearEquipped;
    const injuryWeight = contact.injuryWeight === undefined ? contact.weight : contact.injuryWeight;
    const skinDepth = Math.max(0, depth - (covered ? config.gearThickness : 0)) * injuryWeight;
    if (!(skinDepth >= config.cutDepthGate)) return;
    const sharpness = 1 + (config.cutSharpness - 1) * tipWeight(contact, config);
    let entry = cut.find(item => item.bladeIndex === contact.bladeIndex);
    if (!entry) {
      entry = { bladeIndex: contact.bladeIndex, work: 0, coveredWork: 0, skinDepth: 0 };
      cut.push(entry);
    }
    entry[covered ? "coveredWork" : "work"] += work * sharpness * injuryWeight;
    if (skinDepth >= entry.skinDepth) {
      entry.skinDepth = skinDepth;
      entry.sharpness = sharpness;
      entry.point = [...point];
      if (Number.isFinite(contact.edgeArc)) entry.edgeArc = contact.edgeArc;
      else delete entry.edgeArc;
    }
  }

  function mergeCut(a, b, fraction = 1) {
    if (!a && !b) return null;
    const result = (a || []).map(item => ({ ...item }));
    for (const item of b || []) {
      const entry = result.find(other => other.bladeIndex === item.bladeIndex);
      if (!entry) {
        result.push({ ...item, work: item.work * fraction, coveredWork: item.coveredWork * fraction });
        continue;
      }
      entry.work += item.work * fraction;
      entry.coveredWork += item.coveredWork * fraction;
      if (item.skinDepth >= entry.skinDepth) {
        const { work, coveredWork } = entry;
        Object.assign(entry, item, { work, coveredWork });
        if (item.edgeArc === undefined) delete entry.edgeArc;
      }
    }
    return result;
  }
  function event(type, state, duration, records) {
    const contacts = records.filter(record => record.contact.bladeIndex !== "frame"
      && (record.normalImpulse > 0 || norm(record.tangentImpulse) > 0)).map(record => ({
      bladeIndex: record.contact.bladeIndex, feature: record.contact.feature, gap: record.contact.gap,
      point: [...record.point], fingerPoint: [...record.contact.fingerPoint],
      bladePoint: [...record.contact.bladePoint], normal: [...record.contact.normal],
      normalImpulse: record.normalImpulse, tangentImpulse: [...record.tangentImpulse],
      frictionWork: record.frictionWork ?? 0, gearFrictionWork: record.gearFrictionWork ?? 0,
      normalSpeedBefore: record.normalSpeedBefore, normalSpeedAfter: record.normalSpeedAfter,
      ...(record.contact.feature === "leading" && Number.isInteger(record.contact.bladeIndex) ? {
        edgeArc: record.contact.edgeArc, tipFillet: record.contact.tipFillet,
        normalEffectiveMass: record.normalEffectiveMass,
        edgeSpeedBefore: record.edgeSpeedBefore, edgeSpeedAfter: record.edgeSpeedAfter,
      } : {}),
      ...(type === "impact" ? { relativeSpeedBefore: record.relativeSpeedBefore, newImpact: record.newImpact } : {}),
    }));
    if (!contacts.length) return null;
    const finger = state.pose.finger;
    return { type, startTime: state.time, endTime: state.time + duration, rotorAngle: state.pose.angle,
      finger: { root: [...finger.root], axis: [...finger.axis], length: finger.length, radius: finger.radius },
      contacts };
  }

  function frictionWork(contact, point, before, after, tangentImpulse, config, state, impact = false) {
    let work;
    if (impact) {
      // The normal impact can itself induce slip; recover the pre-friction velocity from the final state.
      work = Math.max(0, -dot(tangentImpulse, after)
        + .5 * coupling(state, contact, point, tangentImpulse, tangentImpulse, config));
    } else {
      work = Math.max(0, -dot(tangentImpulse, mul(add(before, after), .5)));
    }
    return { frictionWork: work,
      gearFrictionWork: config.gearEquipped ? work : 0 };
  }

  function leadingRecord(state, contact, point, before, after, config) {
    const axial = axialTangent(contact.normal), lateral = axial && lateralTangent(contact.normal, axial);
    return { normalEffectiveMass: 1 / inverseMass(state, contact, point, contact.normal, config),
      edgeSpeedBefore: lateral ? dot(before, lateral) : 0, edgeSpeedAfter: lateral ? dot(after, lateral) : 0 };
  }

  // Solve the normal restitution and two independent Coulomb tangents together.
  function leadingImpact(state, contact, point, before, normalSpeedBefore, restitution, config, isNew, cut) {
    const n = contact.normal, axial = axialTangent(n), lateral = axial && lateralTangent(n, axial);
    const tip = lateralFriction(contact, config);
    const directions = [n], groups = [];
    if (axial && config.leadingStatic > 0) {
      directions.push(axial);
      groups.push({ static: config.leadingStatic, dynamic: config.leadingFriction });
    }
    if (lateral && tip.static > 0) {
      directions.push(lateral);
      groups.push(tip);
    }
    const effective = directions.map(a => directions.map(b => coupling(state, contact, point, a, b, config)));
    const velocity = directions.map(direction => dot(before, direction));
    const branches = groups.reduce((list) => list.flatMap(branch => [0, -1, 1].map(mode => [...branch, mode])), [[]]);
    let best = null, bestEnergy = Infinity;
    for (const branch of branches) {
      const matrix = [effective[0].slice()], right = [-(1 + restitution) * normalSpeedBefore];
      branch.forEach((mode, i) => {
        if (mode === 0) {
          matrix.push(effective[i + 1].slice());
          right.push(-velocity[i + 1]);
        } else {
          const row = Array(directions.length).fill(0);
          row[0] = -mode * groups[i].dynamic;
          row[i + 1] = 1;
          matrix.push(row);
          right.push(0);
        }
      });
      const candidate = solveLinear(matrix, right);
      if (!candidate || !(candidate[0] > 0)) continue;
      const after = effective.map((row, i) => velocity[i]
        + row.reduce((sum, value, j) => sum + value * candidate[j], 0));
      const tolerance = 1e-9 * Math.max(1, norm(before));
      if (branch.some((mode, i) => mode === 0
        ? Math.abs(candidate[i + 1]) > groups[i].static * candidate[0] + tolerance
        : candidate[i + 1] * after[i + 1] > tolerance)) continue;
      const energy = candidate.reduce((sum, value, i) => sum + value * (velocity[i] + after[i]) / 2, 0);
      if (energy > tolerance || energy >= bestEnergy) continue;
      best = candidate;
      bestEnergy = energy;
    }
    if (!best) return { unresolved: true, reason: "lite-impact-solve-unresolved" };
    const normalImpulse = best[0];
    const tangentImpulse = directions.slice(1).reduce((sum, direction, i) => add(sum, mul(direction, best[i + 1])),
      [0, 0, 0]);
    const beforeDetails = leadingRecord(state, contact, point, before, before, config);
    impulse(state, contact, point, add(mul(n, normalImpulse), tangentImpulse), config);
    const after = relativeVelocity(state, contact, point), normalSpeedAfter = dot(after, n);
    const work = directions.slice(1).reduce((sum, direction, i) => sum
      + Math.abs(best[i + 1]) * Math.abs(dot(before, direction) + dot(after, direction)) / 2, 0);
    addCutWork(cut, contact, point, normalImpulse * Math.max(0, -(normalSpeedBefore + normalSpeedAfter) / 2)
      + work, -contact.gap, config);
    const record = { contact, point, normalImpulse, tangentImpulse, normalSpeedBefore, normalSpeedAfter,
      ...frictionWork(contact, point, before, after, tangentImpulse, config, state, true),
      ...beforeDetails, edgeSpeedAfter: lateral ? dot(after, lateral) : 0,
      relativeSpeedBefore: norm(before), newImpact: isNew };
    return config.collect ? event("impact", state, 0, [record]) : null;
  }

  function resolveImpact(state, contact, config, isNew, cut = null) {
    const point = contactPoint(contact), before = relativeVelocity(state, contact, point);
    const normalSpeedBefore = dot(before, contact.normal);
    if (normalSpeedBefore >= 0) return null;
    const friction = contact.bladeIndex === "frame" ? 0 : contact.bladeIndex === null ? config.hubFriction
      : contact.feature === "leading" ? config.leadingFriction : config.bladeFriction;
    const restitution = isNew ? config.restitution : 0;
    if (contact.feature === "leading" && Number.isInteger(contact.bladeIndex)) {
      return leadingImpact(state, contact, point, before, normalSpeedBefore, restitution, config, isNew, cut);
    }
    if (friction > 0) {
      const result = physics.solveContactImpulses(state, { contacts: [contact] }, null, {
        fingerPoseModel: "vertical", fingerMass: config.fingerMass, supportMass: config.supportMass,
        padMass: config.pad ? config.pad.mass : null, rotorInertia: config.rotorInertia, rotorLocked: config.rotorLocked,
        bladeFriction: config.bladeFriction, hubFriction: config.hubFriction, leadingFriction: config.leadingFriction,
        restitution: isNew ? config.restitution : 0, collectContactLoads: config.collect,
      }, isNew ? null : new Set([contact.bladeIndex]));
      if (result.resolution !== "resolved") return { unresolved: true, reason: "lite-impact-solve-unresolved" };
      if (result.contactLoad) {
        const after = relativeVelocity(state, contact, point);
        for (const load of result.contactLoad.contacts) {
          Object.assign(load, frictionWork(contact, point, before, after, load.tangentImpulse, config, state, true));
        }
      }
      return result.contactLoad || null;
    }
    const normalImpulse = Math.max(0, -(1 + (isNew ? config.restitution : 0)) * normalSpeedBefore
      / inverseMass(state, contact, point, contact.normal, config));
    if (!(normalImpulse > 0)) return null;
    impulse(state, contact, point, mul(contact.normal, normalImpulse), config);
    const tangentImpulse = [0, 0, 0];
    const normalSpeedAfter = dot(relativeVelocity(state, contact, point), contact.normal);
    addCutWork(cut, contact, point, normalImpulse * Math.max(0, -(normalSpeedBefore + normalSpeedAfter) / 2),
      -contact.gap, config);
    const record = { contact, point, normalImpulse, tangentImpulse, normalSpeedBefore,
      normalSpeedAfter,
      relativeSpeedBefore: norm(before), newImpact: isNew };
    return config.collect ? event("impact", state, 0, [record]) : null;
  }

  function solveLinear(matrix, right) {
    const rows = matrix.map((row, i) => [...row, right[i]]), size = right.length;
    for (let column = 0; column < size; column += 1) {
      let pivot = column;
      for (let i = column + 1; i < size; i += 1) {
        if (Math.abs(rows[i][column]) > Math.abs(rows[pivot][column])) pivot = i;
      }
      if (!(Math.abs(rows[pivot][column]) > 1e-14)) return null;
      [rows[column], rows[pivot]] = [rows[pivot], rows[column]];
      for (let i = column + 1; i < size; i += 1) {
        const ratio = rows[i][column] / rows[column][column];
        for (let j = column; j <= size; j += 1) rows[i][j] -= ratio * rows[column][j];
      }
    }
    const result = Array(size).fill(0);
    for (let i = size - 1; i >= 0; i -= 1) {
      let value = rows[i][size];
      for (let j = i + 1; j < size; j += 1) value -= rows[i][j] * result[j];
      result[i] = value / rows[i][i];
      if (!Number.isFinite(result[i])) return null;
    }
    return result;
  }

  // The midpoint and all tangential responses share one matrix in each contact iteration.
  function factorLinear(matrix) {
    const rows = matrix.map(row => [...row]), size = rows.length;
    const pivots = [], factors = [];
    for (let column = 0; column < size; column += 1) {
      let pivot = column;
      for (let i = column + 1; i < size; i += 1) {
        if (Math.abs(rows[i][column]) > Math.abs(rows[pivot][column])) pivot = i;
      }
      if (!(Math.abs(rows[pivot][column]) > 1e-14)) return null;
      pivots.push(pivot);
      [rows[column], rows[pivot]] = [rows[pivot], rows[column]];
      factors[column] = [];
      for (let i = column + 1; i < size; i += 1) {
        const ratio = rows[i][column] / rows[column][column];
        factors[column][i] = ratio;
        for (let j = column; j < size; j += 1) rows[i][j] -= ratio * rows[column][j];
      }
    }
    return right => {
      const values = [...right];
      for (let column = 0; column < size; column += 1) {
        [values[column], values[pivots[column]]] = [values[pivots[column]], values[column]];
        for (let i = column + 1; i < size; i += 1) values[i] -= factors[column][i] * values[column];
      }
      for (let i = size - 1; i >= 0; i -= 1) {
        let value = values[i];
        for (let j = i + 1; j < size; j += 1) value -= rows[i][j] * values[j];
        values[i] = value / rows[i][i];
        if (!Number.isFinite(values[i])) return null;
      }
      return values;
    };
  }

  function projectFriction(effective, desired, limit) {
    if (effective.length === 2) return physics.projectTangentialImpulse(effective, desired, limit, 12);
    return [Math.max(-limit, Math.min(limit, desired[0] / effective[0][0]))];
  }

  // Sticking contacts are solved jointly. A finger wedged between one blade face and the next leading
  // edge couples both static contacts so strongly that per-contact Gauss-Seidel cycles without converging.
  function solveFriction(items, solve, midpoint, start, normalLoad, product, config, cache) {
    if (!cache.entries) {
      const entries = [], rows = [];
      for (const item of items) {
        if (item.contact.bladeIndex === "frame" || !item.tangentRows.length) continue;
        const hub = item.contact.bladeIndex === null;
        // Leading edges carry independent axial and lateral 1-D friction groups; other contacts use one disc.
        item.frictionGroups.forEach((group, g) => {
          const statik = hub ? config.hubStatic : group.static, dynamic = hub ? config.hubFriction : group.dynamic;
          if (statik === 0) return;
          const own = group.rows.map((_, j) => rows.length + j);
          entries.push({ item, g, statik, dynamic, own, normal: 0 });
          rows.push(...group.rows.map(j => item.tangentRows[j]));
        });
      }
      cache.entries = entries;
      cache.rows = rows;
      cache.startVelocity = rows.map(row => product(row, start));
    }
    const { entries, rows } = cache;
    if (!entries.length) return { residual: 0 };
    for (const item of items) {
      if (item.contact.bladeIndex !== "frame" && item.tangentRows.length) item.frictionNormal = normalLoad(item, midpoint);
    }
    for (const entry of entries) entry.normal = entry.item.frictionNormal;
    // Tangential impulses must include the simultaneous normal/pad spring response.
    if (cache.solve !== solve) {
      cache.responses = rows.map(row => solve(row));
      if (cache.responses.some(response => !response)) return null;
      cache.effective = rows.map(row => cache.responses.map(response => product(row, response)));
      for (const entry of entries) {
        if (entry.own.length === 2) {
          entry.block = entry.own.map(a => entry.own.map(b => cache.effective[a][b]));
        }
      }
      cache.solve = solve;
    }
    const { responses, effective } = cache;
    const velocity = cache.velocity || (cache.velocity = Array(rows.length));
    const previous = cache.previous || (cache.previous = Array(rows.length));
    const next = cache.next || (cache.next = Array(rows.length));
    for (let i = 0; i < rows.length; i += 1) {
      velocity[i] = product(rows[i], midpoint) * 2 - cache.startVelocity[i];
    }
    for (const entry of entries) {
      const indices = entry.item.frictionGroups[entry.g].rows;
      for (let i = 0; i < entry.own.length; i += 1) {
        const index = entry.own[i], value = entry.item.tangentImpulse[indices[i]];
        previous[index] = value;
        next[index] = value;
      }
    }
    const sliding = entry => entry.item.sliding[entry.g];
    const speed = a => {
      let sum = 0;
      for (let b = 0; b < next.length; b += 1) sum += effective[a][b] * (next[b] - previous[b]);
      return velocity[a] + sum;
    };
    // Each pass either latches another contact into sliding or finishes.
    for (let pass = 0; pass <= entries.length; pass += 1) {
      for (const entry of entries) {
        const { own, dynamic, normal } = entry;
        if (!sliding(entry)) continue;
        if (own.length === 1) {
          const a = own[0], diagonal = effective[a][a];
          const desired = diagonal * next[a] - speed(a);
          next[a] = Math.max(-dynamic * normal, Math.min(dynamic * normal, desired / diagonal));
          continue;
        }
        const block = entry.block;
        const desired = own.map((a, i) => block[i].reduce((sum, value, j) => sum + value * next[own[j]], 0) - speed(a));
        projectFriction(block, desired, dynamic * normal).forEach((value, i) => { next[own[i]] = value; });
      }
      const stick = [];
      for (const entry of entries) if (!sliding(entry)) stick.push(...entry.own);
      if (stick.length) {
        const block = stick.map(a => stick.map(b => effective[a][b]));
        const scale = Math.max(...stick.map((_, i) => block[i][i]));
        block.forEach((row, i) => { row[i] += 1e-9 * scale; });
        const delta = solveLinear(block, stick.map(a => -speed(a)));
        if (!delta) return null;
        stick.forEach((a, i) => { next[a] += delta[i]; });
      }
      let changed = false;
      for (const entry of entries) {
        if (sliding(entry)) continue;
        const magnitude = entry.own.length === 1 ? Math.abs(next[entry.own[0]])
          : Math.hypot(...entry.own.map(a => next[a]));
        if (!(magnitude > entry.statik * entry.normal)) continue;
        entry.item.sliding[entry.g] = true;
        changed = true;
      }
      if (!changed) break;
    }
    let residual = 0;
    for (const { item, g, own } of entries) {
      const magnitude = own.length === 1 ? Math.abs(speed(own[0]) - velocity[own[0]])
        : Math.hypot(...own.map(a => speed(a) - velocity[a]));
      residual = Math.max(residual, magnitude);
      const indices = item.frictionGroups[g].rows;
      for (let i = 0; i < indices.length; i += 1) item.tangentImpulse[indices[i]] = next[own[i]];
    }
    for (let i = 0; i < midpoint.length; i += 1) {
      let sum = 0;
      for (let b = 0; b < responses.length; b += 1) sum += responses[b][i] * (next[b] - previous[b]);
      midpoint[i] += sum / 2;
    }
    return { residual };
  }

  function coupledPrediction(state, dt, query, config, contacts) {
    const hasPad = !!config.pad, rotor = hasPad ? 4 : 3;
    const masses = hasPad ? [config.total, config.total, config.handMass, config.pad.mass, config.rotorInertia]
      : [config.total, config.total, config.total, config.rotorInertia];
    const start = [state.rootVelocity[0], state.rootVelocity[1], state.rootVelocity[2],
      ...(hasPad ? [state.rootVelocity[2] + state.pad.velocity] : []), state.omega];
    const drive = driveForce(state, query, config), free = [...start];
    const horizontal = horizontalIncrement(start, drive, config.total, dt);
    for (let i = 0; i < 2; i += 1) {
      free[i] = horizontal[i].velocity;
    }
    free[2] = dampedIncrement(start[2], drive.force[2], drive.verticalDamping, masses[2], dt).velocity;
    free[rotor] = rotorAfterDrag(cogged(state, dt, config), dt, config);
    const freeMidpoint = start.map((value, i) => (value + free[i]) / 2);
    const padRow = hasPad ? [0, 0, -1, 1, 0] : null;
    const contactRow = (contact, point, direction) => {
      const localPad = hasPad && padContact(state, contact);
      return [direction[0], direction[1], localPad ? 0 : direction[2],
        ...(hasPad ? [localPad ? direction[2] : 0] : []),
        config.rotorLocked || contact.bladeIndex === "frame"
          ? 0 : -(point[0] * direction[1] - point[1] * direction[0])];
    };
    const items = physics.contactRegions({ contacts }).map(contact => {
      const point = contactPoint(contact), n = contact.normal, horizontal = Math.hypot(n[0], n[1]);
      let tangents, frictionGroups;
      if (contact.feature === "leading" && Number.isInteger(contact.bladeIndex)) {
        const axial = axialTangent(n);
        tangents = axial ? [axial] : [];
        frictionGroups = axial ? [{ rows: [0], static: config.leadingStatic, dynamic: config.leadingFriction }] : [];
        // Retain the former depth-bite option for diagnostic callers; the game uses the tip coefficient.
        const depth = -contact.gap, ratio = clamp(depth / config.biteDepth, 0, 1);
        const bite = config.biteStrength * ratio * ratio * (3 - 2 * ratio) * tipWeight(contact, config);
        const lateral = lateralFriction(contact, config);
        if (axial && lateral.static + bite > 0) {
          tangents.push(lateralTangent(n, axial));
          frictionGroups.push({ rows: [1], static: lateral.static + bite, dynamic: lateral.dynamic + bite });
        }
      } else {
        const u = horizontal > 1e-9 ? [-n[1] / horizontal, n[0] / horizontal, 0] : [1, 0, 0];
        tangents = [u, [-n[2] * u[1], n[2] * u[0], n[0] * u[1] - n[1] * u[0]]];
        const blade = contact.bladeIndex !== null;
        frictionGroups = [{ rows: [0, 1], static: blade ? config.bladeStatic : config.hubStatic,
          dynamic: blade ? config.bladeFriction : config.hubFriction }];
      }
      return { contact, point, row: contactRow(contact, point, n), tangents, frictionGroups,
        tangentRows: tangents.map(direction => contactRow(contact, point, direction)),
        tangentImpulse: tangents.map(() => 0), sliding: frictionGroups.map(() => false),
        scale: contact.weight * (contact.bladeIndex === "frame" ? config.frameStiffnessScale : 1),
        // Stiffen deep HUB compression before the solid penetration guard is reached.
        compression: contact.bladeIndex === null ? config.maxSolidPenetration / 2
          : Number.isInteger(contact.bladeIndex) ? config.compression : Infinity,
        hardMultiplier: contact.bladeIndex === null ? 4 : 9 };
    });
    const product = (row, velocity) => {
      let sum = 0;
      for (let i = 0; i < row.length; i += 1) sum += row[i] * velocity[i];
      return sum;
    };
    const inverseRowMass = row => row.reduce((sum, value, i) => sum + value * value / masses[i], 0);
    const normalLoad = (item, velocity) => {
      const speed = product(item.row, velocity), depth = Math.max(0, -item.contact.gap - dt * speed / 2);
      const excess = Math.max(0, depth - item.compression);
      return depth > 0 ? dt * item.scale
        * (config.contactStiffness * (depth + (item.hardMultiplier - 1) * excess) + config.contactDamping * Math.max(0, -speed)) : 0;
    };
    let active = items.map(() => true), hard = items.map(item =>
      -item.contact.gap > item.compression);
    let damping = items.map(item => product(item.row, freeMidpoint) < 0);
    let padBranch = !hasPad ? 0 : state.pad.offset < -config.pad.travel ? -1
      : state.pad.offset > config.pad.travel ? 1 : 0;
    const frequencyDuration = (activeBranches, hardBranches, padState) => {
      let squared = hasPad ? config.pad.stiffness * (padState ? 9 : 1) * inverseRowMass(padRow) : 0;
      items.forEach((item, i) => {
        if (activeBranches[i]) squared += config.contactStiffness * item.scale
          * (hardBranches[i] ? item.hardMultiplier : 1) * inverseRowMass(item.row);
      });
      // Keep frame contacts more conservative than other contacts while avoiding excessive subdivision.
      const limit = items.some((item, i) => activeBranches[i] && item.contact.bladeIndex === "frame") ? 1.5 : 2;
      return squared > 0 ? limit / Math.sqrt(squared) : Infinity;
    };
    // Predict expensive HUB/blade multi-contact splits, then check the actual branches after solving.
    if (items.some(item => item.contact.bladeIndex === null)
      && items.some(item => Number.isInteger(item.contact.bladeIndex))) {
      const estimate = frequencyDuration(active, hard, padBranch);
      if (dt > estimate * 1.05) {
        return { unresolved: true, reason: "lite-contact-frequency", maxDuration: estimate,
          estimatedFrequency: true };
      }
    }
    let midpoint = null, converged = false, factor = null, factorBranches = null;
    const frictionCache = {};
    for (let iteration = 0; iteration < 32; iteration += 1) {
      const reuseFactor = factorBranches && factorBranches.pad === padBranch
        && items.every((_, i) => active[i] === factorBranches.active[i]
          && hard[i] === factorBranches.hard[i] && damping[i] === factorBranches.damping[i]);
      const matrix = reuseFactor ? null : masses.map((mass, i) => masses.map((_, j) => i === j ? mass : 0));
      const right = masses.map((mass, i) => mass * freeMidpoint[i]);
      const addSpring = (row, stiffness, damp, offset) => {
        const coefficient = dt * (dt * stiffness / 4 + damp / 2);
        for (let i = 0; i < masses.length; i += 1) {
          right[i] -= dt * offset * row[i] / 2;
          if (matrix) for (let j = 0; j < masses.length; j += 1) matrix[i][j] += coefficient * row[i] * row[j];
        }
      };
      if (hasPad) {
        const stiffness = config.pad.stiffness * (padBranch ? 9 : 1);
        const offset = stiffness * state.pad.offset - padBranch * 8 * config.pad.stiffness * config.pad.travel;
        addSpring(padRow, stiffness, config.pad.damping, offset);
      }
      items.forEach((item, index) => {
        for (let i = 0; i < masses.length; i += 1) {
          right[i] += item.tangentRows.reduce((sum, row, j) => sum + row[i] * item.tangentImpulse[j], 0) / 2;
        }
        if (!active[index]) return;
        const stiffness = item.scale * config.contactStiffness * (hard[index] ? item.hardMultiplier : 1);
        const offset = stiffness * item.contact.gap
          + (hard[index] ? item.scale * (item.hardMultiplier - 1) * config.contactStiffness * item.compression : 0);
        addSpring(item.row, stiffness, damping[index] ? item.scale * config.contactDamping : 0, offset);
      });
      if (!reuseFactor) {
        factor = factorLinear(matrix);
        factorBranches = { active, hard, damping, pad: padBranch };
      }
      midpoint = factor && factor(right);
      if (!midpoint) return { unresolved: true, reason: "lite-contact-solve-unresolved" };
      const friction = solveFriction(items, factor, midpoint, start, normalLoad, product, config, frictionCache);
      if (!friction) return { unresolved: true, reason: "lite-contact-solve-unresolved" };
      const tangentResidual = friction.residual;
      const nextActive = items.map(item => item.contact.gap + dt * product(item.row, midpoint) / 2 < 0);
      const nextHard = items.map((item, i) => nextActive[i]
        && -item.contact.gap - dt * product(item.row, midpoint) / 2 > item.compression);
      const nextDamping = items.map((item, i) => nextActive[i] && product(item.row, midpoint) < 0);
      const offset = hasPad ? state.pad.offset + dt * product(padRow, midpoint) / 2 : 0;
      const nextBranch = !hasPad ? 0 : offset < -config.pad.travel ? -1 : offset > config.pad.travel ? 1 : 0;
      // Allow at most 0.5 mm/s of persistent-friction residual after eight iterations.
      converged = (tangentResidual < 1e-5 || iteration >= 7 && tangentResidual < 5e-4) && nextBranch === padBranch && items.every((_, i) => active[i] === nextActive[i]
        && hard[i] === nextHard[i] && damping[i] === nextDamping[i]);
      if (converged && tangentResidual >= 1e-4 && config.profile) {
        config.profile.approximateFrictionSolves = (config.profile.approximateFrictionSolves || 0) + 1;
      }
      active = nextActive; hard = nextHard; damping = nextDamping; padBranch = nextBranch;
      if (converged) break;
    }
    if (!converged) return { unresolved: true, reason: "lite-contact-solve-unresolved" };
    // The mass-normalized stiffness trace bounds the highest coupled contact frequency.
    const maxDuration = frequencyDuration(active, hard, padBranch);
    if (dt > maxDuration) {
      return { unresolved: true, reason: "lite-contact-frequency",
        maxDuration };
    }
    const next = copyState(state), end = midpoint.map((value, i) => 2 * value - start[i]);
    next.rootVelocity = end.slice(0, 3);
    if (hasPad) {
      next.pad.velocity = end[3] - end[2];
      next.pad.offset += dt * (midpoint[3] - midpoint[2]);
    }
    next.omega = end[rotor];
    next.driveForce = [...drive.force];
    for (let i = 0; i < 3; i += 1) next.pose.finger.root[i] += dt * midpoint[i];
    next.pose.angle += dt * midpoint[rotor];
    next.time += dt;
    rebuildFinger(next);
    const records = [], cut = config.cutDepthGate === null ? null : [];
    items.forEach((item, i) => {
      if (!active[i]) return;
      const normalImpulse = normalLoad(item, midpoint);
      if (!(normalImpulse > 0)) return;
      if (cut) {
        const speed = product(item.row, midpoint);
        const slip = item.tangentRows.reduce((sum, row, j) =>
          sum + Math.abs(item.tangentImpulse[j]) * Math.abs(product(row, midpoint)), 0);
        addCutWork(cut, item.contact, item.point, normalImpulse * Math.max(0, -speed) + slip,
          -item.contact.gap - dt * speed / 2, config);
      }
      const before = relativeVelocity(state, item.contact, item.point);
      const after = relativeVelocity(next, item.contact, item.point);
      const normalSpeedBefore = dot(before, item.contact.normal);
      const tangentImpulse = item.tangents.reduce((sum, direction, j) => add(sum, mul(direction, item.tangentImpulse[j])),
        [0, 0, 0]);
      records.push({ contact: item.contact, point: item.point, normalImpulse, tangentImpulse, normalSpeedBefore,
        ...frictionWork(item.contact, item.point, before, after, tangentImpulse, config, state),
        normalSpeedAfter: dot(after, item.contact.normal),
        ...(item.contact.feature === "leading" && Number.isInteger(item.contact.bladeIndex)
          ? leadingRecord(state, item.contact, item.point, before, after, config) : {}) });
    });
    return { state: next, load: config.collect ? event("persistent", state, dt, records) : null, cut };
  }

  function predict(state, dt, query, config) {
    const contacts = query.contacts.filter(contact => contact.gap < 0);
    if (contacts.length) return coupledPrediction(state, dt, query, config, contacts);
    const next = freePrediction(state, dt, query, config);
    if (next.unresolved) return next;
    return { state: next, load: null };
  }

  function addProfileTime(profile, key, started) {
    if (profile) profile[key] = (profile[key] || 0) + performance.now() - started;
  }

  function applyFloor(scene, state, config, profile) {
    if (!config.floor || state.activeBodies.length) return state;
    const finger = state.pose.finger, rho = Math.hypot(finger.root[0], finger.root[1]);
    const region = rho >= (scene.base.frame ? scene.base.frame.radius : scene.base.radius) ? "frame"
      : rho <= scene.base.hub.radius ? "hub" : "blade";
    const top = scene.base.frame
      ? (region === "frame" ? scene.base.frame.top : (scene.frameReferenceTop ?? scene.base.frame.top)) : 0;
    const restLength = state.pad ? state.pad.restLength : finger.length;
    if (state.targetRoot[2] + restLength + finger.radius < top + config.floor[region]) return state;
    const drop = top + config.floor[region] - finger.tip[2];
    if (!(drop > 1e-6)) return state;
    let started = profile ? performance.now() : 0;
    const start = queryScene(scene, finger, state.pose.angle, config.missing);
    addProfileTime(profile, "startQuery", started);
    if (start.resolution !== "resolved" || !(start.clearance > .00002)) return state;
    const lowered = physics.makeFinger({ root: add(finger.root, [0, 0, drop]),
      length: finger.length, radius: finger.radius });
    started = profile ? performance.now() : 0;
    const hit = sweepScene(scene, state.pose, { finger: lowered, angle: state.pose.angle }, config.missing, profile);
    addProfileTime(profile, "sweep", started);
    if (hit && hit.unresolved) return { unresolved: true, reason: hit.reason };
    const fraction = hit ? Math.max(0, hit.fraction - .000001 / drop) : 1;
    if (!(fraction > 0)) return state;
    const next = copyState(state);
    next.pose.finger = physics.makeFinger({ root: add(finger.root, [0, 0, drop * fraction]),
      length: finger.length, radius: finger.radius });
    next.rootVelocity[2] = 0;
    return next;
  }

  function contactAt(scene, state, hit) {
    const contact = hit.contact;
    if (contact.bladeIndex === null || contact.bladeIndex === "frame") {
      return solidContact(scene, state.pose.finger, contact.bladeIndex);
    }
    const rotation = state.pose.angle + contact.bladeIndex * TAU / scene.base.config.bladeCount;
    const face = bladeFace(scene, state.pose.finger, rotation, contact.bladeIndex, .00005);
    const leading = bladeLeading(scene, state.pose.finger, rotation, contact.bladeIndex, .00005);
    return leading.distance < face.distance ? leading : face;
  }

  function interpolateState(start, end, fraction) {
    const state = copyState(start);
    state.time = start.time + (end.time - start.time) * fraction;
    state.pose = interpolatePose(start.pose, end.pose, fraction);
    state.rootVelocity = start.rootVelocity.map((value, i) => value + (end.rootVelocity[i] - value) * fraction);
    state.omega = start.omega + (end.omega - start.omega) * fraction;
    state.driveForce = end.driveForce;
    if (state.pad) {
      state.pad.offset = state.pose.finger.length - state.pad.restLength;
      state.pad.velocity = start.pad.velocity + (end.pad.velocity - start.pad.velocity) * fraction;
    }
    return state;
  }

  function clipLoad(load, fraction) {
    if (!load || !(fraction > 0)) return null;
    return { ...load, endTime: load.startTime + (load.endTime - load.startTime) * fraction,
      clipped: true, contacts: load.contacts.map(contact => ({ ...contact,
        normalImpulse: contact.normalImpulse * fraction, tangentImpulse: mul(contact.tangentImpulse, fraction),
        ...(contact.frictionWork !== undefined ? { frictionWork: contact.frictionWork * fraction } : {}),
        ...(contact.gearFrictionWork !== undefined ? { gearFrictionWork: contact.gearFrictionWork * fraction } : {}),
        normalSpeedAfter: contact.normalSpeedBefore
          + (contact.normalSpeedAfter - contact.normalSpeedBefore) * fraction,
        ...(Number.isFinite(contact.edgeSpeedBefore) ? {
          edgeSpeedAfter: contact.edgeSpeedBefore + (contact.edgeSpeedAfter - contact.edgeSpeedBefore) * fraction,
        } : {}) })) };
  }

  // A blade leading edge cutting into the finger is a gameplay injury cue, not a solver failure:
  // it may exceed maxPenetration up to the geometric bound maxLeadingPenetration and is reported.
  // HUB and frame are solid bodies, so a firm fingertip impact may compress the pad further than a
  // blade-thickness bound before the hand stops; maxSolidPenetration bounds those contacts.
  // The finger surface includes the hand gear layer: the edge must cut through gearThickness before
  // reaching skin when gear is equipped. Skin depth is position-weighted
  // like impact injury, so the exempt fingertip pad is never cut.
  function penetrationCheck(query, config) {
    let other = Infinity, solid = Infinity, deepest = Infinity, leading = null, skin = null, gearDepth = 0;
    for (const contact of query.contacts) {
      deepest = Math.min(deepest, contact.gap);
      if (Number.isInteger(contact.bladeIndex) && contact.feature === "leading") {
        if (!leading || contact.gap < leading.gap) leading = contact;
        if (contact.gap < 0) {
          const covered = config.gearEquipped;
          if (covered) gearDepth = Math.max(gearDepth, -contact.gap);
          const point = contact.fingerPoint && contact.bladePoint ? contactPoint(contact) : null;
          const depth = Math.max(0, -contact.gap - (covered ? config.gearThickness : 0)) * contact.weight;
          if (!skin || depth > skin.skinDepth) skin = { bladeIndex: contact.bladeIndex,
            skinDepth: depth, ...(point ? { point } : {}),
            ...(Number.isFinite(contact.edgeArc) ? { edgeArc: contact.edgeArc } : {}) };
        }
      } else if (contact.bladeIndex === null || contact.bladeIndex === "frame") solid = Math.min(solid, contact.gap);
      else other = Math.min(other, contact.gap);
    }
    if (query.clearance < deepest - 1e-12) other = Math.min(other, query.clearance);
    if (other < -config.maxPenetration || solid < -config.maxSolidPenetration
      || (leading && leading.gap < -config.maxLeadingPenetration)) {
      return { exceeded: true };
    }
    return { exceeded: false, leading: skin ? { ...skin, depth: -leading.gap, gearDepth } : null };
  }

  function deeperLeading(a, b) {
    if (!a || !b) return a || b;
    return { ...(b.skinDepth > a.skinDepth ? b : a), depth: Math.max(a.depth, b.depth),
      gearDepth: Math.max(a.gearDepth, b.gearDepth) };
  }

  function finishInterval(state, query, loads, sweep, config, cut = null) {
    const check = penetrationCheck(query, config);
    if (check.exceeded) return { status: "paused", reason: "lite-penetration-limit", query };
    state.activeBodies = [...new Set(query.contacts.map(contact => contact.bladeIndex))];
    state.recontactBodies = [];
    state.contactGaps = [];
    return { status: "advanced", state, query, loads, sweep: sweep || { status: "clear", fraction: 1 },
      leadingPenetration: check.leading ? { ...check.leading, time: state.time } : null,
      ...(cut ? { leadingCut: cut } : {}) };
  }

  function interval(scene, initial, duration, config, profile, cachedStartQuery, queryCache) {
    let state = copyState(initial), remaining = duration, lastSweep = null;
    const loads = [];
    let cut = config.cutDepthGate === null ? null : [];
    for (let events = 0; remaining > 1e-12; events += 1) {
      if (events > 32) return { status: "paused", reason: "lite-contact-event-budget" };
      let started = 0, query;
      if (events === 0 && cachedStartQuery) query = cachedStartQuery;
      else {
        started = profile ? performance.now() : 0;
        query = queryScene(scene, state.pose.finger, state.pose.angle, config.missing, { contactMargin: .00002 });
        addProfileTime(profile, "startQuery", started);
      }
      if (events === 0 && queryCache) queryCache.start = query;
      if (query.resolution !== "resolved") return { status: "paused", reason: "lite-unresolved-start", query };
      if (penetrationCheck(query, config).exceeded) return { status: "paused", reason: "lite-penetration-limit", query };
      const active = new Set(state.activeBodies);
      for (const contact of query.contacts) {
        if (active.has(contact.bladeIndex)) continue;
        const load = resolveImpact(state, contact, config, true, cut);
        if (load && load.unresolved) return { status: "paused", reason: load.reason };
        if (load) loads.push(load);
        active.add(contact.bladeIndex);
      }
      state.activeBodies = [...active];
      started = profile ? performance.now() : 0;
      const predicted = predict(state, remaining, query, config);
      addProfileTime(profile, "predict", started);
      if (predicted.unresolved) {
        if (profile && predicted.estimatedFrequency) {
          profile.estimatedFrequencySplits = (profile.estimatedFrequencySplits || 0) + 1;
        }
        return { status: "paused", reason: predicted.reason, maxDuration: predicted.maxDuration };
      }
      started = profile ? performance.now() : 0;
      const hit = sweepScene(scene, state.pose, predicted.state.pose, config.missing, profile);
      addProfileTime(profile, "sweep", started);
      if (hit && hit.unresolved) return { status: "paused", reason: hit.reason };
      if (!hit) {
        if (predicted.load) loads.push(predicted.load);
        if (cut) cut = mergeCut(cut, predicted.cut);
        state = predicted.state;
        started = profile ? performance.now() : 0;
        query = queryScene(scene, state.pose.finger, state.pose.angle, config.missing, { contactMargin: .00002 });
        addProfileTime(profile, "endQuery", started);
        if (query.resolution !== "resolved") return { status: "paused", reason: "lite-unresolved-end", query };
        return finishInterval(state, query, loads, lastSweep, config, cut);
      }
      const elapsed = remaining * hit.fraction;
      if (!(elapsed > 1e-12)) return { status: "paused", reason: "lite-contact-event-budget" };
      const partialLoad = clipLoad(predicted.load, hit.fraction);
      if (partialLoad) loads.push(partialLoad);
      if (cut) cut = mergeCut(cut, predicted.cut, hit.fraction);
      state = interpolateState(state, predicted.state, hit.fraction);
      remaining -= elapsed;
      started = profile ? performance.now() : 0;
      const actual = contactAt(scene, state, hit);
      if (actual.contact && actual.distance <= .00005) {
        const fresh = !state.activeBodies.includes(actual.contact.bladeIndex);
        const load = resolveImpact(state, actual.contact, config, fresh, cut);
        if (load && load.unresolved) return { status: "paused", reason: load.reason };
        if (load) loads.push(load);
        if (!state.activeBodies.includes(actual.contact.bladeIndex)) state.activeBodies.push(actual.contact.bladeIndex);
        const hitQuery = { contacts: [actual.contact], clearance: actual.distance, diagnostics: [],
          candidateTriangles: 0, resolution: "resolved" };
        lastSweep = { status: "hit", fraction: (duration - remaining) / duration,
          pose: state.pose, query: hitQuery };
      }
      addProfileTime(profile, "resolve", started);
    }
    const started = profile ? performance.now() : 0;
    const query = queryScene(scene, state.pose.finger, state.pose.angle, config.missing, { contactMargin: .00002 });
    addProfileTime(profile, "endQuery", started);
    if (query.resolution !== "resolved") return { status: "paused", reason: "lite-unresolved-end", query };
    return finishInterval(state, query, loads, lastSweep, config, cut);
  }

  // Frame entry-only mode: once the fingertip is below the frame top inside the opening without
  // touching the frame, the frame stops blocking until the tip returns above its top surface.
  // A tip resting on the frame top never qualifies, so the top surface still supports new presses.
  const FRAMELESS = typeof WeakMap === "function" ? new WeakMap() : null;
  function framelessScene(scene) {
    if (scene.ignoreFrame) return scene;
    let result = FRAMELESS && FRAMELESS.get(scene);
    if (!result) {
      result = { ...scene, ignoreFrame: true };
      if (FRAMELESS) FRAMELESS.set(scene, result);
    }
    return result;
  }

  function sceneForState(scene, state) {
    if (state.frameBypass) return framelessScene(scene);
    if (!scene.base.frame || state.frameEffectiveTop === undefined
      || state.frameEffectiveTop === scene.base.frame.top) return scene;
    return { ...scene, frameReferenceTop: scene.base.frame.top,
      base: { ...scene.base, frame: { ...scene.base.frame, top: state.frameEffectiveTop } } };
  }

  function updateDistanceFrame(scene, state, config, forceRestore = false) {
    const frame = scene.base.frame, finger = state.pose.finger;
    const distance = Math.hypot(state.targetRoot[0] - finger.root[0], state.targetRoot[1] - finger.root[1]);
    const rho = Math.hypot(finger.root[0], finger.root[1]);
    const drop = config.frameDistanceRelease
      ? Math.min(config.frameMaxDrop * clamp((distance - finger.radius) / config.frameEscapeDistance, 0, 1),
        rho >= scene.base.radius ? config.frameOutsideMaxDrop : Infinity) : 0;
    const desiredTop = frame.top + drop;
    const oldTop = state.frameEffectiveTop === undefined ? frame.top : state.frameEffectiveTop;
    const top = desiredTop;
    let moved = false;
    // Raising the rim does not change its vertical inner wall. Only the rounded top can
    // introduce overlap; preserve any existing contact compression rather than ejecting it.
    if ((top < oldTop || forceRestore) && rho > frame.radius - finger.radius
      && (forceRestore || rho > frame.radius + scene.frameFillet
        || finger.center[2] < oldTop + scene.frameFillet)) {
      const radial = Math.max(0, frame.radius + scene.frameFillet - rho);
      const radius = finger.radius + scene.frameFillet;
      const allowedTip = top + scene.frameFillet - Math.sqrt(Math.max(0, radius * radius - radial * radial))
        + finger.radius;
      const lift = Math.min(finger.tip[2] - allowedTip, forceRestore ? Infinity : oldTop - top);
      if (lift > 1e-10) {
        moved = true;
        state.pose.finger = physics.makeFinger({ root: add(finger.root, [0, 0, -lift]),
          length: finger.length, radius: finger.radius });
        if (state.rootVelocity[2] > 0) state.rootVelocity[2] = 0;
        if (state.pad && state.rootVelocity[2] + state.pad.velocity > 0) {
          state.pad.velocity = -state.rootVelocity[2];
        }
      }
    }
    const changed = top !== oldTop || forceRestore || moved;
    state.frameEffectiveTop = top;
    const adjustedScene = sceneForState(scene, state);
    if (!config.frameDistanceRelease && top === frame.top) delete state.frameEffectiveTop;
    return { scene: adjustedScene, changed };
  }

  // Once a bypassing finger is entirely outside the opening it is lifted onto the frame top, so
  // dragging back in starts from depth 0 instead of re-entering the impeller at full depth.
  function updateFrameBypass(scene, state, config) {
    const frame = scene.base.frame;
    let finger = state.pose.finger;
    if (state.frameBypass && Math.hypot(finger.root[0], finger.root[1]) >= frame.radius + finger.radius
      && finger.tip[2] > frame.top - .00003) {
      finger = state.pose.finger = physics.makeFinger({ root: add(finger.root, [0, 0, frame.top - .00003 - finger.tip[2]]),
        length: finger.length, radius: finger.radius });
      if (state.rootVelocity[2] > 0) state.rootVelocity[2] = 0;
    }
    if (!(finger.tip[2] > frame.top + .0001)) delete state.frameBypass;
    else if (!state.frameBypass && config.frameEntryOnly
      && solidContact(scene, finger, "frame").distance > .00002) state.frameBypass = true;
    if (state.frameBypass) {
      state.activeBodies = state.activeBodies.filter(body => body !== "frame");
      state.recontactBodies = state.recontactBodies.filter(body => body !== "frame");
      state.contactGaps = state.contactGaps.filter(item => item.body !== "frame");
    }
  }

  function stepPhysics(scene, input, dt, options = {}) {
    positive(dt, "Substep duration");
    const config = parameters(options);
    if (options.profile) {
      for (const phase of ["startQuery", "predict", "sweep", "resolve", "endQuery"]) {
        if (!Number.isFinite(options.profile[phase])) options.profile[phase] = 0;
      }
    }
    let state = prepareState(input, config, dt), baseScene = scene;
    if (config.rotorLocked) state.omega = 0;
    if (scene.base.frame) {
      if (config.frameDistanceRelease) {
        const restore = !!state.frameBypass;
        delete state.frameBypass;
        const updated = updateDistanceFrame(baseScene, state, config, restore);
        scene = updated.scene;
      } else {
        updateFrameBypass(scene, state, config);
        if (state.frameBypass) {
          delete state.frameEffectiveTop;
          scene = framelessScene(scene);
        } else if (state.frameEffectiveTop !== undefined) {
          const updated = updateDistanceFrame(baseScene, state, config);
          scene = updated.scene;
        }
      }
    }
    const placed = applyFloor(scene, state, config, options.profile);
    if (placed.unresolved) return { status: "paused", reason: placed.reason, state: copyState(input), substeps: 0,
      ...(config.collect ? { contactLoads: [] } : {}) };
    state = placed;
    const frequency = config.pad ? Math.sqrt(config.pad.stiffness * (1 / config.pad.mass + 1 / config.handMass)) : 0;
    const speed = Math.hypot(state.rootVelocity[0], state.rootVelocity[1]);
    const count = Math.max(1, Math.ceil(dt / .001), Math.ceil(dt * frequency / .9),
      Math.ceil(dt * (speed + config.maxDriveForce * dt / config.total) / Math.max(.001, state.pose.finger.radius / 2)),
      Math.ceil(dt * Math.max(Math.abs(state.rootVelocity[2]),
        Math.abs(state.rootVelocity[2] + (state.pad ? state.pad.velocity : 0))) / Math.max(.001, state.pose.finger.radius / 2)),
      Math.ceil(dt * Math.abs(state.omega) / (Math.PI / 4)));
    if (!Number.isSafeInteger(count) || count > 512) return { status: "paused", reason: "lite-substep-budget",
      state: copyState(input), substeps: 0, ...(config.collect ? { contactLoads: [] } : {}) };
    let current = state, query = null, sweep = null, substeps = 0;
    let attempts = 0;
    const loads = [];
    const combine = (first, second) => ({ ...second, substeps: first.substeps + second.substeps,
      loads: [...first.loads, ...second.loads],
      sweep: second.sweep.status === "clear" ? first.sweep : second.sweep,
      leadingPenetration: deeperLeading(first.leadingPenetration, second.leadingPenetration),
      ...(first.leadingCut || second.leadingCut
        ? { leadingCut: mergeCut(first.leadingCut, second.leadingCut) } : {}) });
    const advance = (start, duration, depth, cachedStartQuery = null) => {
      if (options.profile) options.profile.attempts = (options.profile.attempts || 0) + 1;
      if (++attempts > 2048) return { status: "paused", reason: "lite-substep-budget" };
      const queryCache = { start: cachedStartQuery };
      const result = interval(scene, start, duration, config, options.profile, cachedStartQuery, queryCache);
      if (result.status === "advanced") return { ...result, substeps: 1 };
      if (depth >= 5 || !["lite-penetration-limit", "lite-unresolved-end",
        "lite-solid-sweep-unresolved", "lite-blade-sweep-budget", "lite-contact-event-budget",
        "lite-pad-branch-unresolved", "lite-contact-solve-unresolved",
        "lite-contact-frequency", "lite-impact-solve-unresolved"].includes(result.reason)) {
        return result;
      }
      const maxStep = result.reason === "lite-contact-frequency" && Number.isFinite(result.maxDuration)
        ? result.maxDuration * .999999 : 0;
      const pieces = maxStep > 0 ? Math.ceil(duration / maxStep) : 2;
      const preciseFrequencySplit = maxStep > 0 && pieces > 1 && pieces <= 2 ** (5 - depth);
      if (options.profile) {
        const profile = options.profile;
        profile.splits = (profile.splits || 0) + 1;
        profile.maxSplitDepth = Math.max(profile.maxSplitDepth || 0, depth + 1);
        const reasons = profile.splitReasons || (profile.splitReasons = {});
        reasons[result.reason] = (reasons[result.reason] || 0) + 1;
      }
      if (preciseFrequencySplit) {
        let current = start, remaining = duration, combined = null, nextQuery = queryCache.start;
        for (let i = 0; i < pieces; i += 1) {
          const part = i === pieces - 1 ? remaining : Math.min(maxStep, remaining);
          const next = advance(current, part, depth + 1, nextQuery);
          if (next.status !== "advanced") return next;
          combined = combined ? combine(combined, next) : next;
          current = next.state;
          nextQuery = next.query;
          remaining -= part;
        }
        return combined;
      }
      const first = advance(start, duration / 2, depth + 1, queryCache.start);
      if (first.status !== "advanced") return first;
      const second = advance(first.state, duration / 2, depth + 1, first.query);
      if (second.status !== "advanced") return second;
      return combine(first, second);
    };
    let leadingPenetration = null, leadingCut = config.cutDepthGate === null ? null : [];
    for (let i = 0; i < count; i += 1) {
      if (i > 0 && baseScene.base.frame
        && (config.frameDistanceRelease || current.frameEffectiveTop !== undefined)) {
        const updated = updateDistanceFrame(baseScene, current, config);
        scene = updated.scene;
        if (updated.changed) query = null;
      }
      const result = advance(current, dt / count, 0, query);
      if (result.status !== "advanced") return { ...result, state: copyState(input), substeps,
        ...(config.collect ? { contactLoads: [] } : {}) };
      current = result.state;
      query = result.query;
      if (result.sweep && result.sweep.status !== "clear") sweep = result.sweep;
      substeps += result.substeps;
      loads.push(...result.loads);
      leadingPenetration = deeperLeading(leadingPenetration, result.leadingPenetration);
      if (leadingCut) leadingCut = mergeCut(leadingCut, result.leadingCut);
    }
    return { status: "advanced", state: current, query, sweep: sweep || { status: "clear", fraction: 1 }, substeps,
      leadingPenetration, ...(leadingCut ? { leadingCut } : {}),
      ...(config.collect ? { contactLoads: loads } : {}) };
  }

  function exceedsPenetration(query, options = {}) {
    return penetrationCheck(query, parameters(options)).exceeded;
  }

  return { createScene, sceneForState, queryScene, sweepScene, stepPhysics, exceedsPenetration, deeperLeading,
    motorTorque, motorOutputPower };
});
