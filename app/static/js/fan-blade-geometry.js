(function (root, factory) {
  "use strict";
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanBladeGeometry = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function () {
  "use strict";

  function createBladeOutline({
    edgeRadiusMm = 36, hubRadiusMm = 22.5, tipRadiusMm = 57.5,
    edgeOffset = 40 * Math.PI / 180, leadingTipRadiusMm = 1, trailingTipRadiusMm = 5,
  } = {}) {
    const values = [edgeRadiusMm, hubRadiusMm, tipRadiusMm, edgeOffset, leadingTipRadiusMm, trailingTipRadiusMm];
    if (!values.every(value => Number.isFinite(value) && value > 0) || hubRadiusMm <= 1.5) {
      throw new RangeError("Blade dimensions must be finite and positive.");
    }
    const acos = value => {
      if (!Number.isFinite(value) || Math.abs(value) > 1 + 1e-12) {
        throw new RangeError("Blade circles do not intersect for these dimensions.");
      }
      return Math.acos(Math.max(-1, Math.min(1, value)));
    };
    const R = edgeRadiusMm;
    const rootRadiusMm = hubRadiusMm - 1.5;
    const leadAngle = 150 * Math.PI / 180;
    const polar = (radius, angle) => [radius * Math.cos(angle), radius * Math.sin(angle)];
    const lead = polar(R, leadAngle);
    const trail = polar(R, leadAngle - edgeOffset);
    const angleOf = (p, c = [0, 0]) => Math.atan2(p[1] - c[1], p[0] - c[0]);
    const onEdge = (center, radius) => polar(radius, angleOf(center) - acos(radius / (2 * R)));
    const filletCenter = (center, filletRadius, edgeDistance) => {
      const a = tipRadiusMm - filletRadius;
      const alpha = acos((a * a + R * R - edgeDistance * edgeDistance) / (2 * a * R));
      return polar(a, angleOf(center) - alpha);
    };
    const towards = (from, to, radius) => {
      const angle = angleOf(to, from);
      return [from[0] + radius * Math.cos(angle), from[1] + radius * Math.sin(angle)];
    };
    const points = [];
    const curves = [];
    const arc = (center, radius, from, to, steps, feature) => {
      const a0 = angleOf(from, center);
      const difference = angleOf(to, center) - a0;
      const sweep = Math.atan2(Math.sin(difference), Math.cos(difference));
      curves.push({ center: [center[0], -center[1]], radius, start: -a0, sweep: -sweep, feature });
      for (let i = 0; i <= steps; i += 1) {
        const p = polar(radius, a0 + sweep * i / steps);
        points.push([p[0] + center[0], p[1] + center[1]]);
      }
    };
    const leadFillet = filletCenter(lead, leadingTipRadiusMm, R + leadingTipRadiusMm);
    const trailFillet = filletCenter(trail, trailingTipRadiusMm, R - trailingTipRadiusMm);
    const leadRoot = onEdge(lead, rootRadiusMm);
    const leadEdgeTangent = towards(lead, leadFillet, R);
    const leadTipTangent = towards([0, 0], leadFillet, tipRadiusMm);
    const trailTipTangent = towards([0, 0], trailFillet, tipRadiusMm);
    const trailEdgeTangent = towards(trail, trailFillet, R);
    const trailRoot = onEdge(trail, rootRadiusMm);
    arc(lead, R, leadRoot, leadEdgeTangent, 48, "leading");
    arc(leadFillet, leadingTipRadiusMm, leadEdgeTangent, leadTipTangent, 8, "tip-leading");
    arc([0, 0], tipRadiusMm, leadTipTangent, trailTipTangent, 32, "tip");
    arc(trailFillet, trailingTipRadiusMm, trailTipTangent, trailEdgeTangent, 16, "tip-trailing");
    arc(trail, R, trailEdgeTangent, trailRoot, 48, "trailing");
    arc([0, 0], rootRadiusMm, trailRoot, leadRoot, 12, "root");
    const canvasPoints = points.map(([x, y]) => [x, -y]);
    return {
      path: canvasPoints.map(([x, y], i) => `${i ? "L" : "M"}${x.toFixed(3)} ${y.toFixed(3)}`).join(" ") + " Z",
      points: canvasPoints, curves, rootRadiusMm, hubRadiusMm, tipRadiusMm,
      leadCenter: [lead[0], -lead[1]],
      shadeReach: Math.max(...points.map(p => Math.hypot(p[0] - lead[0], p[1] - lead[1]))),
    };
  }

  function radialSection(outline, radiusMm) {
    if (!Number.isFinite(radiusMm)) throw new RangeError("Section radius must be finite.");
    if (radiusMm < outline.rootRadiusMm || radiusMm > outline.tipRadiusMm) return null;
    const angles = [];
    for (const curve of outline.curves) {
      const [x, y] = curve.center;
      const d = Math.hypot(x, y);
      if (d < 1e-12) {
        if (radiusMm === curve.radius) {
          angles.push(curve.start, curve.start + curve.sweep);
        }
        continue;
      }
      const cosine = (radiusMm * radiusMm + d * d - curve.radius * curve.radius) / (2 * radiusMm * d);
      if (Math.abs(cosine) > 1 + 1e-12) continue;
      const alpha = Math.acos(Math.max(-1, Math.min(1, cosine)));
      const phi = Math.atan2(y, x);
      for (const theta of [phi - alpha, phi + alpha]) {
        const px = radiusMm * Math.cos(theta) - x;
        const py = radiusMm * Math.sin(theta) - y;
        const angle = Math.atan2(py, px);
        const relative = Math.atan2(Math.sin(angle - curve.start), Math.cos(angle - curve.start));
        if (relative / curve.sweep >= -1e-8 && relative / curve.sweep <= 1 + 1e-8) {
          angles.push(theta);
        }
      }
    }
    const unique = angles.sort((a, b) => a - b).filter((angle, index, list) => index === 0 || angle - list[index - 1] > 1e-7);
    if (unique.length !== 2 || unique[1] - unique[0] <= 1e-9) {
      throw new RangeError(`Unsupported blade section at ${radiusMm} mm: ${unique.length} boundaries.`);
    }
    return { leading: unique[0], trailing: unique[1] };
  }

  return { createBladeOutline, radialSection };
});
