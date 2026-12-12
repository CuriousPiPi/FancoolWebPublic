(function (root, factory) {
  "use strict";
  const defaults = typeof module === "object" && module.exports
    ? require("./fan-game-demo-catalog.js") : root.FanGameDemoCatalog;
  const api = factory(defaults);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanGameV2Config = api;
})(typeof self !== "undefined" ? self : typeof window !== "undefined" ? window : null, function (defaults) {
  "use strict";

  const limits = {
    referenceDepthMm: { min: 0, max: 30 },
    fingerRadiusMm: { min: 2, max: 15 },
    fingerLengthMm: { min: 20, max: 100 },
    bladeThicknessMm: { min: .1, max: 4 },
    injuryBufferMm: { min: .1, max: 20 },
    bruisePressure: { min: .1, max: 10000 },
    cutPressure: { min: .2, max: 20000 },
    injuryProtectionMs: { min: 0, max: 250 },
    sliceStrength: { min: 0, max: 5 },
    cutSharpness: { min: 1, max: 20 },
    cutSharpnessLengthMm: { min: .5, max: 40 },
    hubFilletMm: { min: 0, max: 10 },
    frameFilletMm: { min: 0, max: 10 },
    maxPressForce: { min: .1, max: 20 },
    maxHorizontalForce: { min: .1, max: 20 },
    horizontalStiffness: { min: 10, max: 5000 },
    horizontalDamping: { min: 0, max: 100 },
    maxHorizontalTravelMm: { min: .1, max: 100 },
    fallDamping: { min: 0, max: 50 },
    frameLift: { min: 0, max: 3 },
    frameEscapeDistanceMm: { min: .1, max: 100 },
    frameMaxDropMm: { min: 0, max: 30 },
    frameOutsideMaxDropMm: { min: 0, max: 30 },
    hubLift: { min: 0, max: 3 },
    leadingFriction: { min: 0, max: 2 },
    leadingLateralFriction: { min: 0, max: 2 },
    tipLateralFriction: { min: 0, max: 5 },
    bladeFloorMm: { min: 0, max: 20 },
    frameFloorMm: { min: 0, max: 20 },
    hubFloorMm: { min: 0, max: 20 },
    padMassGrams: { min: .01, max: 100 },
    padStiffness: { min: 100, max: 5000 },
    padDamping: { min: 0, max: 10 },
    padTravelMm: { min: .1, max: 10 },
    contactStiffness: { min: 100, max: 100000 },
    contactDamping: { min: 0, max: 100 },
    bladeCompressionDepthMm: { min: .01, max: 10 },
    gearFrictionWearPerJ: { min: 0, max: 10000 },
    gearImpactPressureThreshold: { min: 0, max: 10000, initial: defaults.gearWear.pressureThresholdMpa },
    gearImpactWearPerMpaSecond: { min: 0, max: 10000 },
    gearSustainedWearPerMpaSecond: { min: 0, max: 10000 },
    bearingImpactImpulseThreshold: { min: 0, max: 10 },
    bearingImpactTurnsPerNs: { min: 0, max: 1000000 },
    bearingTiltImpulseThreshold: { min: 0, max: 1 },
    bearingTiltTurnsPerNms: { min: 0, max: 10000000 },
    bearingDamageTiltThreshold: { min: 0, max: 1 },
  };
  const settings = Object.freeze(Object.fromEntries(Object.entries(limits).map(([key, spec]) =>
    [key, { ...spec, initial: spec.initial ?? defaults.physics[key] }])));
  const flags = Object.freeze({ frameEntryOnly: defaults.physics.frameEntryOnly,
    frameDistanceRelease: defaults.physics.frameDistanceRelease,
    tipInjuryExemption: defaults.physics.tipInjuryExemption });
  const physxSettings = Object.freeze({
    fingerMassGrams: { min: 1, max: 1000, initial: defaults.physicsProfiles.physx.fingerMassGrams },
    padDamping: { min: 0, max: 40, initial: defaults.physicsProfiles.physx.padDamping },
    framePressureWeight: { min: 0, max: 1, initial: defaults.physicsProfiles.physx.framePressureWeight },
    frameWallFriction: { min: 0, max: 2, initial: defaults.physicsProfiles.physx.frameWallFriction },
    softLimitDepthMm: { min: -30, max: 30, initial: defaults.physicsProfiles.physx.softLimitDepthMm },
    softLimitStiffness: { min: 0, max: 5000, initial: defaults.physicsProfiles.physx.softLimitStiffness },
    softLimitDamping: { min: 0, max: 100, initial: defaults.physicsProfiles.physx.softLimitDamping },
  });
  const physxDefaults = Object.freeze({ ...defaults.physicsProfiles.physx });

  function resolve(values = {}) {
    if (!values || typeof values !== "object" || Array.isArray(values)) {
      throw new TypeError("新版物理参数无效。");
    }
    const numbers = Object.fromEntries(Object.entries(settings).map(([key, spec]) => {
      const value = values[key] === undefined ? spec.initial : values[key];
      const range = physxSettings[key] || spec;
      if (!Number.isFinite(value) || value < range.min || value > range.max) {
        throw new RangeError(`新版物理参数 ${key} 超出范围。`);
      }
      return [key, value];
    }));
    for (const [key, spec] of Object.entries(physxSettings)) {
      if (values[key] === undefined) continue;
      if (!Number.isFinite(values[key]) || values[key] < spec.min || values[key] > spec.max) {
        throw new RangeError(`实验物理参数 ${key} 超出范围。`);
      }
      numbers[key] = values[key];
    }
    const resolved = { ...numbers, ...Object.fromEntries(Object.entries(flags).map(([key, initial]) => {
      const value = values[key] === undefined ? initial : values[key];
      if (typeof value !== "boolean") throw new TypeError(`新版物理开关 ${key} 无效。`);
      return [key, value];
    })) };
    if (resolved.frameEntryOnly && resolved.frameDistanceRelease) {
      throw new RangeError("扇框模式不能同时启用。");
    }
    if (resolved.cutPressure <= resolved.bruisePressure) {
      throw new RangeError("切伤压强阈值必须高于撞伤阈值。");
    }
    if (resolved.fingerMassGrams !== undefined && resolved.fingerMassGrams <= resolved.padMassGrams) {
      throw new RangeError("手指总质量必须大于指腹质量。");
    }
    if (resolved.fingerMassGrams !== undefined && resolved.fingerLengthMm < 2 * resolved.padTravelMm + 1) {
      throw new RangeError("手指轴段长度至少为两倍指腹行程加 1 mm 圆柱重叠余量。");
    }
    return resolved;
  }

  function validMotorThermal(t) {
    return Boolean(t && Number.isFinite(t.ambientC) && t.ambientC >= -273.15
      && Number.isFinite(t.ratedRiseC) && t.ratedRiseC > 0
      && Number.isFinite(t.ambientC + t.ratedRiseC)
      && Number.isFinite(t.ratedEfficiency) && t.ratedEfficiency > 0 && t.ratedEfficiency < 1
      && Number.isFinite(t.copperLossFraction) && t.copperLossFraction >= 0 && t.copperLossFraction <= 1
      && Number.isFinite(t.coolingSpeedFactor) && t.coolingSpeedFactor >= 0 && t.coolingSpeedFactor <= 1
      && Number.isFinite(t.heatCapacity) && t.heatCapacity > 0
      && Number.isFinite(t.heatTorqueLimit) && t.heatTorqueLimit > 0
      && Number.isFinite(t.protectionStartC) && t.protectionStartC > t.ambientC + t.ratedRiseC
      && Number.isFinite(t.protectionFullC) && t.protectionFullC > t.protectionStartC
      && Number.isFinite(t.minimumTorqueFraction) && t.minimumTorqueFraction > 0 && t.minimumTorqueFraction <= 1
      && Number.isFinite(t.protectionExponent) && t.protectionExponent > 0);
  }

  return { settings, physxSettings, physxDefaults, flags, resolve, validMotorThermal };
});
