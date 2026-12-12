(function (root, factory) {
  "use strict";
  const dependencies = typeof module === "object" && module.exports ? {
    physics: require("./fan-physics-v2-shared.js"),
    lite: require("./fan-physics-v2-lite.js"),
    aero: require("./fan-aerodynamics.js"),
    damage: require("./fan-damage-v2.js"),
    equipment: require("./fan-equipment-v2.js"),
    catalog: require("./fan-game-demo-catalog.js"),
    config: require("./fan-game-v2-config.js"),
  } : {
    physics: root.FanPhysicsV2Shared, lite: root.FanPhysicsV2Lite, aero: root.FanAerodynamics,
    damage: root.FanDamageV2, equipment: root.FanEquipmentV2, catalog: root.FanGameDemoCatalog,
    config: root.FanGameV2Config,
  };
  const api = factory(dependencies);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanGameV2Core = api;
})(typeof self !== "undefined" ? self : typeof window !== "undefined" ? window : null, function (dependencies) {
  "use strict";

  const { physics, lite, aero, damage, equipment, catalog: defaultCatalog, config } = dependencies;
  const OPTIONS = Object.freeze({
    fingerPoseModel: "vertical", collectContactLoads: true,
  });
  const BEARING_SUPPORT_DEPTH = .020;

  function heatTorque(torque, limit) {
    return limit * Math.tanh(torque / limit);
  }

  function fingerAt(x, y, z, settings) {
    return physics.makeFinger({ root: [x, y, z], axis: [0, 0, 1],
      length: settings.fingerLengthMm / 1000, radius: settings.fingerRadiusMm / 1000 });
  }

  function impactSounds(events) {
    const hits = [];
    for (const event of events) {
      if (event.type !== "impact") continue;
      const byBlade = new Map();
      for (const contact of event.contacts) {
        if (!Number.isInteger(contact.bladeIndex) || !contact.newImpact || !(contact.normalImpulse > 0)) continue;
        const hit = byBlade.get(contact.bladeIndex) || { time: event.startTime, blade: contact.bladeIndex,
          impulse: 0, speed: 0 };
        hit.impulse += contact.normalImpulse;
        hit.speed = Math.max(hit.speed, contact.relativeSpeedBefore);
        byBlade.set(contact.bladeIndex, hit);
      }
      hits.push(...byBlade.values());
    }
    return hits;
  }

  function contactSeconds(events) {
    return events.reduce((duration, event) => duration + (event.type === "persistent"
      && event.contacts.some(contact => contact.normalImpulse > 0) ? event.endTime - event.startTime : 0), 0);
  }

  function contactSummary(result) {
    const bodies = new Set();
    let maxConcurrent = 0, normalImpulse = 0, verticalImpulse = 0;
    for (const event of result.contactLoads) {
      const group = new Set();
      for (const contact of event.contacts) {
        if (!(contact.normalImpulse > 0)) continue;
        const body = contact.bladeIndex === null ? "hub" : contact.bladeIndex;
        bodies.add(body); group.add(body);
        normalImpulse += contact.normalImpulse;
        verticalImpulse += contact.normal[2] * contact.normalImpulse;
      }
      maxConcurrent = Math.max(maxConcurrent, group.size);
    }
    const state = result.state, pad = state.pad;
    return { bodies: [...bodies], maxConcurrent, frameAtEnd: state.activeBodies.includes("frame"),
      normalImpulse, verticalImpulse, driveZ: state.driveForce?.[2],
      padOffset: pad?.offset, padVelocity: pad?.velocity,
      tipVelocityZ: state.rootVelocity[2] + (pad ? pad.velocity : 0) };
  }
  // Average horizontal force the finger applies to the rotor (blades and hub) over one step.
  function horizontalForce(events, dt) {
    let x = 0, y = 0;
    for (const event of events) {
      for (const contact of event.contacts) {
        x += contact.normal[0] * contact.normalImpulse + contact.tangentImpulse[0];
        y += contact.normal[1] * contact.normalImpulse + contact.tangentImpulse[1];
      }
    }
    return Math.hypot(x, y) / dt;
  }

  function rotorContactTorque(events, dt) {
    let torque = 0;
    for (const event of events) for (const contact of event.contacts) {
      if (contact.bladeIndex === "frame") continue;
      const x = contact.normal[0] * contact.normalImpulse + contact.tangentImpulse[0];
      const y = contact.normal[1] * contact.normalImpulse + contact.tangentImpulse[1];
      torque += contact.point[0] * y - contact.point[1] * x;
    }
    return torque / dt;
  }

  function bearingImpactGroups(events, impactOnly = true) {
    const groups = new Map();
    for (const event of events) {
      if (impactOnly && event.type !== "impact") continue;
      let group = groups.get(event.startTime);
      if (!group) {
        group = { impulse: [0, 0, 0], tilt: [0, 0] };
        groups.set(event.startTime, group);
      }
      for (const contact of event.contacts) {
        if (impactOnly && !contact.newImpact || contact.bladeIndex === "frame") continue;
        if (!Array.isArray(contact.normal) || !Array.isArray(contact.tangentImpulse)
          || !Array.isArray(contact.point) || [contact.normal, contact.tangentImpulse, contact.point]
            .some(vector => vector.length !== 3 || !vector.every(Number.isFinite))
          || !Number.isFinite(contact.normalImpulse) || contact.normalImpulse < 0) {
          throw new RangeError("轴承撞击载荷无效。");
        }
        const impulse = contact.normal.map((value, i) => value * contact.normalImpulse + contact.tangentImpulse[i]);
        const [x, y, depth] = contact.point;
        const z = depth - BEARING_SUPPORT_DEPTH;
        for (let i = 0; i < 3; i += 1) group.impulse[i] += impulse[i];
        group.tilt[0] += y * impulse[2] - z * impulse[1];
        group.tilt[1] += z * impulse[0] - x * impulse[2];
      }
    }
    return [...groups.values()];
  }

  function bearingTurnsFromGroups(groups, settings) {
    let turns = 0;
    for (const group of groups.values()) {
      turns += Math.max(0, Math.hypot(...group.impulse) - settings.bearingImpactImpulseThreshold)
        * settings.bearingImpactTurnsPerNs;
      turns += Math.max(0, Math.hypot(...group.tilt) - settings.bearingTiltImpulseThreshold)
        * settings.bearingTiltTurnsPerNms;
    }
    if (!Number.isFinite(turns)) throw new RangeError("轴承撞击磨损无效。");
    return turns;
  }

  function bearingImpactTurns(events, settings) {
    return bearingTurnsFromGroups(bearingImpactGroups(events), settings);
  }

  function bearingDamageFromGroups(groups, settings, bearing, wearMultiplier, random) {
    const threshold = settings.bearingDamageTiltThreshold;
    const baseProbability = bearing.impactDamageProbability * wearMultiplier;
    return groups.some(group => {
      const tilt = Math.hypot(...group.tilt);
      if (tilt <= threshold) return false;
      const probability = baseProbability === 0 ? 0
        : threshold === 0 ? 1 : Math.min(1, baseProbability * (tilt / threshold));
      return random() < probability;
    });
  }

  function bearingImpactDamage(events, settings, bearing, wearMultiplier, random = Math.random) {
    return bearingDamageFromGroups(bearingImpactGroups(events), settings, bearing, wearMultiplier, random);
  }

  function create(overrides = {}) {
    const lite = overrides.lite || dependencies.lite;
    if (!physics || !lite || !aero || !damage || !equipment || !defaultCatalog || !config) {
      throw new Error("新版游戏物理模块未全部加载。");
    }
    let scene, liteScene, airTable, sceneKey = "", liteKey = "", fingerKey = "";
    let damageKey = "", damageModel = null;
    let motorKey = null, motorSettings = null;
    function configure(settings) {
      const nextScene = String(settings.bladeThicknessMm);
      const nextLite = JSON.stringify([nextScene, settings.hubFilletMm, settings.frameFilletMm]);
      const nextFinger = JSON.stringify([settings.fingerLengthMm, settings.fingerRadiusMm]);
      const changed = Boolean(scene) && (nextLite !== liteKey || nextFinger !== fingerKey);
      if (nextScene !== sceneKey) {
        scene = physics.createBaseScene({ bladeThicknessMm: settings.bladeThicknessMm,
          frameEnabled: true });
        airTable = aero.buildTable(scene, aero.defaultCalibration());
        damageKey = "";
        sceneKey = nextScene;
      }
      if (nextLite !== liteKey) {
        liteScene = lite.createScene(scene, { hubFillet: settings.hubFilletMm / 1000,
          frameFillet: settings.frameFilletMm / 1000 });
        liteKey = nextLite;
      }
      fingerKey = nextFinger;
      return changed;
    }
    configure(config.resolve());
    function modelFor(gear, settings) {
      const parameters = { ...gear.damage, tipInjuryExemption: settings.tipInjuryExemption,
        injuryMode: "pressure", pressure: {
        bruise: settings.bruisePressure, cut: settings.cutPressure, buffer: settings.injuryBufferMm / 1000,
        gearBuffer: gear.cushionMm / 1000, sharpness: settings.cutSharpness,
        sharpnessLength: settings.cutSharpnessLengthMm / 1000, slicing: settings.sliceStrength,
        injuryProtectionMs: settings.injuryProtectionMs,
        gearWearThreshold: settings.gearImpactPressureThreshold,
      } };
      const key = JSON.stringify(parameters);
      if (key !== damageKey) {
        damageModel = damage.createModel(scene, parameters);
        damageKey = key;
      }
      return damageModel;
    }
    function inspectMotor(job) {
      const baseCatalog = job.catalog || defaultCatalog;
      const catalog = { ...baseCatalog, tuning: { ...baseCatalog.tuning, ...job.tuning } };
      const tuned = config.resolve({ gearImpactPressureThreshold: catalog.gearWear.pressureThresholdMpa,
        ...job.tuning.physics });
      const gear = equipment.resolve(catalog, job.campaign, { bladeCount: scene.config.bladeCount,
        missingCount: job.missing.length, baseBladeFriction: job.tuning.bladeFriction,
        baseHubFriction: catalog.tuning.hubFriction, baseLeadingFriction: tuned.leadingFriction });
      configure({ ...tuned, fingerRadiusMm: tuned.fingerRadiusMm + gear.cushionMm,
        padTravelMm: tuned.padTravelMm + gear.cushionMm });
      const target = job.motor.targetOmega, maxTorque = job.motor.maxTorque;
      if (!Number.isFinite(target) || target <= 0 || !Number.isFinite(maxTorque) || maxTorque <= 0) {
        throw new RangeError("电机目标转速和最大扭矩必须为正有限数。");
      }
      const drag = aero.coefficient(airTable, -target, scene.config.bladeCount - job.missing.length);
      const resistance = gear.physics.bearingTorque + gear.physics.bearingLinearDrag * target + drag * target * target;
      if (!Number.isFinite(resistance)) throw new RangeError("电机负载无效。");
      return { resistance, stalled: gear.physics.bearingTorque >= maxTorque };
    }
    function run(job) {
      if (!job || !Array.isArray(job.steps) || !Array.isArray(job.missing) || !job.campaign || !job.tuning) {
        throw new TypeError("新版游戏物理任务不完整。");
      }
      if (job.rotorLocked !== undefined && typeof job.rotorLocked !== "boolean") {
        throw new TypeError("叶轮锁定状态无效。");
      }
      if (job.rotorLocked && job.motor) throw new RangeError("测量模式不能同时开启电机。");
      // Production passes the server catalog; the standalone demo falls back to the bundled one.
      const baseCatalog = job.catalog || defaultCatalog;
      const catalog = { ...baseCatalog, tuning: { ...baseCatalog.tuning, ...job.tuning } };
      const tuned = config.resolve({ gearImpactPressureThreshold: catalog.gearWear.pressureThresholdMpa,
        ...job.tuning.physics });
      // Hand cushioning is fixed for the batch; a change between batches is a finger-geometry change.
      const batchGear = equipment.resolve(catalog, job.campaign, { bladeCount: scene.config.bladeCount });
      const cushion = batchGear.cushionMm;
      const settings = { ...tuned, fingerRadiusMm: tuned.fingerRadiusMm + cushion,
        padTravelMm: tuned.padTravelMm + cushion };
      const geometryChanged = configure(settings);
      const surfaceZ = -(settings.fingerLengthMm + settings.fingerRadiusMm) / 1000;
      const safeZ = surfaceZ - .01;
      let state = job.state, damageState = job.damageState || damage.createState();
      let motorState = job.motorState ? { ...job.motorState } : null;
      let campaign = job.campaign, missing = [...job.missing];
      let fingerCount = campaign.fingerCount === undefined ? 10 : campaign.fingerCount;
      let bruised = campaign.bruised === true;
      if (!Number.isSafeInteger(fingerCount) || fingerCount < 0) {
        throw new RangeError("剩余手指数无效。");
      }
      if (!state) {
        state = physics.makePhysicsState({ finger: fingerAt(0, 0, safeZ, settings),
          angle: job.angle, omega: job.omega });
      } else if (geometryChanged) {
        const point = state.pose.finger.root;
        state = physics.makePhysicsState({ finger: fingerAt(point[0], point[1], safeZ, settings),
          angle: state.pose.angle, omega: state.omega, time: state.time });
        damageState = { ...damageState, impactWindows: [], cutWindows: [], pressureRegions: [], rootResponses: [] };
      } else if (job.resetContact) {
        const point = state.pose.finger.root;
        state = physics.restartFinger(state, fingerAt(point[0], point[1], safeZ, settings));
        damageState = { ...damageState, impactWindows: [], cutWindows: [], pressureRegions: [] };
      }
      const records = [];
      const frameDuration = job.steps.reduce((sum, step) => sum + step.dt, 0);
      if (job.injuryCutoff !== undefined && job.injuryCutoff !== null
        && (!Number.isFinite(job.injuryCutoff) || !Number.isFinite(job.frameEndTime))) {
        throw new RangeError("伤害结算截止时间无效。");
      }
      const injuryCutoff = job.injuryCutoff === undefined || job.injuryCutoff === null ? null
        : state.time + job.injuryCutoff - (job.frameEndTime - frameDuration);
      let lockedContactCleared = false;
      if (!job.motor) { motorKey = null; motorSettings = null; }
      if (!job.motor || !job.motor.thermal) motorState = null;
      let motorRemainingTime = job.steps.reduce((sum, step) => sum + step.dt, 0);
      for (let stepIndex = 0; stepIndex < job.steps.length; stepIndex += 1) {
        const step = job.steps[stepIndex];
        if (!(step.dt > 0) || !Number.isFinite(step.dt) || !Array.isArray(step.root)
          || step.root.length !== 2 || !step.root.every(Number.isFinite)
          || typeof step.held !== "boolean" || !(step.targetSpeed >= 0) || !Number.isFinite(step.targetSpeed)) {
          throw new RangeError("新版游戏物理输入无效。");
        }
        if (step.pressForce !== undefined && (!Number.isFinite(step.pressForce) || !(step.pressForce > 0))) {
          throw new RangeError("新版游戏下压力无效。");
        }
        if (step.rootAverage !== undefined && (!Array.isArray(step.rootAverage)
          || step.rootAverage.length !== 2 || !step.rootAverage.every(Number.isFinite))) {
          throw new RangeError("新版游戏轨迹平均位置无效。");
        }
        const held = step.held && fingerCount > 0;
        const locked = fingerCount === 0;
        if (locked && !lockedContactCleared) {
          const point = state.pose.finger.root;
          state = physics.restartFinger(state, fingerAt(point[0], point[1], safeZ, settings));
          damageState = { ...damageState, pressureRegions: [], impactWindows: [], cutWindows: [] };
          lockedContactCleared = true;
        }
        const pressForce = step.pressForce === undefined ? settings.maxPressForce
          : Math.min(settings.maxPressForce, step.pressForce);
        if (step.fingerStart && !locked) {
          if (!Number.isFinite(step.fingerStart.x) || !Number.isFinite(step.fingerStart.y)
            || typeof step.fingerStart.discontinuity !== "boolean") {
            throw new RangeError("新版游戏手指起点无效。");
          }
          if (step.fingerStart.discontinuity && held) {
            // Correct the input velocity without moving the physical finger through obstacles.
            state = { ...state, targetTrack: { root: [step.fingerStart.x, step.fingerStart.y], velocity: [0, 0] } };
          } else {
            const startZ = held ? surfaceZ : safeZ;
            state = physics.restartFinger(state, fingerAt(step.fingerStart.x, step.fingerStart.y,
              startZ, settings));
            damageState = { ...damageState, impactWindows: [], cutWindows: [], pressureRegions: [],
              ...(held ? { gestureId: (damageState.gestureId || 0) + 1, cutLatched: false, injury: null } : {}) };
          }
        }
        const gear = equipment.resolve(catalog, campaign, { bladeCount: scene.config.bladeCount,
          missingCount: missing.length, baseBladeFriction: job.tuning.bladeFriction,
          baseHubFriction: catalog.tuning.hubFriction, baseLeadingFriction: settings.leadingFriction });
        const nextMotorKey = job.motor && JSON.stringify([job.motor.targetOmega, job.motor.maxTorque, job.motor.generation]);
        if (job.motor && job.motor.thermal && (!motorState || motorState.key !== nextMotorKey)) {
          const target = job.motor.targetOmega, maxTorque = job.motor.maxTorque;
          const thermal = job.motor.thermal;
          if (!Number.isFinite(target) || target <= 0 || !Number.isFinite(maxTorque) || maxTorque <= 0
            || !config.validMotorThermal(thermal)) {
            throw new RangeError("电机热保护参数无效。");
          }
          const drag = aero.coefficient(airTable, -target, scene.config.bladeCount - missing.length);
          const resistance = gear.physics.bearingTorque + gear.physics.bearingLinearDrag * target
            + drag * target * target;
          const power = resistance * target;
          const ratedLoss = power * ((1 - thermal.ratedEfficiency) / thermal.ratedEfficiency);
          const ratedHeatTorque = heatTorque(resistance, thermal.heatTorqueLimit);
          const cooling = ratedLoss / thermal.ratedRiseC;
          if (!Number.isFinite(power) || resistance <= 0 || resistance > maxTorque
            || !Number.isFinite(ratedLoss) || ratedLoss <= 0 || !Number.isFinite(ratedHeatTorque)
            || ratedHeatTorque <= 0 || !Number.isFinite(cooling) || cooling <= 0) {
            throw new RangeError("电机负载或热保护标定无效。");
          }
          motorState = { key: nextMotorKey, power, maxTorque, cooling, ratedLoss, ratedHeatTorque,
            temperature: thermal.ambientC + thermal.ratedRiseC };
        }
        if (job.motor && !job.motor.thermal && nextMotorKey !== motorKey) {
          const target = job.motor.targetOmega, maxTorque = job.motor.maxTorque;
          if (!Number.isFinite(target) || target <= 0 || !Number.isFinite(maxTorque) || maxTorque <= 0) {
            throw new RangeError("电机目标转速和最大扭矩必须为正有限数。");
          }
          const drag = aero.coefficient(airTable, -target, scene.config.bladeCount - missing.length);
          const resistance = gear.physics.bearingTorque + gear.physics.bearingLinearDrag * target
            + drag * target * target;
          const power = resistance * target;
          if (!Number.isFinite(power) || resistance > maxTorque) {
            throw new RangeError("电机最大扭矩不足以维持目标转速。");
          }
          motorSettings = { power, maxTorque };
          motorKey = nextMotorKey;
        }
        let currentMotor = job.motor && job.motor.thermal ? null : motorSettings;
        if (job.motor && job.motor.thermal) {
          const thermal = job.motor.thermal;
          if (!config.validMotorThermal(thermal) || !motorState
            || !Number.isFinite(motorState.power) || motorState.power <= 0
            || motorState.maxTorque !== job.motor.maxTorque || !Number.isFinite(motorState.cooling)
            || motorState.cooling <= 0 || !Number.isFinite(motorState.temperature)
            || motorState.temperature < thermal.ambientC
            || !Number.isFinite(motorState.ratedLoss) || motorState.ratedLoss <= 0
            || !Number.isFinite(motorState.ratedHeatTorque) || motorState.ratedHeatTorque <= 0
            || job.motor.thermalStart !== null && !Number.isFinite(job.motor.thermalStart)
            || !Number.isFinite(job.motor.frameEndTime)) {
            throw new RangeError("电机热状态无效。");
          }
          const protection = Math.max(0, Math.min(1,
            (motorState.temperature - thermal.protectionStartC)
              / (thermal.protectionFullC - thermal.protectionStartC)));
          const fraction = thermal.minimumTorqueFraction
            + (1 - thermal.minimumTorqueFraction) * (1 - protection) ** thermal.protectionExponent;
          currentMotor = { power: motorState.power, maxTorque: motorState.maxTorque * fraction };
        } else if (job.motor && job.motor.duration !== undefined) {
          if (!Number.isFinite(job.motor.duration) || job.motor.duration <= 0
            || !Number.isFinite(job.motor.remaining) || job.motor.remaining < 0 || job.motor.remaining > 1
            || !Number.isFinite(job.motor.elapsed) || job.motor.elapsed < 0) {
            throw new RangeError("电机功率衰减参数无效。");
          }
          const motorElapsed = Math.max(0, job.motor.elapsed - motorRemainingTime);
          const factor = 1 - (1 - job.motor.remaining) * Math.min(1, motorElapsed / job.motor.duration);
          currentMotor = factor > 0 ? { power: motorSettings.power * factor,
            maxTorque: motorSettings.maxTorque * factor } : null;
        }
        motorRemainingTime -= step.dt;
        const options = { ...OPTIONS, ...gear.physics, missing, motor: currentMotor, rotorLocked: job.rotorLocked === true,
          ...(job.loadDiagnostics === true ? { loadDiagnostics: true } : {}),
          ...(job.fingerSideView === true && stepIndex === job.steps.length - 1 ? { fingerSideView: true } : {}),
          rootStiffness: settings.horizontalStiffness, rootDamping: settings.horizontalDamping,
          rootVerticalDamping: settings.fallDamping, maxDriveForce: settings.maxHorizontalForce,
          ...(!locked && step.rootAverage ? { rootAverage: step.rootAverage } : {}),
          maxPressForce: pressForce, maxHorizontalTravel: settings.maxHorizontalTravelMm / 1000,
          maxAvailablePressForce: settings.maxPressForce, fingerHeld: held && !locked,
          ...(settings.framePressureWeight === undefined ? {} : { framePressureWeight: settings.framePressureWeight }),
          ...(settings.frameWallFriction === undefined ? {} : { frameWallFriction: settings.frameWallFriction }),
          ...(settings.softLimitDepthMm === undefined ? {} : { softLimitDepth: settings.softLimitDepthMm / 1000 }),
          ...(settings.softLimitStiffness === undefined ? {} : { softLimitStiffness: settings.softLimitStiffness }),
          ...(settings.softLimitDamping === undefined ? {} : { softLimitDamping: settings.softLimitDamping }),
          frameLift: settings.frameLift, hubLift: settings.hubLift, frameEntryOnly: settings.frameEntryOnly,
          frameDistanceRelease: settings.frameDistanceRelease,
          frameEscapeDistance: settings.frameEscapeDistanceMm / 1000, frameMaxDrop: settings.frameMaxDropMm / 1000,
          frameOutsideMaxDrop: settings.frameOutsideMaxDropMm / 1000,
          depthFloor: { blade: settings.bladeFloorMm / 1000, frame: settings.frameFloorMm / 1000,
            hub: settings.hubFloorMm / 1000 },
          padMass: settings.padMassGrams / 1000, padStiffness: settings.padStiffness,
          ...(settings.fingerMassGrams === undefined ? {} : { fingerMass: settings.fingerMassGrams / 1000 }),
          padDamping: settings.padDamping, padTravel: settings.padTravelMm / 1000,
          leadingFriction: settings.leadingFriction, leadingStaticFriction: settings.leadingFriction,
          leadingLateralFriction: settings.leadingLateralFriction,
          leadingLateralStaticFriction: settings.leadingLateralFriction,
          tipLateralFriction: settings.tipLateralFriction,
          tipLateralStaticFriction: settings.tipLateralFriction,
          bladeCompressionDepth: settings.bladeCompressionDepthMm / 1000,
          contactStiffness: settings.contactStiffness, contactDamping: settings.contactDamping,
          coggingStrength: catalog.tuning.coggingStrength,
          // The gear layer matches the batch finger geometry, so it follows the batch gear too.
          gearThickness: cushion / 1000, gearEquipped: batchGear.gearEquipped,
          airDrag: omega => aero.coefficient(airTable, omega, scene.config.bladeCount - missing.length) };
        const startTime = state.time, startAngle = state.pose.angle;
        const target = locked ? state.pose.finger.root : step.root;
        state = { ...state, targetRoot: [target[0], target[1],
          held ? surfaceZ + settings.referenceDepthMm / 1000 : safeZ], targetAxis: [0, 0, 1] };
        const result = lite.stepPhysics(liteScene, state, step.dt, options);
        if (result.status !== "advanced") {
          let profile, profileReplay;
          if (job.debug) {
            profile = {};
            const replay = lite.stepPhysics(liteScene, state, step.dt, { ...options, profile });
            if (replay.status !== result.status || replay.reason !== result.reason || replay.substeps !== result.substeps) {
              profileReplay = { status: replay.status, reason: replay.reason, substeps: replay.substeps };
            }
          }
          return { status: "paused", reason: result.reason || "未知接触状态",
            ...(job.debug ? { diagnostic: { stage: "stepPhysics", stepIndex, step, settings,
              state, damageState, campaign, missing, profile, ...(profileReplay ? { profileReplay } : {}),
              solver: { reason: result.reason, substeps: result.substeps, query: result.query,
                sweep: result.sweep } } } : {}) };
        }
        if (motorState) {
          const end = job.motor.frameEndTime - motorRemainingTime;
          const activeDt = job.motor.thermalStart === null ? 0
            : Math.max(0, Math.min(step.dt, end - job.motor.thermalStart));
          const thermal = job.motor.thermal;
          const torque = lite.motorTorque(currentMotor, state.omega);
          const ratio = heatTorque(torque, thermal.heatTorqueLimit) / motorState.ratedHeatTorque;
          const heat = motorState.ratedLoss * (thermal.copperLossFraction === 0 ? 1
            : 1 - thermal.copperLossFraction + thermal.copperLossFraction * ratio ** 2);
          const speedFraction = Math.min(1, Math.abs(state.omega) / job.motor.targetOmega);
          const cooling = motorState.cooling * (1 - thermal.coolingSpeedFactor * (1 - speedFraction));
          const decay = cooling / thermal.heatCapacity;
          const rate = (heat - cooling * (motorState.temperature - thermal.ambientC)) / thermal.heatCapacity;
          const duration = decay > 0 ? -Math.expm1(-decay * activeDt) / decay : activeDt;
          const temperature = motorState.temperature + rate * duration;
          if (!Number.isFinite(temperature)) throw new RangeError("电机发热计算无效。");
          motorState.temperature = Math.max(thermal.ambientC, temperature);
        }
        const damageModel = modelFor(gear, settings);
        const outcome = damage.advance(damageModel, damageState, result, missing, job.loadDiagnostics === true,
          injuryCutoff);
        const lostGestures = new Set();
        outcome.injuries = outcome.injuries.flatMap(injury => {
          const gestureId = injury.gestureId === undefined ? damageState.gestureId || 0 : injury.gestureId;
          if (lostGestures.has(gestureId) || fingerCount === 0) return [];
          injury = { ...injury, wasBruised: bruised };
          // A fresh impact on a still-bruised finger costs that finger, like a cut.
          if (injury.reason === "impact" && bruised) injury = { ...injury, reason: "repeat-impact" };
          if (injury.reason === "impact") bruised = true;
          else {
            fingerCount = Math.max(0, fingerCount - 1);
            bruised = false;
            lostGestures.add(gestureId);
          }
          return [injury];
        });
        if (lostGestures.size) {
          outcome.state = { ...outcome.state,
            cutLatched: outcome.state.cutLatched || lostGestures.has(outcome.state.gestureId || 0),
            cutGestures: [...new Set([...(outcome.state.cutGestures || []), ...lostGestures])] };
        }
        let nextState = result.state;
        if (outcome.fractures.length) {
          const fractured = new Set(outcome.fractures.map(item => item.index));
          const nextMissing = [...new Set([...missing, ...fractured])];
          nextState = { ...nextState,
            activeBodies: nextState.activeBodies.filter(body => !fractured.has(body)),
            recontactBodies: nextState.recontactBodies.filter(body => !fractured.has(body)),
            contactGaps: nextState.contactGaps.filter(item => !fractured.has(item.body)) };
          // Removing blades only removes contacts from a query that already passed, so no re-check.
          missing = nextMissing;
        }
        let nextCampaign = equipment.advance(catalog, campaign, result, {
          startTime, startAngle, duration: step.dt, held, targetSpeed: held ? step.targetSpeed : 0,
          frictionWearPerJ: settings.gearFrictionWearPerJ, gearPressureExposure: outcome.gearPressureExposure,
          impactWearPerMpaSecond: settings.gearImpactWearPerMpaSecond,
          sustainedWearPerMpaSecond: settings.gearSustainedWearPerMpaSecond,
          gearSustainedPressureExposure: outcome.gearSustainedPressureExposure,
          bladeCount: scene.config.bladeCount, missingCount: options.missing.length,
        });
        const bearingGroups = bearingImpactGroups(result.contactLoads);
        let loadDiagnostics;
        if (job.loadDiagnostics === true) {
          if (!result.loadDiagnostics || !outcome.diagnostics) throw new Error("当前物理引擎不支持碰撞监控。");
          const allBearingGroups = bearingImpactGroups(result.contactLoads, false);
          const bearingImpulse = [0, 0, 0], bearingTilt = [0, 0];
          for (const group of allBearingGroups) {
            for (let i = 0; i < 3; i++) bearingImpulse[i] += group.impulse[i];
            for (let i = 0; i < 2; i++) bearingTilt[i] += group.tilt[i];
          }
          const metrics = { ...result.loadDiagnostics.metrics, ...outcome.diagnostics,
            bearingJ: Math.hypot(...bearingImpulse), bearingTilt: Math.hypot(...bearingTilt),
            singleImpactBruisePercent: outcome.diagnostics.singleImpactPressure
              / damageModel.pressure.bruise * 100,
            singleImpactCutPercent: outcome.diagnostics.singleImpactPressure
              / damageModel.pressure.cut * 100,
            bearingImpactJ: Math.max(0, ...bearingGroups.map(group => Math.hypot(...group.impulse))),
            bearingImpactTilt: Math.max(0, ...bearingGroups.map(group => Math.hypot(...group.tilt))),
          };
          for (let blade = 0; blade < scene.config.bladeCount; blade++) {
            const loads = outcome.loads.filter(load => load.index === blade);
            metrics[`root${blade}Weak`] = Math.max(0, ...loads.map(load => Math.abs(load.weak)));
            metrics[`root${blade}Strong`] = Math.max(0, ...loads.map(load => Math.abs(load.strong)));
            metrics[`root${blade}Percent`] = Math.sqrt(Math.max(0, ...loads.map(load => load.utilization))) * 100;
          }
          if (!Object.values(metrics).every(value => Number.isFinite(value) && value >= 0)) {
            throw new RangeError("碰撞监控载荷无效。");
          }
          loadDiagnostics = { ...result.loadDiagnostics, metrics };
        }
        const bearingWear = bearingTurnsFromGroups(bearingGroups, settings) * gear.bearingImpactWearMultiplier;
        if (!Number.isFinite(bearingWear)) throw new RangeError("轴承撞击磨损无效。");
        const bearing = catalog.bearings[campaign.bearing];
        const alreadyDamaged = Boolean(campaign.bearingDamaged && campaign.bearingDamaged[campaign.bearing]);
        const bearingDamaged = !alreadyDamaged
          && bearingDamageFromGroups(bearingGroups, settings, bearing, gear.bearingWearMultiplier, Math.random);
        const bearingTurns = nextCampaign.bearingTurns[campaign.bearing] + bearingWear;
        nextCampaign = { ...nextCampaign, bearingTurns: { ...nextCampaign.bearingTurns,
          [campaign.bearing]: bearingDamaged ? Math.max(bearingTurns, bearing.lifeTurns) : bearingTurns },
          bearingDamaged: { ...campaign.bearingDamaged,
            [campaign.bearing]: alreadyDamaged || bearingDamaged } };
        // The game's existing wall-clock maintenance handles sweat recovery between presses.
        if (!held) nextCampaign = { ...nextCampaign, sweat: campaign.sweat };
        nextCampaign = { ...nextCampaign, fingerCount };
        const hand = campaign.hand;
        const contacts = result.contactLoads;
        const root = nextState.pose.finger.root;
        records.push({
          finger: [root[0], root[1], root[2] - surfaceZ],
          ...(result.fingerSideView ? { fingerSideView: result.fingerSideView } : {}),
          ...(job.rotorLocked ? { rotorContactTorque: rotorContactTorque(contacts, step.dt) } : {}),
          ...(job.trace ? { trace: { press: held ? pressForce : 0,
            horizontal: horizontalForce(contacts, step.dt) } } : {}),
          dt: step.dt, startTime, endTime: nextState.time,
          ...(loadDiagnostics ? { loadDiagnostics } : {}),
          deltaAngle: nextState.pose.angle - startAngle, omega: nextState.omega,
          motorPower: lite.motorOutputPower(currentMotor, nextState.omega),
          motorPowerLimit: currentMotor ? currentMotor.power : 0,
          ...(motorState ? { motorTemperature: motorState.temperature, motorTorqueLimit: currentMotor.maxTorque } : {}),
          sweatDelta: nextCampaign.sweat - campaign.sweat,
          powderWear: campaign.powderDurability - nextCampaign.powderDurability,
          bearingImpactTurns: bearingWear,
          bearingDamaged,
          hand, durabilityUsed: hand === "hand" ? 0
            : campaign.handDurability[hand] - nextCampaign.handDurability[hand],
          contactSeconds: hand === "hand" || campaign.handDurability[hand] <= 0 ? 0 : contactSeconds(contacts),
          physicalContact: contacts.some(event => event.contacts.some(contact => contact.normalImpulse > 0)),
          ...(job.captureContacts ? { contactSummary: contactSummary(result) } : {}),
          pointerToken: locked ? null : step.pointerToken, fingerCount,
          fractures: outcome.fractures.map(item => ({ index: item.index, reason: item.reason })),
          injuries: outcome.injuries.map(item => ({ reason: item.reason, index: item.index, wasBruised: item.wasBruised,
            pressure: item.pressure, force: item.force, impulse: item.impulse, responseTime: item.responseTime,
            mass: item.mass, sharpness: item.sharpness, edgeSlip: item.edgeSlip, injuryWeight: item.injuryWeight,
            covered: item.covered, edgeArc: item.edgeArc, tipFillet: item.tipFillet, sourceTime: item.sourceTime,
            ...(item.point ? { point: item.point } : {}) })),
          ...(result.frameSlipSpeed !== undefined ? { frameSlipSpeed: result.frameSlipSpeed } : {}),
          // Wall rubbing takes audio priority over blade-tip recontacts; loads stay intact.
          impacts: result.frameSlipSpeed > 0 ? [] : impactSounds(contacts),
        });
        state = nextState;
        damageState = outcome.state;
        campaign = nextCampaign;
        if (job.breakOnInjury && outcome.injuries.length) break;
      }
      return { status: "advanced", state, damageState, motorState, records };
    }
    return { run, inspectMotor };
  }

  return { create, impactSounds, contactSeconds, horizontalForce, bearingImpactTurns, bearingImpactDamage };
});
