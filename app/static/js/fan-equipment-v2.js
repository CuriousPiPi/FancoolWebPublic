(function (root, factory) {
  "use strict";
  const common = typeof module === "object" && module.exports
    ? require("./fan-game-equipment.js") : root.FanGameEquipment;
  const api = factory(common);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanEquipmentV2 = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function (common) {
  "use strict";

  function number(value, name, min, max = Infinity) {
    if (!Number.isFinite(value) || value < min || value > max) {
      throw new RangeError(`${name} is outside the supported range.`);
    }
    return value;
  }
  function positive(value, name) {
    number(value, name, 0);
    if (value === 0) throw new RangeError(`${name} must be positive.`);
    return value;
  }
  function selected(group, id, name) {
    if (!group || typeof id !== "string" || !Object.prototype.hasOwnProperty.call(group, id)
      || !group[id] || typeof group[id] !== "object") {
      throw new RangeError(`Unknown ${name}.`);
    }
    return group[id];
  }
  function boundedFriction(value) {
    return Math.min(2, number(value, "Friction coefficient", 0));
  }

  function resolve(catalog, campaign, { bladeCount = 7, missingCount = 0,
    baseBladeFriction = .35, baseHubFriction = .22, baseLeadingFriction } = {}) {
    if (!common || !catalog || !catalog.tuning || !catalog.sweat || !campaign
      || !campaign.handDurability || !campaign.bearingTurns) {
      throw new TypeError("Equipment catalog and campaign state are required.");
    }
    if (!Number.isInteger(bladeCount) || bladeCount < 1 || bladeCount > 32
      || !Number.isInteger(missingCount) || missingCount < 0 || missingCount > bladeCount) {
      throw new RangeError("Invalid blade count.");
    }
    const material = selected(catalog.materials, campaign.material, "material");
    const hand = selected(catalog.hands, campaign.hand, "hand equipment");
    selected(catalog.hands, "hand", "bare hand");
    const bearing = selected(catalog.bearings, campaign.bearing, "bearing");
    number(campaign.sweat, "Sweat", 0, 1);
    const powder = selected(catalog.consumables, "powder", "powder");
    number(campaign.powderDurability, "Powder durability", 0,
      positive(powder.maxDurability, "Maximum powder durability"));
    number(powder.friction, "Powder friction", 0);
    if (campaign.hand !== "hand") number(campaign.handDurability[campaign.hand], "Hand durability", 0,
      positive(hand.maxDurability, "Maximum hand durability"));
    number(campaign.bearingTurns[campaign.bearing], "Bearing turns", 0);
    number(material.friction, "Material friction", 0);
    positive(material.inertia, "Material inertia");
    positive(material.rootStrength, "Material strength");
    number(hand.friction, "Equipment friction", 0);
    number(hand.sweatEffect, "Equipment sweat effect", 0);
    number(hand.compressionBonusMm, "Equipment cushioning", 0);
    number(hand.fingerDamageFactor, "Finger damage factor", 0, 1);
    number(bearing.resistance, "Bearing resistance", 0);
    const bearingImpactWearMultiplier = number(bearing.impactWearMultiplier, "Bearing impact wear multiplier", 0);
    number(bearing.impactDamageProbability, "Bearing damage probability", 0, 1);
    number(bearing.damageResistanceMultiplier, "Bearing damage resistance", 1);
    positive(bearing.lifeTurns, "Bearing life");
    number(bearing.wearA, "Bearing wear coefficient", 0);
    positive(bearing.wearP, "Bearing wear exponent");
    const { peakAt, peakBoost, soakedFriction } = catalog.sweat;
    number(peakAt, "Sweat peak", Number.EPSILON, 1 - Number.EPSILON);
    number(peakBoost, "Sweat boost", 0);
    number(soakedFriction, "Sweat friction", 0);

    const gear = common.effectiveHandGear(catalog, campaign);
    number(gear.friction, "Effective equipment friction", 0);
    number(gear.sweatEffect, "Effective equipment sweat effect", 0);
    number(gear.compressionBonusMm, "Effective equipment cushioning", 0);
    number(gear.fingerDamageFactor, "Effective finger damage factor", 0, 1);
    const condition = number(common.handTractionFactor(catalog, campaign), "Hand condition factor", 0);
    const handFactor = number(gear.friction * condition, "Hand friction factor", 0);
    const bearingWearMultiplier = common.bearingWearMultiplier(catalog, campaign);
    const bearingFactor = number(bearing.resistance * bearingWearMultiplier
      * (campaign.bearingDamaged && campaign.bearingDamaged[campaign.bearing] ? bearing.damageResistanceMultiplier : 1),
      "Bearing factor", 0);
    const tuning = catalog.tuning;
    const inertia = positive(tuning.rotorInertia, "Rotor inertia") * material.inertia
      * Math.max(.2, 1 - .8 * missingCount / bladeCount);
    const weakStrength = positive(tuning.rootStrength, "Root strength") * material.rootStrength;
    const bladeFriction = number(number(baseBladeFriction, "Base blade friction", 0)
      * material.friction * handFactor, "Blade friction", 0);
    const hubFriction = number(number(baseHubFriction, "Base HUB friction", 0) * handFactor, "HUB friction", 0);
    return {
      material: campaign.material, selectedHand: campaign.hand,
      effectiveHand: gear === catalog.hands.hand ? "hand" : campaign.hand,
      bearing: campaign.bearing, condition, handFactor, bearingFactor, bearingWearMultiplier, bearingImpactWearMultiplier,
      // Cushioning thickens the finger: each millimetre adds to both the finger radius and the pad travel.
      cushionMm: gear.compressionBonusMm,
      gearEquipped: gear !== catalog.hands.hand,
      physics: {
        rotorInertia: Math.max(1e-6, positive(inertia, "Effective rotor inertia")),
        bearingTorque: number(number(tuning.bearingInitialResistance, "Initial bearing resistance", 0) * bearingFactor,
          "Effective bearing resistance", 0),
        bearingLinearDrag: number(number(tuning.bearingResistanceSlope, "Linear bearing resistance", 0) * bearingFactor,
          "Effective linear bearing resistance", 0),
        bladeFriction: boundedFriction(bladeFriction), hubFriction: boundedFriction(hubFriction),
        ...(baseLeadingFriction === undefined ? {} : {
          leadingSurfaceFriction: boundedFriction(number(baseLeadingFriction, "Base leading-edge friction", 0)
            * material.friction * handFactor),
        }),
        bladeStaticFriction: boundedFriction(bladeFriction * 1.2),
        hubStaticFriction: boundedFriction(hubFriction * 1.2),
      },
      damage: {
        weakStrength: positive(weakStrength, "Effective root strength"),
        strongStrength: positive(weakStrength * 2, "Effective strong-axis strength"),
        impactDuration: .002,
        fingerDamageFactor: gear.fingerDamageFactor,
        gearEquipped: gear !== catalog.hands.hand,
      },
    };
  }

  function advance(catalog, campaign, result, { startTime, startAngle, duration, held, targetSpeed,
    bladeCount = 7, missingCount = 0, frictionWearPerJ = catalog.physics.gearFrictionWearPerJ,
    impactWearPerMpaSecond = catalog.physics.gearImpactWearPerMpaSecond,
    sustainedWearPerMpaSecond = catalog.physics.gearSustainedWearPerMpaSecond,
    gearPressureExposure = 0, gearSustainedPressureExposure = 0 } = {}) {
    const gear = resolve(catalog, campaign, { bladeCount, missingCount });
    number(startTime, "Start time", -Infinity);
    number(startAngle, "Start angle", -Infinity);
    positive(duration, "Step duration");
    number(targetSpeed, "Target speed", 0);
    if (typeof held !== "boolean" || !result || !["advanced", "paused"].includes(result.status)
      || !result.state || !result.state.pose || !Array.isArray(result.contactLoads)) {
      throw new TypeError("A held state and physics result with committed contact loads are required.");
    }
    const endTime = number(result.state.time, "End time", -Infinity);
    const endAngle = number(result.state.pose.angle, "End angle", -Infinity);
    const frameFrictionWork = number(result.frameFrictionWork === undefined ? 0 : result.frameFrictionWork,
      "Frame friction work", 0);
    const tolerance = Math.max(1e-12, duration * 1e-9);
    if (result.status === "paused") {
      if (result.contactLoads.length || frameFrictionWork !== 0
        || Math.abs(endTime - startTime) > tolerance || endAngle !== startAngle) {
        throw new RangeError("A rolled-back step cannot advance or contain contact loads.");
      }
      return campaign;
    }
    if (Math.abs(endTime - startTime - duration) > tolerance) {
      throw new RangeError("Equipment state must advance by the committed step duration.");
    }
    const fullPressSeconds = positive(catalog.sweat.fullPressSeconds, "Full press time");
    const recoverSeconds = positive(catalog.sweat.recoverSeconds, "Sweat recovery time");
    const referenceSpeed = positive(catalog.sweat.referenceSpeed, "Reference speed");
    if (!catalog.gearWear) throw new TypeError("Equipment wear parameters are required.");
    number(frictionWearPerJ, "Gear friction wear", 0);
    number(gearPressureExposure, "Gear pressure exposure", 0);
    number(gearSustainedPressureExposure, "Gear sustained pressure exposure", 0);
    number(impactWearPerMpaSecond, "Gear impact wear", 0);
    number(sustainedWearPerMpaSecond, "Gear sustained wear", 0);
    const effort = .6 + .4 * Math.min(targetSpeed / referenceSpeed, 1);
    const sweat = held ? Math.min(1, campaign.sweat + duration * effort / fullPressSeconds)
      : Math.max(0, campaign.sweat - duration / recoverSeconds);
    const travel = number(Math.abs(endAngle - startAngle), "Angular travel", 0);
    const turns = number(campaign.bearingTurns[campaign.bearing] + travel / (2 * Math.PI), "Bearing turns", 0);
    let frictionWork = gear.gearEquipped ? frameFrictionWork : 0;
    let powderFrictionWork = frameFrictionWork, previousEnd = startTime;
    for (const event of result.contactLoads) {
      if (!event || !["impact", "persistent"].includes(event.type)
        || !Array.isArray(event.contacts) || !event.contacts.length) {
        throw new TypeError("Invalid equipment contact event.");
      }
      const start = number(event.startTime, "Contact start time", -Infinity);
      const end = number(event.endTime, "Contact end time", -Infinity);
      if (start < previousEnd - tolerance || start < startTime - tolerance || end < start
        || end > endTime + tolerance || (event.type === "impact" && end !== start)
        || (event.type === "persistent" && end === start)) {
        throw new RangeError("Contact times must be ordered within the committed step.");
      }
      previousEnd = end;
      for (const contact of event.contacts) {
        if (!contact) throw new TypeError("An equipment contact is required.");
        number(contact.normalImpulse, "Contact normal impulse", 0);
        frictionWork += number(contact.gearFrictionWork === undefined ? 0 : contact.gearFrictionWork,
          "Gear friction work", 0);
        powderFrictionWork += number(contact.frictionWork === undefined ? 0 : contact.frictionWork,
          "Powder friction work", 0);
        if (event.type !== "impact") continue;
        if ((contact.bladeIndex !== null && (!Number.isInteger(contact.bladeIndex)
          || contact.bladeIndex < 0 || contact.bladeIndex >= bladeCount))
          || typeof contact.feature !== "string" || typeof contact.newImpact !== "boolean") {
          throw new RangeError("Invalid impact contact identity.");
        }
        number(contact.normalSpeedBefore, "Impact speed", -Infinity);
      }
    }
    number(frictionWork, "Gear friction work", 0);
    number(powderFrictionWork, "Powder friction work", 0);
    const powderDurability = Math.max(0, campaign.powderDurability - powderFrictionWork * frictionWearPerJ);
    const handDurability = { ...campaign.handDurability };
    if (campaign.hand !== "hand" && handDurability[campaign.hand] > 0) {
      const wear = frictionWork * frictionWearPerJ + gearPressureExposure * impactWearPerMpaSecond
        + gearSustainedPressureExposure * sustainedWearPerMpaSecond;
      handDurability[campaign.hand] = Math.max(0, handDurability[campaign.hand] - number(wear, "Gear wear", 0));
    }
    return { ...campaign, sweat, powderDurability, handDurability,
      bearingTurns: { ...campaign.bearingTurns, [campaign.bearing]: turns } };
  }

  return { resolve, advance };
});
