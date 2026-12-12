(function (root, factory) {
  "use strict";
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanGameEquipment = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : null, function () {
  "use strict";

  function effectiveHandGear(catalog, campaign) {
    const hand = campaign.hand;
    if (hand !== "hand" && campaign.handDurability[hand] <= 0) return catalog.hands.hand;
    return catalog.hands[hand];
  }

  function sweatTractionFactor(catalog, campaign) {
    const sweat = campaign.sweat;
    const sweatEffect = effectiveHandGear(catalog, campaign).sweatEffect;
    const { peakAt, peakBoost, soakedFriction } = catalog.sweat;
    const sweatChange = sweat < peakAt
      ? peakBoost * Math.sin(Math.PI * sweat / peakAt)
      : (soakedFriction - 1) * (sweat - peakAt) / (1 - peakAt);
    return 1 + sweatChange * sweatEffect;
  }

  function powderTractionFactor(catalog, campaign) {
    const powder = catalog.consumables.powder;
    return 1 + (powder.friction - 1) * campaign.powderDurability / powder.maxDurability;
  }

  function handTractionFactor(catalog, campaign) {
    return sweatTractionFactor(catalog, campaign) * powderTractionFactor(catalog, campaign);
  }

  function bearingWearMultiplier(catalog, campaign, id = campaign.bearing) {
    const bearing = catalog.bearings[id];
    const progress = campaign.bearingTurns[id] / bearing.lifeTurns;
    return Math.min(1 + bearing.wearA * progress ** bearing.wearP, 1 + 2 * bearing.wearA);
  }

  return { effectiveHandGear, sweatTractionFactor, powderTractionFactor, handTractionFactor, bearingWearMultiplier };
});
