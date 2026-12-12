// Generated from app/fan_game_catalog.json; run npm run generate:fan-game.
(function (root, factory) {
  "use strict";
  const catalog = factory();
  if (typeof module === "object" && module.exports) module.exports = catalog;
  if (root) root.FanGameDemoCatalog = catalog;
})(typeof self !== "undefined" ? self : typeof window !== "undefined" ? window : null, function () {
  "use strict";
  return {
  "version": "server-2026.12-25",
  "physicsEngine": "legacy",
  "physicsProfiles": {
    "physx": {
      "fingerMassGrams": 75,
      "padMassGrams": 5,
      "padStiffness": 400,
      "padDamping": 5,
      "padTravelMm": 3,
      "framePressureWeight": 1,
      "frameWallFriction": 0.4,
      "softLimitDepthMm": 2,
      "softLimitStiffness": 2000,
      "softLimitDamping": 10
    }
  },
  "tuning": {
    "rootStrength": 1.2,
    "hubFriction": 0.4,
    "bladeFriction": 0.6,
    "bearingInitialResistance": 0.00016,
    "bearingResistanceSlope": 0.000001,
    "coggingStrength": 0.002,
    "rotorInertia": 0.00006,
    "windNoiseGain": 50,
    "bladeToneGain": 100,
    "ballRustleGain": 0.2,
    "bearingFrictionGain": 1,
    "airflowSoundExponent": 2.5
  },
  "motor": {
    "targetRpm": 3000,
    "maxTorque": 0.57,
    "remainingPowerPercent": 80,
    "thermal": {
      "ambientC": 39.96,
      "ratedRiseC": 0.04,
      "ratedEfficiency": 0.95,
      "copperLossFraction": 0.9,
      "coolingSpeedFactor": 0.9,
      "heatCapacity": 35,
      "heatTorqueLimit": 0.2,
      "protectionStartC": 60,
      "protectionFullC": 100,
      "minimumTorqueFraction": 0.5,
      "protectionExponent": 0.5
    },
    "stopTimeoutSeconds": 60
  },
  "motorAudio": {
    "bladeToneGain": 20,
    "windNoiseGain": 10
  },
  "physics": {
    "referenceDepthMm": 18,
    "fingerRadiusMm": 6,
    "fingerLengthMm": 60,
    "bladeThicknessMm": 2,
    "injuryBufferMm": 2,
    "tipInjuryExemption": false,
    "bruisePressure": 40,
    "cutPressure": 80,
    "injuryProtectionMs": 100,
    "sliceStrength": 0,
    "cutSharpness": 1,
    "cutSharpnessLengthMm": 15,
    "hubFilletMm": 2,
    "frameFilletMm": 1,
    "maxPressForce": 5,
    "maxHorizontalForce": 10,
    "horizontalStiffness": 500,
    "horizontalDamping": 20,
    "maxHorizontalTravelMm": 30,
    "fallDamping": 5,
    "frameLift": 0.6,
    "frameEscapeDistanceMm": 40,
    "frameMaxDropMm": 18,
    "frameOutsideMaxDropMm": 0,
    "hubLift": 1.6,
    "leadingFriction": 0.2,
    "leadingLateralFriction": 0.15,
    "tipLateralFriction": 0.3,
    "bladeFloorMm": 1,
    "frameFloorMm": 0,
    "hubFloorMm": 1,
    "padMassGrams": 2,
    "padStiffness": 400,
    "padDamping": 5,
    "padTravelMm": 2,
    "contactStiffness": 9000,
    "contactDamping": 8,
    "bladeCompressionDepthMm": 0.75,
    "gearFrictionWearPerJ": 0.2,
    "gearImpactWearPerMpaSecond": 30,
    "gearSustainedWearPerMpaSecond": 0.03,
    "bearingImpactImpulseThreshold": 0.5,
    "bearingImpactTurnsPerNs": 1000,
    "bearingTiltImpulseThreshold": 0.002,
    "bearingTiltTurnsPerNms": 50000,
    "bearingDamageTiltThreshold": 0.008,
    "frameEntryOnly": false,
    "frameDistanceRelease": true
  },
  "press": {
    "manualDefault": 1,
    "calibrationForces": [
      0.1,
      3,
      5
    ],
    "wheelSteps": 10
  },
  "challengePenalty": {
    "bruiseSeconds": 1,
    "cutSeconds": 2
  },
  "stopRewards": {
    "tiers": [
      {
        "maxSeconds": 15,
        "amount": 15
      },
      {
        "maxSeconds": 20,
        "amount": 10
      },
      {
        "maxSeconds": 30,
        "amount": 8
      }
    ],
    "completion": 5
  },
  "player": {
    "dailyFingerCount": 10,
    "bruiseMs": 30000
  },
  "airflow": {
    "referenceRpm": 3000,
    "referenceCfm": 100,
    "earningRpmCap": 3000,
    "missingBladeExponent": 1.5,
    "imbalancePenalty": 0.15
  },
  "sweat": {
    "fullPressSeconds": 30,
    "recoverSeconds": 60,
    "referenceSpeed": 0.7,
    "peakAt": 0.4,
    "peakBoost": 0.2,
    "soakedFriction": 0.65
  },
  "gearWear": {
    "pressureThresholdMpa": 30
  },
  "materials": {
    "print3d": {
      "name": "3D 打印 PETG",
      "price": 0,
      "printSeconds": 30,
      "rootStrength": 0.6,
      "friction": 1.2,
      "inertia": 0.8,
      "airflow": 0.9,
      "note": "层间结合弱、表面粗糙：好拨但易断，叶型精度差，风量较低。"
    },
    "pbt": {
      "name": "PBT（玻纤增强）",
      "price": 16,
      "replaceCost": 8,
      "rootStrength": 1,
      "friction": 1,
      "inertia": 1,
      "airflow": 0.97,
      "note": "常见量产风扇材质，各项均衡；本页调试参数以它为基准。"
    },
    "lcp": {
      "name": "LCP 液晶聚合物",
      "price": 58,
      "replaceCost": 28,
      "rootStrength": 1.2,
      "friction": 0.9,
      "inertia": 1.2,
      "airflow": 1,
      "note": "刚性高，叶片可做薄、叶尖间隙更小；表面光滑，较难拨快。"
    }
  },
  "bearings": {
    "sleeve": {
      "name": "含油轴承",
      "price": 0,
      "resistance": 1,
      "impactWearMultiplier": 1,
      "impactDamageProbability": 0.05,
      "damageResistanceMultiplier": 10,
      "damageReplaceCost": 5,
      "lifeTurns": 5000,
      "wearA": 3,
      "wearP": 2,
      "service": {
        "label": "补油",
        "cost": 2,
        "keepWearFraction": 0.3
      },
      "note": "便宜常见；润滑油逐渐流失后阻力上升较早，补油可部分恢复。"
    },
    "fdb": {
      "name": "液压轴承（FDB）",
      "price": 25,
      "resistance": 0.7,
      "impactWearMultiplier": 0.7,
      "impactDamageProbability": 0.02,
      "damageResistanceMultiplier": 3,
      "lifeTurns": 7000,
      "wearA": 2,
      "wearP": 4,
      "service": {
        "label": "更换",
        "cost": 25,
        "keepWearFraction": 0
      },
      "note": "油膜承载、阻力低且安静；前期几乎不衰减，寿命末期快速变差。"
    },
    "ball": {
      "name": "双滚珠轴承",
      "price": 18,
      "resistance": 1.2,
      "impactWearMultiplier": 0.85,
      "impactDamageProbability": 0.2,
      "damageResistanceMultiplier": 2,
      "lifeTurns": 20000,
      "wearA": 1.5,
      "wearP": 1.5,
      "service": {
        "label": "更换",
        "cost": 18,
        "keepWearFraction": 0
      },
      "note": "寿命最长、耐高温；阻力略高于 FDB，磨损过程最平缓。"
    }
  },
  "hands": {
    "hand": {
      "name": "裸手",
      "price": 0,
      "friction": 1,
      "sweatEffect": 1,
      "compressionBonusMm": 0,
      "fingerDamageFactor": 1,
      "note": "按住操作时会出汗：微湿时摩擦略升，汗多后明显打滑。松手休息或用止滑粉。"
    },
    "cots": {
      "name": "防滑指套",
      "price": 20,
      "replaceCost": 8,
      "friction": 1.3,
      "sweatEffect": 0.6,
      "compressionBonusMm": 1,
      "fingerDamageFactor": 0.9,
      "maxDurability": 100,
      "note": "橡胶指套增加摩擦并隔开大部分汗液；按摩擦功和前缘压强磨损。"
    },
    "gloves": {
      "name": "橡胶手套",
      "price": 60,
      "replaceCost": 25,
      "friction": 1.2,
      "sweatEffect": 0.1,
      "compressionBonusMm": 2,
      "fingerDamageFactor": 0.8,
      "maxDurability": 200,
      "note": "几乎不受汗影响，更厚的缓冲更护叶片；手感变钝。"
    }
  },
  "consumables": {
    "powder": {
      "name": "止滑粉",
      "price": 5,
      "maxDurability": 5,
      "friction": 1.3
    }
  }
};
});
