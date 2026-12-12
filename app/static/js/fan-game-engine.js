(() => {
  "use strict";

  const serverClient = window.fanGameClient || null;
  const remoteGame = serverClient && !serverClient.sandbox ? serverClient : null;
  if (!serverClient && window.__FAN_GAME_UNSUPPORTED_DEMO) {
    const reason = `不支持的试玩物理引擎：${window.__FAN_GAME_UNSUPPORTED_DEMO}。`;
    document.getElementById("message").textContent = reason;
    throw new Error(reason);
  }
  const physxDemo = !serverClient && window.__FAN_GAME_PHYSX_DEMO === true;
  const physxEngine = physxDemo || Boolean(serverClient && window.__FAN_GAME_ENGINE === "physx");
  if (serverClient && window.__FAN_GAME_ENGINE && !["physx", "legacy"].includes(window.__FAN_GAME_ENGINE)) {
    throw new Error("物理引擎配置无效，请检查部署。");
  }
  const isolatedDemo = physxDemo;
  const saveNamespace = physxDemo ? window.__FAN_GAME_PHYSX_ANALYTIC_DEMO === true ? "physxAnalyticV1" : "physxCompliantV1"
    : "physicsV2";
  const equipment = window.FanGameEquipment;
  if (!equipment) throw new Error("装备计算模块未加载。");
  const gameNow = () => remoteGame ? remoteGame.now() : Date.now();
  const canvas = document.getElementById("fan");
  const ctx = canvas.getContext("2d");
  const rpmText = document.getElementById("rpm");
  const turnsText = document.getElementById("turns");
  const speedFill = document.getElementById("speedFill");
  const speedProgress = document.getElementById("speedProgress");
  const rpmValue = document.getElementById("rpmValue");
  const liveIndicator = document.getElementById("liveIndicator");
  const message = document.getElementById("message");
  const gameplayTips = [
    "加大下压力可增强摩擦驱动，但也会增加扇框卡指和叶根断裂风险。",
    "突然猛推会增加冲击；轻柔、稳定的拨动更容易控制。",
    "轴承在受到较大冲击时，会降低寿命甚至损坏。",
    "持续接触会消耗手套或指套耐久，适时松手可减少磨损。",
    "叶片断裂会降低风量；断叶不会自动恢复，可在工坊检查并修复。",
    "手汗会让拨动变滑，止滑粉可以帮你保持抓握。",
    "手套或指套能保护手指，但也要留意耐久，及时更换。",
    "试试不同的拨动方向和力度，找到最适合自己的手感。",
    "下压力不是越大越好，找到既能带动风扇、又不容易卡住的力度。",
    "高速转动的风扇十分危险，请勿将手伸进叶轮。",
    "手部微微出汗反而会增大摩擦力，但过多的汗液会导致打滑。"
  ];
  const NOTICE_DURATION_MS = 20000, TIP_DURATION_MS = 10000;
  let gameplayTipIndex = 0, messageMode = "tip", tipStartedAt = performance.now();
  let tipRemainingMs = TIP_DURATION_MS, messageTimer = null, messageTimerDeadline = 0;
  const resetButton = document.getElementById("reset");
  const shopStatus = document.getElementById("shopStatus");
  const shopSections = document.getElementById("shopSections");
  const recordMaterialNames = new Map([["print3d", "PETG"], ["pbt", "PBT"], ["lcp", "LCP"]]);
  function renderServerRecords(records, challengeRecords) {
    if (!records || !document.getElementById("serverTodayRpm")) return;
    for (const [id, key, decimals] of [
      ["serverTodayRpm", "today_rpm", 0], ["serverWeekRpm", "week_rpm", 0],
      ["serverTodayTurns", "today_turns", 2], ["serverWeekTurns", "week_turns", 2],
      ["serverTodayAirflow", "today_airflow", 1], ["serverWeekAirflow", "week_airflow", 1],
    ]) {
      document.getElementById(id).textContent = Number(records[key]).toLocaleString("zh-CN", {
        minimumFractionDigits: decimals, maximumFractionDigits: decimals,
      });
    }
    for (const [id, key] of [
      ["serverTodayChallengeAirflow", "airflow_server_today"], ["serverWeekChallengeAirflow", "airflow_server_week"],
      ["serverTodayChallengeStop", "stop_server_today"], ["serverWeekChallengeStop", "stop_server_week"],
    ]) {
      const element = document.getElementById(id);
      const materialElement = document.getElementById(`${id}Material`);
      const value = challengeRecords?.[key];
      if (element) {
        element.textContent = Number.isFinite(value) ? value.toFixed(2) : "—";
      }
      if (materialElement) {
        const name = recordMaterialNames.get(challengeRecords?.[`${key}_material`]);
        materialElement.textContent = Number.isFinite(value) && name ? `（${name}）` : "";
      }
    }
  }
  const conditionGrid = document.getElementById("conditionGrid");
  const coastRpm = document.getElementById("coastRpm");
  const coastStatus = document.getElementById("coastStatus");
  const themeButton = document.getElementById("themeToggle");
  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    document.getElementById("themeColor").setAttribute("content", theme === "dark" ? "#111827" : "#f9fafb");
    themeButton.textContent = theme === "dark" ? "浅色主题" : "暗色主题";
    themeButton.setAttribute("aria-label", theme === "dark" ? "切换到浅色主题" : "切换到暗色主题");
  }
  themeButton.addEventListener("click", () => {
    const theme = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark";
    applyTheme(theme);
    draw();
    try {
      window.localStorage.setItem("theme", theme);
    } catch (error) {
      console.warn("无法保存主题偏好，本次切换仍然有效。", error);
    }
  });
  applyTheme(document.documentElement.getAttribute("data-theme"));
  const tuning = Object.fromEntries([
    "rootStrength", "hubFriction", "bearingInitialResistance", "bearingResistanceSlope",
    "coggingStrength", "rotorInertia",
    "windNoiseGain", "bladeToneGain", "ballRustleGain", "bearingFrictionGain", "airflowSoundExponent",
  ].map(key => [key, document.getElementById(key) || { value: "" }]));

  // Only the standalone demo uses the local catalog; production receives the server's version.
  if (!serverClient && !window.FanGameDemoCatalog) throw new Error("独立 demo 的装备配置未加载。");
  let GAME_CATALOG = serverClient ? serverClient.catalog : window.FanGameDemoCatalog;
  if (!GAME_CATALOG.challengePenalty || !["bruiseSeconds", "cutSeconds"].every(
    key => Number.isFinite(GAME_CATALOG.challengePenalty[key]) && GAME_CATALOG.challengePenalty[key] >= 0
      && GAME_CATALOG.challengePenalty[key] <= 600)) {
    throw new Error("挑战罚时配置无效，请检查部署。");
  }
  const stopRewards = GAME_CATALOG.stopRewards;
  if (!stopRewards || !Number.isSafeInteger(stopRewards.completion) || stopRewards.completion < 0
    || !Array.isArray(stopRewards.tiers) || !stopRewards.tiers.every((tier, index, tiers) =>
      Number.isFinite(tier.maxSeconds) && tier.maxSeconds > 0
      && (index === 0 || tier.maxSeconds > tiers[index - 1].maxSeconds)
      && Number.isSafeInteger(tier.amount) && tier.amount >= 0)) {
    throw new Error("速停奖励配置无效，请检查部署。");
  }
  const MATERIAL_ORDER = ["print3d", "pbt", "lcp"];
  const BEARING_ORDER = ["sleeve", "ball", "fdb"];
  const HAND_ORDER = ["hand", "cots", "gloves"];
  const v2Factory = window.FanGamePhysicsV2;
  const v2Config = window.FanGameV2Config;
  const v2TuningKeys = new Set(["rootStrength", "hubFriction", "bearingInitialResistance",
    "bearingResistanceSlope", "coggingStrength", "rotorInertia"]);
  const SAVE_KEY = `fanSpinnerSave.${saveNamespace}`;
  const SHANGHAI_OFFSET_MS = 8 * 3600 * 1000;
  const STATUS_HINT_KEY = `fanGameStatusHintSeen.${saveNamespace}`;
  if (!v2Factory || typeof v2Factory.create !== "function"
    || !v2Config || typeof v2Config.resolve !== "function") {
    const reason = "物理模块未加载，请刷新页面重试。";
    message.textContent = reason;
    shopStatus.textContent = reason;
    const retry = document.getElementById("v2Retry") || document.getElementById("gameRetry");
    if (retry) {
      window.FanGamePauseUI.show("physics", reason);
      retry.addEventListener("click", () => window.location.reload());
    }
    throw new Error(reason);
  }
  let v2 = null, loadMonitor = null, fingerSideView = null;
  let equipmentSyncPending = false, equipmentWorkerPreserved = false;
  let debugMotor = null, debugMotorGeneration = 0;
  let torqueMeasurement = false, torqueMeasurementPending = false;
  let motorPower = 0, motorTemperature = null;
  const motorAudio = { ...GAME_CATALOG.motorAudio };
  let v2Tuning = null, v2DesiredTuning = null, v2Physics = null, v2DesiredPhysics = null;
  let sweatFullPressSeconds = GAME_CATALOG.sweat.fullPressSeconds;
  let desiredSweatFullPressSeconds = sweatFullPressSeconds;
  let v2FingerRefreshPending = false, v2FingerResetPending = false;
  // Debug overlays: latest committed physics finger position and, only when enabled, its recent path.
  let v2Finger = null, v2TrailEnabled = false, v2Trail = [];
  let v2InjuryMarker = null;
  let v2PresentationPending = false;
  const V2_TRAIL_SECONDS = 3;
  const clamp = (value, min, max) => Math.min(max, Math.max(min, value));

  const BLADE_COUNT = 7;
  const MAX_RPM = 3000;
  const REVERSE_MAX_RPM = 300;
  // Geometry in millimetres: 120 mm frame, R36 edge arcs through the axis offset by 40°, Ø45 hub.
  const FRAME_MM = 120;
  const DRAWING_SCALE = .98;
  const FRAME_CORNER_MM = 6;
  const PAD_HALF_MM = 59;
  const PAD_INNER_MM = 70;
  const PAD_OUTER_CORNER_MM = 5;
  const PAD_INNER_CORNER_MM = 1;
  const HOLE_PITCH_MM = 105;
  const HOLE_RADIUS_MM = 2.5;
  const MM = DRAWING_SCALE / FRAME_MM;
  const HUB_MM = 22.5;
  const TIP_MM = 57.5;
  const EDGE_ARC_MM = 36;
  // World-space [x, y, radius, strength] in mm (canvas y down), forming a blurred
  // reflection locus that sweeps tip -> mid-span -> root down the left side.
  const SPECULAR_SPOTS = [
    [-30, 0, 60, .35],
  ];
  const EDGE_OFFSET = 40 * Math.PI / 180;
  const BORE_MM = 58;
  const STRUT_COUNT = 4;
  const STRUT_WIDTH_MM = 6;
  const STRUT_INNER_MM = 18;
  const STRUT_ANGLE = -Math.PI * 300 / 360;
  const STRUT_SKEW = 60 * Math.PI / 180;
  const BORE_EDGE_MM = 1;
  const LEAD_TIP_FILLET_MM = 1;
  const TRAIL_TIP_FILLET_MM = 5;
  const HUB_RADIUS = HUB_MM * MM;
  const FINGER_RADIUS_MM = 2;
  const CONTACT_RELEASE_MS = 30;
  const MIN_POINTER_SEGMENT_MS = 8;

  function pointerEventTime(event) {
    const now = performance.now();
    const stamp = Number(event && event.timeStamp);
    return Number.isFinite(stamp) && stamp > 0 && stamp <= now + 1 && now - stamp < 1000 ? stamp : now;
  }
  const LEADING_EDGE_END_SEGMENT = 48;
  const BLADE = buildBladeGeometry();
  const BLADE_BOUNDS = BLADE.points.reduce((bounds, point) => ({
    minX: Math.min(bounds.minX, point[0]),
    maxX: Math.max(bounds.maxX, point[0]),
    minY: Math.min(bounds.minY, point[1]),
    maxY: Math.max(bounds.maxY, point[1]),
  }), { minX: Infinity, maxX: -Infinity, minY: Infinity, maxY: -Infinity });
  const BLADE_PATH = new Path2D(BLADE.path);
  const MATERIAL_TEXTURES = buildMaterialTextures();
  const MATERIAL_TEXTURE_BITMAPS = { pixelsPerMm: 0, layers: new Map() };
  const DUST = makeDust();

  // Blade-local paths are rasterized once per display resolution, not on every rotation frame.
  function buildMaterialTextures() {
    const pathData = lines => lines.map(points => points
      .map(([x, y], i) => `${i ? "L" : "M"}${x.toFixed(2)} ${y.toFixed(2)}`).join("")).join("");
    const angles = BLADE.points.map(([x, y]) => Math.atan2(y, x));
    const meanAngle = Math.atan2(
      angles.reduce((sum, angle) => sum + Math.sin(angle), 0),
      angles.reduce((sum, angle) => sum + Math.cos(angle), 0),
    );
    const relative = angles.map(angle => Math.atan2(Math.sin(angle - meanAngle), Math.cos(angle - meanAngle)));
    const minAngle = Math.min(...relative) - .05;
    const maxAngle = Math.max(...relative) + .05;

    // Circumferential print layers: concentric arcs around the axis, clipped by the blade outline.
    const layerArc = radius => {
      const points = [];
      const segments = 24;
      for (let s = 0; s <= segments; s += 1) {
        const angle = meanAngle + minAngle + (maxAngle - minAngle) * s / segments;
        points.push([radius * Math.cos(angle), radius * Math.sin(angle)]);
      }
      return points;
    };
    const layerStep = .55;
    const ridges = [];
    const grooves = [];
    for (let radius = HUB_MM - 2; radius <= TIP_MM + 1.5; radius += layerStep) {
      ridges.push(layerArc(radius));
      grooves.push(layerArc(radius + layerStep * .45));
    }

    // Each blade has a stable, slightly different flow origin near its root.
    let seed = 7;
    const random = () => {
      seed = (seed * 16807) % 2147483647;
      return seed / 2147483647;
    };
    const insideBlade = (x, y) => {
      let inside = false;
      for (let i = 0, j = BLADE.points.length - 1; i < BLADE.points.length; j = i, i += 1) {
        const [xi, yi] = BLADE.points[i];
        const [xj, yj] = BLADE.points[j];
        if ((yi > y) !== (yj > y) && x < (xj - xi) * (y - yi) / (yj - yi) + xi) inside = !inside;
      }
      return inside;
    };
    const lcp = Array.from({ length: BLADE_COUNT }, () => {
      const brightStreaks = [];
      const darkStreaks = [];
      // The flow source sits under the hub cap, near this blade's root, so only its outward fan shows.
      const rootPoints = BLADE.points.filter(([x, y]) => Math.hypot(x, y) < HUB_MM + 1);
      const rootAngle = Math.atan2(
        rootPoints.reduce((sum, [x, y]) => sum + y / Math.hypot(x, y), 0),
        rootPoints.reduce((sum, [x, y]) => sum + x / Math.hypot(x, y), 0),
      );
      const originRadius = HUB_MM - 7 - random() * 5;
      const originAngle = rootAngle + (random() - .5) * .35;
      const origin = [originRadius * Math.cos(originAngle), originRadius * Math.sin(originAngle)];
      const [cx, cy] = origin;
      const direction = Math.atan2(cy, cx);
      const phaseA = random() * Math.PI * 2;
      const phaseB = random() * Math.PI * 2;
      const bend = (theta, r) => .035 * Math.sin(r * .13 + theta * 3 + phaseA)
        + .015 * Math.sin(r * .24 - theta * 5 + phaseB);
      const pointAt = (theta, r) => {
        const heading = theta + bend(theta, r) - bend(theta, 0);
        return [cx + r * Math.cos(heading), cy + r * Math.sin(heading)];
      };
      // Blade span along each direction from the hidden origin.
      const spanOf = theta => {
        let enter = 0;
        let reach = 0;
        for (let r = .5; r < 2 * TIP_MM; r += .5) {
          if (!insideBlade(...pointAt(theta, r))) continue;
          if (!enter) enter = r;
          reach = r;
        }
        return { enter, reach };
      };
      const angleSteps = 240;
      const spreadLimit = Math.PI;
      const directions = Array.from({ length: angleSteps }, (_, i) => {
        const theta = direction - spreadLimit + 2 * spreadLimit * (i + .5) / angleSteps;
        return { theta, ...spanOf(theta) };
      }).filter(item => item.reach - item.enter > 1.5);
      // Rays per direction ∝ visible span and starts staggered along each ray, so the diverging fan
      // keeps a roughly constant line density across the whole blade instead of thinning out.
      const cumulative = [];
      let totalReach = 0;
      for (const item of directions) cumulative.push(totalReach += item.reach - item.enter);
      const rays = 260;
      for (let i = 0; i < rays; i += 1) {
        const target = totalReach * (i + random()) / rays;
        const k = cumulative.findIndex(value => value >= target);
        const { theta: baseTheta, enter, reach } = directions[Math.max(0, k)];
        const theta = baseTheta + (random() - .5) * 2 * spreadLimit / angleSteps;
        const end = reach + 1.5;
        const start = i % 4 === 0 ? Math.max(.5, enter - 3) : enter + random() * (reach - enter) * .9;
        const line = [];
        const segments = Math.max(2, Math.ceil((end - start) / 1.2));
        for (let s = 0; s <= segments; s += 1) {
          const r = start + (end - start) * s / segments;
          line.push(pointAt(theta, r));
        }
        (random() < .55 ? brightStreaks : darkStreaks).push(line);
      }
      return { origin, bright: new Path2D(pathData(brightStreaks)), dark: new Path2D(pathData(darkStreaks)) };
    });
    return {
      print3d: { ridges: new Path2D(pathData(ridges)), grooves: new Path2D(pathData(grooves)) },
      lcp,
    };
  }

  function materialTextureBitmaps(material, index, mmScale) {
    const pixelsPerMm = Math.ceil(mmScale * state.dpr);
    if (MATERIAL_TEXTURE_BITMAPS.pixelsPerMm !== pixelsPerMm) {
      MATERIAL_TEXTURE_BITMAPS.layers.clear();
      MATERIAL_TEXTURE_BITMAPS.pixelsPerMm = pixelsPerMm;
    }
    const key = material === "lcp" ? `${material}:${index}` : material;
    if (MATERIAL_TEXTURE_BITMAPS.layers.has(key)) return MATERIAL_TEXTURE_BITMAPS.layers.get(key);
    const texture = material === "lcp" ? MATERIAL_TEXTURES.lcp[index] : MATERIAL_TEXTURES.print3d;
    const definitions = material === "lcp"
      ? [[texture.dark, .18, "rgba(0, 0, 0, .25)"], [texture.bright, .18, "rgb(235, 235, 235)"]]
      : [[texture.grooves, .3, "rgba(0, 0, 0, .28)"], [texture.ridges, .2, "rgb(210, 210, 210)"]];
    const x = BLADE_BOUNDS.minX - .5;
    const y = BLADE_BOUNDS.minY - .5;
    const layers = definitions.map(([path, width, color]) => {
      const image = document.createElement("canvas");
      image.width = Math.ceil((BLADE_BOUNDS.maxX - x + .5) * pixelsPerMm);
      image.height = Math.ceil((BLADE_BOUNDS.maxY - y + .5) * pixelsPerMm);
      const context = image.getContext("2d");
      context.setTransform(pixelsPerMm, 0, 0, pixelsPerMm, -x * pixelsPerMm, -y * pixelsPerMm);
      context.clip(BLADE_PATH);
      context.lineWidth = width;
      context.strokeStyle = color;
      context.stroke(path);
      return image;
    });
    const bitmap = { layers, x, y, pixelsPerMm };
    MATERIAL_TEXTURE_BITMAPS.layers.set(key, bitmap);
    return bitmap;
  }

  function drawMaterialTexture(material, directionalLight, index, mmScale) {
    if (material !== "print3d" && material !== "lcp") return;
    const bitmap = materialTextureBitmaps(material, index, mmScale);
    let highlightAlpha;
    if (material === "print3d") {
      const ridgeLight = smoothstep(-1, 1, directionalLight);
      highlightAlpha = .03 + ridgeLight * .05;
    } else {
      // Anisotropic sheen: the radial streaks flash as they turn through the fixed light.
      const sheen = smoothstep(-.2, .9, directionalLight);
      highlightAlpha = .035 + sheen * .065;
    }
    const paint = image => ctx.drawImage(image, bitmap.x, bitmap.y,
      image.width / bitmap.pixelsPerMm, image.height / bitmap.pixelsPerMm);
    if (material === "print3d") paint(bitmap.layers[0]);
    ctx.save();
    ctx.globalAlpha *= highlightAlpha;
    paint(bitmap.layers[1]);
    ctx.restore();
    if (material === "lcp") paint(bitmap.layers[0]);
  }

  function buildBladeGeometry() {
    return window.FanBladeGeometry.createBladeOutline({
      edgeRadiusMm: EDGE_ARC_MM, hubRadiusMm: HUB_MM, tipRadiusMm: TIP_MM,
      edgeOffset: EDGE_OFFSET, leadingTipRadiusMm: LEAD_TIP_FILLET_MM,
      trailingTipRadiusMm: TRAIL_TIP_FILLET_MM,
    });
  }
  function makeDust() {
    let seed = 1207;
    const random = () => {
      seed = (seed * 1664525 + 1013904223) >>> 0;
      return seed / 0x100000000;
    };
    return Array.from({ length: 28 }, () => {
      const angle = random() * Math.PI * 2;
      const radius = Math.sqrt(.06 + random() * .78);
      return {
        x: Math.cos(angle) * radius,
        y: Math.sin(angle) * radius,
        size: .002 + random() * .006,
        alpha: .12 + random() * .25,
      };
    });
  }
  let pendingFeedbackNotice = null;
  let messageReady = false;
  const state = {
    omega: 0,
    angle: 0,
    totalRadians: serverClient ? serverClient.snapshot.total_turns * Math.PI * 2 : 0,
    brokenBlades: Array(BLADE_COUNT).fill(null),
    flyouts: [],
    pointer: null,
    lastFrame: 0,
    lastReadout: 0,
    animationTime: 0,
    size: 0,
    dpr: 1,
    framePending: false,
    campaign: loadCampaign(),
    lastSaveAt: 0,
    lastWorkshopReadout: 0,
    breakNotice: null,
    feedbackNotice: pendingFeedbackNotice,
    controlPresses: new Set(),
    controlsNeedRefresh: false,
    sessionStartAirflow: 0,
    sessionMaxRpm: 0,
  };
  const thermalControls = [["ambientC", 1], ["ratedRiseC", 1], ["ratedEfficiency", 100],
    ["copperLossFraction", 100], ["coolingSpeedFactor", 100], ["heatCapacity", 1],
    ["heatTorqueLimit", 1], ["protectionStartC", 1], ["protectionFullC", 1],
    ["minimumTorqueFraction", 100], ["protectionExponent", 1]];
  const challenge = { mode: "normal", phase: "idle", score: 0, elapsed: 0, startedAt: 0,
    timer: null, stopRotorActive: false, retryHold: false };
  const challengeActive = () => !["idle", "finished"].includes(challenge.phase);
  const stopChallengeRunning = () => challenge.stopRotorActive;
  messageReady = true;
  if (state.feedbackNotice) renderMessage();
  function restoreBrokenBlades(indices) {
    state.brokenBlades.fill(null);
    for (const index of indices) state.brokenBlades[index] = { stubRadiusMm: HUB_MM + 2, seed: 0 };
  }
  function currentBrokenIndices() {
    return state.brokenBlades.map((damage, index) => damage ? index : null).filter(index => index !== null);
  }
  // Owned impellers are kept in inventory with their own broken-blade state; fresh=true installs a new set.
  function installImpeller(id, fresh) {
    const campaign = state.campaign;
    if (id !== campaign.material) campaign.storedBrokenBlades[campaign.material] = currentBrokenIndices();
    if (!campaign.ownedMaterials.includes(id)) campaign.ownedMaterials.push(id);
    campaign.material = id;
    if (id === "print3d" && !campaign.printReadyAt) {
      campaign.printReadyAt = gameNow() + GAME_CATALOG.materials.print3d.printSeconds * 1000;
    }
    restoreBrokenBlades(fresh ? [] : campaign.storedBrokenBlades[id] || []);
    delete campaign.storedBrokenBlades[id];
  }
  state.sessionStartAirflow = state.campaign.totalAirflow;
  restoreBrokenBlades(state.campaign.brokenBlades);
  function initializeV2() {
    // The standalone demo and production page share this engine; the debug panel exists only in the demo.
    const retry = document.getElementById("v2Retry") || document.getElementById("gameRetry");
    const byId = id => document.getElementById(id);
    const physicsDefaults = () => v2Config.resolve({
      gearImpactPressureThreshold: GAME_CATALOG.gearWear.pressureThresholdMpa,
      ...GAME_CATALOG.physics,
      ...(physxDemo ? v2Config.physxDefaults : {}),
    });
    v2Physics = physicsDefaults();
    v2DesiredPhysics = { ...v2Physics };
    v2Tuning = Object.fromEntries(Object.keys(GAME_CATALOG.tuning).map(key => [
      key, tuning[key] && tuning[key].value !== "" ? Number(tuning[key].value) : GAME_CATALOG.tuning[key],
    ]));
    const bladeFriction = byId("v2BladeFriction");
    if (bladeFriction) bladeFriction.value = String(v2Tuning.bladeFriction);
    v2DesiredTuning = { ...v2Tuning };
    const syncPressMax = () => {
      if (window.FanGameV2Press) window.FanGameV2Press.setMax(v2DesiredPhysics.maxPressForce);
    };
    const controls = new Map();
    for (const [key, defaultSpec] of Object.entries({
      ...v2Config.settings,
      ...(physxEngine ? v2Config.physxSettings : {}),
    })) {
      const spec = physxEngine && key === "padMassGrams"
        ? { ...defaultSpec, min: 1, max: 80 } : defaultSpec;
      const input = byId(`v2-${key}`);
      if (!input) continue;
      input.min = String(spec.min);
      input.max = String(spec.max);
      input.value = String(v2Physics[key]);
      controls.set(key, input);
      input.addEventListener("input", event => {
        const value = Number(input.value);
        if (!input.value.trim() || !Number.isFinite(value) || value < spec.min || value > spec.max
          || key === "bruisePressure" && value >= v2DesiredPhysics.cutPressure
          || key === "cutPressure" && value <= v2DesiredPhysics.bruisePressure
          || key === "fingerMassGrams" && value <= v2DesiredPhysics.padMassGrams
          || key === "padMassGrams" && v2DesiredPhysics.fingerMassGrams !== undefined
            && value >= v2DesiredPhysics.fingerMassGrams
          || physxEngine && (key === "fingerLengthMm" && value < 2 * v2DesiredPhysics.padTravelMm + 1
            || key === "padTravelMm" && v2DesiredPhysics.fingerLengthMm < 2 * value + 1)) {
          input.setAttribute("aria-invalid", "true");
          return;
        }
        input.removeAttribute("aria-invalid");
        if (value === v2DesiredPhysics[key]) return;
        v2DesiredPhysics[key] = value;
        if (key === "maxPressForce") syncPressMax();
        v2.afterPending(() => { v2Physics[key] = value; }, event);
      });
      input.addEventListener("change", () => {
        if (input.getAttribute("aria-invalid") !== "true") return;
        input.value = String(v2DesiredPhysics[key]);
        input.removeAttribute("aria-invalid");
        setShopStatus(key === "fingerMassGrams" || key === "padMassGrams" && physxEngine
          ? "手指总质量必须大于指腹质量，且参数必须在允许范围内。"
          : physxEngine && (key === "fingerLengthMm" || key === "padTravelMm")
          ? "手指轴段长度至少为两倍指腹行程加 1 mm 圆柱重叠余量，且参数必须在允许范围内。"
          : key === "bruisePressure" || key === "cutPressure"
          ? "切伤压强阈值必须高于撞伤阈值，且参数必须在允许范围内。"
          : `新版物理参数需在 ${spec.min}–${spec.max} 范围内。`, true);
      });
    }
    const flagControls = new Map();
    for (const key of Object.keys(v2Config.flags || {})) {
      const input = byId(`v2-${key}`);
      if (!input) continue;
      input.checked = v2Physics[key];
      flagControls.set(key, input);
      input.addEventListener("change", event => {
        const value = input.checked;
        if (value === v2DesiredPhysics[key]) return;
        v2DesiredPhysics[key] = value;
        const other = key === "frameEntryOnly" ? "frameDistanceRelease"
          : key === "frameDistanceRelease" ? "frameEntryOnly" : null;
        if (value && other) {
          v2DesiredPhysics[other] = false;
          byId(`v2-${other}`).checked = false;
        }
        v2.afterPending(() => {
          v2Physics[key] = value;
          if (value && other) v2Physics[other] = false;
        }, event);
      });
    }
    byId("v2PhysicsReset")?.addEventListener("click", event => {
      const defaults = physicsDefaults();
      Object.assign(v2DesiredPhysics, defaults);
      for (const [key, input] of controls) {
        input.value = String(defaults[key]);
        input.removeAttribute("aria-invalid");
      }
      for (const [key, input] of flagControls) input.checked = defaults[key];
      syncPressMax();
      v2.afterPending(() => Object.assign(v2Physics, defaults), event);
    });
    byId("v2ResetFingers")?.addEventListener("click", event => {
      if (remoteGame || challengeActive() || v2FingerResetPending) return;
      if (state.pointer) releasePointer();
      v2FingerResetPending = true;
      v2.afterPending(() => {
        const campaign = state.campaign;
        campaign.fingerCount = campaign.fingerLimit;
        campaign.fingerDate = currentDateKey();
        campaign.bruiseUntil = 0;
        v2FingerResetPending = false;
        v2InjuryMarker = null;
        renderV2FingerStatus();
        renderWorkshop();
        setShopStatus("手指状态已重置。");
        persistCampaign(true);
        scheduleMaintenance();
        draw();
      }, event);
    });
    syncPressMax();
    let lastBladeFriction = bladeFriction ? bladeFriction.value : "";
    bladeFriction?.addEventListener("input", event => {
      const value = Number(bladeFriction.value);
      if (!bladeFriction.value.trim() || !Number.isFinite(value) || value < 0 || value > 2) {
        bladeFriction.value = lastBladeFriction;
      } else {
        lastBladeFriction = bladeFriction.value;
        v2DesiredTuning.bladeFriction = value;
        v2.afterPending(() => { v2Tuning.bladeFriction = value; }, event);
      }
    });
    const trailToggle = byId("v2ShowTrail");
    if (trailToggle) {
      trailToggle.checked = false;
      trailToggle.addEventListener("change", () => {
        v2TrailEnabled = trailToggle.checked;
        v2Trail = [];
        draw();
      });
    }
    const monitorAllowed = physxEngine && (serverClient ? window.__FAN_GAME_DEBUG === true
      : new URLSearchParams(window.location.search || "").get("debug") === "1");
    if (monitorAllowed) {
      if (!window.FanGameLoadMonitor) throw new Error("碰撞监控模块未加载。");
      loadMonitor = window.FanGameLoadMonitor.mount({ document, window, onChange: wakeAnimation });
      const names = ["View", "Geometry", "Shaft", "Pad", "Rest", "Blade", "BladeLabel", "Frame", "FrameLabel", "Stats"];
      const elements = Object.fromEntries(names.map(name => [name, byId(`fingerSide${name}`)]));
      if (Object.values(elements).some(element => !element)) throw new Error("手指侧视图未加载。");
      elements.View.hidden = false;
      fingerSideView = { elements, sample: null, rendered: null, paused: false };
    }
    const getLogContext = () => ({
        build: physxEngine ? "physx-compliant-production-1" : "physics-v2-manual-recording-1",
        engine: physxEngine ? "physx-compliant" : "legacy",
        ...(physxEngine ? { physicsPackage: "physx-js-webidl", physicsVersion: "2.9.1" } : {}),
        userAgent: window.navigator.userAgent,
        viewport: { width: window.innerWidth, height: window.innerHeight, dpr: window.devicePixelRatio },
        visibility: document.visibilityState,
        desiredTuning: { ...v2DesiredTuning, physics: { ...v2DesiredPhysics } },
        desiredSweatFullPressSeconds,
        press: window.FanGameV2Press ? window.FanGameV2Press.snapshot() : null,
        trace: v2TrailEnabled,
      });
    let diagnostics = null;
    if (window.FanGameV2Log) {
      if (!serverClient) {
        diagnostics = window.FanGameV2Log.mount({ window, document, getContext: getLogContext,
          ...(isolatedDemo ? { storageKey: `fanGameDebug.lastPause.${saveNamespace}`, uploadConfig: { enabled: false } } : {}) });
      } else if (window.__FAN_GAME_DEBUG_LOG_UPLOAD === true) {
        let storage;
        try { storage = window.localStorage; }
        catch (error) { console.warn("暂停日志无法使用浏览器存储。", error); }
        diagnostics = window.FanGameV2Log.createUploader({
          window, storage, getContext: getLogContext,
          report: (text, isError) => setShopStatus(text, isError),
          config: { enabled: true, csrf_token: () => serverClient.snapshot.csrf_token },
        });
      }
    }
    window.FanGamePauseUI.show("physics", "正在准备物理引擎，请稍候…", true, { immediate: true });
    v2 = v2Factory.create({
      canvas,
      diagnostics,
      press: window.FanGameV2Press || null,
      trace: () => v2TrailEnabled,
      loadDiagnostics: () => Boolean(loadMonitor && loadMonitor.enabled()),
      fingerSideView: () => Boolean(fingerSideView),
      getRotorLocked: () => torqueMeasurement,
      getState: () => state,
      getInjuryCutoff: () => challenge.phase === "running"
        && (challenge.terminal || !(challenge.mode === "stop" && challenge.hold))
        ? (challenge.terminalAt ?? challenge.deadline) / 1000 : null,
      getCampaign: () => ({ ...JSON.parse(JSON.stringify(state.campaign)),
        bruised: state.campaign.bruiseUntil > gameNow() }),
      getTuning: () => ({ ...v2Tuning, physics: { ...v2Physics,
        frameDistanceRelease: !physxEngine && stopChallengeRunning() ? false : v2Physics.frameDistanceRelease } }),
      getCatalog: () => serverClient ? GAME_CATALOG : {
        ...GAME_CATALOG, sweat: { ...GAME_CATALOG.sweat, fullPressSeconds: sweatFullPressSeconds },
      },
      getMotor: endTime => {
        if (!debugMotor) return null;
        const start = stopChallengeRunning()
          ? challenge.phase === "running" ? challenge.startedAt / 1000 : null : debugMotor.startedAt;
        const end = Number.isFinite(endTime) ? endTime : performance.now() / 1000;
        if (debugMotor.thermal) return { ...debugMotor, thermalStart: start, frameEndTime: end };
        return { ...debugMotor, elapsed: start === null ? 0 : Math.max(0, end - start) };
      },
      ...(window.__FAN_GAME_WORKER_URL ? { workerUrl: window.__FAN_GAME_WORKER_URL } : {}),
      ...(isolatedDemo ? { recoverInputDelay: true } : {}),
      ...(physxEngine ? { fixedInputStep: true } : {}),
      ...(physxEngine ? { workerType: "module", startupTimeoutMs: 30000, reuseWorker: true } : {}),
      onInitializing: () => {
        window.FanGamePauseUI.show("physics", "正在准备物理引擎，请稍候…", true, { immediate: true });
      },
      onBatch: applyV2Batch,
      onFailure: reason => {
        if (loadMonitor) loadMonitor.pause(reason);
        if (fingerSideView) { fingerSideView.paused = true; fingerSideView.rendered = null; }
        Object.assign(v2Tuning, v2DesiredTuning);
        Object.assign(v2Physics, v2DesiredPhysics);
        sweatFullPressSeconds = desiredSweatFullPressSeconds;
        v2FingerRefreshPending = false;
        v2FingerResetPending = false;
        torqueMeasurementPending = false;
        const toggle = document.getElementById("torqueMeasurementToggle");
        if (toggle) toggle.disabled = false;
        if (torqueMeasurement) document.getElementById("torqueMeasurementValue").textContent = "—";
        releasePointer();
        stopV2CollisionSound();
        setShopStatus(`物理引擎已暂停：${reason}。未完成的计算未计入，请点击恢复。`, true);
        if (retry) window.FanGamePauseUI.show("physics", `物理引擎已暂停：${reason}。未完成的计算未计入，请点击恢复。`);
        if (challengeActive()) {
          if (remoteGame) remoteGame.fail(new Error(reason));
          void interruptChallenge(reason);
        }
        updateReadout();
        draw();
      },
      onReady: () => {
        if (fingerSideView) {
          Object.assign(fingerSideView, { sample: null, rendered: null, paused: false });
          fingerSideView.elements.Geometry.setAttribute("visibility", "hidden");
          fingerSideView.elements.Stats.textContent = "等待物理状态";
        }
        if (retry) window.FanGamePauseUI.clear("physics");
        if (remoteGame && remoteGame.physicsRecoveryRequired) {
          remoteGame.physicsRecoveryRequired = false;
          if (remoteGame.reconnectAfterPhysics && !document.hidden && !remoteGame.busy) {
            remoteGame.reconnectAfterPhysics = false;
            window.FanGamePauseUI.show("connection", "正在重新连接服务器，请稍候…", true);
            void remoteGame.reconnect();
          }
        }
        if (state.feedbackNotice && (state.feedbackNotice.text.startsWith("物理引擎已暂停：")
          || state.feedbackNotice.text === "物理引擎正在初始化…")) {
          setShopStatus("物理引擎已就绪；可以拨动风扇。");
        }
      },
      wake: wakeAnimation,
    });
    if (retry) retry.addEventListener("click", () => {
      window.FanGamePauseUI.show("physics", "正在恢复物理引擎，请稍候…", true);
      v2.resume();
    });
    if (!v2.paused()) setShopStatus(state.campaign.fingerCount > 0
      ? "物理引擎正在初始化…" : "今日手指已用完，次日 0 点（北京时间）刷新。", state.campaign.fingerCount === 0);
  }

  const challengeMode = document.getElementById("challengeMode");
  const challengeModeMenu = document.getElementById("challengeModeMenu");
  const challengeModeOptions = ["normal", "airflow", "stop"].map(mode =>
    document.getElementById(`challengeModeOption${mode[0].toUpperCase()}${mode.slice(1)}`));
  const challengeToggle = document.getElementById("challengeToggle");
  const challengeResult = document.getElementById("challengeResult");
  const challengeModeLabels = { normal: "常规模式", airflow: "30秒风量挑战", stop: "速停风扇挑战" };
  const CHALLENGE_HINT_KEY = "fanGame.challengeModeHint";
  const CHALLENGE_HINT_SEEN_KEY = "fanGame.challengeModeHintSeen";
  let challengeHintSeen = false;
  let challengeHintTurns = 0;
  let challengeHintDirty = false;
  let challengeHintSavedAt = performance.now();
  let challengeHintArtificialCoast = false;
  try {
    challengeHintSeen = window.localStorage.getItem(CHALLENGE_HINT_SEEN_KEY) === "1";
    const raw = window.localStorage.getItem(CHALLENGE_HINT_KEY);
    if (raw) {
      const saved = JSON.parse(raw);
      if (!saved || typeof saved !== "object" || !Number.isFinite(saved.turns) || saved.turns < 0) {
        throw new Error("模式提示记录格式无效。");
      }
      if (saved.seen === true && !challengeHintSeen) {
        challengeHintSeen = true;
        window.localStorage.setItem(CHALLENGE_HINT_SEEN_KEY, "1");
      }
      challengeHintTurns = Math.min(100, saved.turns);
    }
  } catch (error) {
    console.warn("无法读取或保存模式提示记录，本次提示状态仅保留在当前页面。", error);
  }
  function persistChallengeHint() {
    if (!challengeHintDirty) return;
    challengeHintSavedAt = performance.now();
    try {
      window.localStorage.setItem(CHALLENGE_HINT_KEY, JSON.stringify({ turns: challengeHintTurns }));
      challengeHintDirty = false;
    } catch (error) {
      console.warn("无法保存模式提示记录，本次提示状态仅保留在当前页面。", error);
    }
  }
  function renderChallengeHint() {
    challengeMode?.classList.toggle("is-challenge-hint", !challengeHintSeen && challengeHintTurns >= 100);
  }
  function recordChallengeHintRotation(delta) {
    if (challengeHintSeen || challengeHintTurns >= 100 || delta >= 0
      || debugMotor || stopChallengeRunning() || challengeHintArtificialCoast) return;
    challengeHintTurns = Math.min(100, challengeHintTurns - delta / (Math.PI * 2));
    challengeHintDirty = true;
    if (challengeHintTurns >= 100) {
      renderChallengeHint();
      persistChallengeHint();
    } else if (performance.now() - challengeHintSavedAt >= 5000) {
      persistChallengeHint();
    }
  }
  renderChallengeHint();
  function setChallengeModeMenu(open, focusMode = null) {
    if (open && !challengeHintSeen) {
      challengeHintSeen = true;
      challengeHintDirty = false;
      renderChallengeHint();
      try {
        window.localStorage.setItem(CHALLENGE_HINT_SEEN_KEY, "1");
      } catch (error) {
        console.warn("无法保存模式提示记录，本次提示状态仅保留在当前页面。", error);
      }
    }
    challengeModeMenu.hidden = !open;
    challengeMode.setAttribute("aria-expanded", String(open));
    if (focusMode) challengeModeOptions.find(option => option.dataset.mode === focusMode)?.focus?.();
  }
  const CHALLENGE_SAVE_KEY = `fanSpinnerChallenges.${saveNamespace}`;
  let localChallengeRecords = {};
  try {
    localChallengeRecords = JSON.parse(window.localStorage.getItem(CHALLENGE_SAVE_KEY) || "{}");
    if (!localChallengeRecords || typeof localChallengeRecords !== "object" || Array.isArray(localChallengeRecords)) {
      throw new Error("本地挑战记录格式无效。");
    }
  } catch (error) {
    console.warn("无法读取本地挑战记录。", error);
    localChallengeRecords = {};
  }
  function challengeRecords(date = currentDateKey()) {
    if (remoteGame) return remoteGame.snapshot.challenge_records || {};
    const records = {};
    for (const kind of ["airflow", "stop"]) {
      const saved = localChallengeRecords[kind] || {};
      records[`${kind}_personal_today`] = saved.date === date ? saved.today : null;
      records[`${kind}_personal_best`] = saved.best;
    }
    return records;
  }
  function saveLocalChallenge(score, date) {
    const kind = challenge.mode, previous = localChallengeRecords[kind], saved = previous || {};
    const best = (old, value) => Number.isFinite(old)
      ? kind === "airflow" ? Math.max(old, value) : Math.min(old, value) : value;
    localChallengeRecords[kind] = { date,
      today: best(saved.date === date ? saved.today : null, score), best: best(saved.best, score) };
    try {
      window.localStorage.setItem(CHALLENGE_SAVE_KEY, JSON.stringify(localChallengeRecords));
      return true;
    }
    catch (error) {
      if (previous === undefined) delete localChallengeRecords[kind];
      else localChallengeRecords[kind] = previous;
      console.warn("无法保存本地挑战记录。", error);
      setShopStatus("浏览器阻止了本地挑战记录保存。", true);
      return false;
    }
  }
  function showChallengeResult(outcome, score, reason, newRecords, reward) {
    const mode = challenge.mode, records = challengeRecords();
    const format = value => Number.isFinite(value) ? value.toFixed(2) : "—";
    const unit = mode === "airflow" ? "ft³" : "秒";
    document.getElementById("challengeResultTitle").textContent =
      `${mode === "airflow" ? "风量挑战" : "速停挑战"}${outcome === "completed" ? "完成" : "失败"}`;
    document.getElementById("challengeResultScoreLabel").textContent = mode === "airflow" ? "本次风量" : "本次用时";
    document.getElementById("challengeResultScore").textContent = format(score);
    document.getElementById("challengeResultUnit").textContent = unit;
    const rewardElement = document.getElementById("challengeResultReward");
    rewardElement.hidden = reward === null;
    rewardElement.textContent = reward === null ? "" : `奖励 +${reward} ft³`;
    const today = format(records[`${mode}_personal_today`]);
    const best = format(records[`${mode}_personal_best`]);
    document.getElementById("challengeResultDetails").textContent = outcome === "failed"
      ? (reason || "未完成") : `${reason === "罚时耗尽时间" ? `${reason} · ` : ""}今日 ${today} ${unit} · 历史 ${best} ${unit}`;
    for (const [element, prefix, labels] of [
      ["challengeResultPersonal", "个人", [["personal_today", "今日"], ["personal_best", "历史"]]],
      ["challengeResultServer", "服务器", [["server_today", "今日"], ["server_week", "本周"]]],
    ]) {
      const periods = labels.filter(([key]) => newRecords?.[key]).map(([, label]) => label);
      document.getElementById(element).textContent = periods.length ? `${prefix}${periods.join("、")}新纪录` : "";
    }
    challengeResult.hidden = false;
  }
  function renderChallenge() {
    if (!challengeMode || !challengeToggle) return;
    const mode = challenge.mode, records = challengeRecords();
    window.FanGameV2Press?.setChallengeActive(challengeActive());
    const frameDistanceRelease = document.getElementById("v2-frameDistanceRelease");
    if (frameDistanceRelease) {
      frameDistanceRelease.disabled = !physxEngine && stopChallengeRunning();
      frameDistanceRelease.title = !physxEngine && stopChallengeRunning() ? "速停挑战期间禁用扇框距离降高" : "";
    }
    const format = value => Number.isFinite(value) ? value.toFixed(2) : "—";
    challengeMode.disabled = Boolean(challenge.finishing) || ["starting", "arming"].includes(challenge.phase);
    document.getElementById("challengeModeLabel").textContent = challengeModeLabels[mode];
    challengeMode.setAttribute("aria-label", `游戏模式：${challengeModeLabels[mode]}`);
    for (const option of challengeModeOptions) {
      option.setAttribute("aria-checked", String(option.dataset.mode === mode));
      option.disabled = challengeMode.disabled;
    }
    if (challengeMode.disabled) setChallengeModeMenu(false);
    challengeToggle.hidden = mode === "normal";
    challengeToggle.disabled = Boolean(challenge.finishing) || ["starting", "arming"].includes(challenge.phase)
      || Boolean(remoteGame && !remoteGame.ready);
    challengeToggle.textContent = challengeActive() ? "结束"
      : mode === "stop" && state.brokenBlades.some(Boolean) ? "请确保叶轮完好" : "开始";
    challengeToggle.dataset.active = String(challengeActive());
    document.getElementById("normalMetrics").hidden = mode !== "normal";
    const metrics = document.getElementById("challengeMetrics");
    metrics.hidden = mode === "normal";
    metrics.style.gridTemplateColumns = "";
    document.getElementById("challengeMetric4").hidden = false;
    const labels = mode === "airflow"
      ? ["实时风量", "本次风量", "今日最高", "历史最高"]
      : ["电机功率", "本次时长", "今日最快", "历史最快"];
    const values = mode === "airflow"
      ? [currentAirflowCfm(), challenge.score, records.airflow_personal_today, records.airflow_personal_best]
      : [challengeActive() && stopChallengeRunning() ? motorPower : 0, challenge.elapsed,
        records.stop_personal_today, records.stop_personal_best];
    const units = mode === "airflow" ? ["CFM", "ft³", "ft³", "ft³"] : ["W", "秒", "秒", "秒"];
    for (let i = 0; i < 4; i += 1) {
      document.getElementById(`challengeLabel${i + 1}`).textContent = labels[i];
      document.getElementById(`challengeValue${i + 1}`).textContent = format(values[i]);
      document.getElementById(`challengeUnit${i + 1}`).textContent = units[i];
    }
    const countdown = document.getElementById("challengeCountdown");
    const counting = !challenge.finishing && !challenge.terminal
      && (challenge.phase === "preparing" || challenge.phase === "running");
    const temperature = document.getElementById("challengeTemperature");
    temperature.hidden = mode !== "stop" || !counting || !Number.isFinite(motorTemperature);
    if (!temperature.hidden) {
      const value = `${motorTemperature.toFixed(1)} °C`;
      document.getElementById("challengeTemperatureValue").textContent = value;
      temperature.setAttribute("aria-label", `电机温度 ${value}`);
      temperature.classList.toggle("is-overheated", motorTemperature >= debugMotor.thermal.protectionStartC);
    }
    countdown.hidden = !counting;
    countdown.classList.toggle("challenge-holding", Boolean(counting && challenge.hold));
    if (counting) {
      const remaining = Math.max(0, (challenge.deadline - performance.now()) / 1000);
      countdown.textContent = challenge.hold ? "保持" : challenge.phase === "preparing" ? `准备 ${Math.ceil(remaining)}`
        : mode === "stop" ? `${Math.min(challenge.timeout, challenge.elapsed).toFixed(1)} 秒`
          : `${remaining.toFixed(1)} 秒`;
    }
  }
  function scheduleChallengeTick() {
    if (challenge.timer !== null) window.clearTimeout(challenge.timer);
    challenge.timer = window.setTimeout(() => {
      challenge.timer = null;
      if (!challengeActive() || challenge.finishing) return;
      const now = performance.now();
      if (challenge.phase === "preparing") {
        if (now >= challenge.deadline) void beginChallengeTiming();
      } else if (challenge.phase === "running") {
        if (challenge.mode === "stop" && !challenge.terminal) {
          challenge.elapsed = Math.max(0, (now - challenge.startedAt) / 1000 + challenge.penaltySeconds);
        }
        if (now >= challenge.deadline) {
          if (challenge.mode === "stop") {
            if (!challenge.hold && !challenge.terminal) void checkStopTimeout();
          } else {
            void finishChallenge("completed", "超时");
          }
        }
      }
      renderChallenge();
      if (challengeActive() && !challenge.finishing) scheduleChallengeTick();
    }, 50);
  }
  async function checkStopTimeout() {
    if (challenge.timeoutCheck) return;
    const check = {};
    challenge.timeoutCheck = check;
    try {
      await v2.drainThroughNow();
      if (challenge.timeoutCheck !== check) return;
      challenge.timeoutCheck = null;
      if (challenge.phase === "running" && challenge.mode === "stop" && !challenge.finishing
          && !challenge.terminal && !challenge.hold && performance.now() >= challenge.deadline) {
        challenge.elapsed = challenge.timeout;
        await finishChallenge("failed", "超时");
      }
    } catch (error) {
      if (challenge.timeoutCheck !== check) return;
      challenge.timeoutCheck = null;
      if (challengeActive() && !challenge.finishing) await interruptChallenge(error.message);
    }
  }
  async function beginChallengeTiming() {
    if (challenge.phase !== "preparing" || challenge.finishing) return;
    challenge.phase = "arming";
    renderChallenge();
    try {
      if (challenge.cancelRequested) {
        await finishChallenge("abandoned");
        return;
      }
      if (challenge.finishing || challenge.phase !== "arming") return;
      challenge.startedAt = remoteGame ? remoteGame.startChallengeTiming() : performance.now();
      challenge.elapsed = 0;
      challenge.deadline = challenge.startedAt + (challenge.mode === "airflow" ? 30000 : challenge.timeout * 1000);
      challenge.phase = "running";
      if (challenge.mode === "airflow" && state.brokenBlades.every(Boolean)) {
        challenge.terminal = true;
        challenge.terminalAt = challenge.startedAt;
        void finishChallenge("completed");
      }
      scheduleChallengeTick();
      wakeAnimation();
    } catch (error) {
      await interruptChallenge(error.message);
    }
    renderChallenge();
  }
  async function startChallenge() {
    if (challengeActive() || challenge.mode === "normal" || !v2 || !v2.usable()
      || remoteGame && !remoteGame.ready) return;
    if (torqueMeasurement || torqueMeasurementPending) {
      setShopStatus("请先关闭叶轮转矩测量。", true);
      return;
    }
    const targetInput = document.getElementById("motorTargetRpm");
    const torqueInput = document.getElementById("motorMaxTorque");
    const timeoutInput = document.getElementById("stopTimeoutSeconds");
    const penalty = { ...GAME_CATALOG.challengePenalty };
    if (!serverClient) {
      for (const [key, id] of [["bruiseSeconds", "challengeBruisePenalty"], ["cutSeconds", "challengeCutPenalty"]]) {
        const input = document.getElementById(id);
        if (input) penalty[key] = input.value.trim() ? Number(input.value) : NaN;
      }
    }
    if (!Object.values(penalty).every(value => Number.isFinite(value) && value >= 0 && value <= 600)) {
      setShopStatus("挑战罚时须在 0–600 秒范围内。", true);
      return;
    }
    const targetRpm = !serverClient && targetInput ? Number(targetInput.value) : GAME_CATALOG.motor.targetRpm;
    const torque = !serverClient && torqueInput ? Number(torqueInput.value) : GAME_CATALOG.motor.maxTorque;
    const timeout = !serverClient && timeoutInput ? Number(timeoutInput.value) : GAME_CATALOG.motor.stopTimeoutSeconds;
    const thermal = { ...GAME_CATALOG.motor.thermal };
    if (!serverClient) {
      for (const [key, scale] of thermalControls) {
        const input = document.getElementById(`motorThermal-${key}`);
        if (input) thermal[key] = input.value.trim() ? Number(input.value) / scale : NaN;
      }
    }
    if (challenge.mode === "stop" && (!Number.isFinite(targetRpm) || targetRpm <= 0 || targetRpm > 30000
      || !Number.isFinite(torque) || torque <= 0 || !Number.isFinite(timeout) || timeout < 1 || timeout > 600
      || !v2Config.validMotorThermal(thermal))) {
      setShopStatus("请填写有效的电机及热保护参数、1–600 秒超时；保护温度须高于额定平衡温度，最低扭矩温度须更高。", true);
      return;
    }
    challengeResult.hidden = true;
    setChallengeModeMenu(false);
    challenge.phase = "starting";
    challenge.finishing = false;
    challenge.cancelRequested = false;
    challenge.terminal = false;
    challenge.terminalAt = null;
    challenge.hold = null;
    challenge.retryHold = false;
    challenge.score = challenge.elapsed = 0;
    challenge.penalty = penalty;
    challenge.penaltySeconds = 0;
    motorPower = 0;
    motorTemperature = null;
    renderChallenge();
    renderWorkshop();
    initializeSound();
    window.FanGamePauseUI.show("physics", "正在准备挑战，请稍候…", true);
    try {
      releasePointer();
      await v2.drainThroughNow();
      if (challenge.mode === "stop") {
        if (state.brokenBlades.some(Boolean)) {
          challenge.phase = "idle";
          window.FanGamePauseUI.clear("physics");
          setShopStatus("速停挑战需要完好的叶轮，请先更换叶轮。", true);
          renderWorkshop();
          renderChallenge();
          updateSound();
          return;
        }
        const inspection = await v2.inspectMotor({ targetOmega: targetRpm * Math.PI / 30, maxTorque: torque });
        if (inspection.stalled || inspection.resistance > torque || inspection.resistance <= 0) {
          challenge.phase = "idle";
          window.FanGamePauseUI.clear("physics");
          setShopStatus(inspection.stalled ? "电机堵转，无法开始速停挑战。"
            : inspection.resistance <= 0 ? "电机目标负载必须大于零，无法标定热保护。"
              : "电机扭矩不足以达到目标转速，无法开始速停挑战。", true);
          renderWorkshop();
          renderChallenge();
          updateSound();
          return;
        }
      }
      if (remoteGame) {
        window.FanGamePauseUI.show("physics", "正在同步挑战，请稍候…", true);
        await remoteGame.challengeAction("start", { kind: challenge.mode });
      }
      if (remoteGame && !challenge.cancelRequested && !challenge.finishing) {
        await remoteGame.challengeAction("ready", { challenge_id: remoteGame.challenge.id });
      }
      if (challenge.cancelRequested) {
        await finishChallenge("abandoned");
        return;
      }
      if (challenge.finishing) return;
      debugMotor = null;
      state.omega = 0;
      if (challenge.mode === "stop") {
        challenge.stopRotorActive = true;
        challenge.timeout = timeout;
        debugMotor = { targetOmega: targetRpm * Math.PI / 30, maxTorque: torque,
          thermal, generation: ++debugMotorGeneration };
        motorTemperature = thermal.ambientC + thermal.ratedRiseC;
      }
      setShopStatus("物理引擎正在初始化…");
      window.FanGamePauseUI.show("physics", "正在准备物理引擎，请稍候…", true);
      v2.restart();
      await v2.whenReady();
      if (challenge.finishing || challenge.phase !== "starting") return;
      if (challenge.cancelRequested) {
        await finishChallenge("abandoned");
        return;
      }
      challenge.phase = "preparing";
      challenge.deadline = performance.now() + 3000;
      scheduleChallengeTick();
      wakeAnimation();
    } catch (error) {
      if (!v2.paused()) window.FanGamePauseUI.clear("physics");
      if (challenge.phase !== "finished") await interruptChallenge(error.message);
    }
    renderWorkshop();
    renderChallenge();
  }
  function restoreChallengeRotor() {
    debugMotor = null;
    motorPower = 0;
    motorTemperature = null;
    if (stopChallengeRunning()) {
      state.omega = 0;
      challengeHintArtificialCoast = false;
    }
    state.flyouts = [];
    challenge.stopRotorActive = false;
    challenge.terminal = false;
    challenge.hold = null;
    challenge.timeoutCheck = null;
    challenge.retryHold = false;
    if (v2 && !v2.paused() && !document.hidden) {
      window.FanGamePauseUI.show("physics", "正在准备物理引擎，请稍候…", true);
      v2.restart();
    }
    else if (v2 && document.hidden) v2.suspend();
    persistCampaign(true);
    renderWorkshop();
    updateReadout();
    draw();
    updateSound();
  }
  async function interruptChallenge(reason) {
    challenge.finishing = false;
    challenge.phase = "finished";
    setShopStatus(`挑战已中断：${reason}`, true);
    if (challenge.timer !== null) window.clearTimeout(challenge.timer);
    challenge.timer = null;
    restoreChallengeRotor();
    renderChallenge();
  }
  async function finishChallenge(outcome, reason = "") {
    if (!challengeActive() || challenge.finishing) return;
    challenge.finishing = true;
    releasePointer();
    renderChallenge();
    try {
      let result = null;
      if (remoteGame) result = await remoteGame.challengeAction("finish", {
        challenge_id: remoteGame.challenge.id, outcome,
        ...(outcome === "completed" ? { end_observed_ms: Math.max(0,
          (challenge.terminalAt ?? (challenge.mode === "airflow" ? challenge.deadline : performance.now()))
            - remoteGame.sessionStartedAt) } : {}),
      });
      else await v2.drainThroughNow();
      let newRecords = null;
      let reward = null;
      if (outcome === "completed") {
        const score = remoteGame ? result.challenge.score : challenge.mode === "airflow" ? challenge.score : challenge.elapsed;
        if (challenge.mode === "stop") {
          if (remoteGame) {
            if (!Number.isSafeInteger(result.stop_reward_milli) || result.stop_reward_milli < 0) {
              throw new Error("服务器未返回有效的速停奖励。");
            }
            reward = result.stop_reward_milli / 1000;
          } else {
            reward = GAME_CATALOG.stopRewards.tiers.find(tier => score <= tier.maxSeconds)?.amount
              ?? GAME_CATALOG.stopRewards.completion;
            state.campaign.balance += reward;
          }
        }
        const date = currentDateKey();
        const oldRecords = !remoteGame ? challengeRecords(date) : null;
        if (!remoteGame && saveLocalChallenge(score, date)) {
          newRecords = {};
          for (const label of ["personal_today", "personal_best"]) {
            const old = oldRecords[`${challenge.mode}_${label}`];
            newRecords[label] = !Number.isFinite(old)
              || (challenge.mode === "airflow" ? score > old : score < old);
          }
        } else if (remoteGame) {
          newRecords = result.challenge_new_records;
          if (!newRecords || !["personal_today", "personal_best", "server_today", "server_week"]
            .every(key => typeof newRecords[key] === "boolean")) {
            newRecords = null;
            setShopStatus("服务器未返回有效的新纪录信息。", true);
          }
        }
        if (challenge.mode === "airflow") challenge.score = score;
        else challenge.elapsed = score;
      }
      challenge.phase = "finished";
      challenge.finishing = false;
      if (challenge.timer !== null) window.clearTimeout(challenge.timer);
      challenge.timer = null;
      restoreChallengeRotor();
      renderChallenge();
      if (outcome !== "abandoned") {
        showChallengeResult(outcome, challenge.mode === "airflow" ? challenge.score : challenge.elapsed, reason, newRecords, reward);
      }
    } catch (error) {
      await interruptChallenge(error.message);
    }
  }
  if (challengeMode && challengeToggle) {
    const changeChallengeMode = async next => {
      if (next === challenge.mode) return;
      if (challengeActive()) await finishChallenge("abandoned");
      challengeResult.hidden = true;
      setChallengeModeMenu(false);
      challenge.mode = next;
      challenge.score = challenge.elapsed = 0;
      renderChallenge();
      const dialog = document.getElementById("challengeHelp");
      document.getElementById("challengeHelpTitle").textContent = next === "airflow" ? "30秒风量挑战"
        : next === "stop" ? "速停风扇挑战" : "常规模式";
      document.getElementById("challengeHelpText").textContent = next === "airflow"
        ? "尽可能在 30 秒内拨出更多风量。手指撞伤或割伤会扣除剩余时间；时间耗尽或叶片全部损坏提前结算。挑战期间装备无法维修或更换，损耗和常规收益照常记录。"
        : next === "stop"
          ? `开始前请确保叶轮完好。风扇加速至约3000RPM后用手指制动风扇使电机升温，进而触发保护降低扭矩，更容易被截停。手指撞伤或割伤会增加用时；完全截停叶轮即成功，叶片损坏或超时未成功即失败。成功奖励按含罚时成绩计算：${GAME_CATALOG.stopRewards.tiers.map(tier => `${tier.maxSeconds}秒以内 ${tier.amount}`).join("、")}，其余完成奖励 ${GAME_CATALOG.stopRewards.completion} ft³。装备损耗计入库存。危险操作请勿在现实中尝试！`
          : "自由拨动风扇，累计风量和圈数，可在工坊更换或维修装备。";
      if (typeof dialog.showModal === "function" && !dialog.open) dialog.showModal();
    };
    challengeMode.addEventListener("click", () => {
      if (!challengeMode.disabled) setChallengeModeMenu(challengeModeMenu.hidden, challenge.mode);
    });
    challengeMode.addEventListener("keydown", event => {
      if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        setChallengeModeMenu(true, challenge.mode);
      }
    });
    challengeModeMenu.addEventListener("keydown", event => {
      const currentIndex = challengeModeOptions.indexOf(event.target);
      let nextIndex = currentIndex;
      if (event.key === "ArrowDown") nextIndex = (currentIndex + 1) % challengeModeOptions.length;
      else if (event.key === "ArrowUp") nextIndex = (currentIndex - 1 + challengeModeOptions.length) % challengeModeOptions.length;
      else if (event.key === "Home") nextIndex = 0;
      else if (event.key === "End") nextIndex = challengeModeOptions.length - 1;
      else if (event.key === "Escape") {
        event.preventDefault();
        setChallengeModeMenu(false);
        challengeMode.focus?.();
        return;
      } else return;
      event.preventDefault();
      challengeModeOptions[nextIndex].focus?.();
    });
    for (const option of challengeModeOptions) {
      option.addEventListener("click", () => {
        setChallengeModeMenu(false);
        challengeMode.focus?.();
        void changeChallengeMode(option.dataset.mode);
      });
    }
    challengeToggle.addEventListener("click", () => {
      if (challengeActive()) void finishChallenge("abandoned");
      else void startChallenge();
    });
    document.getElementById("challengeResultClose").addEventListener("click", () => {
      challengeResult.hidden = true;
    });
    document.getElementById("challengeResultViewRecords").addEventListener("click", () => {
      challengeResult.hidden = true;
      if (narrowQuery.matches) {
        setWorkshopOpen(true);
        document.getElementById("workshop").scrollTop = 0;
        document.getElementById("workshopClose").focus({ preventScroll: true });
        return;
      }
      const records = document.getElementById("v2ServerRecords");
      records.focus({ preventScroll: true });
      records.scrollIntoView({ block: "start", behavior: "auto" });
    });
  }

  const rpm = () => Math.abs(state.omega) * 60 / (Math.PI * 2);
  // Canvas angles increase clockwise; the fan's forward direction is counterclockwise.
  const signedRpm = () => -state.omega * 60 / (Math.PI * 2);
  // Daily resets follow the server's Asia/Shanghai calendar day (UTC+8, no DST).
  function currentDateKey() {
    const now = new Date(gameNow() + SHANGHAI_OFFSET_MS);
    return `${now.getUTCFullYear()}-${String(now.getUTCMonth() + 1).padStart(2, "0")}-${String(now.getUTCDate()).padStart(2, "0")}`;
  }
  function createCampaign() {
    return {
      balance: 0,
      totalAirflow: 0,
      todayAirflow: 0,
      todayMaxRpm: 0,
      bestRpm: 0,
      todayMaxAirflow: 0,
      bestAirflow: 0,
      date: currentDateKey(),
      material: "print3d",
      ownedMaterials: ["print3d"],
      bearing: "sleeve",
      ownedBearings: ["sleeve"],
      hand: "hand",
      ownedHands: ["hand"],
      bearingTurns: { sleeve: 0, fdb: 0, ball: 0 },
      bearingDamaged: { sleeve: false, fdb: false, ball: false },
      handDurability: { cots: GAME_CATALOG.hands.cots.maxDurability, gloves: GAME_CATALOG.hands.gloves.maxDurability },
      handContactSeconds: { cots: 0, gloves: 0 },
      sweat: 0,
      sweatRestAt: gameNow(),
      powderDurability: 0,
      printReadyAt: gameNow() + GAME_CATALOG.materials.print3d.printSeconds * 1000,
      brokenBlades: [],
      storedBrokenBlades: {},
      fingerCount: GAME_CATALOG.player.dailyFingerCount,
      fingerLimit: GAME_CATALOG.player.dailyFingerCount,
      nextFingerLimit: GAME_CATALOG.player.dailyFingerCount,
      fingerDate: currentDateKey(),
      bruiseUntil: 0,
    };
  }
  function sanitizeBladeIndices(values) {
    return Array.isArray(values)
      ? [...new Set(values.filter(index => Number.isInteger(index) && index >= 0 && index < BLADE_COUNT))]
      : [];
  }
  function campaignFromServer(snapshot) {
    const campaign = JSON.parse(JSON.stringify(snapshot));
    campaign.bearingDamaged = Object.fromEntries(Object.keys(GAME_CATALOG.bearings).map(id =>
      [id, campaign.bearingDamaged && campaign.bearingDamaged[id] === true]));
    for (const id of Object.keys(campaign.handDurability)) {
      campaign.handDurability[id] *= GAME_CATALOG.hands[id].maxDurability / 100;
    }
    return campaign;
  }
  function loadCampaign() {
    const initial = createCampaign();
    if (serverClient) return campaignFromServer(serverClient.snapshot.campaign);
    try {
      const raw = window.localStorage.getItem(SAVE_KEY);
      if (!raw) return initial;
      const saved = JSON.parse(raw);
      if (!saved || typeof saved !== "object" || saved.version !== 1) return initial;
      const nonnegative = value => Number.isFinite(Number(value)) ? Math.max(0, Number(value)) : 0;
      const known = (value, catalog) => Object.prototype.hasOwnProperty.call(catalog, value) ? value : null;
      const uniqueKnown = (values, catalog, fallback) => Array.isArray(values)
        ? [...new Set(values.filter(value => Object.prototype.hasOwnProperty.call(catalog, value)).concat(fallback))]
        : [...fallback];
      const result = {
        ...initial,
        balance: nonnegative(saved.balance),
        totalAirflow: nonnegative(saved.totalAirflow),
        todayAirflow: nonnegative(saved.todayAirflow),
        todayMaxRpm: nonnegative(saved.todayMaxRpm),
        bestRpm: nonnegative(saved.bestRpm),
        todayMaxAirflow: nonnegative(saved.todayMaxAirflow),
        bestAirflow: nonnegative(saved.bestAirflow),
        date: typeof saved.date === "string" ? saved.date : initial.date,
        material: known(saved.material, GAME_CATALOG.materials) || initial.material,
        ownedMaterials: uniqueKnown(saved.ownedMaterials, GAME_CATALOG.materials, initial.ownedMaterials),
        bearing: known(saved.bearing, GAME_CATALOG.bearings) || initial.bearing,
        ownedBearings: uniqueKnown(saved.ownedBearings, GAME_CATALOG.bearings, initial.ownedBearings),
        hand: known(saved.hand, GAME_CATALOG.hands) || initial.hand,
        ownedHands: uniqueKnown(saved.ownedHands, GAME_CATALOG.hands, initial.ownedHands),
        bearingTurns: { ...initial.bearingTurns },
        bearingDamaged: { ...initial.bearingDamaged },
        handDurability: { ...initial.handDurability },
        handContactSeconds: { ...initial.handContactSeconds },
        sweat: clamp(nonnegative(saved.sweat), 0, 1),
        sweatRestAt: nonnegative(saved.sweatRestAt) || gameNow(),
        powderDurability: clamp(nonnegative(saved.powderDurability), 0, GAME_CATALOG.consumables.powder.maxDurability),
        printReadyAt: nonnegative(saved.printReadyAt),
        brokenBlades: sanitizeBladeIndices(saved.brokenBlades),
        storedBrokenBlades: {},
        fingerCount: Number.isSafeInteger(saved.fingerCount) && saved.fingerCount >= 0
          && saved.fingerCount <= GAME_CATALOG.player.dailyFingerCount ? saved.fingerCount : initial.fingerCount,
        fingerDate: typeof saved.fingerDate === "string" ? saved.fingerDate : initial.fingerDate,
        bruiseUntil: nonnegative(saved.bruiseUntil),
      };
      if (result.material === "print3d" && !result.printReadyAt) {
        result.printReadyAt = gameNow() + GAME_CATALOG.materials.print3d.printSeconds * 1000;
      }
      if (!result.ownedMaterials.includes(result.material)) result.ownedMaterials.push(result.material);
      for (const id of result.ownedMaterials) {
        if (id !== result.material) {
          result.storedBrokenBlades[id] = sanitizeBladeIndices(saved.storedBrokenBlades && saved.storedBrokenBlades[id]);
        }
      }
      for (const id of Object.keys(result.bearingTurns)) result.bearingTurns[id] = nonnegative(saved.bearingTurns && saved.bearingTurns[id]);
      for (const id of Object.keys(result.bearingDamaged)) {
        result.bearingDamaged[id] = saved.bearingDamaged && saved.bearingDamaged[id] === true;
      }
      for (const id of Object.keys(result.handDurability)) {
        const maximum = GAME_CATALOG.hands[id].maxDurability;
        const raw = saved.handDurability && saved.handDurability[id];
        result.handDurability[id] = raw === undefined ? maximum : clamp(
          nonnegative(raw) * (saved.handDurabilityUnits === true ? 1 : maximum / 100), 0, maximum);
      }
      for (const id of Object.keys(result.handContactSeconds)) {
        result.handContactSeconds[id] = nonnegative(saved.handContactSeconds && saved.handContactSeconds[id]);
      }
      return result;
    } catch (error) {
      console.warn("无法读取风扇工坊存档，将使用新存档。", error);
      setShopStatus("无法读取本地存档，本次进度仅保留在当前页面。", true);
      return initial;
    }
  }
  function setShopStatus(text, isError = false) {
    shopStatus.textContent = text;
    shopStatus.classList.toggle("is-error", isError);
    pendingFeedbackNotice = { text, isError, until: performance.now() + NOTICE_DURATION_MS };
    if (messageReady) {
      state.feedbackNotice = pendingFeedbackNotice;
      renderMessage();
    }
  }
  function scheduleMessageRender(deadline) {
    if (messageTimer && messageTimerDeadline === deadline) return;
    if (messageTimer !== null) window.clearTimeout(messageTimer);
    messageTimerDeadline = deadline;
    messageTimer = window.setTimeout(() => {
      messageTimer = null;
      messageTimerDeadline = 0;
      renderMessage();
    }, Math.max(0, deadline - performance.now()));
  }
  function renderMessage() {
    const now = performance.now();
    const breakActive = state.breakNotice && now < state.breakNotice.until;
    const feedbackActive = state.feedbackNotice && now < state.feedbackNotice.until;
    const notice = breakActive ? { text: state.breakNotice.text, isError: true, until: state.breakNotice.until }
      : feedbackActive ? state.feedbackNotice : null;
    if (notice) {
      if (messageMode === "tip") tipRemainingMs = Math.max(0, tipRemainingMs - (now - tipStartedAt));
      messageMode = "notice";
      const brokenCount = breakActive ? state.brokenBlades.filter(Boolean).length : 0;
      message.textContent = notice.text + (brokenCount ? `已有 ${brokenCount} 片叶片断裂` : "");
      message.classList.remove("is-tip");
      message.classList.toggle("is-error", Boolean(notice.isError));
      scheduleMessageRender(notice.until);
      return;
    }
    if (messageMode !== "tip") {
      messageMode = "tip";
      tipStartedAt = now;
      if (tipRemainingMs <= 0) {
        gameplayTipIndex = (gameplayTipIndex + 1) % gameplayTips.length;
        tipRemainingMs = TIP_DURATION_MS;
      }
    } else if (now >= tipStartedAt + tipRemainingMs) {
      gameplayTipIndex = (gameplayTipIndex + 1) % gameplayTips.length;
      tipStartedAt = now;
      tipRemainingMs = TIP_DURATION_MS;
    }
    message.textContent = `小贴士：${gameplayTips[gameplayTipIndex]}`;
    message.classList.remove("is-error");
    message.classList.add("is-tip");
    scheduleMessageRender(tipStartedAt + tipRemainingMs);
  }
  let clearingLocalSave = false;
  function persistCampaign(force = false) {
    if (serverClient || clearingLocalSave) return;
    const now = performance.now();
    if (!force && now - state.lastSaveAt < 5000) return;
    state.campaign.brokenBlades = currentBrokenIndices();
    const data = { version: 1, ...state.campaign, handDurabilityUnits: true };
    try {
      window.localStorage.setItem(SAVE_KEY, JSON.stringify(data));
      state.lastSaveAt = now;
    } catch (error) {
      console.warn("无法保存风扇工坊存档，本次变化仅保留在当前页面。", error);
      setShopStatus("浏览器阻止了本地存档；当前页面关闭后，进度可能无法保留。", true);
    }
  }
  let maintenanceTimer = null;
  function recoverSweat(from, to) {
    const elapsed = Math.max(0, to - from) / 1000;
    state.campaign.sweat = Math.max(0, state.campaign.sweat - elapsed / GAME_CATALOG.sweat.recoverSeconds);
  }
  function syncSweatRecovery() {
    const campaign = state.campaign;
    if (state.pointer || !campaign.sweatRestAt) return;
    const now = gameNow();
    recoverSweat(campaign.sweatRestAt, now);
    campaign.sweatRestAt = now;
  }
  function renderV2FingerStatus() {
    const campaign = state.campaign;
    const status = document.getElementById("v2FingerStatus");
    const seconds = Math.max(0, Math.ceil((campaign.bruiseUntil - gameNow()) / 1000));
    status.hidden = false;
    status.textContent = `今日剩余手指 ${campaign.fingerCount} / ${campaign.fingerLimit}`
      + (campaign.fingerCount === 0 ? " · 已停用，次日 0 点（北京时间）刷新"
        : seconds ? ` · 撞伤恢复中（${seconds} 秒）` : "");
    status.classList.toggle("is-error", campaign.fingerCount === 0);
  }
  function syncV2FingerTime() {
    const campaign = state.campaign, today = currentDateKey();
    let changed = false;
    if (campaign.fingerDate !== today) {
      campaign.fingerDate = today;
      campaign.fingerLimit = campaign.nextFingerLimit;
      campaign.fingerCount = campaign.fingerLimit;
      changed = true;
    }
    if (campaign.bruiseUntil && campaign.bruiseUntil <= gameNow()) {
      campaign.bruiseUntil = 0;
      changed = true;
    }
    renderV2FingerStatus();
    return changed;
  }
  function maintainV2Fingers(event = null) {
    if (state.campaign.fingerDate !== currentDateKey() && v2 && v2.hasWork()) {
      if (!v2FingerRefreshPending) {
        v2FingerRefreshPending = true;
        v2.afterPending(() => {
          v2FingerRefreshPending = false;
          if (syncV2FingerTime()) {
            renderWorkshop();
            persistCampaign(true);
          }
          scheduleMaintenance();
        }, event);
      }
      return;
    }
    if (syncV2FingerTime()) {
      renderWorkshop();
      persistCampaign(true);
    }
  }
  function scheduleMaintenance() {
    if (maintenanceTimer !== null) window.clearTimeout(maintenanceTimer);
    maintenanceTimer = null;
    const campaign = state.campaign;
    const now = gameNow(), delays = [];
    if (campaign.printReadyAt > now) delays.push(Math.min(1000, campaign.printReadyAt - now));
    if (!state.pointer && campaign.sweat > 0) delays.push(1000);
    const dayMs = 24 * 3600 * 1000;
    delays.push(dayMs - (now + SHANGHAI_OFFSET_MS) % dayMs);
    if (campaign.bruiseUntil > now) delays.push(Math.min(1000, campaign.bruiseUntil - now));
    if (campaign.fingerDate !== currentDateKey()) delays.push(1000);
    if (!delays.length) return;
    maintenanceTimer = window.setTimeout(() => {
      maintenanceTimer = null;
      syncSweatRecovery();
      maintainV2Fingers();
      renderWorkshop();
      persistCampaign(true);
      scheduleMaintenance();
    }, Math.max(1, Math.min(...delays)));
  }
  function refreshDailyStats() {
    if (remoteGame) return;
    const today = currentDateKey();
    if (state.campaign.date !== today) {
      state.campaign.date = today;
      state.campaign.todayAirflow = 0;
      state.campaign.todayMaxRpm = 0;
      state.campaign.todayMaxAirflow = 0;
    }
  }
  function brokenBladeFactor() {
    const broken = state.brokenBlades
      .map((damage, index) => damage ? index * Math.PI * 2 / BLADE_COUNT : null)
      .filter(angle => angle !== null);
    if (!broken.length) return 1;
    const imbalance = Math.hypot(
      broken.reduce((sum, angle) => sum + Math.cos(angle), 0),
      broken.reduce((sum, angle) => sum + Math.sin(angle), 0),
    ) / BLADE_COUNT;
    return ((BLADE_COUNT - broken.length) / BLADE_COUNT) ** GAME_CATALOG.airflow.missingBladeExponent
      * (1 - GAME_CATALOG.airflow.imbalancePenalty * imbalance);
  }
  function intactBladeFraction() {
    return state.brokenBlades.filter(damage => !damage).length / BLADE_COUNT;
  }
  function airflowFactor() {
    return GAME_CATALOG.materials[state.campaign.material].airflow * brokenBladeFactor();
  }
  function bearingWearMultiplier(id = state.campaign.bearing) {
    return equipment.bearingWearMultiplier(GAME_CATALOG, state.campaign, id);
  }
  function effectiveHandGear() {
    return equipment.effectiveHandGear(GAME_CATALOG, state.campaign);
  }
  function currentAirflowCfm() {
    const forwardRpm = Math.max(0, signedRpm());
    return forwardRpm / GAME_CATALOG.airflow.referenceRpm * GAME_CATALOG.airflow.referenceCfm
      * airflowFactor();
  }
  // Each worker record is one accounting slice; sweat, powder and gear wear were already applied from it.
  function updateEconomy(record, stopObservation = null, injuryObservation = null) {
    const dt = record.dt;
    if (!(dt > 0) || !Number.isFinite(dt)) return;
    refreshDailyStats();
    const campaign = state.campaign;
    const cfm = currentAirflowCfm();
    const earned = Math.min(forwardAirflowCap(), cfm) * dt / 60;
    if (!stopChallengeRunning()) {
      if (!remoteGame) campaign.balance += earned;
      campaign.totalAirflow += earned;
      campaign.todayAirflow += earned;
    }
    const forwardRpm = Math.max(0, signedRpm());
    const currentRpm = Math.min(forwardRpm, GAME_CATALOG.airflow.earningRpmCap);
    if (!stopChallengeRunning()) {
      campaign.todayMaxRpm = Math.max(campaign.todayMaxRpm, forwardRpm);
      campaign.bestRpm = Math.max(campaign.bestRpm, forwardRpm);
      campaign.todayMaxAirflow = Math.max(campaign.todayMaxAirflow, cfm);
      campaign.bestAirflow = Math.max(campaign.bestAirflow, cfm);
      state.sessionMaxRpm = Math.max(state.sessionMaxRpm, forwardRpm);
    }
    if (remoteGame) {
      const pressMs = record.pointerToken !== null ? dt * 1000 : 0;
      const contactMs = Math.min(dt * 1000, record.contactSeconds * 1000);
      // The server only accepts 60%-100% effort while pressed; the worker's sweat gain is mapped into that band.
      const effort = pressMs ? clamp(record.sweatDelta * GAME_CATALOG.sweat.fullPressSeconds / dt, .6, 1) : 0;
      remoteGame.record({
        duration_ms: dt * 1000,
        turns: rpm() / 60 * dt,
        bearing_turns: Math.abs(record.deltaAngle) / (Math.PI * 2),
        forward_turns: currentRpm / 60 * dt,
        actual_forward_turns: forwardRpm / 60 * dt,
        peak_rpm: rpm(),
        peak_forward_rpm: forwardRpm,
        peak_airflow: cfm,
        end_rpm: signedRpm(),
        press_ms: pressMs,
        contact_ms: contactMs,
        effort_ms: effort * pressMs,
        gear_wear: record.hand === "hand" ? 0
          : clamp(record.durabilityUsed / GAME_CATALOG.hands[record.hand].maxDurability * 100, 0, 100),
        powder_wear: record.powderWear,
        bearing_impact_turns: record.bearingImpactTurns,
        ...(record.bearingDamaged ? { bearing_damaged: true } : {}),
        broken_blades: currentBrokenIndices(),
        finger_count: campaign.fingerCount,
        finger_date: campaign.fingerDate,
        bruise_until: campaign.bruiseUntil,
        ...(stopObservation || {}),
        ...(injuryObservation || {}),
      });
    }
    if (performance.now() - state.lastWorkshopReadout >= 500) {
      renderWorkshop();
      state.lastWorkshopReadout = performance.now();
    }
    persistCampaign();
  }
  function forwardAirflowCap() {
    return GAME_CATALOG.airflow.earningRpmCap / GAME_CATALOG.airflow.referenceRpm
      * GAME_CATALOG.airflow.referenceCfm * airflowFactor();
  }
  function updateCampaignReadout() {
    refreshDailyStats();
    const campaign = state.campaign;
    const money = value => value.toLocaleString("zh-CN", { maximumFractionDigits: 1 });
    document.getElementById("balanceValue").textContent = money(campaign.balance);
    document.getElementById("workshopBalance").textContent = money(campaign.balance);
    document.getElementById("todayMaxRpm").textContent = Math.floor(campaign.todayMaxRpm).toLocaleString("zh-CN");
    document.getElementById("todayAirflow").textContent = money(campaign.todayAirflow);
    document.getElementById("bestRpm").textContent = Math.floor(campaign.bestRpm).toLocaleString("zh-CN");
    document.getElementById("totalAirflow").textContent = money(campaign.totalAirflow);
    document.getElementById("todayMaxAirflow").textContent = campaign.todayMaxAirflow.toFixed(1);
    document.getElementById("bestAirflow").textContent = campaign.bestAirflow.toFixed(1);
    renderConditions();
  }
  function impellerAction(id) {
    const campaign = state.campaign;
    const item = GAME_CATALOG.materials[id];
    const intact = !state.brokenBlades.some(Boolean);
    if (id !== "print3d") {
      return { action: "buyMaterial", label: `换新叶轮 · ${item.replaceCost} ft³`, disabled: intact || campaign.balance < item.replaceCost };
    }
    const remaining = Math.max(0, campaign.printReadyAt - gameNow());
    return {
      action: "installPrint",
      label: remaining ? `打印中 · ${Math.ceil(remaining / 1000)} 秒` : campaign.printReadyAt ? "安装免费叶轮" : "装备后自动打印",
      disabled: intact || remaining > 0 || !campaign.printReadyAt,
    };
  }
  function itemCard(id, item, category, owned, equipped) {
    const campaign = state.campaign;
    let action = owned ? "equip" : "buy";
    let label = equipped ? "已装备" : owned ? "装备" : `购买 · ${item.price.toLocaleString("zh-CN")} ft³`;
    let disabled = equipped || (!owned && campaign.balance < item.price);
    let stats = "";
    if (category === "material") {
      if (!owned) {
        action = "buyMaterial";
        label = `购买并安装 · ${item.price} ft³`;
      }
      const stored = equipped ? 0 : (campaign.storedBrokenBlades[id] || []).length;
      stats = `<li>叶根强度 ×${item.rootStrength} · 手指摩擦 ×${item.friction}</li><li>转动惯量 ×${item.inertia} · 风量系数 ×${item.airflow}</li><li>${owned && !equipped ? `库存叶轮 · ${stored}/${BLADE_COUNT} 片损坏` : id === "print3d" ? `自动免费打印，每套需等待 ${item.printSeconds} 秒` : `购买 ${item.price} ft³ · 换新 ${item.replaceCost} ft³（状态与耐久）`}</li>`;
    } else if (category === "bearing") {
      const turns = campaign.bearingTurns[id];
      const wear = bearingWearMultiplier(id);
      stats = `<li>阻力基准 ×${item.resistance} · 磨损 ${Math.floor(turns).toLocaleString("zh-CN")} / ${item.lifeTurns.toLocaleString("zh-CN")} 等效圈${campaign.bearingDamaged[id] ? " · 已损坏" : ""}</li><li>冲击磨损 ×${item.impactWearMultiplier} · 当前磨损倍率 ×${wear.toFixed(2)}</li>`;
    } else {
      const durability = id === "hand" ? 0 : campaign.handDurability[id];
      stats = `<li>手部摩擦 ×${item.friction} · 出汗影响 ×${item.sweatEffect}</li><li>缓冲量 +${item.compressionBonusMm} mm · 手指伤害 ×${Number(item.fingerDamageFactor.toFixed(2))}</li><li>${id === "hand" ? "无装备耐久" : `耐久 ${durability.toFixed(1)} / ${item.maxDurability} · 更换 ${item.replaceCost} ft³`}</li>`;
    }
    const actionName = category === "material" ? (owned ? "equipMaterial" : action) : `${action}${category[0].toUpperCase()}${category.slice(1)}`;
    const printProgress = id === "print3d" && campaign.printReadyAt
      ? `<div class="meter" aria-label="打印进度"><span style="width:${clamp((1 - Math.max(0, campaign.printReadyAt - gameNow()) / (item.printSeconds * 1000)) * 100, 0, 100)}%"></span></div>`
      : "";
    return `<article class="item-card${equipped ? " is-equipped" : ""}"><div class="item-name">${item.name}<span>${equipped ? "当前" : owned ? "已拥有" : `售价 ${item.price}`}</span></div><ul class="item-stats">${stats}</ul><p class="item-note">${item.note}</p>${printProgress}<button type="button" data-action="${actionName}" data-id="${id}"${disabled ? " disabled" : ""}>${label}</button></article>`;
  }
  function renderConditions() {
    if (state.controlPresses.size) {
      state.controlsNeedRefresh = true;
      return;
    }
    const campaign = state.campaign;
    const material = GAME_CATALOG.materials[campaign.material];
    const bearing = GAME_CATALOG.bearings[campaign.bearing];
    const gear = GAME_CATALOG.hands[campaign.hand];
    const bearingM = bearingWearMultiplier();
    const wearPct = clamp(campaign.bearingTurns[campaign.bearing] / bearing.lifeTurns * 100, 0, 100);
    const damaged = campaign.bearingDamaged[campaign.bearing];
    const bearingNeedsAttention = damaged || wearPct >= 100;
    const sweatPct = campaign.sweat * 100;
    const sweatFriction = equipment.handTractionFactor(GAME_CATALOG, campaign);
    const sweatHue = sweatFriction < 1 ? 28 : Math.round(50 + 70 * clamp((sweatFriction - 1) / .2, 0, 1));
    const brokenCount = state.brokenBlades.filter(Boolean).length;
    const handDurability = campaign.hand === "hand" ? 100 : campaign.handDurability[campaign.hand];
    const handPct = campaign.hand === "hand" ? 100 : handDurability / gear.maxDurability * 100;
    const handNeedsAttention = campaign.hand !== "hand" && handDurability <= 0;
    const handLabel = campaign.hand === "hand" ? "裸手" : `${handDurability.toFixed(1)} / ${gear.maxDurability}`;
    const leafPct = (BLADE_COUNT - brokenCount) / BLADE_COUNT * 100;
    const overview = document.getElementById("statusOverview");
    overview.innerHTML = `<span>叶轮 ${Math.round(leafPct)}%</span><span>轴承 ${Math.round(100 - wearPct)}%</span><span>手汗 ${Math.round(sweatPct)}%</span><span>手部 ${handLabel}</span>`;
    const statusPanel = document.getElementById("statusPanel");
    const showEquipmentAttention = !challengeActive();
    statusPanel.classList.toggle("is-blade-damaged", showEquipmentAttention && brokenCount > 0);
    conditionGrid.classList.toggle("is-blade-damaged", showEquipmentAttention && brokenCount > 0);
    statusPanel.classList.toggle("is-bearing-exhausted", showEquipmentAttention && bearingNeedsAttention);
    conditionGrid.classList.toggle("is-bearing-exhausted", showEquipmentAttention && bearingNeedsAttention);
    statusPanel.classList.toggle("is-hand-exhausted", showEquipmentAttention && handNeedsAttention);
    conditionGrid.classList.toggle("is-hand-exhausted", showEquipmentAttention && handNeedsAttention);
    statusPanel.classList.toggle("is-warning",
      brokenCount > 0 || bearingNeedsAttention || Math.min(100 - wearPct, handPct, 100 - sweatPct) < 30
      || campaign.fingerCount <= 2);
    const barClass = value => value < 20 ? "is-bad" : value < 45 ? "is-warn" : "";
    const wearLabel = campaign.bearing === "sleeve" ? "轴承使用进度" : "轴承寿命进度";
    const handAction = campaign.hand !== "hand"
      ? `<button type="button" data-action="replaceHand" data-id="${campaign.hand}"${campaign.balance < gear.replaceCost || handDurability >= gear.maxDurability ? " disabled" : ""}>更换同款装备 · ${gear.replaceCost} ft³</button>`
      : `<button type="button" disabled>裸手无需更换</button>`;
    const replacement = impellerAction(campaign.material);
    const repairButton = `<button type="button" data-action="${replacement.action}" data-id="${campaign.material}"${replacement.disabled ? " disabled" : ""}>${replacement.label}</button>`;
    const serviceCost = damaged && campaign.bearing === "sleeve" ? bearing.damageReplaceCost : bearing.service.cost;
    const serviceLabel = damaged ? "更换" : bearing.service.label;
    const serviceButton = `<button type="button" data-action="serviceBearing"${(!damaged && wearPct <= 0) || campaign.balance < serviceCost ? " disabled" : ""}>${serviceLabel} · ${serviceCost} ft³</button>`;
    const powder = GAME_CATALOG.consumables.powder;
    const powderButton = `<button type="button" data-action="buyPowder"${campaign.balance < powder.price || campaign.powderDurability >= powder.maxDurability ? " disabled" : ""}>使用止滑粉 ${campaign.powderDurability.toFixed(1)}/${powder.maxDurability} · ${powder.price} ft³</button>`;
    conditionGrid.innerHTML = `
      <div class="condition"><div class="condition-title"><span>扇叶状态</span><span>${brokenCount}/${BLADE_COUNT} 片损坏</span></div><div class="condition-value">${material.name} · 风量 ×${(material.airflow * brokenBladeFactor()).toFixed(2)}</div><div class="meter"><span class="${barClass((BLADE_COUNT - brokenCount) / BLADE_COUNT * 100)}" style="width:${(brokenCount / BLADE_COUNT * 100)}%"></span></div>${repairButton}</div>
      <div class="condition"><div class="condition-title"><span>${wearLabel}</span><span>${Math.floor(campaign.bearingTurns[campaign.bearing]).toLocaleString("zh-CN")} 等效圈</span></div><div class="condition-value">${bearing.name}${damaged ? " · 已损坏" : ""} · 阻力 ×${(bearing.resistance * bearingM * (damaged ? bearing.damageResistanceMultiplier : 1)).toFixed(2)}</div><div class="meter"><span class="${barClass(100 - wearPct)}" style="width:${wearPct}%"></span></div>${serviceButton}</div>
      <div class="condition"><div class="condition-title"><span>手汗</span><span>${sweatPct.toFixed(0)}%</span></div><div class="condition-value">手汗＋止滑粉摩擦 ×${sweatFriction.toFixed(2)}</div><div class="meter"><span style="width:${sweatPct}%; background:hsl(${sweatHue}, 85%, 45%)"></span></div>${powderButton}</div>
      <div class="condition"><div class="condition-title"><span>当前手部装备</span><span>${handLabel}</span></div><div class="condition-value">${gear.name} · 摩擦 ×${effectiveHandGear().friction.toFixed(2)}</div><div class="meter"><span class="${barClass(handPct)}" style="width:${handPct}%"></span></div>${handAction}</div>`;
    if (challengeActive()) conditionGrid.innerHTML = conditionGrid.innerHTML.replace(/data-action=/g, "disabled data-action=");
  }
  function renderWorkshop() {
    if (state.controlPresses.size) {
      state.controlsNeedRefresh = true;
      return;
    }
    const campaign = state.campaign;
    updateCampaignReadout();
    shopSections.innerHTML = `
      <div class="shop-section"><h3>扇叶材质</h3><div class="item-grid">${MATERIAL_ORDER.map(id => itemCard(id, GAME_CATALOG.materials[id], "material", campaign.ownedMaterials.includes(id), campaign.material === id)).join("")}</div></div>
      <div class="shop-section"><h3>轴承</h3><div class="item-grid">${BEARING_ORDER.map(id => itemCard(id, GAME_CATALOG.bearings[id], "bearing", campaign.ownedBearings.includes(id), campaign.bearing === id)).join("")}</div></div>
      <div class="shop-section"><h3>手部装备</h3><div class="item-grid">${HAND_ORDER.map(id => itemCard(id, GAME_CATALOG.hands[id], "hand", campaign.ownedHands.includes(id), campaign.hand === id)).join("")}</div></div>`;
    if (challengeActive()) shopSections.innerHTML = shopSections.innerHTML.replace(/data-action=/g, "disabled data-action=");
  }
  function purchaseFromShop(action, id, queued = false) {
    if (challengeActive()) {
      setShopStatus("挑战期间不能更换或维修装备。", true);
      return;
    }
    if (remoteGame) {
      void remoteGame.perform(action, id);
      return;
    }
    if (v2 && !queued) {
      v2.afterPending(() => purchaseFromShop(action, id, true));
      return;
    }
    const campaign = state.campaign;
    const purchase = (item, ownedList, equipKey, turnsToReset) => {
      if (campaign[ownedList].includes(id)) {
        campaign[equipKey] = id;
      } else {
        if (campaign.balance < item.price) {
          setShopStatus("ft³ 不足，继续拨动风扇积累风量。", true);
          return false;
        }
        campaign.balance -= item.price;
        campaign[ownedList].push(id);
        campaign[equipKey] = id;
        if (turnsToReset) campaign.bearingTurns[id] = 0;
      }
      return true;
    };
    if (action === "installPrint") {
      if (!campaign.printReadyAt || campaign.printReadyAt > gameNow()) return;
      campaign.printReadyAt = 0;
      installImpeller("print3d", true);
      setShopStatus("已安装全新 3D 打印叶轮，下一套正在打印。");
      scheduleMaintenance();
    } else if (action === "equipMaterial") {
      const item = GAME_CATALOG.materials[id];
      if (!item || !campaign.ownedMaterials.includes(id) || campaign.material === id) return;
      installImpeller(id, false);
      setShopStatus(`已换上库存的 ${item.name} 叶轮。`);
      scheduleMaintenance();
    } else if (action === "buyMaterial") {
      const item = GAME_CATALOG.materials[id];
      if (!item || id === "print3d") return;
      const cost = campaign.ownedMaterials.includes(id) ? item.replaceCost : item.price;
      if (campaign.balance < cost) {
        setShopStatus("ft³ 不足，无法购买叶轮。", true);
        return;
      }
      campaign.balance -= cost;
      installImpeller(id, true);
      setShopStatus(`已安装全新 ${item.name} 叶轮。`);
    } else if (action === "buyBearing" || action === "equipBearing") {
      if (!purchase(GAME_CATALOG.bearings[id], "ownedBearings", "bearing", true)) return;
      setShopStatus(`已装备 ${GAME_CATALOG.bearings[id].name}。`);
    } else if (action === "buyHand" || action === "equipHand") {
      if (!purchase(GAME_CATALOG.hands[id], "ownedHands", "hand", false)) return;
      setShopStatus(`已装备 ${GAME_CATALOG.hands[id].name}。`);
    } else if (action === "serviceBearing") {
      const item = GAME_CATALOG.bearings[campaign.bearing];
      const damaged = campaign.bearingDamaged[campaign.bearing];
      const cost = damaged && campaign.bearing === "sleeve" ? item.damageReplaceCost : item.service.cost;
      if (campaign.balance < cost) {
        setShopStatus("ft³ 不足，无法维护轴承。", true);
        return;
      }
      campaign.balance -= cost;
      campaign.bearingTurns[campaign.bearing] = damaged ? 0
        : campaign.bearingTurns[campaign.bearing] * item.service.keepWearFraction ** (1 / item.wearP);
      campaign.bearingDamaged[campaign.bearing] = false;
      setShopStatus(`${item.name}${damaged ? "更换" : item.service.label}完成。`);
    } else if (action === "replaceHand") {
      const item = GAME_CATALOG.hands[id];
      if (!item || campaign.balance < item.replaceCost) {
        setShopStatus("ft³ 不足，无法更换手部装备。", true);
        return;
      }
      campaign.balance -= item.replaceCost;
      campaign.handDurability[id] = item.maxDurability;
      campaign.handContactSeconds[id] = 0;
      setShopStatus(`${item.name}已更换，耐久恢复至 ${item.maxDurability}。`);
    } else if (action === "buyPowder") {
      const item = GAME_CATALOG.consumables.powder;
      if (campaign.powderDurability >= item.maxDurability) {
        setShopStatus("止滑粉耐久已满，无需重复购买。", true);
        return;
      }
      if (campaign.balance < item.price) {
        setShopStatus("ft³ 不足，无法购买止滑粉。", true);
        return;
      }
      campaign.balance -= item.price;
      campaign.powderDurability = item.maxDurability;
      campaign.sweat = 0;
      setShopStatus("已购买并使用止滑粉，耐久已恢复。");
    } else {
      return;
    }
    if (v2 && ["installPrint", "equipMaterial", "buyMaterial"].includes(action)) v2.impellerChanged();
    renderWorkshop();
    updateReadout();
    draw();
    persistCampaign(true);
  }
  shopSections.addEventListener("click", event => {
    const button = event.target.closest("button[data-action]");
    if (button && !button.disabled) purchaseFromShop(button.dataset.action, button.dataset.id);
  });
  conditionGrid.addEventListener("click", event => {
    const button = event.target.closest("button[data-action]");
    if (button && !button.disabled) purchaseFromShop(button.dataset.action, button.dataset.id);
  });
  function flushControlRefresh() {
    if (state.controlPresses.size || !state.controlsNeedRefresh) return;
    state.controlsNeedRefresh = false;
    renderWorkshop();
  }
  for (const container of [shopSections, conditionGrid]) {
    container.addEventListener("pointerdown", event => {
      const button = event.target.closest("button[data-action]");
      if (button && !button.disabled) state.controlPresses.add(event.pointerId);
    }, true);
  }
  function finishControlPress(event) {
    if (!state.controlPresses.has(event.pointerId)) return;
    // The browser dispatches click after pointerup; keep its target alive until then.
    window.setTimeout(() => {
      state.controlPresses.delete(event.pointerId);
      flushControlRefresh();
    }, 0);
  }
  document.getElementById("debugGrant")?.addEventListener("click", () => {
    if (remoteGame || challengeActive()) return;
    state.campaign.balance += 1000;
    setShopStatus("调试：增加 1000 ft³。");
    renderWorkshop();
    persistCampaign(true);
  });
  document.getElementById("debugClearSave")?.addEventListener("click", () => {
    if (serverClient) {
      setShopStatus("正式版进度保存在服务器，无法在这里清空。", true);
      return;
    }
    if (challengeActive()) {
      setShopStatus("请先结束挑战，再清空本地存档。", true);
      return;
    }
    try {
      window.localStorage.removeItem(SAVE_KEY);
      clearingLocalSave = true;
      window.location.reload();
    } catch (error) {
      clearingLocalSave = false;
      console.warn("无法清空风扇工坊存档。", error);
      setShopStatus("无法清空本地存档，请检查浏览器存储权限。", true);
    }
  });
  window.addEventListener("beforeunload", () => {
    persistCampaign(true);
    persistChallengeHint();
  });
  function smoothstep(edge0, edge1, value) {
    const t = clamp((value - edge0) / (edge1 - edge0), 0, 1);
    return t * t * (3 - 2 * t);
  }

  const soundToggle = document.getElementById("soundToggle");
  const audio = { enabled: true, context: null, nodes: null, idleTimer: null, failed: false,
    impactIndex: 0, impactAudioTime: 0, impactPhysicsTime: null };
  function soundError(error) {
    if (audio.failed) return;
    audio.failed = true;
    console.warn("无法启用风扇音效。", error);
    setShopStatus("音效不可用，游戏仍可正常进行。", true);
  }
  function initializeSound() {
    if (!audio.enabled || audio.failed) return;
    if (audio.idleTimer !== null) {
      window.clearTimeout(audio.idleTimer);
      audio.idleTimer = null;
    }
    try {
      if (!audio.context) {
        const AudioContext = window.AudioContext || window.webkitAudioContext;
        if (!AudioContext) {
          soundError(new Error("浏览器不支持 Web Audio"));
          return;
        }
        const context = new AudioContext();
        audio.context = context;
        const master = context.createGain();
        master.gain.value = .22;
        master.connect(context.destination);
        const buffer = context.createBuffer(1, context.sampleRate * 2, context.sampleRate);
        const samples = buffer.getChannelData(0);
        for (let i = 0; i < samples.length; i += 1) samples[i] = Math.random() * 2 - 1;
        const noise = context.createBufferSource();
        noise.buffer = buffer;
        noise.loop = true;
        const windFilter = context.createBiquadFilter();
        windFilter.type = "bandpass";
        windFilter.frequency.value = 900;
        windFilter.Q.value = .6;
        const windGain = context.createGain();
        windGain.gain.value = 0;
        noise.connect(windFilter);
        windFilter.connect(windGain);
        windGain.connect(master);
        const flutter = context.createOscillator();
        const flutterDepth = context.createGain();
        flutterDepth.gain.value = 0;
        flutter.connect(flutterDepth);
        flutterDepth.connect(windGain.gain);
        flutter.start();
        const bearingFilter = context.createBiquadFilter();
        bearingFilter.type = "bandpass";
        bearingFilter.frequency.value = 1800;
        const bearingGain = context.createGain();
        bearingGain.gain.value = 0;
        noise.connect(bearingFilter);
        bearingFilter.connect(bearingGain);
        bearingGain.connect(master);
        // Fidget-spinner-like metallic hiss: two narrow high bands above a steep highpass.
        const ballRustleFilter = context.createBiquadFilter();
        ballRustleFilter.type = "bandpass";
        ballRustleFilter.frequency.value = 6800;
        ballRustleFilter.Q.value = 4;
        const ballRustleShimmer = context.createBiquadFilter();
        ballRustleShimmer.type = "bandpass";
        ballRustleShimmer.frequency.value = 10200;
        ballRustleShimmer.Q.value = 7;
        const ballRustleHighpass = context.createBiquadFilter();
        ballRustleHighpass.type = "highpass";
        ballRustleHighpass.frequency.value = 4500;
        const ballRustleGain = context.createGain();
        ballRustleGain.gain.value = 0;
        noise.connect(ballRustleFilter);
        noise.connect(ballRustleShimmer);
        ballRustleFilter.connect(ballRustleHighpass);
        ballRustleShimmer.connect(ballRustleHighpass);
        ballRustleHighpass.connect(ballRustleGain);
        ballRustleGain.connect(master);
        const hubFilter = context.createBiquadFilter();
        hubFilter.type = "bandpass";
        hubFilter.frequency.value = 1400;
        const hubGain = context.createGain();
        hubGain.gain.value = 0;
        noise.connect(hubFilter);
        hubFilter.connect(hubGain);
        hubGain.connect(master);
        noise.start();
        // Blade-pass tones share a bus whose gain follows the per-revolution blade pattern,
        // so a missing slot produces a once-per-turn "whoomp" and BPF sidebands.
        const toneBus = context.createGain();
        toneBus.gain.value = 1;
        toneBus.connect(master);
        const gapLfo = context.createOscillator();
        const gapDepth = context.createGain();
        const windGap = context.createGain();
        gapDepth.gain.value = windGap.gain.value = 0;
        gapLfo.connect(gapDepth);
        gapLfo.connect(windGap);
        gapDepth.connect(toneBus.gain);
        windGap.connect(windGain.gain);
        gapLfo.start();
        const makeHarmonic = (order, bus = master) => {
          const oscillator = context.createOscillator();
          const gain = context.createGain();
          gain.gain.value = 0;
          oscillator.connect(gain);
          gain.connect(bus);
          oscillator.start();
          return { oscillator, gain, order };
        };
        const harmonics = [1, 2, 3, 4].map(order => makeHarmonic(order, toneBus));
        const shaftHarmonics = Array.from({ length: BLADE_COUNT - 1 }, (_, i) => makeHarmonic(i + 1));
        const cogRate = context.createOscillator();
        const pulse = context.createWaveShaper();
        pulse.curve = Float32Array.from({ length: 1024 }, (_, i) => {
          const value = i / 1023 * 2 - 1;
          return ((value + 1) / 2) ** 4;
        });
        const cogDepth = context.createGain();
        cogDepth.gain.value = 0;
        const cogFilter = context.createBiquadFilter();
        cogFilter.type = "bandpass";
        cogFilter.frequency.value = 220;
        cogFilter.Q.value = .8;
        const cogLowpass = context.createBiquadFilter();
        cogLowpass.type = "lowpass";
        cogLowpass.frequency.value = 480;
        cogLowpass.Q.value = .7;
        const cogGain = context.createGain();
        cogGain.gain.value = 0;
        cogRate.connect(pulse);
        pulse.connect(cogDepth);
        cogDepth.connect(cogGain.gain);
        noise.connect(cogFilter);
        cogFilter.connect(cogLowpass);
        cogLowpass.connect(cogGain);
        cogGain.connect(master);
        cogRate.start();
        const ballRate = context.createOscillator();
        const ballPulse = context.createWaveShaper();
        ballPulse.curve = Float32Array.from({ length: 1024 }, (_, i) => {
          const value = i / 1023 * 2 - 1;
          return value > .985 ? ((value - .985) / .015) ** 2 : 0;
        });
        const ballDepth = context.createGain();
        ballDepth.gain.value = 0;
        const ballFilter = context.createBiquadFilter();
        ballFilter.type = "bandpass";
        ballFilter.frequency.value = 2450;
        ballFilter.Q.value = 24;
        const ballOvertone = context.createBiquadFilter();
        ballOvertone.type = "bandpass";
        ballOvertone.frequency.value = 4150;
        ballOvertone.Q.value = 36;
        const ballHighpass = context.createBiquadFilter();
        ballHighpass.type = "highpass";
        ballHighpass.frequency.value = 1500;
        const ballGain = context.createGain();
        ballGain.gain.value = 0;
        ballRate.connect(ballPulse);
        ballPulse.connect(ballDepth);
        ballDepth.connect(ballGain.gain);
        // Gate the excitation before the resonators so each click has a short hard-surface ring.
        noise.connect(ballGain);
        ballGain.connect(ballFilter);
        ballGain.connect(ballOvertone);
        ballFilter.connect(ballHighpass);
        ballOvertone.connect(ballHighpass);
        ballHighpass.connect(master);
        ballRate.start();
        const damageRate = context.createOscillator();
        const damagePulse = context.createWaveShaper();
        damagePulse.curve = Float32Array.from({ length: 1024 }, (_, i) => {
          const value = i / 1023 * 2 - 1;
          return value > .94 ? ((value - .94) / .06) ** 2 : 0;
        });
        const damageDepth = context.createGain();
        damageDepth.gain.value = 0;
        const damageGate = context.createGain();
        damageGate.gain.value = 0;
        const damageBody = context.createBiquadFilter();
        damageBody.type = "bandpass";
        damageBody.frequency.value = 650;
        damageBody.Q.value = 1.8;
        const damageClick = context.createBiquadFilter();
        damageClick.type = "bandpass";
        damageClick.frequency.value = 1800;
        damageClick.Q.value = 3;
        const damageClickGain = context.createGain();
        damageClickGain.gain.value = .35;
        damageRate.connect(damagePulse);
        damagePulse.connect(damageDepth);
        damageDepth.connect(damageGate.gain);
        noise.connect(damageGate);
        damageGate.connect(damageBody);
        damageGate.connect(damageClick);
        damageBody.connect(master);
        damageClick.connect(damageClickGain);
        damageClickGain.connect(master);
        damageRate.start();
        // Mass imbalance shakes the frame once per turn; a lowpassed sawtooth keeps audible harmonics.
        const imbalance = context.createOscillator();
        imbalance.type = "sawtooth";
        const imbalanceFilter = context.createBiquadFilter();
        imbalanceFilter.type = "lowpass";
        imbalanceFilter.frequency.value = 320;
        const imbalanceGain = context.createGain();
        imbalanceGain.gain.value = 0;
        imbalance.connect(imbalanceFilter);
        imbalanceFilter.connect(imbalanceGain);
        imbalanceGain.connect(master);
        imbalance.start();
        let impacts = null;
        if (v2) {
          const high = context.createBiquadFilter();
          high.type = "bandpass";
          high.frequency.value = 2400;
          high.Q.value = .8;
          const low = context.createBiquadFilter();
          low.type = "lowpass";
          low.frequency.value = 380;
          low.Q.value = .7;
          const impactBus = context.createDynamicsCompressor();
          impactBus.threshold.value = -12;
          impactBus.knee.value = 6;
          impactBus.ratio.value = 8;
          impactBus.attack.value = .0005;
          impactBus.release.value = .04;
          noise.connect(high);
          noise.connect(low);
          impactBus.connect(master);
          const voices = Array.from({ length: 8 }, () => {
            const bright = context.createGain(), thud = context.createGain();
            const bodyTone = context.createOscillator(), body = context.createGain();
            bright.gain.value = thud.gain.value = body.gain.value = 0;
            bodyTone.type = "triangle";
            high.connect(bright);
            low.connect(thud);
            bodyTone.connect(body);
            bright.connect(impactBus);
            thud.connect(impactBus);
            body.connect(impactBus);
            bodyTone.start();
            return { bright, thud, body, bodyTone };
          });
          impacts = { high, voices };
        }
        audio.nodes = { master, noiseBuffer: buffer, windFilter, windGain, flutter, flutterDepth, bearingGain, ballRustleFilter, ballRustleShimmer, ballRustleHighpass, ballRustleGain, hubGain, toneBus, gapLfo, gapDepth, windGap, gapKey: "", harmonics, shaftHarmonics, cogRate, cogFilter, cogLowpass, cogDepth, ballRate, ballFilter, ballOvertone, ballHighpass, ballDepth, damageRate, damagePulse, damageDepth, damageBody, damageClick, imbalance, imbalanceGain, impacts };
      }
      if (audio.context.state === "suspended") {
        audio.context.resume().catch(soundError);
      }
    } catch (error) {
      soundError(error);
    }
  }
  function soundShouldSuspend() {
    return !audio.enabled || document.hidden || (rpm() < 1 && !state.pointer && !debugMotor
      && !(challenge.mode === "stop" && challenge.phase === "starting" && !challenge.finishing));
  }
  function updateSound() {
    if (!audio.context || !audio.nodes || audio.failed) return;
    const now = audio.context.currentTime;
    const set = (param, value) => param.setTargetAtTime(value, now, .05);
    const speed = rpm();
    const level = Math.min(speed / 3000, 1);
    const soundExponent = Number(tuning.airflowSoundExponent.value);
    const airflowSoundLevel = speed > 0 ? level ** soundExponent : 0;
    const normalizedAirflow = Math.min(speed / GAME_CATALOG.airflow.referenceRpm * airflowFactor(), 1);
    const windSoundLevel = normalizedAirflow > 0 ? normalizedAirflow ** soundExponent : 0;
    const bladeFraction = intactBladeFraction();
    const bladeFrequency = speed / 60 * BLADE_COUNT;
    const nodes = audio.nodes;
    const ballBearing = state.campaign.bearing === "ball";
    const bearingWear = bearingWearMultiplier();
    set(nodes.master.gain, audio.enabled && !document.hidden
      && (!remoteGame || remoteGame.ready && !remoteGame.busy) ? .22 : 0);
    set(nodes.windFilter.frequency, 700 + 1900 * level);
    const windNoiseGain = debugMotor ? motorAudio.windNoiseGain : Number(tuning.windNoiseGain.value);
    const bladeToneGain = debugMotor ? motorAudio.bladeToneGain : Number(tuning.bladeToneGain.value);
    set(nodes.windGain.gain, .09 * windSoundLevel * windNoiseGain);
    set(nodes.flutter.frequency, Math.max(.1, bladeFrequency));
    set(nodes.flutterDepth.gain, .035 * windSoundLevel * windNoiseGain);
    const frictionGain = Number(tuning.bearingFrictionGain.value);
    set(nodes.bearingGain.gain, ballBearing ? 0 : Math.min(.035, .003 + (bearingWear - 1) * .006) * Math.min(speed / 250, 1) * frictionGain);
    // Rises quickly to ~75% by 200 RPM, then creeps up slowly toward full level at 3000 RPM.
    const rustleLevel = speed > 1 ? (1 - Math.exp(-speed / 94)) * (.8 + .2 * Math.sqrt(level)) : 0;
    const rustleGain = ballBearing ? Number(tuning.ballRustleGain.value) * bearingWear
      : .025 + Math.max(0, bearingWear - 1) * .5;
    set(nodes.ballRustleGain.gain, Math.min(.12, .04 * rustleLevel * rustleGain) * frictionGain);
    set(nodes.ballRustleFilter.frequency, 6800 + 800 * level);
    set(nodes.ballRustleShimmer.frequency, 10200 + 1200 * level);
    const pointer = state.pointer;
    const motion = pointer ? pointerMotionAt(pointer, performance.now()) : null;
    const fingerOmega = motion
      ? fingerAngularVelocity(motion.point, motion.velocityX, motion.velocityY)
      : 0;
    const hubSlip = pointer && pointer.physicalContact && pointer.contact === "hub"
      ? Math.abs(fingerOmega - state.omega) : 0;
    const frameSlip = pointer ? pointer.frameSlipSpeed || 0 : 0;
    set(nodes.hubGain.gain, .035 * Math.min(Math.max(hubSlip / 25, frameSlip / .5), 1));
    nodes.harmonics.forEach(node => {
      set(node.oscillator.frequency, Math.max(1, bladeFrequency * node.order));
      set(node.gain.gain, .016 * airflowSoundLevel * bladeToneGain * bladeFraction / 2 ** (node.order - 1));
    });
    // Missing slots break sevenfold symmetry, adding shaft-order components without retuning BPF.
    nodes.shaftHarmonics.forEach(node => {
      let real = 0;
      let imaginary = 0;
      state.brokenBlades.forEach((damage, index) => {
        if (damage) return;
        const angle = node.order * index * Math.PI * 2 / BLADE_COUNT;
        real += Math.cos(angle);
        imaginary += Math.sin(angle);
      });
      const amplitude = Math.hypot(real, imaginary) / BLADE_COUNT;
      set(node.oscillator.frequency, Math.max(1, speed / 60 * node.order));
      set(node.gain.gain, amplitude < 1e-9 ? 0
        : .012 * airflowSoundLevel * bladeToneGain * amplitude / Math.sqrt(node.order));
    });
    set(nodes.cogRate.frequency, Math.max(.1, speed / 60 * 12));
    set(nodes.cogFilter.frequency, 200 + 100 * level);
    set(nodes.cogLowpass.frequency, 450 + 150 * level);
    set(nodes.cogDepth.gain, speed > 1 ? .16 * Math.min(speed / 40, 1) * (1 + .25 * level) * (ballBearing ? .45 : 1) : 0);
    // A stylized rolling-bearing rattle, not a measured ball-pass frequency.
    const damagedBearing = state.campaign.bearingDamaged[state.campaign.bearing];
    set(nodes.ballRate.frequency, Math.max(.1, speed / 60 * 8));
    set(nodes.ballDepth.gain, ballBearing ? (.4 + Math.min(.18, (bearingWear - 1) * .036)) * Math.min(speed / 80, 1) : 0);
    set(nodes.damageRate.frequency, Math.max(.1, speed / 60));
    set(nodes.damageDepth.gain, damagedBearing && speed > 1 ? .18 * Math.min(speed / 80, 1) : 0);
    const brokenCount = state.brokenBlades.filter(Boolean).length;
    const asymmetric = brokenCount > 0 && brokenCount < BLADE_COUNT;
    const gapKey = state.brokenBlades.map(Boolean).join("");
    if (nodes.gapKey !== gapKey) {
      nodes.gapKey = gapKey;
      if (asymmetric && typeof audio.context.createPeriodicWave === "function") {
        // Once-per-turn envelope of the missing slots: smoothed bumps at each gap angle.
        const real = new Float32Array(7), imag = new Float32Array(7);
        for (let order = 1; order < 7; order += 1) {
          const smooth = Math.exp(-order * order / 12);
          state.brokenBlades.forEach((damage, index) => {
            if (!damage) return;
            const angle = order * index * Math.PI * 2 / BLADE_COUNT;
            real[order] += Math.cos(angle) * smooth;
            imag[order] += Math.sin(angle) * smooth;
          });
        }
        try { nodes.gapLfo.setPeriodicWave(audio.context.createPeriodicWave(real, imag)); } catch (error) { soundError(error); }
      }
    }
    const gapDepth = asymmetric ? Math.min(.75, .3 + .45 * brokenCount / BLADE_COUNT) : 0;
    set(nodes.gapLfo.frequency, Math.max(.1, speed / 60));
    set(nodes.gapDepth.gain, -gapDepth);
    set(nodes.windGap.gain, -.6 * gapDepth * .09 * windSoundLevel * windNoiseGain);
    set(nodes.imbalance.frequency, Math.max(1, speed / 60));
    set(nodes.imbalanceGain.gain, .03 * brokenCount / BLADE_COUNT * Math.min(speed / 300, 1));
    if (audio.idleTimer === null && soundShouldSuspend()) {
      audio.idleTimer = window.setTimeout(() => {
        audio.idleTimer = null;
        if (audio.context && soundShouldSuspend()) {
          const context = audio.context;
          context.suspend().then(() => {
            if (audio.context === context && !soundShouldSuspend()) initializeSound();
          }).catch(soundError);
        }
      }, 300);
    }
  }
  function stopV2CollisionSound() {
    audio.impactAudioTime = 0;
    audio.impactPhysicsTime = null;
    if (!audio.context || !audio.nodes || !audio.nodes.impacts) return;
    const now = audio.context.currentTime;
    for (const voice of audio.nodes.impacts.voices) {
      for (const node of [voice.bright, voice.thud, voice.body]) {
        node.gain.cancelScheduledValues(now);
        node.gain.setValueAtTime(0, now);
      }
    }
  }
  function playV2Impacts(records) {
    if (!audio.enabled || document.hidden || !audio.context || audio.context.state !== "running"
      || !audio.nodes || !audio.nodes.impacts) return;
    const hits = records.flatMap(record => record.impacts).sort((a, b) => a.time - b.time);
    if (!hits.length) return;
    const grouped = [];
    for (const hit of hits) {
      if (!(hit.impulse > 0) || !Number.isFinite(hit.time) || !Number.isFinite(hit.speed)) continue;
      const previous = grouped[grouped.length - 1];
      if (previous && Math.abs(previous.time - hit.time) < 1e-7) {
        previous.impulse += hit.impulse;
        previous.speed = Math.max(previous.speed, hit.speed);
      } else grouped.push({ ...hit });
    }
    if (!grouped.length) return;
    try {
      const now = audio.context.currentTime, first = grouped[0].time;
      const continuity = audio.impactPhysicsTime !== null && first >= audio.impactPhysicsTime
        ? audio.impactAudioTime + first - audio.impactPhysicsTime : now;
      const start = Math.max(now + .004, Math.min(continuity, now + .1));
      for (const hit of grouped) {
        const time = start + hit.time - first;
        const voice = audio.nodes.impacts.voices[audio.impactIndex++ % audio.nodes.impacts.voices.length];
        const strength = Math.min(1.6, .4 * Math.sqrt(hit.impulse / .01));
        // "Speed bump" thump: a pitch-dropping low body plus muffled noise, with only a faint click.
        // Harder and faster hits start higher, ring a little longer and are louder.
        const pitch = clamp(55 + 45 * strength + 3 * hit.speed, 55, 190);
        const ring = .045 + .045 * Math.min(1, strength);
        audio.nodes.impacts.high.frequency.setValueAtTime(clamp(1400 + hit.speed * 200, 1400, 3600), time);
        voice.bodyTone.frequency.cancelScheduledValues(time);
        voice.bodyTone.frequency.setValueAtTime(pitch, time);
        voice.bodyTone.frequency.exponentialRampToValueAtTime(pitch * .55, time + ring);
        for (const [node, scale, attack, decay] of [
          [voice.bright, .3, .0007, .01], [voice.thud, 1.1, .0015, ring * .7], [voice.body, 1.4, .002, ring],
        ]) {
          node.gain.cancelScheduledValues(time);
          node.gain.setValueAtTime(.0001, time);
          node.gain.linearRampToValueAtTime(Math.max(.0001, strength * scale), time + attack);
          node.gain.exponentialRampToValueAtTime(.0001, time + decay);
        }
        audio.impactAudioTime = time;
        audio.impactPhysicsTime = hit.time;
      }
    } catch (error) {
      soundError(error);
    }
  }
  function playBreakSound() {
    if (!audio.enabled || !audio.context || !audio.nodes || audio.context.state !== "running") return;
    const now = audio.context.currentTime;
    try {
      const duration = .11;
      const noise = audio.context.createBufferSource();
      const filter = audio.context.createBiquadFilter();
      const lowpass = audio.context.createBiquadFilter();
      const crackGain = audio.context.createGain();
      noise.buffer = audio.nodes.noiseBuffer;
      filter.type = "highpass";
      filter.frequency.value = 500;
      lowpass.type = "lowpass";
      lowpass.frequency.value = 8000;
      // Main snap, then a smaller second crack as the fragment tears free.
      crackGain.gain.setValueAtTime(.0001, now);
      crackGain.gain.linearRampToValueAtTime(2.2, now + .0005);
      crackGain.gain.exponentialRampToValueAtTime(.12, now + .012);
      crackGain.gain.linearRampToValueAtTime(.9, now + .019);
      crackGain.gain.exponentialRampToValueAtTime(.05, now + .035);
      crackGain.gain.exponentialRampToValueAtTime(.0001, now + duration);
      noise.connect(filter);
      filter.connect(lowpass);
      lowpass.connect(crackGain);
      crackGain.connect(audio.nodes.master);
      noise.start(now);
      noise.stop(now + duration);
      // Low plastic body knock so the break is felt, not just heard as a click.
      const knock = audio.context.createBufferSource();
      const knockFilter = audio.context.createBiquadFilter();
      const knockGain = audio.context.createGain();
      knock.buffer = audio.nodes.noiseBuffer;
      knockFilter.type = "lowpass";
      knockFilter.frequency.value = 260;
      knockGain.gain.setValueAtTime(.0001, now);
      knockGain.gain.linearRampToValueAtTime(3, now + .002);
      knockGain.gain.exponentialRampToValueAtTime(.0001, now + .09);
      knock.connect(knockFilter);
      knockFilter.connect(knockGain);
      knockGain.connect(audio.nodes.master);
      knock.start(now);
      knock.stop(now + .09);
    } catch (error) {
      soundError(error);
    }
  }
  soundToggle.addEventListener("click", () => {
    audio.enabled = !audio.enabled;
    if (v2 && !audio.enabled) stopV2CollisionSound();
    soundToggle.textContent = `音效：${audio.enabled ? "开启" : "关闭"}`;
    soundToggle.setAttribute("aria-pressed", String(!audio.enabled));
    if (audio.enabled) initializeSound();
    updateSound();
  });

  function rotateRotor(delta) {
    state.angle = (state.angle + delta) % (Math.PI * 2);
    recordChallengeHintRotation(delta);
    if (!stopChallengeRunning()) state.totalRadians += Math.abs(delta);
    state.campaign.bearingTurns[state.campaign.bearing] += Math.abs(delta) / (Math.PI * 2);
  }

  function roundedRectPath(context, x, y, width, height, radius) {
    const r = Math.min(radius, width / 2, height / 2);
    context.beginPath();
    context.moveTo(x + r, y);
    context.arcTo(x + width, y, x + width, y + height, r);
    context.arcTo(x + width, y + height, x, y + height, r);
    context.arcTo(x, y + height, x, y, r);
    context.arcTo(x, y, x + width, y, r);
    context.closePath();
  }

  function drawMount(size, mirrorX, mirrorY) {
    const outer = PAD_HALF_MM;
    const r = PAD_INNER_CORNER_MM;
    const filletY = outer - r;
    // The R1 centres are outside the concentric R70 circle for internal tangency.
    const filletX = Math.sqrt((PAD_INNER_MM + r) ** 2 - filletY ** 2);
    const topAngle = Math.atan2(-filletY, -filletX);
    const leftAngle = Math.atan2(-filletX, -filletY);
    const corner = PAD_OUTER_CORNER_MM;
    ctx.save();
    ctx.translate(size / 2, size / 2);
    ctx.scale(size * MM * mirrorX, size * MM * mirrorY);
    ctx.beginPath();
    ctx.moveTo(-outer + corner, -outer);
    ctx.lineTo(-filletX, -outer);
    ctx.arc(-filletX, -filletY, r, -Math.PI / 2, topAngle + Math.PI);
    ctx.arc(0, 0, PAD_INNER_MM, topAngle, leftAngle, true);
    ctx.arc(-filletY, -filletX, r, leftAngle + Math.PI, Math.PI);
    ctx.lineTo(-outer, -outer + corner);
    ctx.arc(-outer + corner, -outer + corner, corner, Math.PI, Math.PI * 1.5);
    ctx.closePath();
    ctx.fillStyle = "#414141";
    ctx.fill();

    ctx.globalCompositeOperation = "destination-out";
    ctx.beginPath();
    ctx.arc(-HOLE_PITCH_MM / 2, -HOLE_PITCH_MM / 2, HOLE_RADIUS_MM, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
  }

  function fractureCrossings(radius) {
    const crossings = [];
    for (let i = 0; i < BLADE.points.length; i += 1) {
      const a = BLADE.points[i];
      const b = BLADE.points[(i + 1) % BLADE.points.length];
      const ra = Math.hypot(a[0], a[1]) - radius;
      const rb = Math.hypot(b[0], b[1]) - radius;
      if (ra * rb > 0 || Math.abs(ra - rb) < 1e-9) continue;
      const t = clamp(ra / (ra - rb), 0, 1);
      crossings.push([a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t]);
    }
    return crossings;
  }

  function drawBlade(mmScale, index) {
    const spread = Math.PI * 2 / BLADE_COUNT;
    const damage = state.brokenBlades[index];
    ctx.save();
    ctx.rotate(index * spread);
    ctx.scale(mmScale, mmScale);
    if (damage) {
      ctx.beginPath();
      ctx.arc(0, 0, damage.stubRadiusMm, 0, Math.PI * 2);
      ctx.clip();
    }

    // Shade outward from the leading-edge arc centre so the leading edge is brightest.
    const [cx, cy] = BLADE.leadCenter;
    const material = ctx.createRadialGradient(cx, cy, EDGE_ARC_MM, cx, cy, BLADE.shadeReach);
    material.addColorStop(0, "#242424");
    material.addColorStop(.45, "#1f1f1f");
    material.addColorStop(1, "#181818");
    ctx.fillStyle = material;
    ctx.fill(BLADE_PATH);

    ctx.strokeStyle = "rgba(0, 0, 0, .25)";
    ctx.lineWidth = .25;
    ctx.stroke(BLADE_PATH);

    const worldAngle = state.angle + index * Math.PI * 2 / BLADE_COUNT;
    const directionalLight = Math.cos(worldAngle + 2.2);
    const broadLight = smoothstep(-.45, .65, directionalLight);
    ctx.save();
    ctx.clip(BLADE_PATH);
    const materialId = state.campaign.material;
    drawMaterialTexture(materialId, directionalLight, index, mmScale);
    const gloss = materialId === "print3d" ? .6 : materialId === "lcp" ? 1.2 : 1;
    // Fixed world-space blurred light reflection on the left: upper-left blades catch it
    // near the tip, left blades mid-span, lower-left blades near the root.
    const cosA = Math.cos(worldAngle);
    const sinA = Math.sin(worldAngle);
    for (const [wx, wy, radius, baseStrength] of SPECULAR_SPOTS) {
      const strength = baseStrength * gloss;
      const lx = wx * cosA + wy * sinA;
      const ly = -wx * sinA + wy * cosA;
      const spot = ctx.createRadialGradient(lx, ly, 0, lx, ly, radius);
      spot.addColorStop(0, `rgba(235, 235, 235, ${(strength * .52).toFixed(3)})`);
      spot.addColorStop(.25, `rgba(235, 235, 235, ${(strength * .42).toFixed(3)})`);
      spot.addColorStop(.5, `rgba(235, 235, 235, ${(strength * .22).toFixed(3)})`);
      spot.addColorStop(.75, `rgba(235, 235, 235, ${(strength * .06).toFixed(3)})`);
      spot.addColorStop(1, "rgba(235, 235, 235, 0)");
      ctx.fillStyle = spot;
      ctx.fillRect(lx - radius, ly - radius, radius * 2, radius * 2);
    }
    // The rounded leading edge itself faces away from that light, so keep it dark.
    const [leadX, leadY] = BLADE.leadCenter;
    const edgeShade = ctx.createRadialGradient(leadX, leadY, EDGE_ARC_MM, leadX, leadY, EDGE_ARC_MM + 3.5);
    edgeShade.addColorStop(0, `rgba(22, 22, 22, ${(.25 + broadLight * .7).toFixed(3)})`);
    edgeShade.addColorStop(.45, `rgba(22, 22, 22, ${(broadLight * .35).toFixed(3)})`);
    edgeShade.addColorStop(1, "rgba(22, 22, 22, 0)");
    ctx.fillStyle = edgeShade;
    ctx.fillRect(-TIP_MM, -TIP_MM, TIP_MM * 2, TIP_MM * 2);
    ctx.restore();

    ctx.beginPath();
    BLADE.points.slice(0, LEADING_EDGE_END_SEGMENT + 1).forEach(([x, y], pointIndex) => {
      if (pointIndex === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    // The bevel catches the overhead light on its downward-facing side in world space.
    const edgeHighlight = ctx.createLinearGradient(
      leadX - EDGE_ARC_MM * sinA, leadY - EDGE_ARC_MM * cosA,
      leadX + EDGE_ARC_MM * sinA, leadY + EDGE_ARC_MM * cosA,
    );
    edgeHighlight.addColorStop(0, "rgba(235, 235, 235, 0)");
    edgeHighlight.addColorStop(.5, "rgba(235, 235, 235, 0)");
    edgeHighlight.addColorStop(1, "rgba(235, 235, 235, .18)");
    ctx.strokeStyle = edgeHighlight;
    ctx.lineWidth = .48;
    ctx.lineJoin = "round";
    ctx.stroke();
    if (damage) {
      const crossings = fractureCrossings(damage.stubRadiusMm);
      if (crossings.length >= 2) {
        const [start, end] = [crossings[0], crossings[crossings.length - 1]];
        const dx = end[0] - start[0];
        const dy = end[1] - start[1];
        const length = Math.hypot(dx, dy) || 1;
        const nx = -dy / length;
        const ny = dx / length;
        const segments = 8;
        ctx.beginPath();
        ctx.moveTo(start[0], start[1]);
        for (let i = 1; i < segments; i += 1) {
          const t = i / segments;
          const jag = Math.sin(i * 2.37 + damage.seed * 13) * (.35 + damage.seed * .8);
          ctx.lineTo(start[0] + dx * t + nx * jag, start[1] + dy * t + ny * jag);
        }
        ctx.lineTo(end[0], end[1]);
        ctx.strokeStyle = "rgba(190, 190, 190, .8)";
        ctx.lineWidth = .55;
        ctx.stroke();
      }
    }
    ctx.restore();
  }

  function drawHub(size) {
    const radius = size * HUB_RADIUS / 1.12;
    const wobble = 0.1*Math.sin(state.angle);
    const glintAngle = -2.2 + wobble * .1;
    const glintStrength = .42 + Math.cos(state.angle) * .03;
    const lobeWidth = .075 + wobble * .006;
    ctx.save();
    ctx.translate(size / 2, size / 2);

    const rim = ctx.createRadialGradient(0, 0, radius, 0, 0, radius * 1.12);
    rim.addColorStop(0, "#1c1c1c");
    rim.addColorStop(.3, "#303030");
    rim.addColorStop(.6, "#383838");
    rim.addColorStop(1, "#202020");
    ctx.beginPath();
    ctx.arc(0, 0, radius * 1.12, 0, Math.PI * 2);
    ctx.fillStyle = rim;
    ctx.fill();

    const upperLight = ctx.createRadialGradient(0, -radius * 1.06, 0, 0, -radius * 1.06, radius * 1.1);
    upperLight.addColorStop(0, "rgba(170, 170, 170, .21)");
    upperLight.addColorStop(.45, "rgba(170, 170, 170, .13)");
    upperLight.addColorStop(1, "rgba(170, 170, 170, 0)");
    const lowerLight = ctx.createRadialGradient(0, radius * .98, 0, 0, radius * .98, radius * .48);
    lowerLight.addColorStop(0, "rgba(170, 170, 170, .16)");
    lowerLight.addColorStop(1, "rgba(170, 170, 170, 0)");
    const lowerShadow = ctx.createLinearGradient(0, -radius * 1.12, 0, radius * 1.12);
    lowerShadow.addColorStop(0, "rgba(0, 0, 0, 0)");
    lowerShadow.addColorStop(.5, "rgba(0, 0, 0, 0)");
    lowerShadow.addColorStop(1, "rgba(0, 0, 0, .18)");
    ctx.beginPath();
    ctx.arc(0, 0, radius * 1.12, 0, Math.PI * 2);
    ctx.moveTo(radius, 0);
    ctx.arc(0, 0, radius, Math.PI * 2, 0, true);
    ctx.fillStyle = upperLight;
    ctx.fill();
    ctx.fillStyle = lowerLight;
    ctx.fill();
    ctx.fillStyle = lowerShadow;
    ctx.fill();

    ctx.beginPath();
    ctx.arc(0, 0, radius, 0, Math.PI * 2);
    ctx.fillStyle = "#050505";
    ctx.fill();
    ctx.strokeStyle = "rgba(214, 214, 214, .25)";
    ctx.lineWidth = Math.max(.8, size * .002);
    ctx.stroke();

    ctx.save();
    ctx.beginPath();
    ctx.arc(0, 0, radius * .965, 0, Math.PI * 2);
    ctx.clip();

    const reflection = ctx.createConicGradient(glintAngle, 0, 0);
    reflection.addColorStop(0, `rgba(240, 240, 240, ${glintStrength.toFixed(3)})`);
    reflection.addColorStop(lobeWidth, "rgba(201, 201, 201, .08)");
    reflection.addColorStop(.22, "rgba(255, 255, 255, 0)");
    reflection.addColorStop(.42 + wobble * .005, "rgba(201, 201, 201, .08)");
    reflection.addColorStop(.5, `rgba(240, 240, 240, ${(glintStrength * .78).toFixed(3)})`);
    reflection.addColorStop(.575 + wobble * .004, "rgba(201, 201, 201, .06)");
    reflection.addColorStop(.78, "rgba(255, 255, 255, 0)");
    reflection.addColorStop(.925, "rgba(201, 201, 201, .08)");
    reflection.addColorStop(1, `rgba(240, 240, 240, ${glintStrength.toFixed(3)})`);
    ctx.fillStyle = reflection;
    ctx.fillRect(-radius, -radius, radius * 2, radius * 2);

    for (let i = 0; i < 64; i += 1) {
      const grooveRadius = radius * (.035 + i * .0145);
      ctx.beginPath();
      ctx.arc(0, 0, grooveRadius, 0, Math.PI * 2);
      ctx.strokeStyle = i % 2 === 0
        ? "rgba(219, 219, 219, .13)"
        : "rgba(0, 0, 0, .38)";
      ctx.lineWidth = Math.max(.35, size * .0008);
      ctx.stroke();
    }

    ctx.save();
    ctx.rotate(state.angle);
    for (const particle of DUST) {
      ctx.beginPath();
      ctx.arc(particle.x * radius, particle.y * radius, particle.size * radius, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(185, 185, 185, ${particle.alpha})`;
      ctx.fill();
    }
    ctx.restore();

    ctx.restore();

    ctx.restore();
  }

  // Four static frame struts under the rotor: start under the hub, meet the bore with a tangential skew.
  function drawStruts(size) {
    const center = size / 2;
    const scale = size * MM;
    ctx.save();
    ctx.translate(center, center);
    ctx.scale(scale, scale);
    ctx.beginPath();
    ctx.arc(0, 0, BORE_MM + .2, 0, Math.PI * 2);
    ctx.clip();
    for (let i = 0; i < STRUT_COUNT; i += 1) {
      const base = STRUT_ANGLE + i * Math.PI * 2 / STRUT_COUNT;
      const inner = base - STRUT_SKEW;
      const x0 = Math.cos(inner) * STRUT_INNER_MM;
      const y0 = Math.sin(inner) * STRUT_INNER_MM;
      const x1 = Math.cos(base) * (BORE_MM + 1);
      const y1 = Math.sin(base) * (BORE_MM + 1);
      const length = Math.hypot(x1 - x0, y1 - y0);
      const nx = -(y1 - y0) / length * STRUT_WIDTH_MM / 2;
      const ny = (x1 - x0) / length * STRUT_WIDTH_MM / 2;
      const shade = ctx.createLinearGradient(x0 + nx, y0 + ny, x0 - nx, y0 - ny);
      shade.addColorStop(0, "#3a3a3a");
      shade.addColorStop(.3, "#242424");
      shade.addColorStop(1, "#141414");
      ctx.beginPath();
      ctx.moveTo(x0 + nx, y0 + ny);
      ctx.lineTo(x1 + nx, y1 + ny);
      ctx.lineTo(x1 - nx, y1 - ny);
      ctx.lineTo(x0 - nx, y0 - ny);
      ctx.closePath();
      ctx.fillStyle = shade;
      ctx.fill();
    }
    ctx.restore();
  }

  function draw() {
    const size = state.size;
    if (!size) return;
    ctx.clearRect(0, 0, size, size);

    const frameSize = size * FRAME_MM * MM;
    const margin = (size - frameSize) / 2;
    const corner = size * MM * FRAME_CORNER_MM;
    roundedRectPath(ctx, margin, margin, frameSize, frameSize, corner);
    ctx.fillStyle = "#1a1a1a";
    ctx.fill();

    const center = size / 2;
    const boreRadius = size * BORE_MM * MM;
    const edgeRadius = size * (BORE_MM + BORE_EDGE_MM) * MM;
    ctx.save();
    ctx.globalCompositeOperation = "destination-out";
    ctx.beginPath();
    ctx.arc(center, center, boreRadius, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
    drawStruts(size);
    // 1 mm rounded transition from the bore into the frame face.
    const boreEdge = ctx.createRadialGradient(center, center, boreRadius, center, center, edgeRadius);
    boreEdge.addColorStop(0, "#616161");
    boreEdge.addColorStop(.35, "#3d3d3d");
    boreEdge.addColorStop(.7, "#262626");
    boreEdge.addColorStop(1, "#1a1a1a");
    ctx.beginPath();
    ctx.arc(center, center, edgeRadius, 0, Math.PI * 2);
    ctx.moveTo(center + boreRadius, center);
    ctx.arc(center, center, boreRadius, Math.PI * 2, 0, true);
    ctx.fillStyle = boreEdge;
    ctx.fill();

    drawMount(size, 1, 1);
    drawMount(size, -1, 1);
    drawMount(size, 1, -1);
    drawMount(size, -1, -1);
    ctx.save();
    ctx.translate(center, center);
    ctx.rotate(state.angle);
    for (let i = 0; i < BLADE_COUNT; i += 1) drawBlade(size * MM, i);
    ctx.restore();

    drawHub(size);
    drawFlyouts(size);
    drawV2Overlay(size);
    drawFingerSideView();
  }

  function drawFlyouts(size) {
    const duration = 900;
    for (const flyout of state.flyouts) {
      const progress = clamp((state.animationTime - flyout.startTime) / duration, 0, 1);
      if (progress >= 1) continue;
      const distance = 105 * progress;
      const tangent = flyout.angle + Math.PI / 2;
      ctx.save();
      ctx.globalAlpha = 1 - progress;
      ctx.translate(
        size / 2 + Math.cos(tangent) * distance * size * MM,
        size / 2 + Math.sin(tangent) * distance * size * MM,
      );
      ctx.rotate(flyout.angle + progress * flyout.spin);
      ctx.scale(size * MM * (1 + progress * .2), size * MM * (1 - progress * .28));
      ctx.fillStyle = "#242424";
      ctx.fill(BLADE_PATH);
      ctx.strokeStyle = "rgba(190, 190, 190, .55)";
      ctx.lineWidth = .3;
      ctx.stroke(BLADE_PATH);
      ctx.restore();
    }
    state.flyouts = state.flyouts.filter(flyout => state.animationTime - flyout.startTime < duration);
  }

  function resize() {
    const rect = canvas.getBoundingClientRect();
    if (!rect.width) return;
    state.size = rect.width;
    state.dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.round(rect.width * state.dpr);
    canvas.height = Math.round(rect.height * state.dpr);
    ctx.setTransform(state.dpr, 0, 0, state.dpr, 0, 0);
    draw();
    if (hasActiveAnimation()) wakeAnimation();
  }

  function localPoint(event) {
    const rect = canvas.getBoundingClientRect();
    return { x: event.clientX - rect.left, y: event.clientY - rect.top };
  }

  function angleAt(point) {
    const center = state.size / 2;
    return Math.atan2(point.y - center, point.x - center);
  }

  function radiusAt(point) {
    const center = state.size / 2;
    return Math.hypot(point.x - center, point.y - center) / state.size;
  }

  function contactAt(point) {
    const radiusMm = radiusAt(point) * FRAME_MM / .98;
    if (radiusMm <= HUB_MM + FINGER_RADIUS_MM) return "hub";
    return radiusMm <= TIP_MM + FINGER_RADIUS_MM ? "blade" : "none";
  }

  function breakBlade(index, reason) {
    if (state.brokenBlades[index]) return;
    playBreakSound();
    const damage = {
      stubRadiusMm: HUB_MM + 1 + Math.random() * 2,
      seed: Math.random(),
    };
    state.brokenBlades[index] = damage;
    state.flyouts.push({
      angle: state.angle + index * Math.PI * 2 / BLADE_COUNT,
      startTime: state.animationTime,
      spin: (Math.random() * 2 - 1) * 7,
    });
    if (state.pointer && state.pointer.contactBlade === index) state.pointer.contactBlade = null;
    state.breakNotice = { text: reason + "。", until: performance.now() + NOTICE_DURATION_MS };
    renderMessage();
    persistCampaign(true);
    renderWorkshop();
  }

  function updateReadout() {
    const rawRpm = signedRpm();
    // Keep integer RPM, color and direction consistent below the readout's resolution.
    const currentRpm = Math.abs(rawRpm) < 1 ? 0 : rawRpm;
    const shownRpm = Math.round(currentRpm) || 0;
    rpmText.textContent = shownRpm.toLocaleString("zh-CN");
    document.getElementById("cfmNow").textContent = currentAirflowCfm().toFixed(1);
    turnsText.textContent = (state.totalRadians / (Math.PI * 2)).toFixed(2);
    const reverse = currentRpm < 0;
    speedFill.classList.toggle("is-reverse", reverse);
    rpmValue.classList.toggle("is-reverse", reverse);
    const fill = reverse
      ? clamp(-currentRpm / REVERSE_MAX_RPM, 0, 1) * 9.09
      : clamp(currentRpm / MAX_RPM, 0, 1) * 90.91;
    speedFill.style.width = fill.toFixed(2) + "%";
    speedProgress.setAttribute("aria-valuenow", String(Math.round(clamp(currentRpm, -REVERSE_MAX_RPM, MAX_RPM))));
    const spinning = shownRpm !== 0;
    const holding = state.pointer && state.pointer.contact !== "none";
    liveIndicator.textContent = spinning
      ? (reverse ? "反转" : "正转")
      : (holding ? "挡停" : "待机");
    liveIndicator.classList.toggle("is-forward", spinning && !reverse);
    liveIndicator.classList.toggle("is-reverse", spinning && reverse);
    renderMessage();
    renderChallenge();
    if (performance.now() - state.lastWorkshopReadout >= 500) {
      updateCampaignReadout();
      state.lastWorkshopReadout = performance.now();
    }
  }

  function hasActiveAnimation() {
    if (v2 && v2.paused()) return state.flyouts.length > 0;
    return state.omega !== 0 || Boolean(debugMotor) || Boolean(state.pointer)
      || state.flyouts.length > 0 || Boolean(v2 && v2.hasWork());
  }

  function scheduleFrame() {
    if (state.framePending || document.hidden) return;
    state.framePending = true;
    window.requestAnimationFrame(frame);
  }

  function wakeAnimation() {
    if (!state.framePending) state.lastFrame = performance.now();
    scheduleFrame();
  }

  // Used only for the HUB slip sound; physics runs in the worker.
  function pointerMotionAt(pointer, now) {
    const segments = pointer.motionSegments;
    while (segments.length > 1 && segments[1].startTime < now) segments.shift();
    const segment = segments[0];
    if (!segment || now < segment.startTime) {
      return { point: segment ? segment.startPoint : pointer.point, velocityX: 0, velocityY: 0 };
    }
    const duration = Math.max(segment.endTime - segment.startTime, MIN_POINTER_SEGMENT_MS);
    const progress = segment.endTime > segment.startTime
      ? clamp((now - segment.startTime) / (segment.endTime - segment.startTime), 0, 1)
      : 1;
    const decay = Math.exp(-Math.max(0, now - segment.endTime) / CONTACT_RELEASE_MS);
    const metersPerPixel = FRAME_MM / state.size / 1000;
    return {
      point: {
        x: segment.startPoint.x + (segment.endPoint.x - segment.startPoint.x) * progress,
        y: segment.startPoint.y + (segment.endPoint.y - segment.startPoint.y) * progress,
      },
      velocityX: (segment.endPoint.x - segment.startPoint.x) / duration * 1000 * metersPerPixel * decay,
      velocityY: (segment.endPoint.y - segment.startPoint.y) / duration * 1000 * metersPerPixel * decay,
    };
  }

  function fingerAngularVelocity(point, velocityX, velocityY) {
    const fingerX = (point.x - state.size / 2) / state.size / MM / 1000;
    const fingerY = (point.y - state.size / 2) / state.size / MM / 1000;
    const radiusSquared = fingerX * fingerX + fingerY * fingerY;
    return radiusSquared > 1e-12
      ? (fingerX * velocityY - fingerY * velocityX) / radiusSquared
      : 0;
  }

  function validateFingerSideView(sample) {
    const interval = value => Array.isArray(value) && value.length === 2
      && value.every(Number.isFinite) && value[0] <= value[1];
    if (!fingerSideView || !sample || sample.version !== 1 || typeof sample.held !== "boolean"
      || ![sample.radius, sample.compression, sample.travel, sample.frameTop].every(Number.isFinite)
      || !(sample.radius > 0) || !(sample.travel > 0)
      || ![sample.shaft, sample.pad, sample.blade, sample.range].every(interval)
      || !(sample.range[1] > sample.range[0])) throw new RangeError("手指侧视数据无效。");
  }

  function drawFingerSideView() {
    if (!fingerSideView || !fingerSideView.sample || fingerSideView.rendered === fingerSideView.sample) return;
    const { elements, sample, paused } = fingerSideView;
    const scale = 280 / (sample.range[1] - sample.range[0]);
    const y = z => 10 + (z - sample.range[0]) * scale;
    const set = (element, attributes) => {
      for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, String(value));
    };
    const capsule = (element, ends, offset = 0) => {
      const r = sample.radius * scale;
      set(element, { x: 65 - r, y: y(ends[0] + offset - sample.radius),
        width: 2 * r, height: (ends[1] - ends[0]) * scale + 2 * r, rx: r });
    };
    capsule(elements.Shaft, sample.shaft);
    capsule(elements.Pad, sample.pad);
    capsule(elements.Rest, sample.pad, sample.compression);
    set(elements.Blade, { y: y(sample.blade[0]), height: (sample.blade[1] - sample.blade[0]) * scale });
    set(elements.BladeLabel, { y: y(sample.blade[1]) + 11 });
    set(elements.Frame, { d: `M0 ${y(sample.frameTop)} H120` });
    set(elements.FrameLabel, { y: y(sample.frameTop) - 4 });
    elements.Geometry.setAttribute("visibility", "visible");
    const mm = value => (value * 1000).toFixed(2);
    elements.Stats.textContent = `${paused ? "已暂停 · 末次状态" : sample.held ? "按压中" : "松开／回弹"}\n`
      + `身尖 Z ${mm(sample.shaft[1] + sample.radius)} mm\n腹尖 Z ${mm(sample.pad[1] + sample.radius)} mm\n`
      + `压缩 ${mm(sample.compression)}\n／${mm(sample.travel)} mm`;
    fingerSideView.rendered = sample;
  }

  function trackV2Finger(record) {
    if (fingerSideView && record.fingerSideView) {
      fingerSideView.sample = record.fingerSideView;
      fingerSideView.paused = false;
    }
    const finger = record.finger;
    if (!Array.isArray(finger) || finger.length !== 3 || !finger.every(Number.isFinite)) return;
    v2Finger = record.pointerToken === null ? null : { x: finger[0], y: finger[1] };
    if (!v2TrailEnabled) return;
    const trace = record.trace;
    if (v2Finger && trace && Number.isFinite(trace.press) && Number.isFinite(trace.horizontal)) {
      v2Trail.push({ x: finger[0], y: finger[1], time: record.endTime, dt: record.dt,
        token: record.pointerToken, press: trace.press, horizontal: trace.horizontal });
    }
    const cutoff = record.endTime - V2_TRAIL_SECONDS;
    let stale = 0;
    while (stale < v2Trail.length && v2Trail[stale].time < cutoff) stale += 1;
    if (stale) v2Trail.splice(0, stale);
  }

  function drawV2Overlay(size) {
    if (!v2) return;
    const scale = size * MM * 1000, center = size / 2;
    if (v2TrailEnabled && v2Trail.length > 1) {
      const maxHorizontal = Math.max(.1, v2Physics.maxHorizontalForce);
      ctx.save();
      ctx.lineCap = "round";
      for (let i = 1; i < v2Trail.length; i += 1) {
        const a = v2Trail[i - 1], b = v2Trail[i];
        if (a.token !== b.token || b.time - a.time > b.dt * 1.5) continue;
        // Log scale over the 0.1 N to press-limit range: green (light) → red (hard).
        const level = clamp(Math.log(Math.max(b.press, .1) / .1) / Math.log(Math.max(v2Physics.maxPressForce / .1, 1.01)), 0, 1);
        ctx.strokeStyle = `hsla(${Math.round(120 * (1 - level))}, 90%, 50%, .85)`;
        ctx.lineWidth = Math.max(1, size / 500) * (1 + 7 * clamp(b.horizontal / maxHorizontal, 0, 1));
        ctx.beginPath();
        ctx.moveTo(center + a.x * scale, center + a.y * scale);
        ctx.lineTo(center + b.x * scale, center + b.y * scale);
        ctx.stroke();
      }
      ctx.restore();
    }
    if (v2Finger && state.pointer) {
      const radius = Math.max(2, (v2Physics.fingerRadiusMm + effectiveHandGear().compressionBonusMm) * size * MM);
      ctx.save();
      ctx.beginPath();
      ctx.arc(center + v2Finger.x * scale, center + v2Finger.y * scale, radius, 0, Math.PI * 2);
      ctx.fillStyle = "rgba(236, 196, 166, .32)";
      ctx.fill();
      ctx.lineWidth = Math.max(1, size / 400);
      ctx.strokeStyle = "rgba(255, 255, 255, .45)";
      ctx.stroke();
      ctx.restore();
    }
    if (v2InjuryMarker) {
      const x = center + v2InjuryMarker.point[0] * scale;
      const y = center + v2InjuryMarker.point[1] * scale;
      ctx.save();
      ctx.beginPath();
      ctx.arc(x, y, 12, 0, Math.PI * 2);
      ctx.fillStyle = "#b42318";
      ctx.fill();
      ctx.strokeStyle = "#ffffff";
      ctx.lineWidth = 2;
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(x - 5, y - 5);
      ctx.lineTo(x + 5, y + 5);
      ctx.moveTo(x - 5, y + 5);
      ctx.lineTo(x + 5, y - 5);
      ctx.stroke();
      ctx.restore();
    }
  }

  function applyV2Batch(records, observedEnd = null) {
    const validIndex = index => Number.isInteger(index) && index >= 0 && index < BLADE_COUNT;
    const nonnegative = value => Number.isFinite(value) && value >= 0;
    let previousEnd = null, remaining = state.campaign.fingerCount;
    for (const record of records) {
      if (record?.fingerSideView) validateFingerSideView(record.fingerSideView);
      if (record?.loadDiagnostics) {
        if (!loadMonitor) throw new Error("非调试模式收到碰撞监控数据。");
        window.FanGameLoadMonitor.validate(record.loadDiagnostics);
      }
      if (record.softSurface) {
        throw new Error("当前引擎不支持软组织显示状态。");
      }
      if (!record || !Number.isFinite(record.dt) || !(record.dt > 0)
        || !Number.isFinite(record.startTime) || !Number.isFinite(record.endTime)
        || Math.abs(record.endTime - record.startTime - record.dt) > 1e-9
        || previousEnd !== null && Math.abs(record.startTime - previousEnd) > 1e-9
        || !Number.isFinite(record.deltaAngle) || !Number.isFinite(record.omega)
        || record.motorPower !== undefined && !Number.isFinite(record.motorPower)
        || record.motorPowerLimit !== undefined && !nonnegative(record.motorPowerLimit)
        || record.motorTemperature !== undefined && (!Number.isFinite(record.motorTemperature) || record.motorTemperature < -273.15)
        || record.motorTorqueLimit !== undefined && !nonnegative(record.motorTorqueLimit)
        || record.rotorContactTorque !== undefined && !Number.isFinite(record.rotorContactTorque)
        || !nonnegative(record.sweatDelta) || !nonnegative(record.powderWear) || !nonnegative(record.bearingImpactTurns)
        || record.bearingDamaged !== undefined && typeof record.bearingDamaged !== "boolean"
        || !nonnegative(record.durabilityUsed) || !nonnegative(record.contactSeconds)
        || record.contactSeconds > record.dt + 1e-9
        || record.hand !== state.campaign.hand || typeof record.physicalContact !== "boolean"
        || record.frameSlipSpeed !== undefined && !nonnegative(record.frameSlipSpeed)
        || record.pointerToken !== null && (!Number.isSafeInteger(record.pointerToken) || record.pointerToken < 1)
        || !Array.isArray(record.fractures) || !Array.isArray(record.injuries) || !Array.isArray(record.impacts)
        || record.fractures.some(item => !item || !validIndex(item.index) || !["impact", "overload"].includes(item.reason))
        || record.injuries.some(item => !item || !validIndex(item.index)
          || !["impact", "repeat-impact", "leading-cut"].includes(item.reason)
          || typeof item.wasBruised !== "boolean"
          || !nonnegative(item.pressure) || !nonnegative(item.force) || !nonnegative(item.impulse)
          || !Number.isFinite(item.responseTime) || item.responseTime <= 0
          || !Number.isFinite(item.sourceTime) || item.sourceTime < record.startTime - 1e-9
          || item.sourceTime > record.endTime + 1e-9
          || item.point !== undefined && (!Array.isArray(item.point) || item.point.length !== 3
            || !item.point.every(Number.isFinite)))
        || record.impacts.some(hit => !hit || !validIndex(hit.blade) || !nonnegative(hit.impulse)
          || !nonnegative(hit.speed) || !Number.isFinite(hit.time)
          || hit.time < record.startTime - 1e-9 || hit.time > record.endTime + 1e-9)) {
        throw new Error("新版物理返回了无效的状态。");
      }
      if (remaining === 0 && (record.pointerToken !== null || record.injuries.length || record.physicalContact)) {
        throw new Error("手指耗尽后的物理记录仍包含手指接触。");
      }
      const cuts = record.injuries.filter(item => item.reason !== "impact").length;
      if (cuts > remaining || !Number.isInteger(record.fingerCount) || record.fingerCount !== remaining - cuts) {
        throw new Error("新版物理返回了不一致的手指数。");
      }
      remaining = record.fingerCount;
      previousEnd = record.endTime;
    }
    let injuryChanged = false, handExhausted = false;
    let remainingDuration = records.reduce((sum, record) => sum + record.dt, 0);
    for (const record of records) {
      remainingDuration -= record.dt;
      const stepEnd = Number.isFinite(observedEnd) ? (observedEnd - remainingDuration) * 1000 : performance.now();
      const previousRpm = signedRpm();
      state.omega = record.omega;
      if (record.motorPower !== undefined) motorPower = record.motorPower;
      if (record.motorTemperature !== undefined) motorTemperature = record.motorTemperature;
      if (torqueMeasurement && record.rotorContactTorque !== undefined) {
        const value = Math.abs(record.rotorContactTorque) < .0005 ? 0 : record.rotorContactTorque;
        document.getElementById("torqueMeasurementValue").textContent = value.toFixed(3);
      }
      rotateRotor(record.deltaAngle);
      if (challengeHintArtificialCoast && !debugMotor && !stopChallengeRunning() && record.omega === 0) {
        challengeHintArtificialCoast = false;
      }
      const campaign = state.campaign;
      campaign.bearingTurns[campaign.bearing] += record.bearingImpactTurns;
      if (record.bearingDamaged) {
        campaign.bearingDamaged[campaign.bearing] = true;
        campaign.bearingTurns[campaign.bearing] = Math.max(campaign.bearingTurns[campaign.bearing],
          GAME_CATALOG.bearings[campaign.bearing].lifeTurns);
        setShopStatus(`${GAME_CATALOG.bearings[campaign.bearing].name}已损坏，必须更换。`, true);
      }
      campaign.sweat = clamp(campaign.sweat + record.sweatDelta, 0, 1);
      campaign.powderDurability = Math.max(0, campaign.powderDurability - record.powderWear);
      if (record.hand !== "hand") {
        const previousDurability = campaign.handDurability[record.hand];
        campaign.handDurability[record.hand] = Math.max(0, campaign.handDurability[record.hand] - record.durabilityUsed);
        handExhausted ||= previousDurability > 0 && campaign.handDurability[record.hand] === 0;
        campaign.handContactSeconds[record.hand] += record.contactSeconds;
      }
      if (state.pointer && record.pointerToken === v2.currentToken()) {
        state.pointer.physicalContact = record.physicalContact;
        state.pointer.frameSlipSpeed = record.frameSlipSpeed || 0;
      }
      for (const fracture of record.fractures) {
        breakBlade(fracture.index, fracture.reason === "impact" ? "前缘冲击过大，叶根断裂" : "叶根弯矩过大，叶片断裂",
          0, false);
      }
      for (const injury of record.injuries) {
        injuryChanged = true;
        v2InjuryMarker = injury.point ? { point: [...injury.point], reason: injury.reason } : null;
        const kind = injury.reason === "impact" ? "前缘撞击伤"
          : injury.reason === "repeat-impact" ? "撞伤未恢复时再次撞击，损失一根手指" : "前缘切割伤";
        if (injury.reason === "impact") campaign.bruiseUntil = gameNow() + GAME_CATALOG.player.bruiseMs;
        else campaign.bruiseUntil = 0;
        setShopStatus(`手指受到${kind}（${injury.index + 1} 号叶片）${injury.point ? "；点击风扇上的红色标记可清除标记。" : "。"}`, true);
      }
      campaign.fingerCount = record.fingerCount;
      const injuryEligible = !challenge.terminal && challenge.phase === "running"
        && stepEnd >= challenge.startedAt && (stepEnd <= challenge.deadline
          || challenge.mode === "stop" && challenge.hold) && record.injuries.length;
      let injuryObservation = null;
      let penaltyExpired = false;
      if (injuryEligible) {
        const bruises = record.injuries.filter(item => item.reason !== "leading-cut" || item.wasBruised).length;
        const cuts = record.injuries.length - bruises;
        const seconds = bruises * challenge.penalty.bruiseSeconds + cuts * challenge.penalty.cutSeconds;
        challenge.penaltySeconds += seconds;
        if (seconds > 0) {
          penaltyExpired = stepEnd >= challenge.deadline - seconds * 1000;
          challenge.deadline = Math.max(stepEnd, challenge.deadline - seconds * 1000);
        }
        if (remoteGame) injuryObservation = { challenge_injury_observed_ms:
          Math.max(0, stepEnd - remoteGame.sessionStartedAt), challenge_bruises: bruises, challenge_cuts: cuts };
      }
      const stopped = !penaltyExpired && !challenge.terminal && !challenge.hold && challenge.mode === "stop"
        && challenge.phase === "running" && stepEnd >= challenge.startedAt && stepEnd <= challenge.deadline
        && (previousRpm > 1 || challenge.retryHold) && Math.abs(signedRpm()) <= 1;
      let stopObservation = null;
      let holdSucceeded = false;
      if (!penaltyExpired && !challenge.terminal && challenge.mode === "stop" && challenge.phase === "running") {
        if (stopped && !record.fractures.length) {
          challenge.hold = { startedAt: stepEnd, forwardDegrees: 0 };
          challenge.retryHold = false;
          if (remoteGame) stopObservation = {
            stop_terminal_observed_ms: Math.max(0, stepEnd - remoteGame.sessionStartedAt),
            stop_hold_start: true,
          };
        } else if (challenge.hold) {
          const hold = challenge.hold;
          const overlap = Math.max(0, Math.min(stepEnd, hold.startedAt + 2000) - (stepEnd - record.dt * 1000));
          const forwardDegrees = Math.max(0, -record.deltaAngle) * 180 / Math.PI
            * Math.min(1, overlap / (record.dt * 1000));
          hold.forwardDegrees += forwardDegrees;
          if (remoteGame) stopObservation = { stop_hold_forward_degrees: forwardDegrees };
          if (hold.forwardDegrees >= 1) {
            challenge.hold = null;
            challenge.retryHold = true;
            if (remoteGame) stopObservation.stop_hold_failed = true;
          } else if (stepEnd >= hold.startedAt + 2000 && !record.fractures.length) {
            holdSucceeded = true;
            if (remoteGame) stopObservation.stop_hold_complete_observed_ms =
              Math.max(0, hold.startedAt + 2000 - remoteGame.sessionStartedAt);
          }
        }
      }
      updateEconomy(record, stopObservation, injuryObservation);
      trackV2Finger(record);
      if (!challenge.terminal && challenge.mode === "airflow" && challenge.phase === "running") {
        const overlap = Math.max(0, Math.min(stepEnd, challenge.deadline)
          - Math.max(stepEnd - record.dt * 1000, challenge.startedAt));
        challenge.score += currentAirflowCfm() * overlap / 60000;
      }
      // Commit every physical record, but latch challenge scoring at the first terminal step.
      if (!challenge.terminal && challenge.mode === "stop"
          && (challenge.phase === "running" || challenge.phase === "preparing")) {
        if (record.fractures.length || holdSucceeded || penaltyExpired) {
          challenge.terminal = true;
          challenge.terminalAt = holdSucceeded ? challenge.hold.startedAt : stepEnd;
          if (challenge.phase === "running") {
            challenge.elapsed = Math.min(challenge.timeout,
              Math.max(0, (challenge.terminalAt - challenge.startedAt) / 1000 + challenge.penaltySeconds));
          }
          const reason = record.fractures.length
            ? challenge.phase === "preparing" ? "准备期间叶片损坏" : "叶片损坏"
            : penaltyExpired ? "罚时耗尽时间" : "";
          void Promise.resolve().then(() => finishChallenge(
            record.fractures.length || penaltyExpired ? "failed" : "completed", reason));
        }
      } else if (!challenge.terminal && challenge.mode === "airflow" && challenge.phase === "running"
          && (state.brokenBlades.every(Boolean) || penaltyExpired)) {
        challenge.terminal = true;
        challenge.terminalAt = stepEnd;
        void Promise.resolve().then(() => finishChallenge("completed", penaltyExpired ? "罚时耗尽时间" : ""));
      }
    }
    if (loadMonitor) loadMonitor.ingest(records);
    if (injuryChanged) {
      renderV2FingerStatus();
      persistCampaign(true);
      scheduleMaintenance();
    }
    if (injuryChanged || handExhausted) renderWorkshop();
    if (state.campaign.fingerCount === 0 && state.pointer) releasePointer();
    playV2Impacts(records);
    v2PresentationPending = true;
    wakeAnimation();
  }

  function frame(now) {
    state.framePending = false;
    if (document.hidden || remoteGame && (!remoteGame.ready || remoteGame.busy)) {
      state.lastFrame = now;
      updateSound();
      return;
    }
    state.lastFrame = now;
    state.animationTime = now;

    const activeBeforeStep = hasActiveAnimation();
    if (v2) v2.prepare(now / 1000);
    const presentationPending = v2PresentationPending;
    v2PresentationPending = false;
    if (activeBeforeStep || presentationPending) draw();
    const keepAnimating = hasActiveAnimation();
    updateSound();
    if (presentationPending || now - state.lastReadout > 55 || !keepAnimating) {
      updateReadout();
      state.lastReadout = now;
    }
    if (keepAnimating) scheduleFrame();
  }

  function startPointer(event, startedOutside = false) {
    if (challenge.finishing || challenge.terminal || challengeActive() && challenge.phase !== "running") return;
    if (remoteGame && (!event.isTrusted || !remoteGame.ready || remoteGame.busy)) return;
    if (state.pointer || event.button !== 0) return;
    if (v2) {
      maintainV2Fingers(event);
      if (v2FingerRefreshPending || v2FingerResetPending) return;
      if (state.campaign.fingerCount === 0) {
        setShopStatus("今日手指已用完，次日 0 点（北京时间）刷新。", true);
        return;
      }
      if (!v2.usable()) return;
      const restAt = state.campaign.sweatRestAt, pressedAt = gameNow();
      v2.afterPending(() => {
        if (!restAt) return;
        const currentRestAt = state.campaign.sweatRestAt;
        const from = currentRestAt > restAt && currentRestAt <= pressedAt ? currentRestAt : restAt;
        recoverSweat(from, pressedAt);
        if (currentRestAt === restAt) state.campaign.sweatRestAt = pressedAt;
      }, event);
      if (!v2.begin(event)) return;
    }
    if (!startedOutside || event.pointerType === "touch") event.preventDefault();
    initializeSound();
    if (!v2) syncSweatRecovery();
    const point = localPoint(event);
    const now = pointerEventTime(event);
    state.pointer = {
      id: event.pointerId,
      point,
      time: now,
      contact: contactAt(point),
      contactBlade: null,
      physicalContact: false,
      frameSlipSpeed: 0,
      motionSegments: [],
      gestureSpeed: 0,
      gestureMotionAt: now,
      startedOutside,
    };
    state.campaign.sweatRestAt = 0;
    scheduleMaintenance();
    if (!startedOutside || event.pointerType === "touch") canvas.setPointerCapture(event.pointerId);
    updateReadout();
    wakeAnimation();
  }
  canvas.addEventListener("pointerdown", event => {
    if (v2InjuryMarker) {
      const point = localPoint(event), scale = state.size * MM * 1000;
      const x = state.size / 2 + v2InjuryMarker.point[0] * scale;
      const y = state.size / 2 + v2InjuryMarker.point[1] * scale;
      if (Math.hypot(point.x - x, point.y - y) <= 20) {
        event.preventDefault();
        v2InjuryMarker = null;
        draw();
        return;
      }
    }
    startPointer(event);
  });

  function movePointer(event) {
    if (remoteGame && !event.isTrusted) return;
    const pointer = state.pointer;
    if (!pointer || pointer.id !== event.pointerId) return;
    if (v2) {
      v2.move(event);
      if (v2.paused()) return;
    }
    const point = localPoint(event);
    const now = Math.max(pointerEventTime(event), pointer.time);
    const elapsed = Math.max((now - pointer.time) / 1000, .001);
    pointer.motionSegments.push({
      startPoint: pointer.point,
      endPoint: point,
      startTime: pointer.time,
      endTime: now,
    });
    if (v2 && pointer.motionSegments.length > 2) pointer.motionSegments.splice(0, pointer.motionSegments.length - 2);
    pointer.gestureSpeed = Math.hypot(point.x - pointer.point.x, point.y - pointer.point.y)
      / state.size * FRAME_MM / 1000 / elapsed;
    pointer.gestureMotionAt = now;
    const contact = contactAt(point);
    if (contact !== pointer.contact) {
      pointer.contactBlade = null;
    }
    pointer.point = point;
    pointer.time = now;
    pointer.contact = contact;
    wakeAnimation();
  }
  canvas.addEventListener("pointermove", event => {
    if (state.pointer && !state.pointer.startedOutside) movePointer(event);
  });
  document.addEventListener("pointerdown", event => {
    if ((event.pointerType !== "mouse" && event.pointerType !== "touch") || event.target === canvas
      || (event.target.closest && event.target.closest("button, input, select, dialog, summary, a, .workshop, .status-content, .status-panel, .status-hint, .challenge-result, .fan-guide"))) return;
    startPointer(event, true);
  });
  document.addEventListener("pointermove", event => {
    if (state.pointer && state.pointer.startedOutside) movePointer(event);
  });

  function releasePointer(event) {
    const pointer = state.pointer;
    if (!pointer || (event && pointer.id !== event.pointerId)) return;
    if (v2 && event && event.type === "pointerup" && audio.context && audio.context.state === "suspended") {
      initializeSound();
    }
    if (v2) v2.end(event);
    state.pointer = null;
    if (v2 && canvas.hasPointerCapture && canvas.hasPointerCapture(pointer.id)) {
      canvas.releasePointerCapture(pointer.id);
    }
    state.campaign.sweatRestAt = gameNow();
    persistCampaign(true);
    scheduleMaintenance();
    state.lastFrame = performance.now();
    wakeAnimation();
  }
  canvas.addEventListener("pointerup", releasePointer);
  canvas.addEventListener("pointercancel", releasePointer);
  canvas.addEventListener("lostpointercapture", releasePointer);
  document.addEventListener("pointerup", event => {
    finishControlPress(event);
    if (state.pointer && state.pointer.startedOutside) releasePointer(event);
  });
  document.addEventListener("pointercancel", event => {
    finishControlPress(event);
    if (state.pointer && state.pointer.startedOutside) releasePointer(event);
  });
  window.addEventListener("blur", () => {
    releasePointer();
    state.controlPresses.clear();
    flushControlRefresh();
  });

  document.getElementById("startCoast")?.addEventListener("click", () => {
    if (remoteGame || challengeActive()) return;
    if (torqueMeasurement || torqueMeasurementPending) {
      coastStatus.textContent = "请先关闭叶轮转矩测量。";
      return;
    }
    initializeSound();
    const rpm = Number(coastRpm.value);
    const omega = -rpm * Math.PI / 30;
    if (coastRpm.value.trim() === "" || !Number.isFinite(rpm) || !Number.isFinite(omega)) {
      coastStatus.textContent = "请输入有效的有限转速（RPM）。";
      return;
    }
    releasePointer();
    challengeHintArtificialCoast = true;
    state.omega = omega;
    if (v2) {
      stopV2CollisionSound();
      window.FanGamePauseUI.show("physics", "正在准备物理引擎，请稍候…", true);
      v2.restart();
    }
    state.lastFrame = performance.now();
    coastStatus.textContent = `已从 ${rpm} RPM 开始自由减速；再次接触风扇会影响减速过程。`;
    updateReadout();
    draw();
    wakeAnimation();
  });

  resetButton?.addEventListener("click", () => {
    if (remoteGame || challengeActive() || torqueMeasurementPending) return;
    state.omega = 0;
    challengeHintArtificialCoast = false;
    state.angle = 0;
    state.totalRadians = 0;
    state.brokenBlades.fill(null);
    state.flyouts = [];
    if (v2 && state.pointer) releasePointer();
    state.pointer = null;
    state.campaign.sweatRestAt = gameNow();
    scheduleMaintenance();
    state.animationTime = performance.now();
    if (v2) {
      stopV2CollisionSound();
      window.FanGamePauseUI.show("physics", "正在准备物理引擎，请稍候…", true);
      v2.restart();
    }
    state.breakNotice = null;
    state.feedbackNotice = null;
    pendingFeedbackNotice = null;
    messageMode = "tip";
    tipRemainingMs = TIP_DURATION_MS;
    tipStartedAt = performance.now();
    if (torqueMeasurement) document.getElementById("torqueMeasurementValue").textContent = "0.000";
    renderMessage();
    updateReadout();
    draw();
    renderWorkshop();
    persistCampaign(true);
    wakeAnimation();
  });

  document.getElementById("torqueMeasurementToggle")?.addEventListener("click", event => {
    if (serverClient || torqueMeasurementPending || !v2 || !v2.usable()) return;
    const button = event.currentTarget;
    const status = document.getElementById("torqueMeasurementStatus");
    if (challengeActive() || debugMotor) {
      status.textContent = "请先结束挑战并关闭调试电机。";
      return;
    }
    if (state.pointer) releasePointer();
    torqueMeasurementPending = true;
    button.disabled = true;
    v2.afterPending(() => {
      torqueMeasurementPending = false;
      button.disabled = false;
      if (challengeActive() || debugMotor) {
        status.textContent = "请先结束挑战并关闭调试电机。";
        return;
      }
      torqueMeasurement = !torqueMeasurement;
      if (torqueMeasurement) state.omega = 0;
      document.getElementById("torqueMeasurementValue").textContent = "0.000";
      document.getElementById("torqueMeasurementReadout").hidden = !torqueMeasurement;
      button.textContent = torqueMeasurement ? "关闭测量" : "开启测量";
      button.setAttribute("aria-pressed", String(torqueMeasurement));
      status.textContent = torqueMeasurement ? "叶轮已固定；正常接触损伤和磨损仍会生效。"
        : "固定当前叶轮角度，测量手指对叶片和 HUB 的转矩；扇框不计入。仍会发生损伤和磨损，不能与电机或挑战同时使用。";
      updateReadout();
      draw();
      wakeAnimation();
    }, event);
  });

  const motorTargetInput = document.getElementById("motorTargetRpm");
  const motorTorqueInput = document.getElementById("motorMaxTorque");
  const motorRemainingInput = document.getElementById("motorRemainingPower");
  for (const [key, scale] of thermalControls) {
    const input = document.getElementById(`motorThermal-${key}`);
    if (input) input.value = String(GAME_CATALOG.motor.thermal[key] * scale);
  }
  if (motorTargetInput && motorTorqueInput) {
    motorTargetInput.value = String(GAME_CATALOG.motor.targetRpm);
    motorTorqueInput.value = String(GAME_CATALOG.motor.maxTorque);
  }
  const stopTimeoutInput = document.getElementById("stopTimeoutSeconds");
  if (stopTimeoutInput) stopTimeoutInput.value = String(GAME_CATALOG.motor.stopTimeoutSeconds);
  for (const [key, id] of [["bruiseSeconds", "challengeBruisePenalty"], ["cutSeconds", "challengeCutPenalty"]]) {
    const input = document.getElementById(id);
    if (input) input.value = String(GAME_CATALOG.challengePenalty[key]);
  }
  if (motorRemainingInput) motorRemainingInput.value = String(GAME_CATALOG.motor.remainingPowerPercent);
  document.getElementById("motorToggle")?.addEventListener("click", event => {
    if (serverClient || challengeActive() || !v2 || (!debugMotor && !v2.usable())) return;
    const button = event.currentTarget;
    const status = document.getElementById("motorStatus");
    if (torqueMeasurement || torqueMeasurementPending) {
      status.textContent = "请先关闭叶轮转矩测量。";
      return;
    }
    let next = null;
    if (!debugMotor) {
      const rpmInput = motorTargetInput;
      const torqueInput = motorTorqueInput;
      const targetRpm = Number(rpmInput.value), maxTorque = Number(torqueInput.value);
      const duration = stopTimeoutInput ? Number(stopTimeoutInput.value) : GAME_CATALOG.motor.stopTimeoutSeconds;
      const remaining = motorRemainingInput ? Number(motorRemainingInput.value) : GAME_CATALOG.motor.remainingPowerPercent;
      if (!rpmInput.value.trim() || !torqueInput.value.trim() || !Number.isFinite(targetRpm)
        || targetRpm <= 0 || targetRpm > 30000 || !Number.isFinite(maxTorque) || maxTorque <= 0
        || !Number.isFinite(duration) || duration < 1 || duration > 600
        || !Number.isFinite(remaining) || remaining < 0 || remaining > 100
        || motorRemainingInput && !motorRemainingInput.value.trim()) {
        status.textContent = "请输入有效的电机转速、扭矩、超时和剩余功率百分比。";
        return;
      }
      next = { targetOmega: targetRpm * Math.PI / 30, maxTorque, duration, remaining: remaining / 100,
        startedAt: 0, generation: ++debugMotorGeneration };
      initializeSound();
    }
    v2.afterPending(() => {
      if (next) next.startedAt = performance.now() / 1000;
      debugMotor = next;
      if (next) challengeHintArtificialCoast = true;
      if (next) initializeSound();
      button.textContent = next ? "关闭电机" : "开启电机";
      button.setAttribute("aria-pressed", String(Boolean(next)));
      status.textContent = next ? "电机已开启，功率将按超时时长衰减；再次点击可关闭。" : "电机已关闭。";
      wakeAnimation();
    }, event);
  });

  for (const [id, key] of [["motorBladeToneGain", "bladeToneGain"], ["motorWindNoiseGain", "windNoiseGain"]]) {
    const input = document.getElementById(id);
    if (!input) continue;
    input.value = String(motorAudio[key]);
    input.addEventListener("change", () => {
      const value = Number(input.value);
      if (!input.value.trim() || !Number.isFinite(value) || value < 0) {
        input.value = String(motorAudio[key]);
        document.getElementById("motorStatus").textContent = "电机音效增益必须为非负有限数。";
        return;
      }
      motorAudio[key] = value;
      updateSound();
    });
  }

  const tuningLabels = {
    rootStrength: "rootStrengthValue",
    hubFriction: "hubFrictionValue",
    bearingInitialResistance: "bearingInitialResistanceValue",
    bearingResistanceSlope: "bearingResistanceSlopeValue",
    coggingStrength: "coggingStrengthValue",
    rotorInertia: "rotorInertiaValue",
    windNoiseGain: "windNoiseGainValue",
    bladeToneGain: "bladeToneGainValue",
    ballRustleGain: "ballRustleGainValue",
    bearingFrictionGain: "bearingFrictionGainValue",
    airflowSoundExponent: "airflowSoundExponentValue",
  };
  const sweatRateInput = document.getElementById("sweatFullPressSeconds");
  if (sweatRateInput && !serverClient) {
    sweatRateInput.value = String(desiredSweatFullPressSeconds);
    const updateSweatRate = event => {
      const value = Number(sweatRateInput.value);
      if (!sweatRateInput.value.trim() || !Number.isFinite(value) || value <= 0) {
        sweatRateInput.setAttribute("aria-invalid", "true");
        return;
      }
      sweatRateInput.removeAttribute("aria-invalid");
      if (value === desiredSweatFullPressSeconds) return;
      desiredSweatFullPressSeconds = value;
      v2.afterPending(() => { sweatFullPressSeconds = value; }, event);
    };
    sweatRateInput.addEventListener("input", updateSweatRate);
    sweatRateInput.addEventListener("change", () => {
      if (sweatRateInput.getAttribute("aria-invalid") !== "true") return;
      sweatRateInput.value = String(desiredSweatFullPressSeconds);
      sweatRateInput.removeAttribute("aria-invalid");
      setShopStatus("手汗增长基准时间必须为大于零的有限数。");
    });
    document.getElementById("sweatFullPressSecondsReset")?.addEventListener("click", event => {
      sweatRateInput.value = String(GAME_CATALOG.sweat.fullPressSeconds);
      updateSweatRate(event);
    });
  }
  const tuningPrecision = {
    rootStrength: 2,
    hubFriction: 2,
    bearingInitialResistance: 6,
    bearingResistanceSlope: 6,
    coggingStrength: 4,
    rotorInertia: 6,
    windNoiseGain: 2,
    bladeToneGain: 2,
    ballRustleGain: 2,
    bearingFrictionGain: 2,
    airflowSoundExponent: 2,
  };
  const tuningDefaults = {};
  const updateTuning = {};
  for (const key of Object.keys(tuningLabels)) tuningDefaults[key] = String(GAME_CATALOG.tuning[key]);
  for (const [key, outputId] of Object.entries(tuningLabels)) {
    let lastValid = tuningDefaults[key];
    const updateValue = event => {
      if (remoteGame) tuning[key].value = tuningDefaults[key];
      const value = Number(tuning[key].value);
      const strictlyPositive = ["rootStrength", "rotorInertia"].includes(key);
      if (tuning[key].value.trim() === "" || !Number.isFinite(value) || value < 0
        || strictlyPositive && value === 0 || key === "hubFriction" && value > 2) {
        tuning[key].value = lastValid;
        return;
      }
      lastValid = tuning[key].value;
      const output = document.getElementById(outputId);
      if (output) output.textContent = value.toFixed(tuningPrecision[key]);
      if (v2 && v2TuningKeys.has(key) && value !== v2DesiredTuning[key]) {
        v2DesiredTuning[key] = value;
        v2.afterPending(() => { v2Tuning[key] = value; }, event);
      }
      if (key === "ballRustleGain" || key === "bearingFrictionGain") updateSound();
    };
    tuning[key].addEventListener?.("input", updateValue);
    document.getElementById(key + "Reset")?.addEventListener("click", event => {
      tuning[key].value = tuningDefaults[key];
      lastValid = tuningDefaults[key];
      updateValue(event);
    });
    updateTuning[key] = updateValue;
    tuning[key].value = tuningDefaults[key];
    updateValue();
  }

  if ("ResizeObserver" in window) {
    new ResizeObserver(resize).observe(canvas);
  } else {
    window.addEventListener("resize", resize);
  }
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) persistChallengeHint();
    if (document.hidden && challengeActive()) {
      challenge.cancelRequested = true;
      if (!challenge.finishing && !["starting", "arming"].includes(challenge.phase)) {
        void finishChallenge("abandoned");
      }
    }
    if (document.hidden && state.pointer) releasePointer();
    if (document.hidden && torqueMeasurementPending) {
      torqueMeasurementPending = false;
      const toggle = document.getElementById("torqueMeasurementToggle");
      if (toggle) toggle.disabled = false;
    }
    if (v2 && !v2.paused()) {
      if (document.hidden && !challengeActive()) {
        stopV2CollisionSound();
        if (equipmentSyncPending) equipmentWorkerPreserved = true;
        else v2.suspend();
      }
      else if (!document.hidden && equipmentWorkerPreserved) equipmentWorkerPreserved = false;
      else if (!document.hidden && !challengeActive()
        && (!remoteGame || remoteGame.busy && remoteGame.ready)) {
        window.FanGamePauseUI.show("physics", "正在恢复物理引擎，请稍候…", true);
        v2.resume();
      }
    }
    state.lastFrame = performance.now();
    syncSweatRecovery();
    maintainV2Fingers();
    renderWorkshop();
    scheduleMaintenance();
    if (!document.hidden && Math.abs(state.omega) > .01) initializeSound();
    updateSound();
    if (!document.hidden && hasActiveAnimation()) scheduleFrame();
  });
  const debugPanel = document.getElementById("debugPanel");
  // Tuning and debug tools are standalone-demo only; production never shows them.
  if (debugPanel) debugPanel.hidden = Boolean(serverClient)
    || new URLSearchParams(window.location.search || "").get("debug") !== "1";
  // Narrow screens show status as a dropdown in row 2; wide screens tile it under the readout metrics.
  const narrowQuery = window.matchMedia("(max-width: 760px)");
  const placeStatusContent = () => {
    const statusPanel = document.getElementById("statusPanel");
    const target = narrowQuery.matches ? statusPanel : document.getElementById("statusDock");
    target.appendChild(document.getElementById("statusContent"));
    if (challengeMode) {
      const controls = document.getElementById("challengeControls");
      if (narrowQuery.matches) document.querySelector(".readout-actions").insertBefore(controls, document.getElementById("workshopOpen"));
      else document.getElementById("challengeDesktop").appendChild(controls);
    }
    if (!narrowQuery.matches) statusPanel.open = false;
    // The V2 pressure row occupies the space below the status panel, so the floating hint is omitted there.
    document.getElementById("statusHint").hidden = true;
  };
  if (narrowQuery.addEventListener) narrowQuery.addEventListener("change", placeStatusContent);
  placeStatusContent();
  const dismissStatusHint = () => {
    document.getElementById("statusHint").hidden = true;
    try {
      window.localStorage.setItem(STATUS_HINT_KEY, "1");
    } catch (error) {
      console.warn("无法保存耐久提示偏好。", error);
    }
  };
  try {
    if (window.localStorage.getItem(STATUS_HINT_KEY) === "1") {
      document.getElementById("statusHint").hidden = true;
    }
  } catch (error) {
    console.warn("无法读取耐久提示偏好。", error);
  }
  document.getElementById("statusPanel").addEventListener("toggle", () => {
    if (document.getElementById("statusPanel").open) {
      dismissStatusHint();
      if (state.pointer) releasePointer();
    }
  });
  document.getElementById("statusClose").addEventListener("click", () => {
    document.getElementById("statusPanel").open = false;
  });
  document.addEventListener("click", event => {
    if (!challengeModeMenu.hidden && !(event.target.closest && event.target.closest("#challengeModePicker"))) {
      setChallengeModeMenu(false);
    }
    const panel = document.getElementById("statusPanel");
    if (narrowQuery.matches && panel.open && event.target.closest
      && !event.target.closest("summary, .status-content")) panel.open = false;
  });
  const setWorkshopOpen = open => {
    document.documentElement.classList.toggle("is-workshop-open", open);
    if (open) document.getElementById("statusPanel").open = false;
    if (open && state.pointer) releasePointer();
  };
  document.getElementById("workshopOpen").addEventListener("click", () => setWorkshopOpen(true));
  document.getElementById("workshopClose").addEventListener("click", () => setWorkshopOpen(false));
  document.addEventListener("keydown", event => {
    if (event.key === "Escape") {
      setWorkshopOpen(false);
      document.getElementById("statusPanel").open = false;
    }
  });
  if (remoteGame) {
    remoteGame.connect({
      apply(data, { replace, pending }) {
        const catalogChanged = GAME_CATALOG.version !== data.catalog.version;
        GAME_CATALOG = data.catalog;
        if (catalogChanged) {
          const physics = v2Config.resolve({
            gearImpactPressureThreshold: GAME_CATALOG.gearWear.pressureThresholdMpa, ...GAME_CATALOG.physics,
          });
          Object.assign(motorAudio, GAME_CATALOG.motorAudio);
          window.FanGameV2Press?.setCatalog?.(GAME_CATALOG);
          Object.assign(v2DesiredPhysics, physics);
          const bladeFriction = GAME_CATALOG.tuning.bladeFriction;
          v2DesiredTuning.bladeFriction = bladeFriction;
          const applyCatalogPhysics = () => {
            Object.assign(v2Physics, physics);
            v2Tuning.bladeFriction = bladeFriction;
          };
          if (v2 && replace) applyCatalogPhysics();
          else if (v2) v2.afterPending(applyCatalogPhysics);
          if (window.FanGameV2Press) window.FanGameV2Press.setMax(physics.maxPressForce);
          for (const key of Object.keys(tuningDefaults)) {
            tuningDefaults[key] = String(GAME_CATALOG.tuning[key]);
            tuning[key].value = tuningDefaults[key];
            updateTuning[key]();
          }
          updateSound();
        }
        renderServerRecords(data.server_records, data.challenge_records);
        const campaign = campaignFromServer(data.campaign);
        if (replace) {
          state.campaign = campaign;
          restoreBrokenBlades(campaign.brokenBlades);
          state.totalRadians = data.total_turns * Math.PI * 2;
          state.flyouts = [];
          if (v2) {
            stopV2CollisionSound();
            window.FanGamePauseUI.show("physics", "正在准备物理引擎，请稍候…", true);
            v2.restart();
          }
        } else {
          const pendingContact = pending.reduce((sum, slice) => sum + slice.contact_ms, 0) / 1000;
          for (const slice of pending) {
            campaign.bearingTurns[campaign.bearing] += (slice.bearing_turns ?? slice.turns) + slice.bearing_impact_turns;
            if (slice.bearing_damaged) {
              campaign.bearingDamaged[campaign.bearing] = true;
              campaign.bearingTurns[campaign.bearing] = Math.max(campaign.bearingTurns[campaign.bearing],
                GAME_CATALOG.bearings[campaign.bearing].lifeTurns);
            }
          }
          if (campaign.hand !== "hand") {
            const pendingWear = pending.reduce((sum, slice) => sum + slice.gear_wear, 0);
            campaign.handDurability[campaign.hand] = Math.max(0, campaign.handDurability[campaign.hand]
              - pendingWear * GAME_CATALOG.hands[campaign.hand].maxDurability / 100);
            campaign.handContactSeconds[campaign.hand] += pendingContact;
          }
          campaign.sweat = state.campaign.sweat;
          campaign.sweatRestAt = state.campaign.sweatRestAt;
          campaign.powderDurability = state.campaign.powderDurability;
          campaign.brokenBlades = currentBrokenIndices();
          campaign.fingerCount = state.campaign.fingerCount;
          campaign.fingerLimit = state.campaign.fingerLimit;
          campaign.fingerDate = state.campaign.fingerDate;
          campaign.bruiseUntil = state.campaign.bruiseUntil;
          const pendingPeakAirflow = pending.reduce((max, slice) => Math.max(max, slice.peak_airflow), 0);
          if (!stopChallengeRunning()) {
            campaign.todayMaxAirflow = Math.max(campaign.todayMaxAirflow, pendingPeakAirflow);
            campaign.bestAirflow = Math.max(campaign.bestAirflow, pendingPeakAirflow);
          }
          state.campaign = campaign;
        }
        renderWorkshop();
        updateReadout();
        draw();
        scheduleMaintenance();
        wakeAnimation();
      },
      pause() {
        releasePointer();
      },
      operation(active) {
        equipmentSyncPending = active;
        if (active) window.FanGamePauseUI.show("connection", "正在同步装备，请稍候…", true);
        else {
          if (document.hidden && equipmentWorkerPreserved && v2 && !v2.paused()) {
            stopV2CollisionSound();
            v2.suspend();
          }
          equipmentWorkerPreserved = false;
          if (remoteGame.ready) window.FanGamePauseUI.clear("connection");
        }
      },
      beforeEquipment() {
        if (!v2) throw new Error("物理引擎尚未就绪。");
        return v2.drainThroughNow();
      },
      physicsFailure(error) {
        remoteGame.physicsRecoveryRequired = true;
        if (!v2 || !v2.paused()) {
          const message = `物理引擎已暂停：${error.message}。未完成的计算未计入，请点击恢复。`;
          setShopStatus(message, true);
          window.FanGamePauseUI.show("physics", message);
        }
      },
      beforeChallenge() {
        if (!v2) throw new Error("物理引擎尚未就绪。");
        return v2.drainThroughNow();
      },
      status(text, isError, feedback = true) {
        const sync = document.getElementById("gameSyncStatus");
        sync.textContent = text;
        sync.classList.toggle("is-error", isError);
        if (remoteGame.ready) {
          if (!equipmentSyncPending) window.FanGamePauseUI.clear("connection");
        } else if (isError) window.FanGamePauseUI.show("connection", `${text} 请点击重新连接。`);
        if (feedback) setShopStatus(text, isError);
        wakeAnimation();
      },
    });
  }
  syncSweatRecovery();
  syncV2FingerTime();
  if (serverClient) renderServerRecords(serverClient.snapshot.server_records, serverClient.snapshot.challenge_records);
  renderMessage();
  renderWorkshop();
  updateReadout();
  resize();
  initializeV2();
  renderChallenge();
  persistCampaign(true);
  scheduleMaintenance();
  scheduleFrame();
  window.FanGameGuide.start({
    window, document, narrowQuery,
    storageKey: serverClient ? "fanGameGuideSeen.production" : isolatedDemo ? `fanGameGuideSeen.${saveNamespace}` : "fanGameGuideSeen.demo",
  });
})();
