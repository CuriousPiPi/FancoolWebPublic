(function (root, factory) {
  "use strict";
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.FanGameLoadMonitor = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";

  const metrics = [
    ["指腹与指身合计", "contactJ", "接触净冲量模长", "N·s"],
    ["", "normalJ", "法向冲量之和 ΣJn", "N·s"],
    ["", "frictionJ", "摩擦冲量模长之和 Σ|Jt|", "N·s"],
    ["", "contactF", "原生子步接触合力峰值 J/Δt", "N"],
    ["", "contactL", "接触角冲量模长（步末指腹参考点）", "N·m·s"],
    ["", "contactTorque", "原生子步接触合力矩峰值", "N·m"],
    ["指腹胶囊", "padJ", "接触净冲量模长", "N·s"],
    ["", "padF", "原生子步接触合力峰值", "N"],
    ["刚性指身胶囊", "shaftJ", "接触净冲量模长", "N·s"],
    ["", "shaftF", "原生子步接触合力峰值", "N"],
    ["原生连接与外驱动", "connectionJ", "连接反作用净冲量模长", "N·s"],
    ["", "connectionF", "原生子步连接合力峰值", "N"],
    ["", "driveJ", "外部驱动净冲量模长", "N·s"],
    ["", "driveF", "外部驱动合力峰值", "N"],
    ["上抬软限位（独立于按压力上限）", "softLimitJ", "原生向下支撑冲量", "N·s"],
    ["", "softLimitF", "原生子步向下支撑反力峰值", "N"],
    ["框与轴承输入载荷", "frameJ", "框对指身与指腹的净冲量模长", "N·s"],
    ["", "bearingJ", "轴承等效接触净冲量模长", "N·s"],
    ["", "bearingTilt", "轴承等效倾斜角冲量模长", "N·m·s"],
    ["", "bearingImpactJ", "轴承冲击组最大线冲量", "N·s"],
    ["", "bearingImpactTilt", "轴承冲击组最大倾斜角冲量", "N·m·s"],
    ["伤害判定（压强与阈值同口径）", "singleImpactPressure", "单次撞击响应有效压强峰值", "MPa"],
    ["", "cutThreshold", "切伤阈值", "MPa"],
    ["", "singleImpactCutPercent", "单次撞击／切伤阈值", "%"],
    ["", "bruiseThreshold", "撞伤阈值", "MPa"],
    ["", "singleImpactBruisePercent", "单次撞击／撞伤阈值", "%"],
    ["前缘载荷响应（参考）", "totalPressure", "总有效伤害压强峰值（皮肤折算前）", "MPa"],
    ["", "pressure", "手指有效伤害压强峰值（最终折算）", "MPa"],
    ["", "leadingJ", "前缘法向冲量之和（含交界棱角）", "N·s"],
    ["", "exemptLeadingJ", "零伤害权重的前缘冲量", "N·s"],
    ["", "faceJ", "叶面法向冲量（不进入前缘判伤）", "N·s"],
    ["", "otherEdgeJ", "非前缘侧边法向冲量", "N·s"],
    ["", "hubNormalJ", "HUB 法向冲量（不进入前缘判伤）", "N·s"],
    ["", "frameNormalJ", "扇框法向冲量（不进入前缘判伤）", "N·s"],
    ["", "injuryImpactGroups", "前缘新冲击接触组数", "组"],
    ["", "bufferedForce", "压强最大处的缓冲力", "N"],
    ["", "responseMs", "压强最大处的响应时间", "ms"],
    ["", "sharpness", "压强最大处的叶尖锋利倍率", "倍"],
    ["", "injuryWeight", "压强最大处的手指部位权重", "倍"],
    ["求解状态", "penetration", "原生报告最大压入（含零冲量点）", "mm"],
    ["", "fingerSpeed", "指腹速度峰值", "m/s"],
    ["", "supportSpeed", "指身速度峰值", "m/s"],
    ...Array.from({ length: 7 }, (_, index) => [
      [index === 0 ? "逐叶叶根（复用损坏判定）" : "", `root${index}Weak`, `${index + 1} 号叶 |弱轴弯矩| 峰值`, "N·m"],
      ["", `root${index}Strong`, `${index + 1} 号叶 |强轴弯矩| 峰值`, "N·m"],
      ["", `root${index}Percent`, `${index + 1} 号叶强度利用率（100%断裂）`, "%"],
    ]).flat(),
  ];

  function validate(sample) {
    if (!sample || sample.version !== 1 || !Number.isInteger(sample.substeps) || sample.substeps < 1
      || !sample.metrics || metrics.some(([, key]) =>
        !Number.isFinite(sample.metrics[key]) || sample.metrics[key] < 0)) {
      throw new RangeError("碰撞监控数据无效。");
    }
  }

  function mount({ document, window, onChange = () => {} }) {
    const make = (tag, text, className) => {
      const element = document.createElement(tag);
      if (text) element.textContent = text;
      if (className) element.className = className;
      return element;
    };
    const button = (text, id) => {
      const element = make("button", text);
      element.type = "button";
      element.id = id;
      return element;
    };
    const launcher = button("碰撞监控", "loadMonitorToggle");
    launcher.className = "load-monitor-toggle";
    launcher.setAttribute("aria-expanded", "false");
    launcher.setAttribute("aria-controls", "loadMonitor");
    const panel = make("section", "", "load-monitor");
    panel.id = "loadMonitor";
    panel.hidden = true;
    panel.setAttribute("aria-labelledby", "loadMonitorTitle");
    const resizeHandle = button("", "loadMonitorResize");
    resizeHandle.className = "load-monitor-resize";
    resizeHandle.setAttribute("aria-label", "拖拽调整碰撞监控窗口大小；方向键也可调整");
    resizeHandle.title = "拖拽调整窗口大小";
    panel.appendChild(resizeHandle);
    const header = make("div", "", "load-monitor-header");
    const title = make("strong", "碰撞载荷 · PhysX");
    title.id = "loadMonitorTitle";
    const close = button("收起", "loadMonitorClose");
    header.appendChild(title);
    header.appendChild(close);
    panel.appendChild(header);
    const hint = make("p", "同轴双胶囊：指腹仅沿 Z 轴压缩，指身独立参与碰撞，XY 相对运动锁定。连接反作用使用原生关节回读，包含驱动与硬限位；重叠区域的真实冲量合并进入同一伤害流程。", "load-monitor-note");
    panel.appendChild(hint);
    const actions = make("div", "", "load-monitor-actions");
    const freeze = button("冻结采集", "loadMonitorFreeze");
    const reset = button("清零峰值", "loadMonitorReset");
    freeze.setAttribute("aria-pressed", "false");
    actions.appendChild(freeze);
    actions.appendChild(reset);
    panel.appendChild(actions);
    const status = make("p", "等待已提交的物理输入步。", "load-monitor-note");
    status.id = "loadMonitorStatus";
    panel.appendChild(status);
    const pressureReason = make("p", "等待载荷分类。", "load-monitor-note");
    pressureReason.id = "loadMonitorPressureReason";
    panel.appendChild(pressureReason);
    const scroll = make("div", "", "load-monitor-scroll");
    const table = make("table");
    const head = make("thead"), titles = make("tr");
    for (const text of ["项目／单位", "当前输入步", "开启后峰值"]) {
      const th = make("th", text);
      th.scope = "col";
      titles.appendChild(th);
    }
    head.appendChild(titles);
    table.appendChild(head);
    const body = make("tbody"), cells = new Map();
    for (const [group, key, label, unit] of metrics) {
      if (group) {
        const row = make("tr"), th = make("th", group, "load-monitor-group");
        th.colSpan = 3;
        row.appendChild(th);
        body.appendChild(row);
      }
      const row = make("tr"), th = make("th", `${label} (${unit})`);
      th.scope = "row";
      const current = make("td", "—"), peak = make("td", "—");
      current.dataset.metric = key;
      peak.dataset.peak = key;
      row.appendChild(th);
      row.appendChild(current);
      row.appendChild(peak);
      body.appendChild(row);
      cells.set(key, { current, peak });
    }
    table.appendChild(body);
    scroll.appendChild(table);
    panel.appendChild(scroll);
    panel.appendChild(make("p",
      "J 为单输入步载荷；F 为原生子步 J/Δt 峰值，不是伤害缓冲力。相反方向的净冲量可抵消，ΣJn 不抵消。轴承为相对风扇原点下方 20 mm 的接触载荷估算，非原生约束反力。单次新撞击压强按手指有效权重折算，对照切伤阈值；撞伤累计压强仅累计撞伤窗口内各次未达切伤阈值的有效冲量，按各自响应时间折算后对照撞伤阈值。窗口累计值可超过切伤阈值，但不会升级为切伤。总有效压强是参考载荷峰值，含锋利与切削倍率、不乘部位权重或装备减伤，与装备撞击磨损的压强口径一致；手指压强是局部压力响应最终折算值。缓冲力、响应时间和倍率行对应手指压强最大处。各行峰值独立。关闭／冻结时停止额外采集。",
      "load-monitor-note"));
    document.body.appendChild(launcher);
    document.body.appendChild(panel);
    let opened = false, frozen = false, latest = null, peaks = {}, timer = null;
    const format = value => value === undefined ? "—" : String(Number(value.toPrecision(4)));
    function render() {
      timer = null;
      for (const [key, { current, peak }] of cells) {
        const value = latest?.loadDiagnostics.metrics[key];
        current.textContent = format(value);
        peak.textContent = format(peaks[key]);
        const threshold = key.endsWith("Percent");
        current.classList.toggle("is-danger", threshold && value >= 100);
        peak.classList.toggle("is-danger", threshold && peaks[key] >= 100);
      }
      status.textContent = (frozen ? "已冻结 · " : "") + (latest
        ? `t=${latest.endTime.toFixed(3)} s · 输入步 ${(latest.dt * 1000).toFixed(3)} ms · 原生子步 ${latest.loadDiagnostics.substeps}`
        : "等待已提交的物理输入步。");
      if (!latest) pressureReason.textContent = "等待载荷分类。";
      else if (peaks.pressure > 0) pressureReason.textContent = latest.loadDiagnostics.metrics.pressure > 0
        ? "本步已计入前缘伤害压强，含交界棱角（无叶尖倍率）；普通叶面、其他侧边、HUB 和框的载荷不混入此值。"
        : "本步前缘伤害压强为 0；本轮采集已有非零峰值，未被本步清空。";
      else if (!(peaks.leadingJ > 0)) {
        const loaded = [["faceJ", "叶面"], ["otherEdgeJ", "其他侧边"], ["hubNormalJ", "HUB"], ["frameNormalJ", "扇框"]]
          .filter(([key]) => peaks[key] > 0).map(([, label]) => label);
        pressureReason.textContent = "本轮采集没有前缘法向载荷，前缘伤害压强峰值为 0；"
          + (loaded.length ? `已承载部位：${loaded.join("、")}。不代表没有碰撞。` : "尚无已承载部位。");
      } else pressureReason.textContent = "本轮采集有前缘载荷但有效压强为 0，请核对豁免／装备权重及暂停日志。";
    }
    function cancelRender() {
      if (timer !== null) window.clearTimeout(timer);
      timer = null;
    }
    function setOpen(value) {
      opened = value;
      panel.hidden = !opened;
      launcher.setAttribute("aria-expanded", String(opened));
      if (!opened) { cancelRender(); launcher.focus(); }
      else render();
      onChange();
    }
    launcher.addEventListener("click", () => setOpen(!opened));
    close.addEventListener("click", () => setOpen(false));
    panel.addEventListener("keydown", event => {
      if (event.key === "Escape") { event.stopPropagation(); setOpen(false); }
    });
    freeze.addEventListener("click", () => {
      frozen = !frozen;
      freeze.textContent = frozen ? "继续采集" : "冻结采集";
      freeze.setAttribute("aria-pressed", String(frozen));
      cancelRender();
      render();
      onChange();
    });
    reset.addEventListener("click", () => {
      peaks = {}; latest = null; cancelRender(); render();
    });
    let drag = null;
    function place(left, top) {
      const rect = panel.getBoundingClientRect();
      panel.style.left = `${Math.max(8, Math.min(left, document.documentElement.clientWidth - rect.width - 8))}px`;
      panel.style.top = `${Math.max(8, Math.min(top, document.documentElement.clientHeight - rect.height - 8))}px`;
      panel.style.right = "auto";
      panel.style.bottom = "auto";
    }
    header.addEventListener("pointerdown", event => {
      if (event.target.closest("button") || event.button !== 0) return;
      const rect = panel.getBoundingClientRect();
      drag = { id: event.pointerId, x: event.clientX - rect.left, y: event.clientY - rect.top };
      header.setPointerCapture(event.pointerId);
      event.preventDefault();
    });
    header.addEventListener("pointermove", event => {
      if (drag?.id === event.pointerId) place(event.clientX - drag.x, event.clientY - drag.y);
    });
    const stopDrag = () => { drag = null; };
    header.addEventListener("pointerup", stopDrag);
    header.addEventListener("pointercancel", stopDrag);
    header.addEventListener("lostpointercapture", stopDrag);
    window.addEventListener("resize", () => {
      if (opened) { const rect = panel.getBoundingClientRect(); place(rect.left, rect.top); }
    });
    const resizePanel = (width, height, right, bottom) => {
      const viewportWidth = document.documentElement.clientWidth;
      const viewportHeight = document.documentElement.clientHeight;
      const minWidth = Math.min(280, Math.max(0, viewportWidth - 16));
      const minHeight = Math.min(180, Math.max(0, viewportHeight - 16));
      const maxWidth = Math.max(minWidth, Math.min(right - 8, viewportWidth - 16));
      const maxHeight = Math.max(minHeight, Math.min(bottom - 8, viewportHeight - 16));
      const nextWidth = Math.max(minWidth, Math.min(width, maxWidth));
      const nextHeight = Math.max(minHeight, Math.min(height, maxHeight));
      panel.style.width = `${nextWidth}px`;
      panel.style.height = `${nextHeight}px`;
      panel.style.left = `${right - nextWidth}px`;
      panel.style.top = `${bottom - nextHeight}px`;
      panel.style.right = "auto";
      panel.style.bottom = "auto";
    };
    let resize = null;
    resizeHandle.addEventListener("pointerdown", event => {
      if (event.button !== 0) return;
      const rect = panel.getBoundingClientRect();
      resize = { id: event.pointerId, x: event.clientX, y: event.clientY,
        width: rect.width, height: rect.height, right: rect.right, bottom: rect.bottom };
      resizeHandle.setPointerCapture(event.pointerId);
      event.preventDefault();
    });
    resizeHandle.addEventListener("pointermove", event => {
      if (resize?.id !== event.pointerId) return;
      resizePanel(resize.width + resize.x - event.clientX,
        resize.height + resize.y - event.clientY, resize.right, resize.bottom);
    });
    const stopResize = () => { resize = null; };
    resizeHandle.addEventListener("pointerup", stopResize);
    resizeHandle.addEventListener("pointercancel", stopResize);
    resizeHandle.addEventListener("lostpointercapture", stopResize);
    resizeHandle.addEventListener("keydown", event => {
      const rect = panel.getBoundingClientRect(), delta = event.shiftKey ? 32 : 8;
      if (event.key === "ArrowLeft") resizePanel(rect.width + delta, rect.height, rect.right, rect.bottom);
      else if (event.key === "ArrowRight") resizePanel(rect.width - delta, rect.height, rect.right, rect.bottom);
      else if (event.key === "ArrowUp") resizePanel(rect.width, rect.height + delta, rect.right, rect.bottom);
      else if (event.key === "ArrowDown") resizePanel(rect.width, rect.height - delta, rect.right, rect.bottom);
      else return;
      event.preventDefault();
    });
    return {
      enabled: () => opened && !frozen,
      ingest(records) {
        if (!opened || frozen) return;
        for (const record of records) {
          if (!record.loadDiagnostics) continue;
          latest = record;
          for (const [, key] of metrics) peaks[key] = Math.max(peaks[key] || 0, record.loadDiagnostics.metrics[key]);
        }
        if (timer === null && latest) timer = window.setTimeout(render, 100);
      },
      pause(reason) {
        if (!opened) return;
        cancelRender();
        render();
        status.textContent = `物理已暂停，保留最后已提交值：${reason}`;
      },
    };
  }
  return { mount, validate, metrics };
});
