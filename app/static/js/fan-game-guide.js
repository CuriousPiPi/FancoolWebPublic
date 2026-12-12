(function (root, factory) {
  const guide = factory();
  if (typeof module === "object" && module.exports) module.exports = guide;
  if (root) root.FanGameGuide = guide;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";

  function start({ window, document, narrowQuery, storageKey }) {
    if (!narrowQuery.matches) return;
    try {
      if (window.localStorage.getItem(storageKey) === "1") return;
    } catch (error) {
      console.warn("无法读取新手引导状态。", error);
    }

    const steps = [
      ["fan", "guideSpin", "拨动扇叶让风扇转起来，正转产生的风量会积累为风量币（ft³）。"],
      ["statusPanel", "guideStatus", "在状态与耐久中查看装备状况，并维修或更换当前装备。"],
      ["workshopOpen", "guideWorkshop", "打开风扇工坊，购买和切换装备，还可以查看最高记录。"],
      ["challengeMode", "guideChallenge", "切换挑战模式，冲击最高记录。"],
    ];
    const overlay = document.createElement("div");
    overlay.className = "fan-guide";
    overlay.innerHTML = '<div class="fan-guide-backdrop"></div><div class="fan-guide-highlight"></div>'
      + '<div class="fan-guide-bubble" role="dialog" aria-modal="true" aria-labelledby="fanGuideTitle" aria-describedby="fanGuideText">'
      + '<strong id="fanGuideTitle"></strong><p id="fanGuideText"></p><div class="fan-guide-actions">'
      + '<button type="button" class="fan-guide-skip"></button><button type="button" class="fan-guide-next"></button></div></div>';
    document.body.appendChild(overlay);
    const highlight = overlay.querySelector(".fan-guide-highlight");
    const bubble = overlay.querySelector(".fan-guide-bubble");
    const title = overlay.querySelector("#fanGuideTitle");
    const text = overlay.querySelector("#fanGuideText");
    const skip = overlay.querySelector(".fan-guide-skip");
    const next = overlay.querySelector(".fan-guide-next");
    let previousFocus = document.activeElement;
    let guideFocus = next;
    let unsubscribePause = null;
    let finished = false;
    let step = 0;
    let observedTarget = null;
    const observer = typeof window.ResizeObserver === "function" ? new window.ResizeObserver(() => render()) : null;
    const translate = (key, fallback) => window.FcI18n ? window.FcI18n.t(`game.${key}`) : fallback;

    function render() {
      const [id, key, fallback] = steps[step];
      const target = document.getElementById(id);
      if (!target) {
        finish(false);
        console.warn("新手引导目标不存在：", id);
        return;
      }
      title.textContent = translate("guideTitle", "新手引导") + ` ${step + 1} / ${steps.length}`;
      text.textContent = translate(key, fallback);
      skip.textContent = translate("guideSkip", "跳过");
      next.textContent = step === steps.length - 1
        ? translate("guideDone", "开始游戏") : translate("guideNext", "下一步");

      const rect = target.getBoundingClientRect();
      if (observer && observedTarget !== target) {
        if (observedTarget) observer.unobserve(observedTarget);
        observer.observe(target);
        observedTarget = target;
      }
      const width = window.innerWidth;
      const height = window.innerHeight;
      const left = Math.max(0, rect.left - 4);
      const top = Math.max(0, rect.top - 4);
      const right = Math.min(width, rect.right + 4);
      const bottom = Math.min(height, rect.bottom + 4);
      Object.assign(highlight.style, {
        left: `${left}px`, top: `${top}px`, width: `${Math.max(0, right - left)}px`,
        height: `${Math.max(0, bottom - top)}px`,
      });
      const bubbleWidth = bubble.offsetWidth;
      const bubbleHeight = bubble.offsetHeight;
      const bubbleLeft = Math.max(8, Math.min(width - bubbleWidth - 8, (left + right - bubbleWidth) / 2));
      const above = top >= bubbleHeight + 20 || top > height - bottom;
      const preferredTop = above ? top - bubbleHeight - 12 : bottom + 12;
      bubble.dataset.placement = above ? "above" : "below";
      bubble.style.left = `${bubbleLeft}px`;
      bubble.style.top = `${Math.max(8, Math.min(height - bubbleHeight - 8, preferredTop))}px`;
      bubble.style.setProperty("--guide-arrow-x", `${Math.max(16, Math.min(bubbleWidth - 16, (left + right) / 2 - bubbleLeft))}px`);
    }

    function finish(completed) {
      if (finished) return;
      finished = true;
      if (unsubscribePause) unsubscribePause();
      overlay.remove();
      if (observer) observer.disconnect();
      window.removeEventListener("resize", onResize);
      document.removeEventListener("keydown", onKeyDown);
      document.removeEventListener("fc:languagechange", render);
      document.removeEventListener("DOMContentLoaded", render);
      if (completed) {
        try {
          window.localStorage.setItem(storageKey, "1");
        } catch (error) {
          console.warn("无法保存新手引导状态。", error);
        }
      }
      if (previousFocus && typeof previousFocus.focus === "function") previousFocus.focus();
    }
    function onResize() {
      if (!narrowQuery.matches) finish(false);
      else render();
    }
    function onKeyDown(event) {
      if (overlay.inert) return;
      if (event.key === "Escape") {
        event.preventDefault();
        finish(true);
      } else if (event.key === "Tab") {
        event.preventDefault();
        (document.activeElement === next ? skip : next).focus();
      }
    }
    skip.addEventListener("click", () => finish(true));
    next.addEventListener("click", () => {
      if (step === steps.length - 1) finish(true);
      else { step += 1; render(); }
    });
    window.addEventListener("resize", onResize);
    document.addEventListener("keydown", onKeyDown);
    document.addEventListener("fc:languagechange", render);
    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", render, { once: true });
    if (observer) {
      for (const selector of [".visual-panel", ".readout-actions"]) {
        const container = document.querySelector(selector);
        if (container) observer.observe(container);
      }
    }
    render();
    if (finished) return;
    if (window.FanGamePauseUI) {
      let initial = true;
      unsubscribePause = window.FanGamePauseUI.subscribe(paused => {
        if (paused) {
          if (initial) previousFocus = null;
          if (document.activeElement === skip || document.activeElement === next) guideFocus = document.activeElement;
          overlay.inert = true;
        } else {
          overlay.inert = false;
          if (!previousFocus) previousFocus = document.activeElement;
          guideFocus.focus();
        }
        initial = false;
      });
    } else next.focus();
  }

  return { start };
});
