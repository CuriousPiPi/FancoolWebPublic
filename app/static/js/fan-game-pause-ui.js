(() => {
  const overlay = document.getElementById("gamePauseOverlay");
  const page = document.querySelector("main");
  const listeners = new Set();
  let previousFocus = null;
  let paused = false;
  const sections = {
    connection: {
      panel: document.getElementById("gamePauseConnection"),
      message: document.getElementById("gamePauseConnectionMessage"),
      button: document.getElementById("gameRetry"),
      active: false, timer: null,
    },
    physics: {
      panel: document.getElementById("gamePausePhysics"),
      message: document.getElementById("gamePausePhysicsMessage"),
      button: document.getElementById("v2Retry"),
      active: false, timer: null,
    },
  };
  function update() {
    const active = Object.values(sections).some(section => section.panel && section.active);
    const visible = Object.values(sections).some(section => section.panel && !section.panel.hidden);
    const changed = paused !== active;
    if (!paused && active) previousFocus = document.activeElement;
    paused = active;
    overlay.hidden = !visible;
    if (page) page.inert = active;
    if (!active && previousFocus) {
      if (previousFocus.isConnected) previousFocus.focus();
      previousFocus = null;
    }
    if (changed) for (const listener of listeners) listener(active);
  }
  window.FanGamePauseUI = {
    subscribe(listener) {
      listeners.add(listener);
      listener(paused);
      return () => listeners.delete(listener);
    },
    show(kind, message, waiting = false, { immediate = false } = {}) {
      const section = sections[kind];
      if (!section.panel) return;
      const wasHidden = overlay.hidden;
      const buttonFocused = document.activeElement === section.button;
      section.message.textContent = message;
      section.button.hidden = waiting;
      const alreadyVisible = section.active && !section.panel.hidden;
      section.active = true;
      if (!waiting || immediate || alreadyVisible) {
        if (section.timer !== null) window.clearTimeout(section.timer);
        section.timer = null;
        section.panel.hidden = false;
      } else if (section.timer === null) {
        section.timer = window.setTimeout(() => {
          section.timer = null;
          if (!section.active) return;
          const wasHidden = overlay.hidden;
          section.panel.hidden = false;
          update();
          if (wasHidden) overlay.focus();
        }, 500);
      }
      update();
      if (!section.panel.hidden) {
        if (!waiting) section.button.focus();
        else if (wasHidden || buttonFocused) overlay.focus();
      }
    },
    clear(kind) {
      const section = sections[kind];
      if (!section.panel) return;
      const hadFocus = document.activeElement === section.button
        || Boolean(section.panel.contains && section.panel.contains(document.activeElement));
      if (section.timer !== null) window.clearTimeout(section.timer);
      section.timer = null;
      section.active = false;
      section.panel.hidden = true;
      section.button.hidden = true;
      update();
      if (hadFocus && !overlay.hidden) {
        const next = Object.values(sections).find(item => item.panel && !item.panel.hidden && !item.button.hidden);
        (next ? next.button : overlay).focus();
      }
    },
  };
})();
