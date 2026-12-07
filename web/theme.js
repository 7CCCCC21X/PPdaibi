(() => {
  "use strict";
  try {
    const raw = localStorage.getItem("bsc_monitor_ui_prefs");
    const prefs = raw ? JSON.parse(raw) : {};
    const validThemes = { dark: 1, dim: 1, light: 1 };
    const sysPref =
      window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches
        ? "light"
        : "dark";
    const theme = validThemes[prefs.theme] ? prefs.theme : sysPref;
    const rawBrightness = Number(prefs.brightness);
    const brightness = Number.isFinite(rawBrightness)
      ? Math.min(125, Math.max(70, Math.round(rawBrightness)))
      : 100;
    const density = prefs.density === "compact" ? "compact" : "comfortable";
    const fontSize = ["sm", "md", "lg"].includes(prefs.fontSize) ? prefs.fontSize : "md";

    const root = document.documentElement;
    root.dataset.theme = theme;
    root.dataset.density = density;
    root.dataset.fontsize = fontSize;
    root.dataset.brightnessActive = brightness !== 100 ? "1" : "0";
    root.style.colorScheme = theme === "light" ? "light" : "dark";
    root.style.setProperty("--ui-brightness", String(brightness / 100));
  } catch {
    document.documentElement.dataset.theme = "dark";
  }
})();
