/* Synchronous pre-paint theme initialization to avoid dark/light flash. */
(function () {
  try {
    var saved = localStorage.getItem("dtq-theme");
    var theme = saved === "light" || saved === "dark"
      ? saved
      : (window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark");
    document.documentElement.setAttribute("data-theme", theme);
  } catch (_err) {
    document.documentElement.setAttribute("data-theme", "dark");
  }
})();
