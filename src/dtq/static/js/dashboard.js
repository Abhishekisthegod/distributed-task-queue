/* DTQ Operator Dashboard client logic (strictly CSP-safe, zero unsafe HTML injection). */
(function () {
  "use strict";

  var charts = [];
  var seenEventIds = new Set();

  function getTheme() {
    return document.documentElement.getAttribute("data-theme") === "light" ? "light" : "dark";
  }

  function themePalette() {
    if (getTheme() === "light") {
      return {
        text: "#334155",
        grid: "rgba(15, 23, 42, 0.08)",
        accent: "#0284c7",
        success: "#16a34a",
        warning: "#d97706",
        danger: "#dc2626",
        purple: "#7e22ce",
        neutral: "#64748b",
        tooltipBg: "#0f172a",
        tooltipFg: "#f8fafc",
      };
    }
    return {
      text: "#cbd5e1",
      grid: "rgba(148, 163, 184, 0.14)",
      accent: "#38bdf8",
      success: "#22c55e",
      warning: "#f59e0b",
      danger: "#ef4444",
      purple: "#a855f7",
      neutral: "#64748b",
      tooltipBg: "#0b0f17",
      tooltipFg: "#f1f5f9",
    };
  }

  function updateThemeButton() {
    var btn = document.getElementById("theme-toggle");
    if (!btn) return;
    btn.textContent = getTheme() === "light" ? "Dark mode" : "Light mode";
  }

  function toggleTheme() {
    var next = getTheme() === "light" ? "dark" : "light";
    document.documentElement.setAttribute("data-theme", next);
    try {
      localStorage.setItem("dtq-theme", next);
    } catch (_err) {}
    updateThemeButton();
    renderPageCharts();
  }

  function readChartPayload() {
    var el = document.getElementById("dtq-chart-data");
    if (!el || !el.textContent) return null;
    try {
      return JSON.parse(el.textContent);
    } catch (_err) {
      return null;
    }
  }

  function destroyCharts() {
    while (charts.length > 0) {
      var c = charts.pop();
      try {
        c.destroy();
      } catch (_err) {}
    }
  }

  function baseOptions(pal) {
    return {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: 180 },
      plugins: {
        legend: {
          labels: { color: pal.text, boxWidth: 12 },
        },
        tooltip: {
          backgroundColor: pal.tooltipBg,
          titleColor: pal.tooltipFg,
          bodyColor: pal.tooltipFg,
        },
      },
      scales: {
        x: { ticks: { color: pal.text }, grid: { color: pal.grid } },
        y: { ticks: { color: pal.text }, grid: { color: pal.grid }, beginAtZero: true },
      },
    };
  }

  function formatBucketLabel(iso) {
    try {
      var d = new Date(iso);
      return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    } catch (_err) {
      return String(iso).slice(11, 16);
    }
  }

  function renderPageCharts() {
    if (typeof window.Chart === "undefined") return;
    var payload = readChartPayload();
    if (!payload) return;

    destroyCharts();
    var pal = themePalette();

    // Overview: Queue Depth by Priority
    var qCanvas = document.getElementById("chart-queue-depths");
    if (qCanvas) {
      var queues = payload.queues;
      var labels = ["HIGH", "MEDIUM", "LOW", "delayed", "inflight"];
      var vals = queues ? labels.map(function (k) { return Number(queues[k] || 0); }) : [0, 0, 0, 0, 0];
      charts.push(
        new window.Chart(qCanvas, {
          type: "bar",
          data: {
            labels: labels,
            datasets: [
              {
                label: queues ? "Queue Depth" : "Broker Unavailable",
                data: vals,
                backgroundColor: [pal.danger, pal.warning, pal.neutral, pal.purple, pal.accent],
                borderRadius: 6,
              },
            ],
          },
          options: baseOptions(pal),
        })
      );
    }

    // Overview / Analytics: Throughput over time
    var tCanvas = document.getElementById("chart-throughput");
    if (tCanvas) {
      var buckets = payload.buckets || [];
      charts.push(
        new window.Chart(tCanvas, {
          type: "line",
          data: {
            labels: buckets.map(function (b) { return formatBucketLabel(b.bucket_start); }),
            datasets: [
              {
                label: "Created",
                data: buckets.map(function (b) { return b.created; }),
                borderColor: pal.accent,
                backgroundColor: "transparent",
                tension: 0.25,
              },
              {
                label: "Succeeded",
                data: buckets.map(function (b) { return b.succeeded; }),
                borderColor: pal.success,
                backgroundColor: "transparent",
                tension: 0.25,
              },
              {
                label: "Dead Letter",
                data: buckets.map(function (b) { return b.dead_letter; }),
                borderColor: pal.danger,
                backgroundColor: "transparent",
                tension: 0.25,
              },
            ],
          },
          options: baseOptions(pal),
        })
      );
    }

    // Overview / Analytics: Success vs Failure
    var sfCanvas = document.getElementById("chart-success-failure");
    if (sfCanvas) {
      var succ = payload.succeeded_total !== undefined ? payload.succeeded_total : (payload.succeeded || 0);
      var fail = payload.failed_total !== undefined ? payload.failed_total : ((payload.failed || 0) + (payload.timed_out || 0));
      charts.push(
        new window.Chart(sfCanvas, {
          type: "doughnut",
          data: {
            labels: ["Succeeded", "Failed / Timed Out"],
            datasets: [
              {
                data: [succ, fail],
                backgroundColor: [pal.success, pal.danger],
                borderWidth: 0,
              },
            ],
          },
          options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
              legend: { labels: { color: pal.text } },
              tooltip: { backgroundColor: pal.tooltipBg, titleColor: pal.tooltipFg, bodyColor: pal.tooltipFg },
            },
          },
        })
      );
    }

    // Overview: Status Distribution
    var stCanvas = document.getElementById("chart-status-dist");
    if (stCanvas && payload.status_counts) {
      var stKeys = ["PENDING", "QUEUED", "RUNNING", "RETRYING", "SUCCEEDED", "DEAD_LETTER", "CANCELLED"];
      var stOpts = baseOptions(pal);
      stOpts.indexAxis = "y";
      charts.push(
        new window.Chart(stCanvas, {
          type: "bar",
          data: {
            labels: stKeys,
            datasets: [
              {
                label: "Tasks",
                data: stKeys.map(function (k) { return Number(payload.status_counts[k] || 0); }),
                backgroundColor: [
                  pal.warning,
                  pal.accent,
                  pal.purple,
                  pal.warning,
                  pal.success,
                  pal.danger,
                  pal.neutral,
                ],
                borderRadius: 5,
              },
            ],
          },
          options: stOpts,
        })
      );
    }

    // Analytics: Duration Percentiles
    var pCanvas = document.getElementById("chart-percentiles");
    if (pCanvas) {
      charts.push(
        new window.Chart(pCanvas, {
          type: "bar",
          data: {
            labels: ["p50", "p95", "p99"],
            datasets: [
              {
                label: "Duration (ms)",
                data: [payload.p50 || 0, payload.p95 || 0, payload.p99 || 0],
                backgroundColor: [pal.success, pal.warning, pal.danger],
                borderRadius: 6,
              },
            ],
          },
          options: baseOptions(pal),
        })
      );
    }
  }

  function appendFeedItem(ev) {
    var feed = document.getElementById("live-event-feed");
    if (!feed) return;
    if (ev.id !== undefined && seenEventIds.has(ev.id)) return;
    if (ev.id !== undefined) {
      seenEventIds.add(ev.id);
      if (seenEventIds.size > 2000) {
        var first = seenEventIds.values().next().value;
        seenEventIds.delete(first);
      }
    }

    var empty = feed.querySelector(".empty-state");
    if (empty) empty.remove();

    var row = document.createElement("div");
    row.className = "feed-item";

    var cat = document.createElement("span");
    var rawType = String(ev.event_type || "EVENT").toLowerCase();
    cat.className = "badge badge-" + rawType;
    cat.textContent = String(ev.category || ev.event_type || "event");

    var body = document.createElement("span");
    var link = document.createElement("a");
    link.className = "mono";
    link.href = "/dashboard/tasks/" + encodeURIComponent(String(ev.task_id || ""));
    link.textContent = String(ev.task_id || "").slice(0, 12);
    body.appendChild(link);
    if (ev.worker_id) {
      var w = document.createElement("span");
      w.className = "text-muted small";
      w.textContent = " · " + String(ev.worker_id);
      body.appendChild(w);
    }

    var ts = document.createElement("span");
    ts.className = "text-muted mono";
    ts.textContent = String(ev.created_at || "").slice(11, 19) + " UTC";

    row.appendChild(cat);
    row.appendChild(body);
    row.appendChild(ts);

    feed.insertBefore(row, feed.firstChild);
    while (feed.children.length > 30) {
      feed.removeChild(feed.lastChild);
    }
  }

  function initSSE() {
    var pill = document.getElementById("sse-status-pill");
    var label = document.getElementById("sse-status-label");
    if (!pill || typeof window.EventSource === "undefined") return;

    var es = new window.EventSource("/api/v1/events/stream");

    es.onopen = function () {
      pill.classList.remove("degraded");
      pill.classList.add("connected");
      if (label) label.textContent = "Live";
    };

    es.onerror = function () {
      pill.classList.remove("connected");
      pill.classList.add("degraded");
      if (label) label.textContent = "Reconnecting";
    };

    var categories = [
      "task.created",
      "task.enqueued",
      "task.claimed",
      "task.started",
      "task.succeeded",
      "task.failed",
      "task.retrying",
      "task.dead_lettered",
      "task.replayed",
      "task.discarded",
      "task.cancelled",
      "task.lease_expired",
      "task.stale_write_rejected",
    ];
    categories.forEach(function (name) {
      es.addEventListener(name, function (msg) {
        try {
          var data = JSON.parse(msg.data);
          appendFeedItem(data);
        } catch (_err) {}
      });
    });

    es.addEventListener("resync", function () {
      var kpi = document.getElementById("kpi-container");
      if (kpi && window.htmx) window.htmx.trigger(kpi, "refresh-kpis");
    });

    function updateBrokerBanner(payload) {
      var banner = document.getElementById("broker-live-banner");
      if (!banner || !payload || typeof payload.broker_available !== "boolean") return;
      banner.hidden = payload.broker_available;
    }

    es.addEventListener("system.health_changed", function (msg) {
      try {
        updateBrokerBanner(JSON.parse(msg.data));
        var kpi = document.getElementById("kpi-container");
        if (kpi && window.htmx) window.htmx.trigger(kpi, "refresh-kpis");
      } catch (_err) {}
    });

    es.addEventListener("snapshot", function (msg) {
      try {
        updateBrokerBanner(JSON.parse(msg.data));
        var kpi = document.getElementById("kpi-container");
        if (kpi && window.htmx) window.htmx.trigger(kpi, "refresh-kpis");
      } catch (_err) {}
    });

    window.addEventListener("beforeunload", function () {
      es.close();
    });
  }

  function initModalsAndActions() {
    document.querySelectorAll("[data-open-modal]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var id = btn.getAttribute("data-open-modal");
        var modal = id ? document.getElementById(id) : null;
        if (modal && typeof modal.showModal === "function") modal.showModal();
      });
    });
    document.querySelectorAll("[data-close-modal]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var modal = btn.closest("dialog");
        if (modal && typeof modal.close === "function") modal.close();
      });
    });
    document.querySelectorAll("form[data-confirm]").forEach(function (form) {
      form.addEventListener("submit", function (e) {
        var msg = form.getAttribute("data-confirm") || "Are you sure?";
        if (!window.confirm(msg)) e.preventDefault();
      });
    });
    var submitForm = document.getElementById("submit-task-form");
    if (submitForm) {
      submitForm.addEventListener("submit", function (e) {
        var ta = submitForm.querySelector("textarea[name='payload_json']");
        var err = document.getElementById("payload-validation-error");
        if (!ta) return;
        try {
          var parsed = JSON.parse(ta.value.trim() || "{}");
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            throw new Error("Payload must be a JSON object.");
          }
          if (err) err.textContent = "";
        } catch (ex) {
          e.preventDefault();
          if (err) err.textContent = String(ex.message || ex);
        }
      });
    }
    var csrfMeta = document.querySelector("meta[name='csrf-token']");
    if (csrfMeta) {
      document.body.addEventListener("htmx:configRequest", function (evt) {
        evt.detail.headers["X-CSRF-Token"] = csrfMeta.getAttribute("content") || "";
      });
    }
  }

  function initProgressBars() {
    document.querySelectorAll(".progress-fill[data-pct]").forEach(function (el) {
      var raw = Number(el.getAttribute("data-pct") || 0);
      var pct = Math.max(0, Math.min(100, raw));
      el.style.width = pct + "%";
    });
  }

  document.addEventListener("DOMContentLoaded", function () {
    updateThemeButton();
    var toggle = document.getElementById("theme-toggle");
    if (toggle) toggle.addEventListener("click", toggleTheme);
    renderPageCharts();
    initModalsAndActions();
    initProgressBars();
    initSSE();
  });

  document.addEventListener("htmx:afterSwap", function () {
    initProgressBars();
  });
})();
