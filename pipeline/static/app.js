/* Live dashboard: polls the FastAPI overview endpoint and updates Chart.js views. */
(() => {
  "use strict";

  const REFRESH_MS = 3000;
  const WINDOW_MINUTES = 15;
  const PALETTE = [
    "#38bdf8", "#fbbf24", "#34d399", "#f472b6",
    "#a78bfa", "#fb7185", "#2dd4bf", "#facc15",
  ];
  const numberFormat = new Intl.NumberFormat("en-US");

  const state = {
    temperatureChart: null,
    windChart: null,
    colorByCity: new Map(),
    hiddenCities: new Set(),
    loading: false,
    timer: null,
  };

  const byId = (id) => document.getElementById(id);

  function colorFor(city) {
    if (!state.colorByCity.has(city)) {
      const index = state.colorByCity.size % PALETTE.length;
      state.colorByCity.set(city, PALETTE[index]);
    }
    return state.colorByCity.get(city);
  }

  function formatTime(value) {
    if (!value) return "—";
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return "—";
    return date.toLocaleTimeString("en-GB", {
      hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
    });
  }

  function formatMs(value) {
    if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
    const ms = Number(value);
    if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
    if (ms < 10) return `${ms.toFixed(1)} ms`;
    return `${Math.round(ms)} ms`;
  }

  function backendLabel(name) {
    const key = String(name || "").toLowerCase();
    const labels = {
      kafka: "Apache Kafka",
      redis: "Redis Streams",
      redis_streams: "Redis Streams",
      "redis-streams": "Redis Streams",
      sqlite: "SQLite queue",
      sqlite_queue: "SQLite queue",
      plain: "SQLite queue",
      plain_queue: "SQLite queue",
    };
    return labels[key] || (name ? String(name) : "—");
  }

  function iconFor(code, isDay) {
    if (code === 0) return isDay ? "☀️" : "🌙";
    if (code === 1 || code === 2) return isDay ? "⛅" : "☁️";
    if (code === 3) return "☁️";
    if (code === 45 || code === 48) return "🌫️";
    if (code >= 51 && code <= 57) return "🌦️";
    if ((code >= 61 && code <= 67) || (code >= 80 && code <= 82)) return "🌧️";
    if ((code >= 71 && code <= 77) || code === 85 || code === 86) return "❄️";
    if (code >= 95) return "⛈️";
    return "🌤️";
  }

  function setLive(ok) {
    const pill = byId("live-pill");
    const label = byId("live-label");
    pill.classList.toggle("is-error", !ok);
    label.textContent = ok ? "Live" : "Reconnecting";
  }

  function setError(message) {
    const banner = byId("error-banner");
    if (!message) {
      banner.hidden = true;
      banner.textContent = "";
      return;
    }
    banner.textContent = message;
    banner.hidden = false;
  }

  function initCharts() {
    if (typeof Chart === "undefined") {
      setError("Chart library did not load. Check the Chart.js script URL.");
      return;
    }

    Chart.defaults.font.family = getComputedStyle(document.body).fontFamily;
    Chart.defaults.color = "#91a8c4";

    state.temperatureChart = new Chart(byId("temperature-chart"), {
      type: "line",
      data: { labels: [], datasets: [] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: { duration: 320 },
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: "rgba(6, 15, 28, 0.96)",
            borderColor: "rgba(148, 197, 255, 0.22)",
            borderWidth: 1,
            titleColor: "#edf5ff",
            bodyColor: "#c9daee",
            padding: 11,
            boxPadding: 4,
            usePointStyle: true,
            callbacks: {
              title: (items) => (items.length ? formatTime(items[0].labelIso) : ""),
              label: (ctx) => {
                const value = ctx.parsed.y;
                return ` ${ctx.dataset.label}: ${value == null ? "—" : `${Number(value).toFixed(1)} °C`}`;
              },
            },
          },
        },
        scales: {
          x: {
            grid: { display: false },
            border: { display: false },
            ticks: { maxTicksLimit: 6, maxRotation: 0, color: "#6b84a1", font: { size: 10.5 } },
          },
          y: {
            grid: { color: "rgba(148, 197, 255, 0.075)" },
            border: { display: false },
            ticks: {
              color: "#6b84a1",
              font: { size: 10.5 },
              callback: (value) => `${Number(value).toFixed(0)}°`,
            },
          },
        },
      },
    });

    state.windChart = new Chart(byId("wind-chart"), {
      type: "bar",
      data: { labels: [], datasets: [] },
      options: {
        indexAxis: "y",
        responsive: true,
        maintainAspectRatio: false,
        animation: { duration: 320 },
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: "rgba(6, 15, 28, 0.96)",
            borderColor: "rgba(148, 197, 255, 0.22)",
            borderWidth: 1,
            titleColor: "#edf5ff",
            bodyColor: "#c9daee",
            padding: 10,
            displayColors: false,
            callbacks: { label: (ctx) => ` ${Number(ctx.parsed.x).toFixed(1)} km/h` },
          },
        },
        scales: {
          x: {
            beginAtZero: true,
            grid: { color: "rgba(148, 197, 255, 0.075)" },
            border: { display: false },
            ticks: {
              color: "#6b84a1",
              font: { size: 10 },
              maxTicksLimit: 5,
              callback: (value) => `${Number(value).toFixed(0)}`,
            },
          },
          y: {
            grid: { display: false },
            border: { display: false },
            ticks: { color: "#b9cbe0", font: { size: 11 } },
          },
        },
      },
    });
  }

  function renderLegend(datasets) {
    const legend = byId("temp-legend");
    const fragment = document.createDocumentFragment();
    datasets.forEach((dataset) => {
      const city = dataset.label;
      const active = !state.hiddenCities.has(city);
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = `legend-chip${active ? " is-active" : ""}`;
      chip.style.setProperty("--chip-color", dataset.borderColor);
      chip.setAttribute("aria-pressed", String(active));
      chip.title = `Toggle ${city}`;

      const dot = document.createElement("span");
      dot.className = "dot";
      chip.appendChild(dot);
      chip.appendChild(document.createTextNode(city));

      chip.addEventListener("click", () => {
        const target = state.temperatureChart.data.datasets.find((item) => item.label === city);
        if (!target) return;
        const nextHidden = !target.hidden;
        target.hidden = nextHidden;
        if (nextHidden) state.hiddenCities.add(city);
        else state.hiddenCities.delete(city);
        chip.classList.toggle("is-active", !nextHidden);
        chip.setAttribute("aria-pressed", String(!nextHidden));
        state.temperatureChart.update();
      });
      fragment.appendChild(chip);
    });
    legend.replaceChildren(fragment);
  }

  function updateTemperatureChart(series) {
    if (!state.temperatureChart) return;
    const labels = (series.labels || []).map(formatTime);
    const labelIso = series.labels || [];
    const datasets = (series.datasets || []).map((item) => {
      const color = colorFor(item.city);
      return {
        label: item.city,
        data: item.data,
        borderColor: color,
        backgroundColor: `${color}22`,
        borderWidth: 2.1,
        pointRadius: 0,
        pointHoverRadius: 4.5,
        pointHoverBackgroundColor: color,
        pointHoverBorderColor: "#06101d",
        pointHoverBorderWidth: 2,
        tension: 0.35,
        spanGaps: true,
        fill: false,
        hidden: state.hiddenCities.has(item.city),
      };
    });

    state.temperatureChart.data.labels = labels;
    state.temperatureChart.data.datasets = datasets;
    state.temperatureChart.options.plugins.tooltip.callbacks.title = (items) => {
      if (!items.length) return "";
      const index = items[0].dataIndex;
      return formatTime(labelIso[index]);
    };
    state.temperatureChart.update();
    renderLegend(datasets);

    const windowMinutes = series.window_minutes || WINDOW_MINUTES;
    byId("temp-sub").textContent = `Last ${windowMinutes} minutes · °C`;
  }

  function updateWindChart(latest) {
    if (!state.windChart) return;
    const rows = [...latest].sort((a, b) => Number(b.wind_speed_kmh) - Number(a.wind_speed_kmh));
    state.windChart.data.labels = rows.map((row) => row.city);
    state.windChart.data.datasets = [{
      label: "Wind speed (km/h)",
      data: rows.map((row) => Number(row.wind_speed_kmh)),
      backgroundColor: rows.map((row) => `${colorFor(row.city)}c4`),
      hoverBackgroundColor: rows.map((row) => colorFor(row.city)),
      borderRadius: 6,
      borderSkipped: false,
      barPercentage: 0.68,
      categoryPercentage: 0.86,
    }];
    state.windChart.update();
  }

  function renderLatest(latest) {
    const list = byId("latest-list");
    if (!latest.length) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "No observations stored yet. Start the producer and consumer to see live conditions.";
      list.replaceChildren(empty);
      byId("latest-time").textContent = "—";
      return;
    }

    byId("latest-time").textContent = formatTime(latest[0].fetched_at);
    byId("latest-sub").textContent = "Current snapshot across all cities";

    const fragment = document.createDocumentFragment();
    latest.forEach((row) => {
      const item = document.createElement("div");
      item.className = "city-row";
      item.title = `${row.city}, ${row.country_code} · observed ${row.observed_at} · fetched ${row.fetched_at}`;

      const icon = document.createElement("div");
      icon.className = "city-icon";
      icon.setAttribute("aria-hidden", "true");
      icon.textContent = iconFor(Number(row.weather_code), Boolean(row.is_day));

      const main = document.createElement("div");
      main.className = "city-main";
      const name = document.createElement("div");
      name.className = "city-name";
      name.textContent = row.city;
      const cc = document.createElement("span");
      cc.className = "cc";
      cc.textContent = row.country_code;
      name.appendChild(cc);

      const condition = document.createElement("div");
      condition.className = "city-condition";
      const precip = Number(row.precipitation_mm) > 0 ? ` · ${Number(row.precipitation_mm).toFixed(1)} mm` : "";
      condition.textContent = `${row.condition} · feels ${Math.round(Number(row.apparent_temperature_c))}°${precip}`;
      main.append(name, condition);

      const metrics = document.createElement("div");
      metrics.className = "city-metrics";
      const temp = document.createElement("div");
      temp.className = "city-temp";
      temp.textContent = `${Number(row.temperature_c).toFixed(1)}°`;
      const sub = document.createElement("div");
      sub.className = "city-sub";
      sub.textContent = `${Number(row.wind_speed_kmh).toFixed(1)} km/h · ${Math.round(Number(row.relative_humidity_pct))}%`;
      metrics.append(temp, sub);

      item.append(icon, main, metrics);
      fragment.appendChild(item);
    });
    list.replaceChildren(fragment);
  }

  function updateStats(payload) {
    const stats = payload.stats || {};
    const windowMinutes = payload.window_minutes || WINDOW_MINUTES;
    const okRuns = Number(stats.producer_runs_ok || 0);
    const failedRuns = Number(stats.producer_runs_failed || 0);
    const total = Number(stats.observations_total || 0);
    const cities = Number(stats.cities_reporting || 0);

    byId("stat-total").textContent = numberFormat.format(total);
    byId("stat-total-help").textContent = total > 0
      ? `${cities} cities reporting · latest ${formatTime(stats.latest_ingest_at)}`
      : "waiting for first batch";

    byId("stat-latency").textContent = formatMs(stats.median_latency_ms);
    byId("stat-latency-help").textContent = stats.median_latency_ms == null
      ? "produced → committed"
      : `P95 ${formatMs(stats.p95_latency_ms)} · produced → committed`;

    byId("stat-window").textContent = numberFormat.format(Number(stats.observations_in_window || 0));
    byId("stat-window-help").textContent = `last ${windowMinutes} minutes`;

    byId("stat-producer").textContent = numberFormat.format(okRuns);
    byId("stat-producer-help").textContent = failedRuns > 0
      ? `${failedRuns} failed · ${numberFormat.format(Number(stats.producer_records_published_total || 0))} messages queued`
      : `${numberFormat.format(Number(stats.producer_records_published_total || 0))} messages queued · 0 failed`;

    const broker = stats.producer_broker || stats.consumer_broker;
    byId("broker-value").textContent = backendLabel(broker);

    byId("act-producer").textContent = `${okRuns} ok · ${failedRuns} failed`;
    byId("act-batches").textContent = numberFormat.format(Number(stats.consumer_batches_total || 0));
    byId("act-batch-time").textContent = stats.consumer_batches_total
      ? formatMs(stats.avg_batch_duration_ms)
      : "—";
    byId("act-duplicates").textContent = numberFormat.format(Number(stats.duplicates_skipped_total || 0));
    byId("act-invalid").textContent = numberFormat.format(Number(stats.invalid_skipped_total || 0));
    byId("act-produced").textContent = numberFormat.format(Number(stats.producer_records_published_total || 0));
    byId("act-consumed").textContent = numberFormat.format(Number(stats.messages_consumed_total || 0));
    byId("act-last-batch").textContent = formatTime(stats.last_batch_at);

    const lastRun = payload.runs && payload.runs.length ? payload.runs[0] : null;
    const lastRunFailed = lastRun && lastRun.status === "failed";
    const badge = byId("health-badge");
    badge.classList.toggle("is-warning", Boolean(lastRunFailed));
    byId("health-text").textContent = lastRunFailed ? "producer error" : (total > 0 ? "healthy" : "waiting");
  }

  function render(payload) {
    updateStats(payload);
    updateTemperatureChart({
      ...(payload.series || {}),
      window_minutes: payload.window_minutes || WINDOW_MINUTES,
    });
    updateWindChart(payload.latest || []);
    renderLatest(payload.latest || []);
  }

  async function loadData() {
    if (state.loading) return;
    state.loading = true;
    byId("refresh-button").classList.add("is-spinning");
    try {
      const response = await fetch(
        `/api/overview?minutes=${WINDOW_MINUTES}&limit=8`,
        { cache: "no-store", headers: { Accept: "application/json" } },
      );
      if (!response.ok) throw new Error(`API returned HTTP ${response.status}`);
      const payload = await response.json();
      render(payload);
      setError(null);
      setLive(true);
      byId("footer-time").textContent = formatTime(new Date().toISOString());
    } catch (error) {
      setLive(false);
      setError("Cannot load live data. Check that the dashboard and PostgreSQL are running, then try refresh.");
      console.error("Dashboard refresh failed:", error);
    } finally {
      state.loading = false;
      byId("refresh-button").classList.remove("is-spinning");
    }
  }

  document.addEventListener("DOMContentLoaded", () => {
    initCharts();
    byId("refresh-button").addEventListener("click", loadData);
    loadData();
    state.timer = window.setInterval(loadData, REFRESH_MS);
  });
})();
