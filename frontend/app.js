const state = {
  overview: null,
  selectedTable: "gold_customer_features",
  selectedRegion: "ALL",
  customers: [],
  selectedCustomerId: null,
  pollTimer: null,
};

const fmtCurrency = (n) =>
  "$" + Number(n || 0).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const fmtNum = (n) => Number(n || 0).toLocaleString("en-US");

async function apiGet(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return res.json();
}

async function apiPost(url, body) {
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  return res.json();
}

function setupTabs() {
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".panel").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      document.getElementById(`tab-${btn.dataset.tab}`).classList.add("active");
    });
  });
}

function renderOverview(data) {
  state.overview = data;
  document.getElementById("env-pill").textContent = `env: ${data.env}`;

  const lastRunPill = document.getElementById("last-run-pill");
  if (data.last_run) {
    lastRunPill.textContent = `Last run (${data.last_run.stage}): ${data.last_run.status}`;
    lastRunPill.className = `pill ${data.last_run.status === "SUCCEEDED" ? "pill-pass" : "pill-fail"}`;
  } else {
    lastRunPill.textContent = "Run pipeline to populate snapshots";
    lastRunPill.className = "pill pill-muted";
  }

  const rawGrid = document.getElementById("raw-sources-grid");
  rawGrid.innerHTML = Object.entries(data.raw_sources)
    .map(
      ([name, info]) => `
      <div class="raw-card">
        <div class="rc-title">${name} (${info.format.toUpperCase()})</div>
        <div class="rc-meta">${fmtNum(info.records)} records · ${info.files} files · ${info.size_kb} KB</div>
      </div>`
    )
    .join("");

  const layers = ["bronze", "silver", "gold"];
  const board = document.getElementById("lineage-board");
  board.innerHTML = layers
    .map((layer) => {
      const nodes = data.catalog
        .filter((t) => t.layer === layer)
        .map(
          (t) => `
          <button class="node-btn ${layer} ${t.name === state.selectedTable ? "selected" : ""}" data-table="${t.name}">
            <div class="node-top">
              <span>${t.name}</span>
              <span>${t.row_count != null ? fmtNum(t.row_count) + " rows" : "—"}</span>
            </div>
            <div class="node-sub">PK: ${t.primary_key.join(", ")}</div>
          </button>`
        )
        .join("");
      return `<div class="lineage-col"><div class="lineage-col-title">${layer} layer</div>${nodes}</div>`;
    })
    .join("");

  board.querySelectorAll(".node-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.selectedTable = btn.dataset.table;
      board.querySelectorAll(".node-btn").forEach((b) => b.classList.remove("selected"));
      btn.classList.add("selected");
      renderTableInspector(btn.dataset.table);
    });
  });

  renderTableInspector(state.selectedTable);
  renderQualityTable(data.quality_checks || {});
}

function renderTableInspector(tableName) {
  const entry = state.overview.catalog.find((t) => t.name === tableName) || state.overview.catalog[0];
  if (!entry) return;
  const tag = document.getElementById("insp-layer");
  tag.textContent = entry.layer.toUpperCase();
  tag.className = `layer-tag ${entry.layer}`;
  document.getElementById("insp-name").textContent = entry.name;
  document.getElementById("insp-rows").textContent = entry.row_count != null ? fmtNum(entry.row_count) : "Not run yet";
  document.getElementById("insp-pk").textContent = entry.primary_key.join(", ");
  document.getElementById("insp-desc").textContent = entry.description;
  document.getElementById("insp-grain").textContent = entry.grain;
  document.getElementById("insp-transforms").innerHTML = entry.transforms.map((t) => `<li>${t}</li>`).join("");
  document.getElementById("insp-schema-body").innerHTML = entry.schema
    .map(
      (col) => `
      <tr>
        <td><code>${col.name}</code></td>
        <td>${col.type}</td>
        <td>${col.nullable ? "Yes" : "No"}</td>
      </tr>`
    )
    .join("");
}

async function loadSales(region = "ALL") {
  state.selectedRegion = region;
  const data = await apiGet(`/api/sales?region=${encodeURIComponent(region)}`);

  const regions = ["ALL", ...data.regions];
  const pillsEl = document.getElementById("sales-region-pills");
  pillsEl.innerHTML = regions
    .map(
      (r) => `<button class="filter-pill ${r === data.selected_region ? "active" : ""}" data-region="${r}">${r}</button>`
    )
    .join("");
  pillsEl.querySelectorAll(".filter-pill").forEach((btn) => {
    btn.addEventListener("click", () => loadSales(btn.dataset.region));
  });

  const k = data.kpis;
  document.getElementById("sales-kpis").innerHTML = [
    ["Net Revenue", fmtCurrency(k.total_net_revenue)],
    ["Completed Orders", `${fmtNum(k.completed_orders)} / ${fmtNum(k.total_orders)}`],
    ["Avg Order Value", fmtCurrency(k.avg_order_value)],
    ["Active Days", fmtNum(k.active_days)],
  ]
    .map(([label, val]) => `<div class="kpi-card"><div class="kpi-label">${label}</div><div class="kpi-value">${val}</div></div>`)
    .join("");

  renderSalesSvgChart(data.daily_series);
  renderRegionBars(data.by_region);

  document.getElementById("sales-table-body").innerHTML = data.rows.length
    ? data.rows
        .map(
          (r) => `
        <tr>
          <td>${r.order_date}</td>
          <td>${r.region}</td>
          <td>${fmtNum(r.order_count)}</td>
          <td>${fmtNum(r.completed_order_count)}</td>
          <td>${fmtNum(r.cancelled_or_refunded_count)}</td>
          <td>${fmtNum(r.unique_customers)}</td>
          <td>${fmtCurrency(r.gross_revenue)}</td>
          <td>${fmtCurrency(r.total_discount)}</td>
          <td><strong>${fmtCurrency(r.net_revenue)}</strong></td>
          <td>${fmtCurrency(r.avg_order_value)}</td>
        </tr>`
        )
        .join("")
    : `<tr><td colspan="10" class="muted">No sales snapshot found. Run the Gold stage in the Pipeline Runner tab.</td></tr>`;
}

function renderSalesSvgChart(series) {
  const container = document.getElementById("sales-line-chart");
  const rangeEl = document.getElementById("sales-chart-range");
  if (!series.length) {
    rangeEl.textContent = "";
    container.innerHTML = `<p class="muted">No daily series data yet.</p>`;
    return;
  }
  rangeEl.textContent = `${series[0].order_date} → ${series[series.length - 1].order_date}`;
  const w = 640;
  const h = 220;
  const pad = 28;
  const maxY = Math.max(...series.map((d) => d.net_revenue), 1);
  const stepX = series.length > 1 ? (w - pad * 2) / (series.length - 1) : 0;

  const pts = series.map((d, i) => {
    const x = pad + i * stepX;
    const y = h - pad - (d.net_revenue / maxY) * (h - pad * 2);
    return [x, y, d];
  });
  const linePath = pts.map(([x, y], i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
  const areaPath = `${linePath} L${pts[pts.length - 1][0].toFixed(1)},${h - pad} L${pts[0][0].toFixed(1)},${h - pad} Z`;

  const circles = pts
    .map(
      ([x, y, d]) =>
        `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="3.5" fill="#38bdf8"><title>${d.order_date}: ${fmtCurrency(d.net_revenue)} (${d.order_count} orders)</title></circle>`
    )
    .join("");

  container.innerHTML = `
    <svg viewBox="0 0 ${w} ${h}" preserveAspectRatio="none">
      <line x1="${pad}" y1="${h - pad}" x2="${w - pad}" y2="${h - pad}" stroke="#253454" />
      <text x="${pad}" y="16" fill="#94a3b8" font-size="11">Peak: ${fmtCurrency(maxY)}</text>
      <path d="${areaPath}" fill="rgba(56,189,248,0.16)" />
      <path d="${linePath}" fill="none" stroke="#38bdf8" stroke-width="2.5" />
      ${circles}
    </svg>`;
}

function renderRegionBars(byRegion) {
  const el = document.getElementById("sales-region-bars");
  if (!byRegion.length) {
    el.innerHTML = `<p class="muted">No regional breakdown yet.</p>`;
    return;
  }
  const maxRev = Math.max(...byRegion.map((r) => r.net_revenue), 1);
  el.innerHTML = byRegion
    .map((r) => {
      const pct = Math.max(4, (r.net_revenue / maxRev) * 100);
      return `
        <div>
          <div class="bar-item-head">
            <strong>${r.region}</strong>
            <span>${fmtCurrency(r.net_revenue)} (${fmtNum(r.completed_order_count)} completed)</span>
          </div>
          <div class="bar-track"><div class="bar-fill" style="width:${pct.toFixed(1)}%"></div></div>
        </div>`;
    })
    .join("");
}

async function loadCustomers() {
  const q = document.getElementById("cust-search").value;
  const region = document.getElementById("cust-region").value;
  const tier = document.getElementById("cust-tier").value;
  const data = await apiGet(
    `/api/customers?q=${encodeURIComponent(q)}&region=${encodeURIComponent(region)}&tier=${encodeURIComponent(tier)}&limit=100`
  );
  state.customers = data.items;
  document.getElementById("cust-match-count").textContent = `${fmtNum(data.total)} of ${fmtNum(data.all_count)}`;

  document.getElementById("customer-kpis").innerHTML = [
    ["Matching Customers", fmtNum(data.total)],
    ["Total Customer Profiles", fmtNum(data.all_count)],
    ["Avg Customer Spend", fmtCurrency(data.summary.avg_spend_usd)],
    ["Avg Session Length", `${data.summary.avg_session_length_seconds}s`],
  ]
    .map(([label, val]) => `<div class="kpi-card"><div class="kpi-label">${label}</div><div class="kpi-value">${val}</div></div>`)
    .join("");

  const tbody = document.getElementById("customers-table-body");
  tbody.innerHTML = data.items.length
    ? data.items
        .map(
          (c) => `
        <tr class="clickable ${c.customer_id === state.selectedCustomerId ? "selected" : ""}" data-cid="${c.customer_id}">
          <td><code>${c.customer_id}</code></td>
          <td>${c.profile.region}</td>
          <td>${c.profile.loyalty_tier}</td>
          <td>${c.metrics.completed_order_count} / ${c.metrics.order_count}</td>
          <td>${fmtCurrency(c.metrics.total_spend_usd)}</td>
          <td>${c.metrics.recency_days != null ? c.metrics.recency_days + "d" : "N/A"}</td>
          <td>${c.metrics.avg_session_length_seconds}s</td>
        </tr>`
        )
        .join("")
    : `<tr><td colspan="7" class="muted">No customer features exported yet.</td></tr>`;

  tbody.querySelectorAll("tr.clickable").forEach((tr) => {
    tr.addEventListener("click", () => {
      state.selectedCustomerId = tr.dataset.cid;
      tbody.querySelectorAll("tr.clickable").forEach((r) => r.classList.remove("selected"));
      tr.classList.add("selected");
      renderCustomerDetail(tr.dataset.cid);
    });
  });

  if (data.items.length) {
    const activeId =
      state.selectedCustomerId && data.items.some((c) => c.customer_id === state.selectedCustomerId)
        ? state.selectedCustomerId
        : data.items[0].customer_id;
    state.selectedCustomerId = activeId;
    renderCustomerDetail(activeId);
  }
}

function renderCustomerDetail(customerId) {
  const cust = state.customers.find((c) => c.customer_id === customerId);
  if (!cust) return;
  document.getElementById("cust-summary-box").textContent = cust.feature_summary_text;
  document.getElementById("cust-json-pre").textContent = JSON.stringify(cust, null, 2);
  document.getElementById("cust-prompt-pre").textContent =
    `You are an e-commerce lifecycle strategist. Given this customer feature record, recommend 1 personalized retention or upsell action:\n\n` +
    `Summary: ${cust.feature_summary_text}\n` +
    `Data: ${JSON.stringify(cust)}`;
}

function renderQualityTable(qualityChecks) {
  const rows = [];
  for (const [stage, checks] of Object.entries(qualityChecks)) {
    for (const chk of checks) {
      rows.push({ stage, ...chk });
    }
  }
  const tbody = document.getElementById("quality-table-body");
  tbody.innerHTML = rows.length
    ? rows
        .map(
          (r) => `
        <tr>
          <td>${r.stage}</td>
          <td><code>${r.table}</code></td>
          <td>${r.name}</td>
          <td><span class="pill ${r.passed ? "pill-pass" : "pill-fail"}">${r.passed ? "PASS" : "FAIL"}</span></td>
          <td>${r.metric_value}</td>
          <td>${r.threshold}</td>
          <td class="muted">${r.details}</td>
        </tr>`
        )
        .join("")
    : `<tr><td colspan="7" class="muted">No quality checks recorded yet. Run the pipeline above.</td></tr>`;
}

async function pollJobStatus() {
  const job = await apiGet("/api/job-status");
  const badge = document.getElementById("job-badge");
  const runBtn = document.getElementById("btn-run-stage");
  const logsEl = document.getElementById("job-logs");
  const timingEl = document.getElementById("job-timing");

  if (job.logs && job.logs.length) {
    logsEl.textContent = job.logs.join("\n");
    logsEl.scrollTop = logsEl.scrollHeight;
  }

  if (job.running) {
    badge.textContent = `Running: ${job.stage}`;
    badge.className = "pill";
    runBtn.disabled = true;
    timingEl.textContent = `Started ${job.started_at_utc}`;
  } else {
    runBtn.disabled = false;
    if (state.pollTimer) {
      clearInterval(state.pollTimer);
      state.pollTimer = null;
      await refreshAll();
    }
    if (job.stage) {
      const ok = job.exit_code === 0;
      badge.textContent = ok ? `Completed (${job.stage})` : `Failed (${job.stage}, exit ${job.exit_code})`;
      badge.className = `pill ${ok ? "pill-pass" : "pill-fail"}`;
      timingEl.textContent = `Finished ${job.finished_at_utc || ""}`;
    }
  }
}

async function refreshAll() {
  const overview = await apiGet("/api/overview");
  renderOverview(overview);
  await Promise.all([loadSales(state.selectedRegion), loadCustomers()]);
}

function setupControls() {
  document.getElementById("cust-search").addEventListener("input", () => loadCustomers());
  document.getElementById("cust-region").addEventListener("change", () => loadCustomers());
  document.getElementById("cust-tier").addEventListener("change", () => loadCustomers());

  document.getElementById("copy-prompt-btn").addEventListener("click", async () => {
    const text = document.getElementById("cust-prompt-pre").textContent;
    if (navigator.clipboard && text) {
      await navigator.clipboard.writeText(text);
      const btn = document.getElementById("copy-prompt-btn");
      btn.textContent = "Copied!";
      setTimeout(() => (btn.textContent = "Copy LLM Prompt"), 1500);
    }
  });

  document.getElementById("btn-generate").addEventListener("click", async () => {
    const seed = Number(document.getElementById("gen-seed").value || 42);
    const customers = Number(document.getElementById("gen-customers").value || 500);
    const orders = Number(document.getElementById("gen-orders").value || 5000);
    const note = document.getElementById("gen-result");
    note.textContent = "Generating data…";
    const res = await apiPost("/api/generate", { seed, customers, orders });
    note.textContent = `Generated ${fmtNum(res.stats.customer_records)} customers, ${fmtNum(res.stats.order_rows)} orders, ${fmtNum(res.stats.event_records)} events (seed=${res.seed}).`;
    await refreshAll();
  });

  document.getElementById("btn-run-stage").addEventListener("click", async () => {
    const stage = document.getElementById("run-stage").value;
    const batch_id = document.getElementById("run-batch-id").value || "ui_batch_001";
    const res = await apiPost("/api/run", { stage, batch_id });
    if (!res.started) {
      alert(res.message);
      return;
    }
    await pollJobStatus();
    if (!state.pollTimer) {
      state.pollTimer = setInterval(pollJobStatus, 2000);
    }
  });
}

window.addEventListener("DOMContentLoaded", async () => {
  setupTabs();
  setupControls();
  await refreshAll();
  await pollJobStatus();
});
