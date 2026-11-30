"use strict";

// ---------------------------------------------------------------- state
const WINDOW = 30;            // seconds shown in the chart
const KEEP = 65;              // seconds of samples kept in memory
const series = { tcp: [], udp: [] };
let dirty = { tcp: false, udp: false };
let state = null;
let lastNow = 0, lastRecv = performance.now();
let events = [];
let logFilter = "all";
let anatProto = "tcp";
let editingUntil = 0;
const $ = (id) => document.getElementById(id);

const PRESETS = [
  { name: "Perfect LAN", loss: 0, delay: 0, jitter: 0 },
  { name: "Home Wi-Fi", loss: 1, delay: 8, jitter: 4 },
  { name: "4G mobile", loss: 2, delay: 35, jitter: 15 },
  { name: "Congested", loss: 8, delay: 60, jitter: 25 },
  { name: "Satellite", loss: 1, delay: 280, jitter: 20 },
  { name: "Disaster", loss: 20, delay: 100, jitter: 50 },
];

const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const fmt = (v, d = 1) => (v === null || v === undefined || Number.isNaN(v)) ? "–" : Number(v).toFixed(d);
const fmtInt = (v) => (v ?? 0).toLocaleString("en-US");

// ---------------------------------------------------------------- stream
function connect() {
  const es = new EventSource("/events");
  es.onopen = () => setPill("pill-sse", true, "Dashboard stream (HTTP over TCP)");
  es.onerror = () => setPill("pill-sse", false, "Dashboard stream: reconnecting…");
  es.onmessage = (e) => onState(JSON.parse(e.data));
}

function onState(s) {
  if (s.full) {
    series.tcp = []; series.udp = []; events = [];
  }
  for (const p of s.samples) { series[p.p].push(p); dirty[p.p] = true; }
  if (s.events.length) {
    const seen = new Set(events.map((e) => e.id));
    for (const ev of s.events) if (!seen.has(ev.id)) events.push(ev);
    if (events.length > 300) events = events.slice(-300);
    renderEvents();
  }
  // a reset on the server starts a new history
  if (state && s.tcp.sent < state.tcp.sent && s.udp.sent < state.udp.sent) {
    series.tcp = series.tcp.filter((p) => p.t > s.now - 1);
    series.udp = series.udp.filter((p) => p.t > s.now - 1);
  }
  state = s;
  lastNow = s.now; lastRecv = performance.now();
  for (const k of ["tcp", "udp"]) {
    const cut = s.now - KEEP;
    if (series[k].length && series[k][0].t < cut) series[k] = series[k].filter((p) => p.t >= cut);
  }
  renderCards(); renderPills(); syncControls(); renderThroughput(); renderAnatomy();
}

// ---------------------------------------------------------------- header pills
function setPill(id, on, text) {
  const el = $(id);
  el.classList.toggle("on", on); el.classList.toggle("off", !on);
  el.lastChild.textContent = text;
}
function renderPills() {
  const t = state.tcp, u = state.udp;
  setPill("pill-tcp", t.connected, t.connected
    ? `TCP connected · handshake ${fmt(t.handshake_ms, 2)} ms` : "TCP disconnected");
  setPill("pill-udp", u.ready, u.ready ? `UDP socket ${u.local} · no handshake` : "UDP not ready");
  $("target").textContent = `servers at ${state.target.host} · TCP :${state.target.tcp_port} · UDP :${state.target.udp_port}`;
}

// ---------------------------------------------------------------- stat cards
function stat(label, value, cls = "") { return `<div><dt>${label}</dt><dd class="${cls}">${value}</dd></div>`; }

function renderCards() {
  const t = state.tcp, u = state.udp;
  $("tcp-rtt").textContent = fmt(t.rtt_last);
  $("udp-rtt").textContent = fmt(u.rtt_last);
  $("tcp-stats").innerHTML =
    stat("avg RTT", fmt(t.rtt_avg) + " ms") + stat("p95 RTT", fmt(t.rtt_p95) + " ms") + stat("jitter", fmt(t.jitter) + " ms") +
    stat("sent / echoed", `${fmtInt(t.sent)} / ${fmtInt(t.received)}`) +
    stat("retransmissions", fmtInt(t.retransmits), t.retransmits ? "retx" : "") +
    stat("head-of-line waits", fmtInt(t.hol_blocked), t.hol_blocked ? "warn" : "") +
    stat("lost", "0 (never)") + stat("max RTT", fmt(t.rtt_max) + " ms") +
    stat("handshake", t.handshake_ms != null ? fmt(t.handshake_ms, 2) + " ms" : "–");
  $("udp-stats").innerHTML =
    stat("avg RTT", fmt(u.rtt_avg) + " ms") + stat("p95 RTT", fmt(u.rtt_p95) + " ms") + stat("jitter", fmt(u.jitter) + " ms") +
    stat("sent / echoed", `${fmtInt(u.sent)} / ${fmtInt(u.received)}`) +
    stat("lost", `${fmtInt(u.lost)} (${fmt(u.loss_pct)}%)`, u.lost ? "bad" : "") +
    stat("out of order", fmtInt(u.out_of_order), u.out_of_order ? "warn" : "") +
    stat("retransmissions", "0 (none)") + stat("max RTT", fmt(u.rtt_max) + " ms") +
    stat("handshake", "none");
  const tDone = t.received, uDone = u.received + u.lost;
  const tPct = t.sent ? 100 : 100, uPct = uDone ? 100 * u.received / uDone : 100;
  $("tcp-bar").style.width = tPct + "%";
  $("udp-bar").style.width = uPct + "%";
  $("tcp-bar-label").textContent = `${fmt(tPct)}% delivered · ${fmtInt(tDone)} echoes, every one in order`;
  $("udp-bar-label").textContent = `${fmt(uPct)}% delivered · ${fmtInt(u.lost)} datagrams never arrived`;
}

// ---------------------------------------------------------------- controls
const sliders = {
  loss: { key: "loss_pct", fmt: (v) => `${v}%` },
  delay: { key: "delay_ms", fmt: (v) => `${v} ms` },
  jitter: { key: "jitter_ms", fmt: (v) => `±${v} ms` },
  rate: { key: "rate_hz", fmt: (v) => `${v}/s` },
  payload: { key: "payload", fmt: (v) => `${v} B` },
};

let pushTimer = null;
function pushSettings(obj) {
  clearTimeout(pushTimer);
  pushTimer = setTimeout(() => api("/api/settings", obj), 120);
}

async function api(path, body) {
  const r = await fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });
  return r.json();
}

function setupControls() {
  for (const [id, cfg] of Object.entries(sliders)) {
    const el = $(id);
    el.addEventListener("input", () => {
      editingUntil = performance.now() + 1500;
      $("v-" + id).textContent = cfg.fmt(el.value);
      markPreset();
      pushSettings({ [cfg.key]: Number(el.value) });
    });
  }
  const box = $("presets");
  for (const p of PRESETS) {
    const b = document.createElement("button");
    b.textContent = p.name;
    b.onclick = () => {
      editingUntil = performance.now() + 1500;
      setSlider("loss", p.loss); setSlider("delay", p.delay); setSlider("jitter", p.jitter);
      markPreset();
      api("/api/settings", { loss_pct: p.loss, delay_ms: p.delay, jitter_ms: p.jitter });
    };
    p.el = b; box.appendChild(b);
  }
  $("btn-pause").onclick = () => api("/api/settings", { running: !state.settings.running });
  $("btn-reset").onclick = () => api("/api/reset");
  $("btn-tp").onclick = async () => {
    $("btn-tp").disabled = true;
    const r = await api("/api/throughput", { mb: Number($("tp-size").value) });
    if (r.error) { $("tp-status").textContent = r.error; $("btn-tp").disabled = false; }
  };
  $("logscale").onchange = () => {};
  for (const b of $("anat-tabs").children) b.onclick = () => {
    anatProto = b.dataset.p;
    for (const x of $("anat-tabs").children) x.classList.toggle("on", x === b);
    renderAnatomy();
  };
  for (const b of $("log-tabs").children) b.onclick = () => {
    logFilter = b.dataset.f;
    for (const x of $("log-tabs").children) x.classList.toggle("on", x === b);
    renderEvents();
  };
}

function setSlider(id, v) { $(id).value = v; $("v-" + id).textContent = sliders[id].fmt(v); }

function markPreset() {
  const l = Number($("loss").value), d = Number($("delay").value), j = Number($("jitter").value);
  for (const p of PRESETS) p.el.classList.toggle("on", p.loss === l && p.delay === d && p.jitter === j);
}

function syncControls() {
  const s = state.settings;
  if (performance.now() > editingUntil) {
    for (const [id, cfg] of Object.entries(sliders)) {
      if (Number($(id).value) !== s[cfg.key]) setSlider(id, s[cfg.key]);
    }
    markPreset();
  }
  $("btn-pause").textContent = s.running ? "Pause" : "Resume";
  $("rto-hint").textContent = `TCP retransmission timeout (RTO) right now: ${s.rto_ms} ms, doubling on every repeated loss. UDP gives up on a datagram after 2 s without an echo.`;
}

// ---------------------------------------------------------------- chart
function sorted(k) {
  if (dirty[k]) { series[k].sort((a, b) => a.t - b.t); dirty[k] = false; }
  return series[k];
}

function setupCanvas(cv) {
  const dpr = window.devicePixelRatio || 1;
  const w = cv.clientWidth, h = cv.clientHeight;
  if (cv.width !== Math.round(w * dpr) || cv.height !== Math.round(h * dpr)) {
    cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr);
  }
  const ctx = cv.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  return { ctx, w, h };
}

function niceMax(v) {
  const steps = [10, 20, 25, 50, 100, 200, 250, 500, 1000, 2000, 2500, 5000, 10000, 20000];
  for (const s of steps) if (v <= s) return s;
  return Math.ceil(v / 10000) * 10000;
}

function drawChart() {
  const cv = $("chart");
  const { ctx, w, h } = setupCanvas(cv);
  if (!state) return;
  const now = lastNow + (performance.now() - lastRecv) / 1000 - 0.25;
  const t0 = now - WINDOW;
  const pad = { l: 52, r: 12, t: 16, b: 24 };
  const pw = w - pad.l - pad.r, ph = h - pad.t - pad.b;
  const log = $("logscale").checked;
  const tcp = sorted("tcp"), udp = sorted("udp");
  let max = 1;
  for (const arr of [tcp, udp]) for (const p of arr) if (p.t >= t0 && p.r !== null && p.r > max) max = p.r;
  const yMax = log ? Math.pow(10, Math.ceil(Math.log10(max * 1.05))) : niceMax(max * 1.1);
  const yMin = log ? 0.1 : 0;
  const X = (t) => pad.l + (t - t0) / WINDOW * pw;
  const Y = (v) => {
    if (log) {
      const a = Math.log10(Math.max(v, yMin)), lo = Math.log10(yMin), hi = Math.log10(yMax);
      return pad.t + ph - (a - lo) / (hi - lo) * ph;
    }
    return pad.t + ph - (v / yMax) * ph;
  };

  ctx.font = "11px system-ui, sans-serif";
  ctx.fillStyle = css("--muted"); ctx.strokeStyle = css("--line"); ctx.lineWidth = 1;
  ctx.textAlign = "right"; ctx.textBaseline = "middle";
  const ticks = log
    ? Array.from({ length: Math.round(Math.log10(yMax / yMin)) + 1 }, (_, i) => yMin * Math.pow(10, i))
    : [0, 1, 2, 3, 4].map((i) => yMax * i / 4);
  for (const v of ticks) {
    const y = Math.round(Y(v)) + 0.5;
    ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(w - pad.r, y); ctx.stroke();
    ctx.fillText(v >= 1 ? `${+v.toFixed(0)} ms` : `${v} ms`, pad.l - 6, y);
  }
  ctx.textAlign = "center"; ctx.textBaseline = "top";
  for (let s = 0; s <= WINDOW; s += 5) {
    const x = X(now - WINDOW + s);
    ctx.fillText(s === WINDOW ? "now" : `-${WINDOW - s}s`, x, h - pad.b + 6);
  }

  ctx.save();
  ctx.beginPath(); ctx.rect(pad.l, 0, pw, h); ctx.clip();
  const line = (arr, color) => {
    ctx.strokeStyle = color; ctx.lineWidth = 1.8; ctx.lineJoin = "round";
    ctx.beginPath();
    let open = false;
    for (const p of arr) {
      if (p.t < t0 - 1) continue;
      if (p.r === null) { open = false; continue; }
      const x = X(p.t), y = Y(p.r);
      if (open) ctx.lineTo(x, y); else { ctx.moveTo(x, y); open = true; }
    }
    ctx.stroke();
  };
  line(udp, css("--udp"));
  line(tcp, css("--tcp"));
  ctx.fillStyle = css("--loss");
  for (const p of udp) {
    if (p.r !== null || p.t < t0 - 1) continue;
    const x = X(p.t), y = pad.t + 4;
    ctx.save(); ctx.translate(x, y); ctx.rotate(Math.PI / 4); ctx.fillRect(-3.5, -3.5, 7, 7); ctx.restore();
    ctx.strokeStyle = css("--loss"); ctx.globalAlpha = 0.25; ctx.beginPath();
    ctx.moveTo(x + 0.5, pad.t + 8); ctx.lineTo(x + 0.5, pad.t + ph); ctx.stroke(); ctx.globalAlpha = 1;
  }
  ctx.restore();

  drawStrip("strip-tcp", tcp);
  drawStrip("strip-udp", udp);
}

function drawStrip(id, arr) {
  const cv = $(id);
  const { ctx, w, h } = setupCanvas(cv);
  const cell = 7, gap = 2;
  const n = Math.floor((w + gap) / (cell + gap));
  const items = arr.slice(-n);
  const s = state.settings;
  const slow = s.delay_ms + s.jitter_ms + 50;
  const off = w - items.length * (cell + gap) + gap;
  items.forEach((p, i) => {
    ctx.fillStyle = p.r === null ? css("--loss") : p.r > slow ? css("--warn") : css("--ok");
    ctx.globalAlpha = p.r === null ? 1 : 0.85;
    ctx.fillRect(off + i * (cell + gap), 2, cell, h - 4);
  });
  ctx.globalAlpha = 1;
}

function frame() { drawChart(); requestAnimationFrame(frame); }

// ---------------------------------------------------------------- throughput
let tpKey = "";
function renderThroughput() {
  const tp = state.throughput;
  const st = $("tp-status");
  st.classList.toggle("run", tp.running);
  st.textContent = tp.running ? `Running ${tp.phase === "tcp" ? "TCP transfer" : "UDP blast"}…` : "";
  $("btn-tp").disabled = tp.running;
  const key = JSON.stringify(tp.results.map((r) => r.t));
  if (key === tpKey) return;
  tpKey = key;
  if (!tp.results.length) return;
  const meter = (pct, color) => `<span class="meter"><i style="width:${Math.max(0, Math.min(100, pct))}%;background:var(${color})"></i></span>`;
  $("tp-body").innerHTML = tp.results.map((r, i) => {
    const t = r.tcp, u = r.udp;
    return `<tr class="grp"><td colspan="5">${i === 0 ? "Latest" : "Earlier"}: ${r.size_mb} MB</td></tr>
      <tr><td class="t-tcp">TCP</td><td>${fmt(t.mbps, 0)} Mbit/s</td><td>${fmt(t.delivered_pct, 2)}%${meter(t.delivered_pct, "--tcp")}</td>
        <td>${fmtInt(t.received_packets)} / ${fmtInt(t.packets)}</td><td>${fmt(t.seconds * 1000, 0)} ms</td></tr>
      <tr><td class="t-udp">UDP</td><td>${fmt(u.mbps, 0)} Mbit/s</td><td>${fmt(u.delivered_pct, 2)}%${meter(u.delivered_pct, "--udp")}</td>
        <td>${fmtInt(u.received_packets)} / ${fmtInt(u.packets)}</td><td>${fmt(u.seconds * 1000, 0)} ms</td></tr>`;
  }).join("");
}

// ---------------------------------------------------------------- anatomy
function renderAnatomy() {
  const a = state && state.anatomy[anatProto];
  if (!a) return;
  const payload = Number(a.fields.find((f) => f.name === "payload").value.split(" ")[0]);
  const tcp = anatProto === "tcp";
  const parts = [
    ["ip", "IPv4 20", 20],
    ["l4", tcp ? "TCP 20+" : "UDP 8", tcp ? 20 : 8],
    ...(tcp ? [["len", "len 2", 2]] : []),
    ["app", "app 20", 20],
    ["pl", `payload ${payload}`, payload],
  ];
  const total = parts.reduce((s, p) => s + p[2], 0);
  const el = $("layers");
  el.style.setProperty("--c", css(tcp ? "--tcp" : "--udp"));
  el.innerHTML = parts.map(([c, label, n]) =>
    `<div class="${c}" style="flex:${Math.max(n, 12)} 1 0" title="${label} bytes">${label}</div>`).join("");
  $("fields").innerHTML = a.fields.map((f) =>
    `<tr><td>${f.name}</td><td>${f.bytes}</td><td>${f.value}</td></tr>`).join("");
  const overhead = total - payload;
  $("anat-note").textContent = tcp
    ? `${total} bytes on the wire per probe, ${overhead} of them headers. TCP needs the 2-byte length prefix because it is a byte stream with no message boundaries, and the receiver also sends ACK segments back.`
    : `${total} bytes on the wire per probe, ${overhead} of them headers. The datagram boundary is the message boundary, so no length prefix is needed. UDP's 8-byte header is just ports, length and checksum.`;
}

// ---------------------------------------------------------------- events
function renderEvents() {
  const list = events.filter((e) => logFilter === "all" || e.proto === logFilter).slice(-200).reverse();
  $("events").innerHTML = list.map((e) =>
    `<li class="${e.level}"><span class="t">${e.t.toFixed(1)}s</span><span class="p ${e.proto}">${e.proto}</span><span class="m">${escapeHtml(e.msg)}</span></li>`).join("");
}
function escapeHtml(s) { return s.replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c])); }

// ---------------------------------------------------------------- boot
setupControls();
connect();
requestAnimationFrame(frame);
