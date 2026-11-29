"use strict";
const BASELINE_MIN = 30; // midpoint of the 25-35 min highway response estimate
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

const veh = new Map(); // id -> vehicle row
const vMarkers = new Map();
const incs = new Map();
const first = new Map(); // incident id -> {ts, eta, rx} of the first dispatch order
const reassign = new Map(); // incident id -> {ts, eta} of the order that replaced a stalled ambulance
const briefs = {};
const iMarkers = new Map();
const lines = new Map();
let places = { hospitals: [], black_spots: [] };
let filtered = [];
let mode = "";
let knownCards = new Set();
let lastFeed = "";

/* ---------- map ---------- */
const map = L.map("map", { zoomControl: true, zoomSnap: 0.5 }).setView([12.92, 77.60], 12);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 18,
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
}).addTo(map);

const SVG = {
  bus: '<svg viewBox="0 0 24 24"><rect x="5" y="2" width="14" height="20" rx="3" fill="#3b82f6" stroke="#cfe3ff"/><rect x="7" y="4" width="10" height="5" fill="#dbeafe"/></svg>',
  truck: '<svg viewBox="0 0 24 24"><rect x="6" y="1.5" width="12" height="7" rx="2" fill="#f59e0b" stroke="#fde68a"/><rect x="5" y="10" width="14" height="12" rx="1" fill="#b45309" stroke="#fde68a"/></svg>',
  cab: '<svg viewBox="0 0 24 24"><rect x="7" y="3" width="10" height="18" rx="4" fill="#facc15" stroke="#fef9c3"/><rect x="9" y="8" width="6" height="5" fill="#a16207"/></svg>',
  ambulance: '<svg viewBox="0 0 24 24"><rect x="3" y="3" width="18" height="18" rx="4" fill="#fff" stroke="#9aa5b1"/><path d="M10 6h4v4h4v4h-4v4h-4v-4H6v-4h4z" fill="#e11d2e"/></svg>',
};

function vehIcon(v) {
  const amb = v.type === "ambulance";
  const cls = ["veh", amb ? "amb" : "", v.busy ? "busy" : "", v.harsh ? "harsh" : ""].join(" ");
  const rot = amb ? 0 : v.hdg || 0;
  const ring = amb || v.harsh ? '<span class="ring"></span>' : "";
  const sz = amb ? 34 : 26;
  return L.divIcon({
    className: cls,
    iconSize: [sz, sz],
    html: `${ring}<div style="transform:rotate(${rot}deg);width:100%;height:100%">${SVG[v.type] || SVG.cab}</div>`,
  });
}

const spots = new Map(); // black spot id -> circle
function drawPlaces() {
  places.black_spots.forEach((b) => {
    const c = L.circle([b.lat, b.lon], { radius: b.radius_m, color: "#ff4d4f", weight: 1.5, dashArray: "6 5", fillColor: "#ff4d4f", fillOpacity: 0.12 })
      .bindTooltip(`Black spot ${esc(b.id)}: ${esc(b.name)}`)
      .addTo(map);
    // fixed-size ring so the coverage colour stays visible at city zoom
    const ring = L.circleMarker([b.lat, b.lon], { radius: 15, color: "#ff4d4f", weight: 4, fill: true, fillOpacity: 0.2 }).addTo(map);
    spots.set(b.id, [c, ring]);
  });
  places.hospitals.forEach((h) => {
    L.marker([h.lat, h.lon], {
      icon: L.divIcon({ className: "", iconSize: [26, 26], html: `<div class="hosp ${h.trauma ? "" : "no"}">H</div>` }),
    })
      .bindTooltip(`${esc(h.name)}${h.trauma ? ", trauma" : ""}`)
      .addTo(map);
  });
}

/* ---------- golden-hour coverage: nearest free ambulance per black spot ---------- */
// Same ETA model as Dispatcher._emit (pipeline/gh/dispatcher.py): straight line x ROAD_FACTOR 1.4 at AVG_KMPH 35.
const haversineM = (a1, o1, a2, o2) => {
  const r = Math.PI / 180, h = Math.sin(((a2 - a1) * r) / 2) ** 2 + Math.cos(a1 * r) * Math.cos(a2 * r) * Math.sin(((o2 - o1) * r) / 2) ** 2;
  return 2 * 6371000 * Math.asin(Math.sqrt(h));
};
const etaMin = (a, b) => (haversineM(a.lat, a.lon, b.lat, b.lon) * 1.4) / 1000 / 35 * 60;
function renderCoverage() {
  const free = [...veh.values()].filter((v) => v.type === "ambulance" && !v.busy);
  let ok = 0;
  places.black_spots.forEach((b) => {
    const layers = spots.get(b.id);
    if (!layers) return;
    let best = null;
    free.forEach((a) => {
      const m = etaMin(a, b);
      if (!best || m < best.m) best = { id: a.id, m };
    });
    const col = !best ? "#ff4d4f" : best.m <= 10 ? "#3ddc84" : best.m <= 20 ? "#f5a524" : "#ff4d4f";
    if (best && best.m <= 10) ok++;
    const tip = `Black spot ${esc(b.id)} ${esc(b.name)}: ${best ? `nearest free ambulance ${esc(best.id)}, about ${Math.ceil(best.m)} min` : "no free ambulance"}`;
    layers.forEach((l) => {
      l.setStyle({ color: col, fillColor: col });
      l.getTooltip() ? l.setTooltipContent(tip) : l.bindTooltip(tip);
    });
  });
  $("k-cov").textContent = places.black_spots.length ? `${ok} / ${places.black_spots.length}` : "-";
}

function updateVehicle(v) {
  veh.set(v.id, v);
  const key = [v.type, v.busy, v.harsh, Math.round((v.hdg || 0) / 20)].join("|");
  let m = vMarkers.get(v.id);
  if (!m) {
    m = L.marker([v.lat, v.lon], { icon: vehIcon(v), zIndexOffset: v.type === "ambulance" ? 800 : 0 }).bindTooltip(`${esc(v.id)} (${esc(v.type)})`);
    m.addTo(map);
    vMarkers.set(v.id, m);
  } else {
    m.setLatLng([v.lat, v.lon]);
  }
  if (m._key !== key) {
    m.setIcon(vehIcon(v));
    m._key = key;
  }
}

function incIcon(i) {
  return L.divIcon({ className: "", iconSize: [30, 30], html: `<div class="inc ${i.severity}"><i></i><em></em></div>` });
}

function drawIncidentMarker(i) {
  let m = iMarkers.get(i.incident_id);
  if (i.op === "dismissed") {
    if (m) map.removeLayer(m), iMarkers.delete(i.incident_id);
    return;
  }
  if (!m) {
    m = L.marker([i.lat, i.lon], { icon: incIcon(i), zIndexOffset: 1000 });
    m.addTo(map);
    iMarkers.set(i.incident_id, m);
  } else {
    m.setIcon(incIcon(i));
  }
  m.bindTooltip(`${esc(i.type)} ${esc(i.vehicle_id)} ${Math.round(i.confidence * 100)}%`);
}

const ACTIVE = ["assigned", "enroute", "reassigned"];
function etaLeft(id) {
  const o = incs.get(id)?.order;
  if (!o || o.eta_s == null) return 0;
  const rx = o._rx || Date.now();
  return Math.max(0, o.eta_s - (Date.now() - rx) / 1000);
}
const etaTxt = (s) => (s >= 60 ? `ETA ${Math.ceil(s / 60)} min` : `ETA ${Math.ceil(s)} s`);

function drawLines() {
  incs.forEach((i, id) => {
    const o = i.order;
    const live = o && ACTIVE.includes(o.status) && i.op !== "dismissed";
    let l = lines.get(id);
    if (!live) {
      if (l) l.forEach((x) => map.removeLayer(x)), lines.delete(id);
      return;
    }
    const a = veh.get(o.ambulance_id);
    if (!a) return;
    const eta = etaTxt(etaLeft(id));
    if (!l) {
      const route = L.polyline([], { color: "#22d3ee", weight: 3, dashArray: "8 6" }).addTo(map);
      const hosp = o.hospital ? L.polyline([[i.lat, i.lon], [o.hospital.lat, o.hospital.lon]], { color: "#6b7a8c", weight: 2, dashArray: "2 6" }).addTo(map) : null;
      l = [route, hosp].filter(Boolean);
      lines.set(id, l);
    }
    l[0].setLatLngs([[a.lat, a.lon], [i.lat, i.lon]]);
    l[0].unbindTooltip().bindTooltip(`${esc(o.ambulance_id)}  ${eta}`, { permanent: true, direction: "center", className: "eta" });
  });
}

/* ---------- incidents ---------- */
function noteOrder(i) {
  const o = i.order;
  if (!o) return;
  if (o._rx === undefined) {
    const prev = incs.get(i.incident_id)?.order;
    o._rx = prev && prev.eta_s === o.eta_s && prev.status === o.status ? prev._rx : Date.now();
  }
  if (o.status === "reassigned") reassign.set(i.incident_id, { ts: o.dispatched_ts, eta: o.eta_s });
  if (!first.has(i.incident_id) && o.status !== "callback" && o.status !== "no_unit" && o.status !== "closed") first.set(i.incident_id, { ts: o.dispatched_ts, eta: o.eta_s });
}

let voiceOn = false;
const spoken = new Set();
$("voice").addEventListener("click", () => {
  voiceOn = !voiceOn && "speechSynthesis" in window;
  $("voice").textContent = voiceOn ? "Voice on" : "Voice off";
  $("voice").classList.toggle("live", voiceOn);
  if (!voiceOn) speechSynthesis.cancel();
});
function announce(i) {
  if (!voiceOn || i.severity !== "critical" || spoken.has(i.incident_id)) return;
  spoken.add(i.incident_id);
  const what = i.type === "panic" ? "panic alert" : i.type || "incident";
  const where = i.zone ? ` at ${i.zone}` : "";
  const people = i.occupants_est ? `, about ${i.occupants_est} on board` : "";
  speechSynthesis.speak(new SpeechSynthesisUtterance(`Critical ${what}, ${i.vehicle_type || "vehicle"} ${i.vehicle_id}${where}${people}.`));
}

function upsertIncident(i) {
  announce(i);
  noteOrder(i);
  incs.set(i.incident_id, i);
  drawIncidentMarker(i);
}

const fmtDelta = (ms) => (ms < 1000 ? `+${Math.round(ms)} ms` : `+${(ms / 1000).toFixed(1)} s`);
function timeline(i) {
  const t = i.timeline || {};
  const f = first.get(i.incident_id);
  const impact = i.type === "panic" ? "press" : "impact";
  const steps = [
    { k: impact, ts: t.impact_ts },
    { k: "detected", ts: t.detected_ts },
    { k: "confirmed", ts: t.confirmed_ts },
    { k: "dispatched", ts: f && f.ts },
  ];
  const done = steps.filter((s) => s.ts).sort((a, b) => a.ts - b.ts);
  const rest = steps.filter((s) => !s.ts);
  let prev = null;
  return (
    '<div class="tl">' +
    done.concat(rest)
      .map((s) => {
        if (!s.ts) return `<div class="step"><span>${s.k}</span><b>-</b></div>`;
        const d = prev === null ? "t0" : fmtDelta(s.ts - prev);
        prev = s.ts;
        return `<div class="step done"><span>${s.k}</span><b>${d}</b></div>`;
      })
      .join("") +
    "</div>"
  );
}

/* minutes saved vs the phone-call baseline: baseline minus (impact to dispatch + ambulance ETA at that dispatch);
   after a reassignment the replacement order counts, so a stalled ambulance does not inflate the saving */
function savedMin(i) {
  const f = reassign.get(i.incident_id) || first.get(i.incident_id);
  const imp = (i.timeline || {}).impact_ts;
  if (!f || !f.ts || !imp) return 0;
  return Math.max(0, BASELINE_MIN - ((f.ts - imp) / 1000 + (f.eta || 0)) / 60);
}

function statusLine(i) {
  const o = i.order;
  if (i.op === "dismissed") return '<div class="status mute">dismissed by operator</div>';
  if (i.severity === "false_alarm") return '<div class="status mute">filtered: callback only</div>';
  if (!o || o.status === "callback")
    return i.severity === "review" ? '<div class="status">waiting for operator decision</div>' : '<div class="status mute">dispatching...</div>';
  if (o.status === "no_unit") return '<div class="status">no ambulance available, retrying</div>';
  if (o.status === "closed") return `<div class="status mute">closed: ${esc(o.ambulance_id)} did not reach the scene, unit released</div>`;
  const h = o.hospital ? ` to ${esc(o.hospital.name)}` : "";
  const prev = o.prev_ambulances || [];
  const re = prev.length
    ? `<div class="reassigned"><span class="tag">REASSIGNED (ambulance stalled)</span> ${esc(prev[prev.length - 1])} &rarr; <b>${esc(o.ambulance_id)}</b></div>`
    : "";
  const sv = savedMin(i);
  const saved = sv > 0 ? `<div class="saved">Saves about ${Math.round(sv)} min vs a ${BASELINE_MIN} min phone-call response</div>` : "";
  const pol = o.police_unit ? `, police ${esc(o.police_unit)}` : "";
  const state = o.status === "arrived" ? "arrived on scene" : `<span class="etal" data-id="${esc(i.incident_id)}">${etaTxt(etaLeft(i.incident_id))}</span>`;
  return `<div class="status"><b>${esc(o.ambulance_id)}</b>${h}${pol}, ${state}</div>${re}${saved}`;
}

function card(i) {
  const approved = i.op === "approved" ? '<div class="status"><b>approved by operator</b></div>' : "";
  const btn =
    i.severity === "review" && !i.op
      ? `<div class="actions"><button class="btn-ok" data-a="approve" data-id="${esc(i.incident_id)}">Approve dispatch</button><button class="btn-no" data-a="dismiss" data-id="${esc(i.incident_id)}">Dismiss</button></div>`
      : "";
  const sev = i.severity === "false_alarm" ? "false alarm" : i.severity;
  const t = new Date((i.timeline || {}).detected_ts || Date.now()).toLocaleTimeString();
  return `<div class="card ${i.severity} ${knownCards.has(i.incident_id) ? "" : "new"}" data-id="${esc(i.incident_id)}">
    <div class="row"><span><span class="badge">${sev}</span> <span class="title">${esc((i.type || "").replace(/^./, (c) => c.toUpperCase()).replace("_", " "))} ${esc(i.vehicle_id)}</span></span><span class="conf">${Math.round((i.confidence || 0) * 100)}%</span></div>
    <div class="mute">${esc(i.vehicle_type)}${i.zone ? " in black spot " + esc(i.zone) : ""} at ${t}${i.occupants_est ? ", about " + i.occupants_est + " on board" : ""}</div>
    <div class="why">${(i.reasons || []).map((r) => `<span>${esc(r).replace(" -&gt; ", " → ")}</span>`).join("")}</div>
    ${timeline(i)}${statusLine(i)}${approved}${btn}</div>`;
}

const detected = (i) => (i.timeline || {}).detected_ts || 0;
function renderFeed() {
  const list = [...incs.values()].sort((a, b) => detected(b) - detected(a));
  let html = list.map(card).join("");
  if (filtered.length)
    html += filtered.map((f) => `<div class="filt">Ignored ${esc(f.vehicle_id)}: ${esc(f.text)}</div>`).join("");
  const out = html || '<div class="empty">No incidents. Fleet is moving normally.</div>';
  if (out !== lastFeed) $("feed").innerHTML = out;
  lastFeed = out;
  list.forEach((i) => knownCards.add(i.incident_id));
}

function renderBriefs() {
  const list = [...incs.values()].filter((i) => i.order && i.order.status !== "callback" && i.order.status !== "no_unit" && i.order.status !== "closed" && briefs[i.incident_id]).sort((a, b) => detected(b) - detected(a));
  $("briefs").innerHTML =
    list
      .map((i) => {
        const o = i.order;
        return `<div class="brief"><div class="row"><span class="hn">${esc(o.hospital ? o.hospital.name : "Hospital")}</span><span class="mute">${esc(i.incident_id.split("-").slice(0, 2).join("-"))}</span></div>
        <pre>${esc(briefs[i.incident_id])}</pre><div class="mute">Notified: ${(o.notify || []).map(esc).join(", ")}</div></div>`;
      })
      .join("") || '<div class="empty">Briefs appear when an ambulance is dispatched.</div>';
}

/* ---------- KPIs ---------- */
function renderKpis() {
  const dayStart = new Date().setHours(0, 0, 0, 0);
  let n = 0, fa = 0, saved = 0;
  const secs = [];
  incs.forEach((i) => {
    if (detected(i) < dayStart) return;
    if (i.severity === "false_alarm") fa++;
    else n++;
  });
  first.forEach((f, id) => {
    const i = incs.get(id);
    const imp = i && (i.timeline || {}).impact_ts;
    if (!imp || !f.ts) return;
    const s = (f.ts - imp) / 1000;
    secs.push(s);
    saved += savedMin(i);
  });
  secs.sort((a, b) => a - b);
  const med = secs.length ? (secs.length % 2 ? secs[(secs.length - 1) / 2] : (secs[secs.length / 2 - 1] + secs[secs.length / 2]) / 2) : null;
  const ambs = [...veh.values()].filter((v) => v.type === "ambulance");
  const busy = ambs.filter((v) => v.busy).length;
  $("k-med").textContent = med === null ? "-" : med.toFixed(1) + " s";
  $("k-inc").textContent = n;
  $("k-fa").textContent = fa;
  $("k-amb").textContent = ambs.length ? `${ambs.length - busy} / ${busy}` : "-";
  $("k-saved").textContent = Math.round(saved) + " min";
  $("k-veh").textContent = veh.size;
}

/* ---------- history ---------- */
async function loadHistory() {
  const rows = STATIC
    ? [...incs.values()].sort((a, b) => detected(b) - detected(a))
    : await (await fetch("/api/history?limit=100")).json();
  const body = rows
    .map((i) => {
      const o = i.order;
      const out = i.severity === "false_alarm" ? "callback" : o && o.ambulance_id ? o.ambulance_id : i.op || "-";
      return `<tr><td>${new Date(detected(i)).toLocaleString()}</td><td>${esc(i.type)}</td><td>${esc(i.vehicle_id)}</td><td>${esc(i.severity)}</td><td>${esc(out)}</td></tr>`;
    })
    .join("");
  $("hist").innerHTML = `<table class="hist"><tr><th>Time</th><th>Type</th><th>Vehicle</th><th>Severity</th><th>Outcome</th></tr>${body}</table>`;
}

$("t-live").onclick = () => tab("feed");
$("t-hist").onclick = () => tab("hist");
$("t-raw").onclick = () => tab("raw");
let rawTimer = null;
function tab(which) {
  $("t-live").classList.toggle("on", which === "feed");
  $("t-hist").classList.toggle("on", which === "hist");
  $("t-raw").classList.toggle("on", which === "raw");
  for (const id of ["feed", "hist", "raw"]) $(id).hidden = id !== which;
  if (which === "hist") loadHistory();
  clearInterval(rawTimer);
  if (which === "raw") { loadStream(); rawTimer = setInterval(loadStream, 2000); }
}
/* stream inspector: the newest message on each topic, so the Kafka payloads behind the map are visible */
const RAW_KEYS = ["severity", "type", "status", "incident_id", "ambulance_id", "eta_s", "peak_g", "occupants_est", "panic"];
async function loadStream() {
  if (STATIC) { $("raw").innerHTML = '<p class="muted">Needs the backend: run the dashboard to see topic messages.</p>'; return; }
  const r = await fetch("/api/stream").catch(() => null);
  if (!r || !r.ok) return;
  const d = await r.json();
  const now = Date.now();
  $("raw").innerHTML = Object.entries(d).map(([topic, e]) => {
    const json = esc(JSON.stringify(e.msg, null, 1)).replace(new RegExp(`(&quot;(?:${RAW_KEYS.join("|")})&quot;)`, "g"), "<mark>$1</mark>");
    return `<div class="rawt"><b>${esc(topic)}</b><small>${Math.max(0, Math.round((now - e.seen_ms) / 1000))} s ago</small><pre>${json}</pre></div>`;
  }).join("") || '<p class="muted">No messages yet.</p>';
}

$("feed").addEventListener("click", async (e) => {
  const b = e.target.closest("button[data-a]");
  if (b) {
    e.stopPropagation();
    if (STATIC) return flash("offline recording: operator actions need the backend");
    await fetch("/api/operator", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ action: b.dataset.a, incident_id: b.dataset.id }) });
    return;
  }
  const c = e.target.closest(".card");
  const i = c && incs.get(c.dataset.id);
  if (i) map.flyTo([i.lat, i.lon], 14, { duration: 0.8 });
});

/* ---------- demo scenarios ---------- */
$("demo").addEventListener("click", async (e) => {
  const b = e.target.closest("button[data-s]");
  if (!b) return;
  if (STATIC) return seekStatic(b.dataset.s);
  const r = await fetch("/api/scenario", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: b.dataset.s }) });
  const j = await r.json().catch(() => ({}));
  flash(!r.ok ? j.detail || "failed" : j.mode === "live" ? `running (${j.seconds} s)` : "jumped in replay");
});
$("mode").addEventListener("click", async () => {
  if (mode === "live") return;
  if (STATIC) return seekStatic("s1");
  const r = await fetch("/api/scenario", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: "s1" }) });
  flash(r.ok ? "replay restarted from S1" : "restart failed");
});
function flash(t) {
  $("demo-msg").textContent = t;
  setTimeout(() => ($("demo-msg").textContent = ""), 6000);
}

/* ---------- offline scorecard (scripts/scorecard.py) ---------- */
fetch("scorecard.json")
  .then((r) => (r.ok ? r.json() : null))
  .catch(() => loadStatic().then((d) => d.scorecard))
  .then((m) => {
    if (!m) return;
    $("score").textContent = `Scorecard: precision ${m.precision.toFixed(2)} · recall ${m.recall.toFixed(2)} · false alarms suppressed ${Math.round(m.false_alarm_suppression * 100)}%`;
    $("score").title = `Offline test, ${m.events} real events vs simulator truth: precision ${m.precision.toFixed(2)}, recall ${m.recall.toFixed(2)}, false alarms suppressed ${Math.round(m.false_alarm_suppression * 100)}%, background incidents ${m.background_incidents}, pipeline compute p95 ${Math.round(m.compute_ms_p95)} ms`;
  })
  .catch(() => {});

/* ---------- naive rule vs pipeline on the held-out stream (scripts/holdout.py --dashboard) ---------- */
if (window.HOLDOUT) {
  const h = window.HOLDOUT;
  $("naive").textContent = `Naive g>4 rule: ${h.naive_false} false ambulances · GoldenHour: ${h.false}`;
  $("naive").title = `${h.runs} unseen seeds, same packets. Naive rule (ambulance on any packet over 4 g or any panic press): ${h.naive_crash}/${h.crash_total} crashes, ${h.naive_panic}/${h.panic_total} panics, ${h.naive_false} false ambulances. GoldenHour: ${h.crash}/${h.crash_total} crashes, ${h.panic}/${h.panic_total} panics, ${h.false} false ambulances.`;
  $("k-fa").parentElement.dataset.tip += ` On the held-out stream a naive g>4 rule sends ${h.naive_false} false ambulances; GoldenHour sends ${h.false}.`;
}

/* ---------- pipeline health ---------- */
// the five topics written on Condense, in flow order, with the node that writes each
const CORE = [
  ["telemetry.raw", "gh-simulator"], ["telemetry.clean", "gh-normalizer"], ["telemetry.enriched", "gh-detector"],
  ["incidents.candidates", "gh-detector"], ["dispatch.orders", "gh-dispatcher"],
];
const OPTIONAL = ["geofence.events", "alerts.stillness", "incidents.critical", "incidents.review", "hotspots"];
const SPARK_N = 60;
const spark = Object.fromEntries(CORE.map(([t]) => [t, []]));
$("health").innerHTML =
  `<div class="flow-title"><b>Condense pipeline</b><small>msgs/s, last 60 s</small></div>` +
  CORE.map(([t, who], k) => `${k ? '<i class="arrow">→</i>' : ""}<div class="stage" id="h-${t}">
    <div class="st-top"><label>${t}</label><span class="st-val">-</span></div>
    <div class="spk"><svg class="spark" viewBox="0 0 ${SPARK_N - 1} 20" preserveAspectRatio="none"><path class="area"/><path class="line"/></svg></div>
    <small>${who}<span class="st-lag"></span></small></div>`).join("") +
  `<div class="stage opt" id="h-opt" data-href="pipeline.html"><div class="st-top"><label>Optional</label><span class="st-val">-</span></div><small>5 prebuilt-node topics</small></div>`;
$("health").addEventListener("click", (e) => {
  const st = e.target.closest(".stage");
  if (st) window.open(st.dataset.href || "pipeline.html#" + st.id.slice(2), "_blank");
});
function drawSpark(t) {
  const pts = spark[t], el = $("h-" + t);
  if (pts.length < 2) return;
  const max = Math.max(1, ...pts), off = SPARK_N - pts.length;
  const xy = pts.map((v, k) => `${off + k},${(19 - (v / max) * 17).toFixed(1)}`);
  el.querySelector(".line").setAttribute("d", "M" + xy.join("L"));
  el.querySelector(".area").setAttribute("d", `M${off},20L` + xy.join("L") + `L${SPARK_N - 1},20Z`);
}
function renderHealth(m) {
  CORE.forEach(([s]) => {
    const st = m.stages[s];
    if (!st) return;
    const el = $("h-" + s);
    const lag = st.lag_ms === null ? "" : st.lag_ms < 1000 ? `${Math.round(st.lag_ms)} ms lag` : `${(st.lag_ms / 1000).toFixed(1)} s lag`;
    const seen = st.age_s === null ? "never" : st.age_s < 2 ? "live" : Math.round(st.age_s) + " s ago";
    el.querySelector(".st-val").textContent = `${st.rate}/s`;
    el.querySelector(".st-lag").textContent = lag ? " · " + lag : "";
    el.classList.toggle("ok", st.age_s !== null && st.age_s < 5);
    el.classList.toggle("idle", st.age_s !== null && st.age_s >= 5);
    el.title = `${s}: rate over 10 s, median lag now minus event time. Last message: ${seen}`;
    spark[s].push(Number(st.rate) || 0);
    if (spark[s].length > SPARK_N) spark[s].shift();
    drawSpark(s);
  });
  const active = OPTIONAL.filter((t) => m.stages[t] && m.stages[t].age_s !== null && m.stages[t].age_s < 5);
  const opt = $("h-opt");
  opt.querySelector(".st-val").textContent = `${active.length} of ${OPTIONAL.length} active`;
  opt.title = OPTIONAL.map((t) => `${t}: ${m.stages[t] ? m.stages[t].rate + "/s" : "-"}`).join("\n");
}

/* ---------- socket ---------- */
let rafPending = false;
function refresh() {
  if (rafPending) return;
  rafPending = true;
  requestAnimationFrame(() => {
    rafPending = false;
    renderFeed();
    renderBriefs();
    renderKpis();
    drawLines();
  });
}

function onMessage(m) {
    if (m.t === "snap") {
      m.vehicles.forEach(updateVehicle);
      incs.clear();
      iMarkers.forEach((x) => map.removeLayer(x));
      iMarkers.clear();
      lines.forEach((l) => l.forEach((x) => map.removeLayer(x)));
      lines.clear();
      first.clear();
      m.incidents.forEach(upsertIncident);
      Object.assign(briefs, m.briefs);
      filtered = m.filtered;
      mode = STATIC ? "offline recording" : m.mode;
      $("mode").textContent = mode;
      $("demo-label").textContent = m.mode === "live" ? "Run scenario" : "Jump to scenario";
      $("mode").className = "pill " + (m.mode === "live" ? "live" : "replay");
      $("mode").textContent = m.mode === "live" ? mode : mode + " \u21ba";
      $("mode").title = m.mode === "live" ? "Reading the live Condense topics" : "Replay of recorded topic messages. Click to restart from S1.";
    } else if (m.t === "veh") {
      m.v.forEach(updateVehicle);
    } else if (m.t === "inc") {
      upsertIncident(m.inc);
      if (m.brief) briefs[m.inc.incident_id] = m.brief;
    } else if (m.t === "filt") {
      filtered.unshift(m.ev);
    } else if (m.t === "health") {
      renderHealth(m);
      $("mode").textContent = m.kafka === "reconnecting" ? "kafka reconnecting" : mode;
    }
    refresh();
}

let everOpened = false;
let socket = null;
let reconnectDelay = 1000;
let reconnectTimer = null;
function connect() {
  if (location.protocol === "file:") return loadStatic().then(playStatic);
  if (socket && (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING)) return;
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  socket = ws;
  ws.onopen = () => {
    everOpened = true;
    stopStatic();
    reconnectDelay = 1000;
    if (reconnectTimer !== null) clearTimeout(reconnectTimer);
    reconnectTimer = null;
  };
  ws.onmessage = (ev) => {
    try {
      onMessage(JSON.parse(ev.data));
    } catch (err) {
      console.warn("Ignoring malformed dashboard WebSocket message", err);
    }
  };
  ws.onerror = () => ws.close();
  ws.onclose = () => {
    if (socket === ws) socket = null;
    // no backend behind this page at all (static host): play the bundled recording instead
    if (!everOpened) return loadStatic().then((rec) => {
      if (!socket || socket.readyState !== WebSocket.OPEN) playStatic(rec);
    }, scheduleReconnect);
    $("mode").textContent = "reconnecting";
    scheduleReconnect();
  };
}
function scheduleReconnect() {
  if (reconnectTimer !== null) return;
  const delay = reconnectDelay;
  reconnectDelay = Math.min(reconnectDelay * 2, 30000);
  const jitter = Math.random() * Math.min(delay * 0.2, 1000);
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connect();
  }, delay + jitter);
}
window.addEventListener("online", () => {
  if (reconnectTimer !== null) clearTimeout(reconnectTimer);
  reconnectTimer = null;
  if (!socket || socket.readyState === WebSocket.CLOSED) connect();
});

/* ---------- offline recording (tools/make_static.py) for a page with no backend ---------- */
let STATIC = null;
let staticTimer = null;
function stopStatic() {
  if (staticTimer !== null) clearInterval(staticTimer);
  staticTimer = null;
  STATIC = null;
}
function loadStatic() {
  if (window.GH_STATIC) return Promise.resolve(window.GH_STATIC);
  return new Promise((ok, fail) => {
    const s = document.createElement("script");
    s.src = "replay_static.js";
    s.onload = () => (window.GH_STATIC ? ok(window.GH_STATIC) : fail());
    s.onerror = fail;
    document.head.appendChild(s);
  });
}
function playStatic(rec) {
  if (STATIC) return;
  STATIC = { rec, idx: 0, t0: 0 };
  const lo = rec.recorded_ms - 864e5, hi = rec.recorded_ms + 864e5;
  // timestamps in the recording are moved to now, so clocks, ages and ETAs read as live
  const shift = (v, d) =>
    typeof v === "number" ? (v > lo && v < hi ? v + d : v)
    : Array.isArray(v) ? v.map((x) => shift(x, d))
    : v && typeof v === "object" ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, shift(x, d)]))
    : v;
  seekStatic(null);
  staticTimer = setInterval(() => {
    const st = STATIC;
    if (!st) return;
    const msgs = st.rec.msgs, now = Date.now();
    while (st.idx < msgs.length && st.t0 + msgs[st.idx][0] <= now) onMessage(shift(msgs[st.idx++][1], st.t0 - st.rec.recorded_ms));
    if (st.idx >= msgs.length) {
      st.idx = 0;
      st.t0 = now + 3000;
    }
  }, 100);
}
function seekStatic(name) {
  const st = STATIC, msgs = st.rec.msgs;
  const at = name ? st.rec.seek[name] || 0 : 0;
  st.idx = Math.max(0, msgs.findIndex((x) => x[0] >= at));
  st.t0 = Date.now() - msgs[st.idx][0];
  if (name) flash("jumped in recording");
}

setInterval(() => {
  $("clock").textContent = new Date().toLocaleTimeString();
  renderCoverage();
  drawLines();
  document.querySelectorAll(".etal").forEach((e) => (e.textContent = etaTxt(etaLeft(e.dataset.id))));
}, 1000);

fetch("places.json")
  .then((r) => r.json())
  .catch(() => loadStatic().then((d) => d.places))
  .then((p) => {
    places = p;
    drawPlaces();
    const pts = [...places.black_spots, ...places.hospitals].map((x) => [x.lat, x.lon]);
    if (pts.length) map.fitBounds(pts, { padding: [24, 24] });
    renderCoverage();
  })
  .finally(connect);
