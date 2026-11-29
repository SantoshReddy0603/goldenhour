const $ = (id) => document.getElementById(id);
const PRESETS = {
  crash: { peak_g: 6, speed_before: 60, speed_after: 10, night: false, people: 3 },
  rollover: { peak_g: 3, speed_before: 55, speed_after: 20, night: false, people: 3 },
  pothole: { peak_g: 4.4, speed_before: 38, speed_after: 37, night: false, people: 3 },
  brake: { peak_g: 0.7, speed_before: 50, speed_after: 10, night: false, people: 3 },
  accidental: { peak_g: 1, speed_before: 28, speed_after: 28, night: false, people: 38 },
  panic_off_route: { peak_g: 1, speed_before: 60, speed_after: 0, night: true, people: 38 },
  panic_night: { peak_g: 1, speed_before: 40, speed_after: 40, night: true, people: 38 },
};
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const ms = (v) => (v == null ? "-" : v + " ms");

function preset() {
  const p = PRESETS[$("event").value];
  for (const k of ["peak_g", "speed_before", "speed_after", "people"]) $(k).value = p[k];
  $("night").checked = p.night;
}

function body() {
  return {
    event: $("event").value,
    peak_g: parseFloat($("peak_g").value),
    speed_before: parseFloat($("speed_before").value),
    speed_after: parseFloat($("speed_after").value),
    night: $("night").checked,
    people: parseInt($("people").value, 10),
  };
}

function show(r) {
  const g = r.goldenhour, n = r.naive;
  $("empty").hidden = true;
  $("out").hidden = false;
  $("n-v").innerHTML = `<span class="${n.ambulance ? "red" : "grey"}">${esc(n.verdict)}</span>`;
  $("n-r").textContent = "Rule: " + n.rule + ".";
  const col = g.severity === "critical" ? "red" : g.severity === "review" ? "amber" : g.incident ? "green" : "grey";
  $("g-v").innerHTML = `<span class="${col}">${esc(g.verdict)}</span>`;
  const rows = [["Incident", g.incident ? esc(g.type) : "no"]];
  if (g.incident) rows.push(["Severity", esc(g.severity)], ["Confidence", g.confidence.toFixed(2)]);
  rows.push(["Ambulance", g.ambulance ? `<span class="red">dispatched</span> (${esc(g.ambulance_id)}, ETA ${Math.round(g.eta_s / 60)} min)` : "not sent"]);
  if (g.hospital) rows.push(["Hospital", esc(g.hospital)]);
  $("g-d").innerHTML = rows.map(([a, b]) => `<dt>${a}</dt><dd>${b}</dd>`).join("");
  $("g-why").innerHTML = "<b style='font-size:12px;color:var(--mute);margin-left:-18px;list-style:none;display:block'>WHY</b>" +
    g.reasons.map((x) => `<li>${esc(x)}</li>`).join("");
  const steps = [["Impact", "0 ms"], ["Detected", g.incident ? ms(g.impact_to_detected_ms) : "no incident"], ["Dispatched", g.ambulance ? ms(g.impact_to_dispatched_ms) : "no ambulance"]];
  $("tl").innerHTML = steps.map(([a, b], i) => `<div class="step"><small>${a}</small><b class="${i === 2 && g.ambulance ? "red" : "cyan"}">${b}</b></div>`).join("");
  $("foot").textContent = `Timings are simulated packet time from the in-process run (packets arrive once a second, so a crash is detected and dispatched in the same tick). Wall time for the whole run: ${r.compute_ms} ms. ${r.mode} mode, nothing sent to Kafka.`;
}

async function run() {
  $("run").disabled = true;
  $("msg").textContent = "";
  try {
    const res = await fetch("/api/try", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body()) });
    if (!res.ok) {
      const e = await res.json().catch(() => ({}));
      throw new Error(typeof e.detail === "string" ? e.detail : "check the values (HTTP " + res.status + ")");
    }
    show(await res.json());
  } catch (e) {
    $("msg").textContent = "Could not run: " + e.message;
  } finally {
    $("run").disabled = false;
  }
}

$("event").onchange = preset;
$("run").onclick = run;
preset();
