// Counterflow console: renders the gateway's snapshot of Condense output topics. No detection logic here.
//
// Everything that comes from Kafka (vehicle ids, states, reasons, messages) is untrusted. It is only ever written
// with textContent / text nodes, numbers pass num(), CSS classes come from allowlists, and popups are built
// from DOM nodes. Never use innerHTML, outerHTML, insertAdjacentHTML or document.write in this file.
const $ = (id) => document.getElementById(id);
const num = (x) => (typeof x === "number" && Number.isFinite(x) ? x : null);
const str = (x) => (x == null ? "" : String(x));
const words = (x) => str(x).replace(/_/g, " ");
const clamp = (x, lo, hi) => Math.max(lo, Math.min(hi, x));
const pad = (n) => String(n).padStart(2, "0");
const fmtT = (ms) => { const v = num(ms); if (v == null) return "–"; const d = new Date(v);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`; };
const km = (m) => { const v = num(m); return v == null ? "?" : (v / 1000).toFixed(1); };
const reduceMotion = () => typeof matchMedia === "function" && matchMedia("(prefers-reduced-motion: reduce)").matches;

const CW_NAME = { MYS: "Mysuru-bound", BLR: "Bengaluru-bound" };
const cwName = (cw) => CW_NAME[cw] || "Unknown carriageway";
const STATES = { SUSPECTED: "suspected", CONFIRMED: "confirmed", RESOLVED: "resolved", DISMISSED: "dismissed" };
const SEV = { CRITICAL: "critical", WARNING: "warning", ADVISORY: "advisory" };
const SEV_LABEL = { critical: "Critical", warning: "Warning", advisory: "Advisory" };
const sevOf = (x) => SEV[str(x).toUpperCase()] || "advisory";
const FLAGS = { ok: "Normal traffic", off: "Off the expressway, ignored", suspect: "Being checked",
  ww: "Confirmed wrong-way", critical: "Warned, critical", warning: "Warned", advisory: "Warned, advisory" };
const flagOf = (x) => (Object.prototype.hasOwnProperty.call(FLAGS, x) ? x : "ok");
// mirrors the CSS tokens; MapLibre paint properties cannot read CSS variables
const COLORS = { ok: "#6f8ca8", off: "#4a5a72", suspect: "#f0b43c", ww: "#ff4a4a", critical: "#ff6e3a",
  warning: "#f0b43c", advisory: "#8ea4c4", road: "#34507a", roadCase: "#070c15", led: "#ffb21e", text: "#e8eef7" };

function h(tag, cls, ...kids) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  for (const k of kids) if (k != null && k !== false) e.appendChild(typeof k === "object" ? k : document.createTextNode(String(k)));
  return e;
}
// fixed, trusted SVG shapes (no data ever goes into them)
const SHAPES = { critical: "M6 1l5 9H1z", warning: "M6 1l5 5-5 5-5-5z", advisory: "M6 1a5 5 0 1 0 0.01 0z" };
function svgPath(d, viewBox) {
  const NS = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(NS, "svg"), p = document.createElementNS(NS, "path");
  svg.setAttribute("viewBox", viewBox); svg.setAttribute("aria-hidden", "true");
  p.setAttribute("d", d);
  svg.appendChild(p);
  return [svg, p];
}
function shape(kind) {
  const [svg, p] = svgPath(SHAPES[kind] || SHAPES.advisory, "0 0 12 12");
  p.setAttribute("fill", "currentColor");
  return svg;
}

let road = null, map = null, mapReady = false, last = null, popup = null, selected = null;
let sse = "connecting", lastRecv = 0, incidentSig = "", incidentState = "", timelineSig = "", announced = "";
const vehicles = new Map();      // id -> [id, lat, lon, speed, cw, flag] from the latest snapshot
const targetRows = new Map();    // target id -> <li>
let gantryRows = null;           // gantry id -> {li, led, off}

// ---------- stream status ----------
function streamState(s, now) {
  if (sse === "error" || (lastRecv && now - lastRecv > 6000))
    return ["down", "Lost the gateway stream", "Reconnecting…"];
  if (!s) return ["connecting", "Connecting to gateway", ""];
  if (!s.connected) return ["down", "Gateway can't reach Kafka", "Retrying; figures below are frozen"];
  const age = num(s.stream_age_ms);
  if (age == null) return ["waiting", "Connected, waiting for output", "No pipeline output yet"];
  if (age >= 5000) return ["stale", "Pipeline output stale", `Last output ${Math.round(age / 1000)} s ago`];
  return ["live", "Receiving Condense output", `Last output ${(age / 1000).toFixed(1)} s ago`];
}
function renderStatus(s) {
  const [cls, label, detail] = streamState(s, Date.now());
  $("app").setAttribute("data-stream", cls);
  $("streamLabel").textContent = label;
  $("streamDetail").textContent = detail;
  const banner = $("staleBanner"), old = s && (cls === "stale" || cls === "down");
  banner.hidden = !old;
  if (old) banner.textContent = (cls === "stale" ? `No new pipeline output for ${detail.replace("Last output ", "").replace(" ago", "")}.`
    : `${label}.`) + " The map and figures show the last output received.";
  return cls;
}

// ---------- main render ----------
// `now` is the gateway's clock (snapshot.t), so retention uses t_recv, which the gateway stamps on the same clock.
// t_emit comes from a Condense container whose clock may be skewed against the gateway's.
function pickIncident(incs, now) {
  return incs.find((i) => i.state === "CONFIRMED") || incs.find((i) => i.state === "SUSPECTED")
    || incs.find((i) => i.state === "RESOLVED" && now - (num(i.t_recv) ?? num(i.t_emit) ?? 0) < 60000) || null;
}

function render(s) {
  const status = renderStatus(s);
  const st = s.stats || {};
  const rate = num((st.rates || {}).matched), p50 = num(st.p50_ms);
  $("kVeh").textContent = Array.isArray(s.vehicles) ? s.vehicles.length : "–";
  $("kRate").textContent = rate == null ? "0" : Math.round(rate);
  $("kLat").textContent = p50 == null ? "–" : Math.round(p50);
  $("kDis").textContent = num(st.dismissed_total) ?? "–";
  $("kOff").textContent = num(st.offroad_now) ?? "–";
  $("kDlq").textContent = num(st.dlq_total) ?? "–";

  const incs = Array.isArray(s.incidents) ? s.incidents : [];
  const inc = pickIncident(incs, num(s.t) || Date.now());
  renderIncident(inc, incs, status === "waiting" || (status === "down" && !s.connected && !incs.length) ? "waiting" : null);
  const targets = Array.isArray(s.targets) ? s.targets : [];
  renderTargets(inc && inc.state === "CONFIRMED" ? targets.filter((t) => t.incident_id === inc.incident_id) : [], inc);
  renderGantries(s.gantries && typeof s.gantries === "object" ? s.gantries : {});
  renderTimeline(Array.isArray(s.log) ? s.log : []);
  announce(inc);

  vehicles.clear();
  for (const v of Array.isArray(s.vehicles) ? s.vehicles : []) if (Array.isArray(v)) vehicles.set(str(v[0]), v);
  if (mapReady) renderMap(s, inc);
}

// ---------- incident command card ----------
function renderIncident(i, incs, mode) {
  const el = $("incident");
  if (!i && mode) {   // no data yet: never claim the corridor is clear without evidence
    if (incidentSig === "MODE:" + mode) return;
    incidentSig = "MODE:" + mode; incidentState = "";
    el.className = "incident idle nodata";
    const title = h("h3", "inc-title", mode === "connecting" ? "Connecting" : "Waiting for pipeline output");
    title.id = "incidentH";
    el.replaceChildren(h("div", "inc-top", title, h("span", "chip st-dismissed", "no data")),
      h("p", "inc-where", "Incident state appears once this console receives output from the Condense pipeline."));
    return;
  }
  const state = i ? (STATES[i.state] ? i.state : "SUSPECTED") : "IDLE";
  const sig = i ? JSON.stringify([state, i.incident_id, i.ww_vehicle_id, i.carriageway, km(i.chainage_m),
    Math.round(num(i.speed_kmph) || 0), i.t_suspected, i.t_confirmed, i.t_resolved, i.resolve_reason,
    num(i.first_warning_ms), num(i.targets_warned_total), num(i.min_tte_s) == null ? null : Math.round(i.min_tte_s),
    Array.isArray(i.gantries_now) ? i.gantries_now.length : 0]) : "IDLE:" + lastResolvedSig(incs || []);
  if (sig === incidentSig) return;
  const changed = incidentState && incidentState !== state;
  incidentSig = sig;
  incidentState = state;
  el.className = "incident " + (i ? STATES[state] : "idle") + (changed && !reduceMotion() ? " flash" : "");
  if (changed && el.addEventListener) el.addEventListener("animationend", () => { el.className = el.className.replace(" flash", ""); }, { once: true });
  el.replaceChildren(...(i ? incidentBody(i, state) : idleBody(incs || [])));
}

function lastResolvedSig(incs) {
  const r = incs.find((x) => x.state === "RESOLVED");
  return r ? str(r.incident_id) + str(r.t_resolved) : "";
}

function fact(cls, label, value, unit) {
  return h("div", cls, h("dt", null, label), h("dd", null, value, unit ? h("small", null, unit) : null));
}

function idleBody(incs) {
  const r = incs.find((x) => x.state === "RESOLVED");
  const title = h("h3", "inc-title", "Corridor clear");
  title.id = "incidentH";
  const out = [
    h("div", "inc-top", title, h("span", "chip st-resolved", "monitoring")),
    h("p", "inc-where", "No wrong-way vehicle on either carriageway. Condense checks every position and confirms "
      + "a wrong-way vehicle after 5 s of sustained travel against the flow."),
  ];
  if (r) out.push(h("dl", "facts calm-grid",
    fact(null, "Last incident", str(r.ww_vehicle_id)),
    fact(null, "Resolved", `${fmtT(r.t_resolved)}${r.resolve_reason ? ", " + words(r.resolve_reason) : ""}`)));
  return out;
}

function incidentBody(i, state) {
  const cls = STATES[state];
  const titleText = { SUSPECTED: "Possible wrong-way vehicle", CONFIRMED: "Wrong-way vehicle confirmed",
    RESOLVED: "Incident resolved", DISMISSED: "Suspicion dismissed" }[state];
  const speed = num(i.speed_kmph);
  const title = h("h3", "inc-title", titleText);
  title.id = "incidentH";
  const dismissed = state === "DISMISSED";   // suspected -> dismissed: it never reached confirmed or resolved
  const order = ["SUSPECTED", "CONFIRMED", dismissed ? "DISMISSED" : "RESOLVED"];
  const at = order.indexOf(state);
  const step = (name, t, idx) => h("li", idx < at && !(dismissed && idx === 1) ? "done" : idx === at ? "done cur-" + cls : null,
    h("b", null, name), h("time", null, fmtT(t)));
  const out = [
    h("div", "inc-top", title, h("span", "chip st-" + cls, cls)),
    h("p", "inc-vehicle", str(i.ww_vehicle_id)),
    h("p", "inc-where", `${cwName(i.carriageway)} carriageway, km ${km(i.chainage_m)}`
      + (speed == null ? "" : `, ${Math.round(speed)} km/h`)),
    h("ol", "steps", step("Suspected", i.t_suspected, 0), step("Confirmed", dismissed ? null : i.t_confirmed, 1),
      step(dismissed ? "Dismissed" : "Resolved", i.t_resolved, 2)),
  ];
  if (state === "DISMISSED") {
    out.push(h("p", "inc-note", `Reason: ${words(i.resolve_reason) || "not given"}. The suspicion was not `
      + "sustained, so it was never confirmed and no one was warned."));
    return out;
  }
  if (state === "SUSPECTED") {
    out.push(h("p", "inc-note", "Confirming. Condense needs 5 s of sustained travel against the flow before it "
      + "warns anyone; a short GPS glitch is dismissed instead."));
    return out;
  }
  const fw = num(i.first_warning_ms), tte = num(i.min_tte_s), warned = num(i.targets_warned_total);
  const lit = Array.isArray(i.gantries_now) ? i.gantries_now.length : 0;
  const live = state === "CONFIRMED";
  out.push(h("dl", "facts",
    fact("big", "First warning after", fw == null ? "–" : (fw / 1000).toFixed(1), fw == null ? null : "s"),
    fact("big", "Vehicles warned", warned == null ? 0 : warned),
    fact(null, "Closest encounter now", live && tte != null ? Math.round(tte) : "–", live && tte != null ? "s" : null),
    fact(null, "Gantries showing a warning", live ? lit : 0)));
  if (state === "RESOLVED") out.push(h("p", "inc-note", `Reason: ${words(i.resolve_reason) || "not given"}. `
    + "Warnings for this vehicle have stopped."));
  return out;
}

// ---------- threat targets (keyed rows, so a 2 Hz refresh keeps focus and doesn't jump) ----------
function renderTargets(ts, inc) {
  const ul = $("targets");
  const list = ts.filter((t) => t && t.target_id != null)
    .sort((a, b) => (num(a.tte_s) ?? 1e9) - (num(b.tte_s) ?? 1e9));
  $("tCount").textContent = list.length ? `${list.length} warned now, soonest first` : "";
  if (!list.length) {
    targetRows.clear();
    const msg = inc && inc.state === "CONFIRMED" ? "No vehicles ahead of it within 3 km on its carriageway."
      : "Nobody is being warned. Vehicles appear here once a wrong-way vehicle is confirmed.";
    if (!(ul.children.length === 1 && ul.children[0].textContent === msg)) ul.replaceChildren(h("li", "empty", msg));
    return;
  }
  const seen = new Set();
  const order = list.map((t) => {
    const id = str(t.target_id);
    seen.add(id);
    let li = targetRows.get(id);
    if (!li) { li = targetRow(id); targetRows.set(id, li); }
    updateTargetRow(li, t);
    return li;
  });
  for (const id of [...targetRows.keys()]) if (!seen.has(id)) targetRows.delete(id);
  const same = ul.children.length === order.length && order.every((li, k) => ul.children[k] === li);
  if (!same) ul.replaceChildren(...order);
}

function targetRow(id) {
  const btn = h("button", "target");
  btn.type = "button";
  btn._parts = { sev: h("span", "t-sev"), tteN: h("b"), meta: h("span", "t-meta"), bar: h("i") };
  const p = btn._parts;
  btn.appendChild(h("span", "t-row1", p.sev, h("span", "t-id", id)));
  btn.appendChild(h("span", "t-tte", p.tteN, h("small", null, "s"), h("span", "sr-only", " to encounter")));
  btn.appendChild(p.meta);
  btn.appendChild(h("span", "t-bar", p.bar));
  btn.appendChild(h("span", "sr-only", ". Show on map"));
  if (btn.addEventListener) btn.addEventListener("click", () => selectVehicle(id, true));
  return h("li", null, btn);
}

function updateTargetRow(li, t) {
  const btn = li.children[0], p = btn._parts;
  const sev = sevOf(t.severity), tte = num(t.tte_s), gap = num(t.gap_m);
  const cls = "target sev-" + sev + (selected === str(t.target_id) ? " selected" : "");
  if (btn.className !== cls) btn.className = cls;
  if (p.sev._k !== sev) { p.sev._k = sev; p.sev.replaceChildren(shape(sev), SEV_LABEL[sev]); }
  p.tteN.textContent = tte == null ? "–" : String(Math.round(tte));
  p.meta.textContent = `${gap == null ? "?" : Math.round(gap)} m ahead, V2X warning issued`;
  // urgency bar: fuller as time to encounter shrinks (60 s or more reads as nearly empty)
  p.bar.style.transform = `scaleX(${(tte == null ? 0.04 : clamp(1 - tte / 60, 0.04, 1)).toFixed(3)})`;
}

// ---------- gantry signs (tiles built once from the road; lit signs shown full width) ----------
let activeSig = "", activeBox = null;
function buildGantries() {
  gantryRows = new Map();
  activeSig = "";
  const groups = ["MYS", "BLR"].map((cw) => {
    const list = road.gantries.filter((g) => g.carriageway === cw)
      .sort((a, b) => (cw === "MYS" ? a.chainage_m - b.chainage_m : b.chainage_m - a.chainage_m));
    if (!list.length) return null;
    const ul = h("ul", "g-strip");
    for (const g of list) {
      const state = h("span", "sr-only", ", blank");
      const li = h("li", "gtile", h("span", "g-face"), h("span", "g-km", `km ${km(g.chainage_m)}`), state);
      gantryRows.set(str(g.id), { li, state, g });
      ul.appendChild(li);
    }
    return h("section", "g-group", h("h3", null, `${cwName(cw)} `, h("span", "g-dir", cw === "MYS" ? "→" : "←")), ul);
  });
  activeBox = h("div", "g-active");
  $("vms").replaceChildren(...groups.filter(Boolean), activeBox);
}

function renderGantries(lit) {
  if (!road) return;
  if (!gantryRows) buildGantries();
  const on = [];
  for (const [id, row] of gantryRows) {
    const w = Object.prototype.hasOwnProperty.call(lit, id) && lit[id] && typeof lit[id] === "object" ? lit[id] : null;
    const cls = w ? "gtile on sev-" + sevOf(w.severity) : "gtile";
    if (row.li.className !== cls) row.li.className = cls;
    const st = w ? ", showing a warning" : ", blank";
    if (row.state.textContent !== st) row.state.textContent = st;
    if (w) on.push([row.g, w]);
  }
  $("gCount").textContent = on.length ? `${on.length} showing a warning` : "All blank";
  const sig = JSON.stringify(on.map(([g, w]) => [g.id, str(w.message), sevOf(w.severity)]));
  if (sig === activeSig) return;
  activeSig = sig;
  activeBox.replaceChildren(...on.map(([g, w]) => h("div", "g-sign sev-" + sevOf(w.severity),
    h("p", "g-sign-meta", h("b", null, `km ${km(g.chainage_m)}`), ` ${cwName(g.carriageway)}, ${str(g.id)}`),
    h("p", "sign", h("span", "led", str(w.message))))));
}

// ---------- event log ----------
function renderTimeline(log) {
  const sig = JSON.stringify(log.map((l) => [l.t, l.state, l.vehicle, l.reason, km(l.chainage_m)]));
  if (sig === timelineSig) return;
  timelineSig = sig;
  const ol = $("timeline");
  if (!log.length) { ol.replaceChildren(h("li", "empty", "No incident activity yet.")); return; }
  ol.replaceChildren(...log.map((l) => {
    const cls = STATES[l.state] || "dismissed";
    return h("li", null, h("time", null, fmtT(l.t)), h("span", "chip st-" + cls, cls),
      h("span", "what", h("span", "vid", str(l.vehicle)), ` at km ${km(l.chainage_m)}`,
        l.reason ? ` (${words(l.reason)})` : ""));
  }));
}

// screen readers hear incident transitions once, not every 2 Hz refresh
function announce(inc) {
  const key = inc ? `${str(inc.incident_id)}|${str(inc.state)}` : "none";
  if (key === announced) return;
  const first = announced === "";
  announced = key;
  if (first && !inc) return;
  $("announce").textContent = inc ? `${STATES[inc.state] || "update"}: ${str(inc.ww_vehicle_id)}, `
    + `${cwName(inc.carriageway)} carriageway, km ${km(inc.chainage_m)}` : "Corridor clear.";
}

// ---------- vehicle details (popup and target rows) ----------
function vehiclePopup(v, target) {
  const [id, , , speed, cw, flag] = v;
  const rows = [["Status", FLAGS[flagOf(flag)]], ["Carriageway", cwName(cw)],
    ["Speed", num(speed) == null ? "–" : `${Math.round(speed)} km/h`]];
  if (target) {
    const tte = num(target.tte_s), gap = num(target.gap_m);
    rows.push(["Time to encounter", tte == null ? "–" : `${Math.round(tte)} s`],
      ["Gap", gap == null ? "–" : `${Math.round(gap)} m`], ["Severity", SEV_LABEL[sevOf(target.severity)]]);
  }
  return h("div", "pop", h("p", "pop-id", str(id)),
    h("dl", null, ...rows.flatMap(([k, val]) => [h("dt", null, k), h("dd", null, val)])));
}

function selectVehicle(id, fly) {
  selected = id;
  for (const [tid, li] of targetRows) {
    const b = li.children[0];
    const want = b.className.replace(" selected", "") + (tid === id ? " selected" : "");
    if (b.className !== want) b.className = want;
  }
  if (!mapReady) return;
  map.getSource("sel").setData(selGeo());
  const v = id ? vehicles.get(id) : null;
  if (!v || num(v[1]) == null || num(v[2]) == null) return;
  if (fly) map.easeTo({ center: [v[2], v[1]], zoom: Math.max(map.getZoom(), 13), duration: reduceMotion() ? 0 : 600 });
  openPopup(v);
}

function openPopup(v) {
  const t = last && Array.isArray(last.targets) ? last.targets.find((x) => str(x.target_id) === str(v[0])) : null;
  if (!popup) {
    popup = new maplibregl.Popup({ closeButton: true, closeOnClick: false, offset: 12, maxWidth: "280px" });
    popup.on("close", () => { if (selected) selectVehicle(null, false); });
  }
  popup.setLngLat([v[2], v[1]]).setDOMContent(vehiclePopup(v, t));
  if (!popup.isOpen()) popup.addTo(map);
}

// ---------- map ----------
const BLANK_STYLE = { version: 8, sources: {}, layers: [{ id: "bg", type: "background", paint: { "background-color": "#0e1727" } }] };
const empty = () => ({ type: "FeatureCollection", features: [] });
const corridorBounds = () => {
  const all = road.carriageways.MYS.concat(road.carriageways.BLR);
  const lons = all.map((p) => p[0]), lats = all.map((p) => p[1]);
  return [[Math.min(...lons), Math.min(...lats)], [Math.max(...lons), Math.max(...lats)]];
};
const fitPadding = () => (typeof innerWidth === "number" && innerWidth < 560 ? 28 : 56);

class FitControl {
  onAdd(m) {
    this._c = h("div", "maplibregl-ctrl maplibregl-ctrl-group");
    const b = h("button", "fit-btn");
    b.type = "button"; b.title = "Fit the whole corridor"; b.setAttribute("aria-label", "Fit the whole corridor");
    b.appendChild(svgPath("M8 3H5a2 2 0 0 0-2 2v3M16 3h3a2 2 0 0 1 2 2v3M8 21H5a2 2 0 0 1-2-2v-3M16 21h3a2 2 0 0 0 2-2v-3", "0 0 24 24")[0]);
    b.addEventListener("click", () => m.fitBounds(corridorBounds(), { padding: fitPadding(), duration: reduceMotion() ? 0 : 500 }));
    this._c.appendChild(b);
    return this._c;
  }
  onRemove() { this._c.remove(); }
}

function selGeo() {
  const v = selected ? vehicles.get(selected) : null;
  return v && num(v[1]) != null && num(v[2]) != null
    ? { type: "FeatureCollection", features: [{ type: "Feature", properties: {}, geometry: { type: "Point", coordinates: [v[2], v[1]] } }] }
    : empty();
}

function addLayers() {
  const line = (id, coords) => ({ type: "Feature", properties: { id }, geometry: { type: "LineString", coordinates: coords } });
  const zw = (a, b) => ["interpolate", ["linear"], ["zoom"], 9, a, 15, b];
  map.addSource("road", { type: "geojson", data: { type: "FeatureCollection",
    features: [line("MYS", road.carriageways.MYS), line("BLR", road.carriageways.BLR)] } });
  map.addLayer({ id: "road-case", type: "line", source: "road", layout: { "line-cap": "round", "line-join": "round" },
    paint: { "line-color": COLORS.roadCase, "line-width": zw(5, 12) } });
  map.addLayer({ id: "road", type: "line", source: "road", layout: { "line-cap": "round", "line-join": "round" },
    paint: { "line-color": COLORS.road, "line-width": zw(2.5, 7) } });
  map.addSource("path", { type: "geojson", data: empty() });
  map.addLayer({ id: "path", type: "line", source: "path", layout: { "line-cap": "round" },
    paint: { "line-color": COLORS.ww, "line-opacity": 0.28, "line-width": zw(9, 22) } });
  map.addLayer({ id: "path-core", type: "line", source: "path",
    paint: { "line-color": COLORS.ww, "line-width": zw(1.5, 2.5), "line-dasharray": [2, 1.5] } });
  map.addSource("gantries", { type: "geojson", data: gantryGeo({}) });
  map.addLayer({ id: "gantries", type: "circle", source: "gantries", paint: {
    "circle-radius": ["case", ["get", "lit"], 7, 3.5], "circle-color": ["case", ["get", "lit"], COLORS.led, "#3b4a62"],
    "circle-stroke-color": "#050505", "circle-stroke-width": ["case", ["get", "lit"], 2.5, 1.5] } });
  map.addSource("veh", { type: "geojson", data: empty() });
  const flag = (...f) => ["in", ["get", "flag"], ["literal", f]];
  map.addLayer({ id: "veh-base", type: "circle", source: "veh", filter: flag("ok", "off"), paint: {
    "circle-radius": zw(2.2, 5), "circle-color": ["match", ["get", "flag"], "off", COLORS.off, COLORS.ok], "circle-opacity": 0.85 } });
  map.addLayer({ id: "veh-warned", type: "circle", source: "veh", filter: flag("advisory", "warning", "critical"), paint: {
    "circle-radius": ["match", ["get", "flag"], "critical", 6.5, "warning", 5.5, 4.5],
    "circle-color": ["match", ["get", "flag"], "critical", COLORS.critical, "warning", COLORS.warning, COLORS.advisory],
    "circle-stroke-color": "#0a111e", "circle-stroke-width": 1.5 } });
  map.addLayer({ id: "veh-suspect", type: "circle", source: "veh", filter: flag("suspect"), paint: {
    "circle-radius": 7, "circle-color": "#0a111e", "circle-stroke-color": COLORS.suspect, "circle-stroke-width": 3 } });
  map.addLayer({ id: "veh-ww-halo", type: "circle", source: "veh", filter: flag("ww"), paint: {
    "circle-radius": 18, "circle-color": COLORS.ww, "circle-opacity": 0.2 } });
  map.addLayer({ id: "veh-ww", type: "circle", source: "veh", filter: flag("ww"), paint: {
    "circle-radius": 8.5, "circle-color": COLORS.ww, "circle-stroke-color": COLORS.text, "circle-stroke-width": 2.5 } });
  map.addSource("sel", { type: "geojson", data: empty() });
  map.addLayer({ id: "sel", type: "circle", source: "sel", paint: {
    "circle-radius": 13, "circle-color": "rgba(0,0,0,0)", "circle-stroke-color": COLORS.text, "circle-stroke-width": 2 } });
}

function initMap() {
  let fellBack = false, wired = false;
  map = new maplibregl.Map({
    container: "map", style: "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
    bounds: corridorBounds(), fitBoundsOptions: { padding: fitPadding() },
    attributionControl: { compact: false, customAttribution: road.attribution },
    dragRotate: false, pitchWithRotate: false, touchPitch: false,
  });
  map.touchZoomRotate.disableRotation();
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
  map.addControl(new FitControl(), "top-right");
  const fallBack = () => {
    if (fellBack || mapReady) return;
    fellBack = true;
    map.setStyle(BLANK_STYLE);
    $("mapNote").textContent = "Basemap could not load. Road geometry, vehicles and warnings still come from the pipeline.";
    $("mapNote").hidden = false;
  };
  map.on("error", (e) => { if (!map.isStyleLoaded()) fallBack(); else if (e && e.sourceId == null && !mapReady) fallBack(); });
  setTimeout(() => { if (!mapReady) fallBack(); }, 8000);   // basemap host unreachable: draw on a plain background
  map.on("style.load", () => {
    if (map.getSource("road")) return;
    addLayers();
    if (!wired) {
      wired = true;
      for (const id of ["veh-base", "veh-warned", "veh-suspect", "veh-ww"]) {
        map.on("click", id, (e) => { const f = e.features && e.features[0]; if (f) selectVehicle(str(f.properties.id), false); });
        map.on("mouseenter", id, () => { map.getCanvas().style.cursor = "pointer"; });
        map.on("mouseleave", id, () => { map.getCanvas().style.cursor = ""; });
      }
    }
    mapReady = true;
    if (last) render(last);
  });
}

function gantryGeo(lit) {
  return { type: "FeatureCollection", features: road.gantries.map((g) => ({ type: "Feature",
    properties: { lit: Object.prototype.hasOwnProperty.call(lit, g.id) }, geometry: { type: "Point", coordinates: g.lonlat } })) };
}

// Threat path from chainage `from` to `to`, with exact (interpolated) end points: filtering the 100 m vertices alone
// cut up to 99 m off each end and drew nothing at all for a path shorter than one vertex spacing.
function slice(cw, from, to) {
  const pts = (road && road.carriageways && road.carriageways[cw]) || [], chs = (road && road.chainages) || [];
  if (pts.length < 2 || pts.length !== chs.length || num(from) == null || num(to) == null) return null;
  const lo = Math.max(chs[0], Math.min(from, to)), hi = Math.min(chs[chs.length - 1], Math.max(from, to));
  if (!(hi > lo)) return null;
  const at = (c) => {
    let k = 0;
    while (k < chs.length - 2 && chs[k + 1] < c) k++;
    const span = chs[k + 1] - chs[k], f = span > 0 ? (c - chs[k]) / span : 0;
    return [pts[k][0] + f * (pts[k + 1][0] - pts[k][0]), pts[k][1] + f * (pts[k + 1][1] - pts[k][1])];
  };
  const coords = [at(lo)];
  for (let k = 0; k < chs.length; k++) if (chs[k] > lo && chs[k] < hi) coords.push(pts[k]);
  coords.push(at(hi));
  return { type: "Feature", properties: {}, geometry: { type: "LineString", coordinates: coords } };
}

function renderMap(s, inc) {
  const feats = [];
  for (const v of vehicles.values()) {
    const lat = num(v[1]), lon = num(v[2]);
    if (lat == null || lon == null) continue;
    feats.push({ type: "Feature", properties: { id: str(v[0]), flag: flagOf(v[5]) }, geometry: { type: "Point", coordinates: [lon, lat] } });
  }
  map.getSource("veh").setData({ type: "FeatureCollection", features: feats });
  const from = inc ? num(inc.path_from_m) : null, to = inc ? num(inc.path_to_m) : null;
  const p = inc && inc.state === "CONFIRMED" && from != null && to != null && CW_NAME[inc.carriageway]
    ? slice(inc.carriageway, from, to) : null;
  map.getSource("path").setData(p ? { type: "FeatureCollection", features: [p] } : empty());
  map.getSource("gantries").setData(gantryGeo(s.gantries || {}));
  map.getSource("sel").setData(selGeo());
  if (popup && popup.isOpen() && selected) {
    const v = vehicles.get(selected);
    if (v && num(v[1]) != null && num(v[2]) != null) openPopup(v);
  }
}

// ---------- boot ----------
function connect() {
  const es = new EventSource("/events");
  es.onopen = () => { sse = "open"; };
  es.onmessage = (e) => {
    sse = "open"; lastRecv = Date.now();
    try { last = JSON.parse(e.data); } catch (_) { return; }
    render(last);
  };
  es.onerror = () => { sse = "error"; renderStatus(last); };
}

async function init() {
  renderStatus(null);
  renderTimeline([]);
  renderIncident(null, [], "connecting");
  renderTargets([], null);
  if (typeof matchMedia === "function" && matchMedia("(max-width: 560px)").matches) $("legend").removeAttribute("open");
  try {
    const r = await fetch("/api/road");
    if (!r.ok) throw new Error(String(r.status));
    road = await r.json();
  } catch (_) {
    $("mapNote").textContent = "The gateway did not return the road geometry, so the map can't be drawn.";
    $("mapNote").hidden = false;
  }
  if (road) {
    buildGantries(); renderGantries({});
    try {
      if (typeof maplibregl === "undefined") throw new Error("maplibre-gl not loaded");
      initMap();
    } catch (_) {   // CDN blocked or no WebGL: incidents, targets, signs and figures still work without the map
      map = null; mapReady = false;
      $("mapNote").textContent = "The map library could not load, so the map is not shown. Incidents, warnings, "
        + "gantry signs and figures below still come from the pipeline.";
      $("mapNote").hidden = false;
    }
  }
  connect();
  setInterval(() => renderStatus(last), 1000);   // freshness keeps ticking even if the stream goes quiet
}

// Browser: start. Node (tests/console_render.test.js): export the renderers instead.
if (typeof module !== "undefined" && module.exports) {
  module.exports = { renderIncident, renderTargets, renderGantries, renderTimeline, render, streamState, vehiclePopup,
    h, slice, pickIncident, init, setRoad: (r) => { road = r; gantryRows = null; }, setStream: (v, t) => { sse = v; lastRecv = t; } };
} else {
  init();
}
