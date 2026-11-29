// Counterflow console: renders the gateway's snapshot of Condense output topics. No detection logic here.
const $ = (id) => document.getElementById(id);
const fmtT = (ms) => ms ? new Date(ms).toLocaleTimeString([], { hour12: false }) : "–";
const km = (m) => (m / 1000).toFixed(1);
const CW_NAME = { MYS: "Mysuru-bound carriageway", BLR: "Bengaluru-bound carriageway" };
const COLORS = { ok: "#7fb3a0", off: "#55657e", suspect: "#ffd84d", ww: "#ff3b3b",
                 critical: "#ff6a3d", warning: "#ffb000", advisory: "#c9d3e3" };

// Everything below that comes from Kafka (vehicle ids, states, reasons, messages) is untrusted: it is only ever
// written with textContent, numbers are checked, and CSS classes come from allowlists. No innerHTML.
const STATES = new Set(["SUSPECTED", "CONFIRMED", "RESOLVED", "DISMISSED"]);
const SEVERITIES = new Set(["critical", "warning", "advisory"]);
const num = (x) => (typeof x === "number" && Number.isFinite(x) ? x : null);
const str = (x) => (x == null ? "" : String(x));
const words = (x) => str(x).replace(/_/g, " ");
function h(tag, cls, ...kids) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  for (const k of kids) if (k != null) e.appendChild(typeof k === "object" ? k : document.createTextNode(String(k)));
  return e;
}

let road = null, map = null, mapReady = false, last = null;

const BLANK_STYLE = { version: 8, sources: {}, layers: [{ id: "bg", type: "background", paint: { "background-color": "#0f1826" } }] };

async function init() {
  road = await (await fetch("/api/road")).json();
  const all = road.carriageways.MYS.concat(road.carriageways.BLR);
  const lons = all.map((p) => p[0]), lats = all.map((p) => p[1]);
  map = new maplibregl.Map({
    container: "map",
    style: "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
    bounds: [[Math.min(...lons), Math.min(...lats)], [Math.max(...lons), Math.max(...lats)]],
    fitBoundsOptions: { padding: 60 },
    attributionControl: { customAttribution: road.attribution },
  });
  map.on("error", (e) => { if (!mapReady && String(e.error || "").includes("style")) map.setStyle(BLANK_STYLE); });
  map.on("load", () => {
    map.resize();
    map.fitBounds([[Math.min(...lons), Math.min(...lats)], [Math.max(...lons), Math.max(...lats)]], { padding: 50, duration: 0 });
    const line = (id, coords) => ({ type: "Feature", properties: { id }, geometry: { type: "LineString", coordinates: coords } });
    map.addSource("road", { type: "geojson", data: { type: "FeatureCollection",
      features: [line("MYS", road.carriageways.MYS), line("BLR", road.carriageways.BLR)] } });
    map.addLayer({ id: "road", type: "line", source: "road",
      paint: { "line-color": "#3c5375", "line-width": ["interpolate", ["linear"], ["zoom"], 10, 2, 15, 7] } });
    map.addSource("path", { type: "geojson", data: empty() });
    map.addLayer({ id: "path", type: "line", source: "path",
      paint: { "line-color": "#ff3b3b", "line-opacity": 0.45, "line-width": ["interpolate", ["linear"], ["zoom"], 10, 6, 15, 16] } });
    map.addSource("gantries", { type: "geojson", data: gantryGeo({}) });
    map.addLayer({ id: "gantries", type: "circle", source: "gantries",
      paint: { "circle-radius": ["case", ["get", "lit"], 7, 4], "circle-color": ["case", ["get", "lit"], "#ffb000", "#4a5870"],
               "circle-stroke-color": "#050505", "circle-stroke-width": 2 } });
    map.addSource("veh", { type: "geojson", data: empty() });
    map.addLayer({ id: "veh", type: "circle", source: "veh", paint: {
      "circle-radius": ["match", ["get", "flag"], "ww", 10, "suspect", 7, "critical", 7, "warning", 6, "advisory", 5, 4],
      "circle-color": ["match", ["get", "flag"], ...Object.entries(COLORS).flat(), "#7fb3a0"],
      "circle-stroke-color": ["match", ["get", "flag"], "ww", "#ffffff", "#0f1826"],
      "circle-stroke-width": ["match", ["get", "flag"], "ww", 2.5, 1] } });
    mapReady = true;
    if (last) render(last);
  });
  connect();
}

const empty = () => ({ type: "FeatureCollection", features: [] });

function gantryGeo(lit) {
  return { type: "FeatureCollection", features: road.gantries.map((g) => ({ type: "Feature",
    properties: { id: g.id, lit: !!lit[g.id] }, geometry: { type: "Point", coordinates: g.lonlat } })) };
}

function slice(cw, from, to) {
  const lo = Math.min(from, to), hi = Math.max(from, to);
  const pts = road.carriageways[cw].filter((_, i) => road.chainages[i] >= lo && road.chainages[i] <= hi);
  return pts.length > 1 ? { type: "Feature", properties: {}, geometry: { type: "LineString", coordinates: pts } } : null;
}

function connect() {
  const es = new EventSource("/events");
  es.onmessage = (e) => { last = JSON.parse(e.data); render(last); };
  es.onerror = () => setLive("off", "Lost the gateway stream. Reconnecting…");
}

function setLive(cls, text) { $("live").className = "live " + cls; $("liveText").textContent = text; }

function pickIncident(incs, now) {
  return incs.find((i) => i.state === "CONFIRMED") || incs.find((i) => i.state === "SUSPECTED")
    || incs.find((i) => i.state === "RESOLVED" && now - (i.t_emit || 0) < 60000) || null;
}

function render(s) {
  const fresh = s.connected && s.stream_age_ms !== null && s.stream_age_ms < 5000;
  if (!s.connected) setLive("off", "Gateway can't reach Kafka. Retrying…");
  else if (!fresh) setLive("", "Connected. Waiting for pipeline output…");
  else setLive("on", "Live from the Condense pipeline");

  $("kVeh").textContent = s.vehicles.length;
  $("kRate").textContent = (s.stats.rates.matched ?? 0) + "/s";
  $("kLat").textContent = s.stats.p50_ms == null ? "–" : (s.stats.p50_ms / 1000).toFixed(2) + " s";
  $("kDlq").textContent = s.stats.dlq_total;
  $("kDis").textContent = s.stats.dismissed_total ?? 0;
  $("kOff").textContent = s.stats.offroad_now ?? 0;

  const inc = pickIncident(s.incidents, s.t);
  renderIncident(inc);
  renderTargets(inc && inc.state === "CONFIRMED" ? s.targets.filter((t) => t.incident_id === inc.incident_id) : []);
  renderVms(s.gantries, inc ? inc.carriageway : "MYS");
  $("timeline").replaceChildren(...s.log.map((l) => {
    const ch = num(l.chainage_m);
    return h("li", null, h("time", null, fmtT(num(l.t))), h("b", null, str(l.state).toLowerCase()),
      ` ${str(l.vehicle)} at km ${ch != null ? km(ch) : "?"}${l.reason ? ` (${words(l.reason)})` : ""}`);
  }));

  if (!mapReady) return;
  map.getSource("veh").setData({ type: "FeatureCollection", features: s.vehicles.map(([id, lat, lon, v, cw, flag]) =>
    ({ type: "Feature", properties: { id, flag }, geometry: { type: "Point", coordinates: [lon, lat] } })) });
  const p = inc && inc.state === "CONFIRMED" && inc.path_from_m != null ? slice(inc.carriageway, inc.path_from_m, inc.path_to_m) : null;
  map.getSource("path").setData(p ? { type: "FeatureCollection", features: [p] } : empty());
  map.getSource("gantries").setData(gantryGeo(s.gantries));
}

function renderIncident(i) {
  const el = $("incident");
  if (!i) {
    el.className = "incident idle";
    el.replaceChildren(h("p", "calm", "Monitoring the expressway. No wrong-way vehicles right now."));
    return;
  }
  const state = STATES.has(i.state) ? i.state : "SUSPECTED";
  const confirmed = state === "CONFIRMED", resolved = state === "RESOLVED";
  el.className = "incident " + state.toLowerCase();
  const title = state === "SUSPECTED" ? "Checking a possible wrong-way vehicle"
    : resolved ? "Wrong-way incident resolved" : "Wrong-way vehicle confirmed";
  const step = (label, t, done, now) => h("li", [done ? "done" : "", now ? "now red" : ""].join(" ").trim() || null,
    label, h("time", null, fmtT(num(t))));
  const fact = (cls, label, value) => h("div", cls, h("dt", null, label), h("dd", null, value));
  const fw = num(i.first_warning_ms), tte = num(i.min_tte_s);
  el.replaceChildren(...[
    h("h3", null, title),
    h("p", "sub", `${str(i.ww_vehicle_id)}, ${CW_NAME[i.carriageway] || "unknown carriageway"}, `
      + `km ${km(num(i.chainage_m) || 0)}, ${Math.round(num(i.speed_kmph) || 0)} km/h`),
    h("ol", "steps",
      step("Suspected", i.t_suspected, true, false),
      step("Confirmed", i.t_confirmed, !!i.t_confirmed, confirmed),
      step("Resolved", i.t_resolved, resolved, false)),
    h("dl", "facts",
      fact("big", "First warning sent after", fw != null ? (fw / 1000).toFixed(1) + " s" : "–"),
      fact("big", "Vehicles warned", num(i.targets_warned_total) ?? 0),
      fact(null, "Closest encounter now", tte != null ? Math.round(tte) + " s" : "–"),
      fact(null, "Gantries showing a warning", Array.isArray(i.gantries_now) ? i.gantries_now.length : 0)),
    resolved && i.resolve_reason ? h("p", "sub", `Reason: ${words(i.resolve_reason)}`) : null].filter(Boolean));
}

function renderTargets(ts) {
  const ul = $("targets");
  if (!ts.length) { ul.replaceChildren(h("li", "empty", "Nobody is in the path of a confirmed wrong-way vehicle.")); return; }
  ul.replaceChildren(...ts.map((t) => {
    const tte = num(t.tte_s), gap = num(t.gap_m);
    const sev = SEVERITIES.has(str(t.severity).toLowerCase()) ? str(t.severity).toLowerCase() : "advisory";
    const bar = h("i");
    bar.style.width = (tte == null ? 5 : Math.max(5, Math.min(100, 100 * (1 - tte / 60)))) + "%";
    return h("li", "target " + sev,
      h("span", "id", str(t.target_id)),
      h("span", "tte", tte == null ? "–" : Math.round(tte) + " s"),
      h("span", "meta", `${gap == null ? "?" : Math.round(gap)} m ahead, told to keep left and slow down`),
      h("span", "bar", bar));
  }));
}

function renderVms(lit, cw) {
  $("vms").replaceChildren(...road.gantries.filter((g) => g.carriageway === cw)
    .sort((a, b) => cw === "MYS" ? a.chainage_m - b.chainage_m : b.chainage_m - a.chainage_m)
    .map((g) => {
      const on = Object.prototype.hasOwnProperty.call(lit, g.id);
      return h("div", on ? "vms lit" : "vms", h("div", "gid", `Gantry at km ${km(g.chainage_m)}`),
        h("div", "led", on ? str(lit[g.id].message) : "DRIVE SAFELY"));
    }));
}

// Browser: start. Node (tests/console_render.test.js): export the renderers instead.
if (typeof module !== "undefined" && module.exports) {
  module.exports = { renderIncident, renderTargets, renderVms, render, h, setRoad: (r) => { road = r; } };
} else {
  init();
}
