// Counterflow console: renders the gateway's snapshot of Condense output topics. No detection logic here.
const $ = (id) => document.getElementById(id);
const fmtT = (ms) => ms ? new Date(ms).toLocaleTimeString([], { hour12: false }) : "–";
const km = (m) => (m / 1000).toFixed(1);
const CW_NAME = { MYS: "Mysuru-bound carriageway", BLR: "Bengaluru-bound carriageway" };
const COLORS = { ok: "#7fb3a0", off: "#55657e", suspect: "#ffd84d", ww: "#ff3b3b",
                 critical: "#ff6a3d", warning: "#ffb000", advisory: "#c9d3e3" };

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
  $("timeline").innerHTML = s.log.map((l) => `<li><time>${fmtT(l.t)}</time><b>${l.state.toLowerCase()}</b> `
    + `${l.vehicle} at km ${l.chainage_m != null ? km(l.chainage_m) : "?"}${l.reason ? ` (${l.reason.replace(/_/g, " ")})` : ""}</li>`).join("");

  if (!mapReady) return;
  map.getSource("veh").setData({ type: "FeatureCollection", features: s.vehicles.map(([id, lat, lon, v, cw, flag]) =>
    ({ type: "Feature", properties: { id, flag }, geometry: { type: "Point", coordinates: [lon, lat] } })) });
  const p = inc && inc.state === "CONFIRMED" && inc.path_from_m != null ? slice(inc.carriageway, inc.path_from_m, inc.path_to_m) : null;
  map.getSource("path").setData(p ? { type: "FeatureCollection", features: [p] } : empty());
  map.getSource("gantries").setData(gantryGeo(s.gantries));
}

function renderIncident(i) {
  const el = $("incident");
  if (!i) { el.className = "incident idle"; el.innerHTML = `<p class="calm">Monitoring the expressway. No wrong-way vehicles right now.</p>`; return; }
  const confirmed = i.state === "CONFIRMED", resolved = i.state === "RESOLVED";
  el.className = "incident " + i.state.toLowerCase();
  const title = i.state === "SUSPECTED" ? "Checking a possible wrong-way vehicle"
    : resolved ? "Wrong-way incident resolved" : "Wrong-way vehicle confirmed";
  const step = (label, t, done, now) => `<li class="${done ? "done" : ""} ${now ? "now red" : ""}">${label}<time>${fmtT(t)}</time></li>`;
  el.innerHTML = `
    <h3>${title}</h3>
    <p class="sub">${i.ww_vehicle_id}, ${CW_NAME[i.carriageway] || "unknown carriageway"}, km ${km(i.chainage_m || 0)}, ${Math.round(i.speed_kmph || 0)} km/h</p>
    <ol class="steps">
      ${step("Suspected", i.t_suspected, true, false)}
      ${step("Confirmed", i.t_confirmed, !!i.t_confirmed, confirmed)}
      ${step(resolved ? "Resolved" : "Resolved", i.t_resolved, resolved, false)}
    </ol>
    <dl class="facts">
      <div class="big"><dt>First warning sent after</dt><dd>${i.first_warning_ms != null ? (i.first_warning_ms / 1000).toFixed(1) + " s" : "–"}</dd></div>
      <div class="big"><dt>Vehicles warned</dt><dd>${i.targets_warned_total ?? 0}</dd></div>
      <div><dt>Closest encounter now</dt><dd>${i.min_tte_s != null ? Math.round(i.min_tte_s) + " s" : "–"}</dd></div>
      <div><dt>Gantries showing a warning</dt><dd>${(i.gantries_now || []).length}</dd></div>
    </dl>
    ${resolved && i.resolve_reason ? `<p class="sub">Reason: ${i.resolve_reason.replace(/_/g, " ")}</p>` : ""}`;
}

function renderTargets(ts) {
  const ul = $("targets");
  if (!ts.length) { ul.innerHTML = `<li class="empty">Nobody is in the path of a confirmed wrong-way vehicle.</li>`; return; }
  ul.innerHTML = ts.map((t) => {
    const pct = t.tte_s == null ? 5 : Math.max(5, Math.min(100, 100 * (1 - t.tte_s / 60)));
    return `<li class="target ${t.severity}">
      <span class="id">${t.target_id}</span>
      <span class="tte">${t.tte_s == null ? "–" : Math.round(t.tte_s) + " s"}</span>
      <span class="meta">${t.gap_m} m ahead, told to keep left and slow down</span>
      <span class="bar"><i style="width:${pct}%"></i></span></li>`;
  }).join("");
}

function renderVms(lit, cw) {
  $("vms").innerHTML = road.gantries.filter((g) => g.carriageway === cw)
    .sort((a, b) => cw === "MYS" ? a.chainage_m - b.chainage_m : b.chainage_m - a.chainage_m)
    .map((g) => `<div class="vms ${lit[g.id] ? "lit" : ""}"><div class="gid">Gantry at km ${km(g.chainage_m)}</div>
      <div class="led">${lit[g.id] ? lit[g.id].message : "DRIVE SAFELY"}</div></div>`).join("");
}

init();
