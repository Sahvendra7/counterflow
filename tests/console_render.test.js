// Console rendering tests: XSS safety of every Kafka-fed rendering path, the severity class mapping (and that
// the stylesheet styles those exact classes), stream-status states, and no "null"/"undefined"/"NaN" in the UI.
// Run: node tests/console_render.test.js  (also run by tests/test_console_xss.py)
const assert = require("assert");
const fs = require("fs");
const path = require("path");

class Node_ {
  constructor(tag, text) {
    this.tagName = tag; this.children = []; this._text = text; this.className = ""; this.style = {};
    this.attrs = {}; this.hidden = false; this.id = ""; this.title = ""; this.type = "";
  }
  appendChild(c) { this.children.push(c); return c; }
  // like the browser: non-node arguments (even null) become text nodes
  replaceChildren(...c) { this.children = c.map((x) => (x instanceof Node_ ? x : new Node_("#text", String(x)))); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  removeAttribute(k) { delete this.attrs[k]; }
  addEventListener() {}
  get firstChild() { return this.children[0]; }
  get textContent() { return this._text != null ? this._text : this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this.children = []; this._text = String(v); }
  set innerHTML(_) { throw new Error("innerHTML must not be used"); }
  get innerHTML() { throw new Error("innerHTML must not be used"); }
  set outerHTML(_) { throw new Error("outerHTML must not be used"); }
  insertAdjacentHTML() { throw new Error("insertAdjacentHTML must not be used"); }
  all() { return [this, ...this.children.flatMap((c) => c.all())]; }
}
const ids = {};
global.document = {
  createElement: (t) => new Node_(t.toUpperCase()),
  createElementNS: (_ns, t) => new Node_(t.toUpperCase()),
  createTextNode: (t) => new Node_("#text", t),
  getElementById: (id) => (ids[id] ||= new Node_("DIV")),
  write: () => { throw new Error("document.write must not be used"); },
};
const app = require("../gateway/static/app.js");

const EVIL = '<img src=x onerror=alert(1)>';
const EVIL2 = '"><script>alert(2)</script>';
const ROAD = { gantries: [{ id: "G-MYS-12.5", carriageway: "MYS", chainage_m: 12200 },
                          { id: "G-BLR-7.5", carriageway: "BLR", chainage_m: 7800 }] };
app.setRoad(ROAD);

function checkSafe(where, root) {
  const nodes = root.all();
  const tags = new Set(nodes.map((n) => n.tagName));
  assert(!tags.has("IMG") && !tags.has("SCRIPT"), `${where}: markup element created from data`);
  for (const n of nodes) {
    assert(/^[a-z0-9 -]*$/.test(n.className), `${where}: data reached a class attribute: ${n.className}`);
    for (const [k, v] of Object.entries(n.style)) {
      assert(k === "transform" && /^scaleX\((0(\.\d+)?|1(\.0+)?)\)$/.test(v), `${where}: unsafe style ${k}=${v}`);
    }
    for (const v of Object.values(n.attrs)) assert(!v.includes(EVIL) && !v.includes(EVIL2) && !/[<>]/.test(v),
      `${where}: data reached an attribute: ${v}`);
  }
}
const noJunk = (where, root) => assert(!/\bnull\b|\bundefined\b|NaN/.test(root.textContent), `${where}: ${root.textContent}`);

// ---- 1. hostile values through every rendering path ----
const hostileInc = { incident_id: EVIL, state: "CONFIRMED", ww_vehicle_id: EVIL, carriageway: EVIL, chainage_m: EVIL,
  speed_kmph: EVIL, resolve_reason: EVIL, first_warning_ms: EVIL, targets_warned_total: EVIL, min_tte_s: EVIL,
  gantries_now: EVIL, t_suspected: EVIL, t_confirmed: 1, t_resolved: null, path_from_m: EVIL, path_to_m: EVIL };
const snap = { t: 0, connected: true, stream_age_ms: 100, vehicles: [[EVIL, EVIL, EVIL, EVIL, EVIL, EVIL]],
  incidents: [hostileInc], targets: [{ incident_id: EVIL, target_id: EVIL, severity: EVIL2, tte_s: EVIL, gap_m: EVIL }],
  gantries: { "G-MYS-12.5": { message: EVIL, severity: EVIL2 } },
  log: [{ t: EVIL, state: EVIL, vehicle: EVIL, reason: EVIL, chainage_m: EVIL }],
  stats: { rates: { matched: EVIL }, dlq_total: EVIL, p50_ms: EVIL, dismissed_total: EVIL, offroad_now: EVIL } };
app.render(snap);
for (const id of ["incident", "targets", "vms", "timeline", "announce"]) checkSafe(id, ids[id]);
assert(ids.incident.textContent.includes(EVIL), "incident shows the hostile id as text");
assert(ids.targets.textContent.includes(EVIL), "targets show the hostile id as text");
assert(ids.vms.textContent.includes(EVIL), "gantry shows the hostile message as text");
assert(ids.timeline.textContent.includes(EVIL), "timeline shows the hostile id as text");
for (const id of ["kVeh", "kRate", "kLat", "kDis", "kOff", "kDlq"]) assert(!ids[id].textContent.includes("<"), id);
for (const s of ["SUSPECTED", "RESOLVED", EVIL2]) { app.renderIncident(Object.assign({}, hostileInc, { state: s }), []); checkSafe("incident " + s, ids.incident); }
const pop = app.vehiclePopup([EVIL, 12.7, 77.3, EVIL, EVIL, EVIL], { tte_s: EVIL, gap_m: EVIL, severity: EVIL });
checkSafe("popup", pop);
assert(pop.textContent.includes(EVIL) && !/NaN|undefined/.test(pop.textContent), "popup: " + pop.textContent);

// ---- 2. severity -> class mapping, and the stylesheet styles exactly those classes ----
app.renderTargets([
  { incident_id: "I", target_id: "A", severity: "CRITICAL", tte_s: 12, gap_m: 500 },
  { incident_id: "I", target_id: "B", severity: "WARNING", tte_s: 30, gap_m: 1200 },
  { incident_id: "I", target_id: "C", severity: "ADVISORY", tte_s: 70, gap_m: 2900 },
  { incident_id: "I", target_id: "D", severity: "bogus", tte_s: null, gap_m: null }], { state: "CONFIRMED" });
const rows = ids.targets.children.map((li) => li.children[0]);
assert.deepStrictEqual(rows.map((b) => b.className),
  ["target sev-critical", "target sev-warning", "target sev-advisory", "target sev-advisory"]);   // sorted by TTE, unknown -> advisory
assert.deepStrictEqual(rows.map((b) => b.children[0].children[0].textContent), ["Critical", "Warning", "Advisory", "Advisory"]);
assert.strictEqual(rows[0].children[3].children[0].style.transform, "scaleX(0.800)");
const css = fs.readFileSync(path.join(__dirname, "../gateway/static/style.css"), "utf8");
for (const s of ["critical", "warning", "advisory"]) assert(css.includes(`.target.sev-${s}`), `CSS styles .target.sev-${s}`);
assert(!/\.target\.(CRITICAL|WARNING|ADVISORY)\b/.test(css), "no uppercase severity selectors left in CSS");
for (const s of ["suspected", "confirmed", "resolved", "dismissed"]) assert(css.includes(`.chip.st-${s}`), `CSS styles .chip.st-${s}`);
// re-render keeps the same row nodes (no rebuild every 2 Hz tick)
const before = ids.targets.children.slice();
app.renderTargets([
  { incident_id: "I", target_id: "A", severity: "CRITICAL", tte_s: 11, gap_m: 470 },
  { incident_id: "I", target_id: "B", severity: "WARNING", tte_s: 29, gap_m: 1180 },
  { incident_id: "I", target_id: "C", severity: "ADVISORY", tte_s: 69, gap_m: 2880 },
  { incident_id: "I", target_id: "D", severity: "bogus", tte_s: null, gap_m: null }], { state: "CONFIRMED" });
assert(ids.targets.children.every((li, k) => li === before[k]), "target rows reused across refreshes");

// ---- 3. normal states render without null / undefined / NaN ----
const base = { incident_id: "I", ww_vehicle_id: "SIM-1", carriageway: "MYS", chainage_m: 15300, speed_kmph: 71,
  t_suspected: 1, t_emit: 0 };
app.renderIncident(Object.assign({}, base, { state: "SUSPECTED" }), []); noJunk("suspected", ids.incident);
assert(/Possible wrong-way/.test(ids.incident.textContent) && /^incident suspected( flash)?$/.test(ids.incident.className));
app.renderIncident(Object.assign({}, base, { state: "CONFIRMED", t_confirmed: 2, min_tte_s: 19, gantries_now: ["G"] }), []);
noJunk("confirmed", ids.incident);
app.renderIncident(Object.assign({}, base, { state: "RESOLVED", t_confirmed: 2, t_resolved: 3, resolve_reason: "stopped" }), []);
noJunk("resolved", ids.incident);
assert(/Reason: stopped/.test(ids.incident.textContent));
app.renderIncident(null, [Object.assign({}, base, { state: "RESOLVED", t_resolved: 3, resolve_reason: "stopped" })]);
noJunk("idle", ids.incident);
assert(/Corridor clear/.test(ids.incident.textContent) && /^incident idle( flash)?$/.test(ids.incident.className));
app.renderTargets([], null); noJunk("targets empty", ids.targets);
app.renderGantries({}); noJunk("gantries", ids.vms);
assert.strictEqual(ids.vms.children[ids.vms.children.length - 1].children.length, 0, "no lit sign panels when all blank");
assert.strictEqual(ids.gCount.textContent, "All blank");
app.renderTimeline([]); noJunk("timeline empty", ids.timeline);
assert.strictEqual(ids.incident.attrs["aria-live"], undefined, "incident card is not a live region (no 2 Hz chatter)");

// ---- 4. stream status states ----
app.setStream("open", 0);
assert.strictEqual(app.streamState(null, 0)[0], "connecting");
assert.strictEqual(app.streamState({ connected: false }, 0)[0], "down");
assert.strictEqual(app.streamState({ connected: true, stream_age_ms: null }, 0)[0], "waiting");
assert.strictEqual(app.streamState({ connected: true, stream_age_ms: 800 }, 0)[0], "live");
assert.strictEqual(app.streamState({ connected: true, stream_age_ms: 9000 }, 0)[0], "stale");
app.setStream("open", 1000);
assert.strictEqual(app.streamState({ connected: true, stream_age_ms: 100 }, 9000)[0], "down", "no SSE message for 8 s");
app.setStream("error", 0);
assert.strictEqual(app.streamState({ connected: true, stream_age_ms: 100 }, 0)[0], "down");

// ---- 5. no data yet: never claim the corridor is clear ----
app.renderIncident(null, [], "connecting");
assert(!/Corridor clear/.test(ids.incident.textContent) && /Connecting/.test(ids.incident.textContent));
app.setStream("open", 0);
app.render({ t: 0, connected: true, stream_age_ms: null, vehicles: [], incidents: [], targets: [], gantries: {}, log: [], stats: {} });
assert(/Waiting for pipeline output/.test(ids.incident.textContent), ids.incident.textContent);
noJunk("waiting", ids.incident);

// ---- 6. dismissed suspicion: its own truthful state, never "Confirming" ----
app.renderIncident(Object.assign({}, base, { state: "DISMISSED", t_resolved: 3, resolve_reason: "not_sustained" }), []);
noJunk("dismissed", ids.incident);
assert(/Suspicion dismissed/.test(ids.incident.textContent), ids.incident.textContent);
assert(!/Confirming|Vehicles warned|Resolved/.test(ids.incident.textContent), ids.incident.textContent);
assert(/Dismissed/.test(ids.incident.textContent));
assert(/not sustained/.test(ids.incident.textContent) && /no one was warned/.test(ids.incident.textContent));

// ---- 7. threat path: exact interpolated end points, short paths, reverse and invalid input ----
const R2 = { chainages: [0, 100, 200, 300, 300], carriageways: { MYS: [[0, 0], [1, 0], [2, 0], [3, 0], [3, 0]] },
  gantries: [] };
app.setRoad(R2);
const coords = (f) => f && f.geometry.coordinates.map((c) => c.map((x) => +x.toFixed(6)));
assert.deepStrictEqual(coords(app.slice("MYS", 150, 250)), [[1.5, 0], [2, 0], [2.5, 0]]);
assert.deepStrictEqual(coords(app.slice("MYS", 250, 150)), coords(app.slice("MYS", 150, 250)), "reverse direction");
assert.deepStrictEqual(coords(app.slice("MYS", 120, 160)), [[1.2, 0], [1.6, 0]], "shorter than vertex spacing");
assert.deepStrictEqual(coords(app.slice("MYS", -50, 400)), [[0, 0], [1, 0], [2, 0], [3, 0]], "clamped to the road");
assert.deepStrictEqual(coords(app.slice("MYS", 280, 300)), [[2.8, 0], [3, 0]], "duplicate end chainage");
for (const [a, b] of [[100, 100], [NaN, 200], [null, 200], ["x", 1]]) assert.strictEqual(app.slice("MYS", a, b), null);
assert.strictEqual(app.slice("BLR", 0, 100), null, "unknown carriageway");
app.setRoad(ROAD);

// ---- 8. incident retention uses the gateway clock (t_recv), not a skewed Condense t_emit ----
const res = { incident_id: "R", state: "RESOLVED", t_recv: 100000, t_emit: 100000 - 3600000 };   // transform 1 h behind
assert.strictEqual(app.pickIncident([res], 130000), res, "recently resolved incident still shown");
assert.strictEqual(app.pickIncident([Object.assign({}, res, { t_emit: 100000 + 3600000 })], 170000), null,
  "clock ahead does not pin it either");
assert.strictEqual(app.pickIncident([{ incident_id: "O", state: "RESOLVED", t_emit: 100000 }], 130000).incident_id, "O",
  "older gateways without t_recv still work");

// ---- 9. map library missing: no exception, a clear note, the rest of the console still renders ----
(async () => {
  const notes = [];
  global.fetch = async () => ({ ok: true, json: async () => ROAD_FULL });
  const ROAD_FULL = Object.assign({ chainages: [0, 100], carriageways: { MYS: [[76, 12.5], [76.1, 12.5]],
    BLR: [[76, 12.49], [76.1, 12.49]] }, attribution: "x" }, ROAD);
  global.EventSource = class { constructor() { notes.push("sse"); } };
  global.setInterval = () => 0;
  delete global.maplibregl;
  await app.init();
  assert(!ids.mapNote.hidden && /map library could not load/.test(ids.mapNote.textContent), ids.mapNote.textContent);
  assert(notes.includes("sse"), "stream still connects without the map");
  console.log("console render: hostile strings rendered as text only; severity classes match CSS; states clean; "
    + "dismissed, path interpolation, clock skew and missing MapLibre covered");
})().catch((e) => { console.error(e); process.exit(1); });
