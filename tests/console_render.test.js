// Regression test for stored XSS in the console: Kafka-sourced strings must render as text, never markup.
// Run: node tests/console_render.test.js  (also run by tests/test_console_xss.py)
const assert = require("assert");

class Node_ {
  constructor(tag, text) { this.tagName = tag; this.children = []; this._text = text; this.className = ""; this.style = {}; }
  appendChild(c) { this.children.push(c); return c; }
  // like the browser: non-node arguments (even null) become text nodes
  replaceChildren(...c) { this.children = c.map((x) => (x instanceof Node_ ? x : new Node_("#text", String(x)))); }
  get textContent() { return this._text != null ? this._text : this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this.children = []; this._text = String(v); }
  set innerHTML(_) { throw new Error("innerHTML must not be used"); }
  get innerHTML() { throw new Error("innerHTML must not be used"); }
  all() { return [this, ...this.children.flatMap((c) => c.all())]; }
}
const ids = {};
global.document = {
  createElement: (t) => new Node_(t.toUpperCase()),
  createTextNode: (t) => new Node_("#text", t),
  getElementById: (id) => (ids[id] ||= new Node_("DIV")),
};
const app = require("../gateway/static/app.js");

const EVIL = '<img src=x onerror=alert(1)>';
const EVIL2 = '"><script>alert(2)</script>';
app.setRoad({ gantries: [{ id: "G-1", carriageway: "MYS", chainage_m: 12500 }] });

const inc = { incident_id: EVIL, state: EVIL2, ww_vehicle_id: EVIL, carriageway: EVIL, chainage_m: EVIL,
  speed_kmph: EVIL, resolve_reason: EVIL, first_warning_ms: EVIL, targets_warned_total: EVIL, min_tte_s: EVIL,
  gantries_now: EVIL, t_suspected: EVIL, t_confirmed: 1, t_resolved: null };
const snap = { t: 0, connected: true, stream_age_ms: 100, vehicles: [],
  incidents: [inc], targets: [{ incident_id: EVIL, target_id: EVIL, severity: EVIL2, tte_s: EVIL, gap_m: EVIL }],
  gantries: { "G-1": { message: EVIL } },
  log: [{ t: EVIL, state: EVIL, vehicle: EVIL, reason: EVIL, chainage_m: EVIL }],
  stats: { rates: {}, dlq_total: 0, p50_ms: null, dismissed_total: 0, offroad_now: 0 } };

app.render(snap);                                       // incident card + timeline + VMS
app.renderTargets(snap.targets);                        // render() only shows targets for CONFIRMED incidents
app.renderIncident(Object.assign({}, inc, { state: "RESOLVED" }));

for (const id of ["incident", "targets", "vms", "timeline"]) {
  const root = ids[id];
  const tags = new Set(root.all().map((n) => n.tagName));
  assert(!tags.has("IMG") && !tags.has("SCRIPT"), `${id}: markup element created from data`);
  for (const n of root.all()) {
    assert(!/[<>"]/.test(n.className), `${id}: data reached a class attribute: ${n.className}`);
    for (const v of Object.values(n.style)) assert(/^\d+(\.\d+)?%$/.test(v), `${id}: unsafe style ${v}`);
  }
}
assert(ids.timeline.textContent.includes(EVIL), "timeline shows the hostile id as text");
assert(ids.targets.textContent.includes(EVIL), "targets show the hostile id as text");
assert(ids.vms.textContent.includes(EVIL), "gantry shows the hostile message as text");
assert(ids.incident.textContent.includes(EVIL), "incident shows the hostile id as text");
assert.strictEqual(ids.targets.children[0].className, "target advisory");   // unknown severity -> allowlisted class
// a normal confirmed incident with missing optional fields must not print "null" / "undefined"
app.renderIncident({ incident_id: "I", state: "CONFIRMED", ww_vehicle_id: "SIM-1", carriageway: "MYS",
  chainage_m: 15300, speed_kmph: 71, t_suspected: 1, t_confirmed: 2, min_tte_s: 19, gantries_now: ["G-1"] });
assert(!/null|undefined|NaN/.test(ids.incident.textContent), "incident card: " + ids.incident.textContent);
console.log("console render: hostile strings rendered as text only");
