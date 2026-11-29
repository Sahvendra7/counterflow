# Research dossier integration (29 Nov 2026, ~13:00 IST)

An independent research agent produced an eight-file dossier (`hackathon-research-dossier/00–07`). This note
records what we kept, what we corrected, and what we changed in the code as a result. The dossier audited an
older commit (`4160582`), before the move to Condense v3, so several of its findings describe code that no
longer exists.

## 1. What the dossier got right, wrong, or out of date

| Dossier claim or recommendation | Status | Evidence |
|---|---|---|
| Keep the track and the idea; don't pivot | **Kept** | Nothing in the competitor review changes this. |
| Position against Bosch's cloud wrong-way warning instead of claiming novelty | **Kept, now in README** | Bosch advertises about 8 s notification. README positions Counterflow on corridor-wide tracking, carriageway-aware matching, decoy suppression, per-vehicle TTE fan-out and VMS routing. |
| MoRTH 2023: wrong-side driving is the "#2 cause" of deaths | **Corrected** | Third-highest: 9,432 deaths, 5.46%. Corrected in README. |
| Deploy the native Split Utility 2.0, Data Utility, Geofence Utility | **Not possible here** | This Condense v3.0.0 workspace's library has only Scania, NATS↔Kafka bridges, NATS→MongoDB and Data Simulator. TrustStream, one of the strongest entries, also uses only custom apps. Routing lives in cf-threat. |
| Do not ship `CF_ROUTE_DIRECT=1` | **Obsolete** | The flag no longer exists. Routing to `v2x_out` and `vms_out` happens on Condense, in cf-threat, always. |
| Deploy an HTTP Input connector | **Done differently** | No HTTP Input in v3. `cf-ingest` is our own Condense Input app with Expose HTTPs. |
| Dockerfile uses the Tsinghua PyPI mirror | **Out of date** | The builder has no PyPI access at all; the `kafka-python` wheel is vendored in `wheels/`. |
| Docs say `confluent-kafka`, code uses `kafka-python` | **Fixed** | README and setup doc say `kafka-python`. The old blueprint in `research/` is outside the repo. |
| Latency is computed across two hosts' clocks | **Confirmed, fixed** | Gateway now times receive minus `t_gen` on one machine (see section 3). |
| SSE generator never checks for client disconnect | **Confirmed, fixed, and it caused a real bug** | See section 3. |
| `evasive` is computed but unused | **Confirmed; ghost inference not built** | See section 5. |
| RoadSense deploys MQTT + Split + Data + Postgres | **Unverified, likely overstated** | Its repo has a *planning guide* for those blocks; its README describes four custom stages. |
| `acks=1`, auto-commit, in-memory state | **Confirmed; documented as limits** | README Limitations. |
| Add a live false-alarm counter (from TrustStream) | **Done** | Console KPIs: false alarms dismissed, off-road ignored, rejected records. |
| Data Utility for patrol tickets, Postgres, auth, Vapr | **Rejected** | Not available, or no value before the deadline. |

## 2. Competitor review (repositories read directly with `gh`, 29 Nov)

- **TrustStream** (`mahak867/truststream`): six custom Condense apps and no prebuilt utilities. It publishes a
  held-out benchmark (precision 14% → 97%) with a script to reproduce it, a live end-to-end check script, CI,
  and a pipeline-canvas screenshot. **This is the bar.** The lesson is to measure and make it reproducible.
- **RoadSense** (`deepakm0003/Configure`): four custom stages (normalize, detect, fuse, alert), 31 tests, H3
  cells, `confluent-kafka`. Multi-vehicle consensus for potholes, which is minutes-scale and advisory.
- **FaultLine** (`pintu544/faultline`): TypeScript DTC triage with a recountable scorecard (120 → 6 incidents).
  It is honest that the deployed board replays a recorded run.
- **ClearPath** (`SamuSamath/clearpath-corridor-simulator`): custom Input connector with HTTPS for an ambulance
  corridor.

What Counterflow had to add to compete: a reproducible benchmark against ground truth
(`scripts/benchmark.py`), honest live measurements with a stated method, visible false-alarm counters, and
documentation that matches the deployed system. None of them works on seconds-scale cross-vehicle warnings.

## 3. Bugs found and fixed in this pass

1. **Stopped vehicles in the threat path got no warning** (`cf/threat.py`). Targets had to have
   `dir_actual == dir_legal`, but a stopped car's heading is noise, so a stalled car in the path could be
   skipped. This is the most dangerous case. Now only vehicles that are themselves moving the wrong way
   (`wrong_dir` and ≥ 5 km/h) are excluded. Test: `test_stopped_vehicle_in_path_is_warned_but_other_wrong_way_mover_is_not`.
2. **Gateway consumer group split the stream** (`gateway/app.py`). Two gateway processes in group
   `enma_cg_gateway` each got half the partitions. Seen live: 56 of 120 vehicles and no gantry messages at all.
   It happened because an old gateway would not exit, since uvicorn waits for open SSE streams. The gateway
   now assigns itself every partition with no group, so any number of viewers see everything.
3. **SSE stream never ended on disconnect**. The `/events` loop now stops when `request.is_disconnected()`.
4. **Cross-host latency**. Pipeline latency was `t_matched` (Condense clock) − `t_gen` (laptop clock). Now it is
   gateway receive time − `t_gen`, both on the laptop: true end-to-end through Condense with no skew. Same for
   "first warning sent after". Test: `test_latency_uses_local_receive_clock_and_dismissals_are_counted`.
5. Stale v2 wording ("HTTP Input connector", "Split") removed from code comments and docs.

Tests added: future timestamp to DLQ, direction-normal hysteresis, detector restart re-confirmation, threat
restart recovery from heartbeat, stale positions not targeted, stopped vehicle warned, gateway latency and
dismissal counting, rates decaying on quiet topics. 33 tests pass.

## 4. Current versus required

| Requirement | State | Evidence |
|---|---|---|
| Ingestion on Condense | ✅ deployed, running | cf-ingest (Input, HTTPS). `enma_cf_raw` receives about 121 msg/s across both partitions. |
| Detection on Condense, stateful | ✅ | cf-detector. `enma_cf_matched` mirrors raw, 56 + 65 msg/s per partition. |
| Confirmation, threat path, TTE, routing on Condense | ✅ | cf-threat. `enma_cf_incidents`, `v2x_out`, `vms_out` populated during incidents. |
| Topic contracts documented | ✅ | `docs/CONDENSE_SETUP.md` |
| Restart behaviour | ✅ tested in process, not tested live | the two restart tests above |
| Decoy suppression | ✅ | benchmark 10/10 and live dismissal |
| Dashboard read-only and accurate | ✅ after fixes 2 to 4 | the gateway has no detection code |
| Deployed code equals the submitted commit | ✅ | cfengine 1.0.1, built from `fcdece8`, runs both transforms; verified live at 13:05 IST |
| Ghost (unconnected) wrong-way inference | ❌ not built | section 5 |
| Pipeline canvas screenshot, demo video, form | ❌ to do | |

## 5. Ghost wrong-way inference: evaluation

`evasive` (hard braking ≤ −4 m/s², or a lateral jump ≥ 2.5 m within 1.5 s) is computed but nothing uses it.
Building inference properly needs:

- a simulator mode where the wrong-way car is present but sends no pings;
- per-carriageway buffers of evasive events;
- a fit showing at least 3 distinct vehicles whose evasive points move against the legal direction at 30–140 km/h;
- confidence thresholds, deduplication against a direct incident for the same car, and negative controls
  (traffic slowing for a stalled truck or a lane closure also produces evasive waves, which *advance with* the flow).

That is new detection logic carrying the highest false-positive risk in the system, and none of it is in place.
**Decision: do not build it before the 19:15 MVP freeze.** It is described as future work in the README. It can
be revisited only if the redeploy, screenshot and video are done early.

## 6. Ranked tasks before submission

1. ~~Republish `cfengine` 1.0.1 and redeploy both transforms~~ done 13:03 IST.
2. Pipeline canvas screenshot into `docs/`.
3. Record the demo video (under 5 minutes). Say that data is simulated, show the Condense canvas, and say the
   console is a read-only consumer of Condense output topics.
4. Final commit, copy the full SHA, and submit the Google Form in #announcements.
5. Optional, only if time is left: ghost inference per section 5.

## 7. Submission checklist

- [x] Pipeline deployed and running on Condense (3 of 10 connectors, 7 of 10 topics)
- [x] No secrets in the repository or its history (`.env` is git-ignored; scanned before going public)
- [x] README matches the deployed architecture; licences and AI use declared
- [x] Benchmarks have a reproducible method; simulated and real-world claims are kept apart
- [x] Deployed version equals the submitted commit (cfengine 1.0.1)
- [ ] Canvas screenshot
- [ ] Demo video
- [ ] Form submitted with the public repo URL and full commit SHA
