# Counterflow Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Wrong-way-driver detection with targeted warnings, all processing on Condense, plus a read-only external console.

**Architecture:** Simulator (external) → Condense HTTP Input → `cf-detector` (stateful custom transform) → `cf-threat` (stateful custom transform) → Split utility → output topics → external FastAPI gateway (read-only, SSE) → browser console. One repo and one Docker image; `CF_ROLE` selects detector or threat. Each deployed app counts as its own connector.

**Tech Stack:** Python 3.11, kafka-python (pure Python, installs from the Tsinghua mirror), FastAPI + SSE (gateway only), MapLibre GL JS (CDN, pinned), pytest.

**Spec:** `../../../../research/CONFIGURE26_EXECUTION_BLUEPRINT.md` and `../../../../research/COUNTERFLOW_CONNECTOR_BUDGET.md` (the budget overrides the blueprint: confirmation lives in cf-detector and the gateway is external).

## Global Constraints
- Topics: `enma_cf_raw, enma_cf_matched, enma_cf_suspects, enma_cf_dlq, enma_cf_warnings, enma_cf_incidents, enma_cf_v2x_out, enma_cf_vms_out` (8 of 10). Groups: `enma_cg_detector, enma_cg_threat, enma_cg_gateway, enma_cg_probe`.
- Kafka: `20.219.168.118:9093`, SASL_PLAINTEXT, SCRAM-SHA-512, user `enma`. Password only from env `KAFKA_SASL_PASSWORD`; never in code, logs or git.
- Condense image: `pip install -i https://pypi.tuna.tsinghua.edu.cn/simple`; Dockerfile has FROM/WORKDIR/COPY/RUN/EXPOSE/CMD.
- Detection and threat logic live only in `cf/`. The gateway and UI must not compute who is at risk.
- All data synthetic (`"sim": true`); left-hand traffic.
- Detection constants: confirm window 5000 ms with at least 4 samples; against-flow needs speed ≥ 15 km/h, 1 m ≤ |lateral| ≤ 22 m, |cos(heading−bearing)| ≥ 0.5; off-road when |lateral| > 25 m. Threat: path 3000 m, gantries 5000 m, CRITICAL tte < 20 s, WARNING < 45 s, else ADVISORY; stale position 10 s; incident auto-resolve after 15 s with no update.

## Review Focus
1. Out-of-order or duplicate pings (ts ≤ last ts for that vehicle) must not reset a confirmation window → dropped to DLQ with reason `out_of_order`. Test: `test_detector_out_of_order_dropped`.
2. Process restart mid-incident: an open incident with no new data must not live forever → auto-resolves after 15 s. Test: `test_threat_incident_auto_resolves_without_updates`.
3. A single noisy sample during a real wrong-way run must not cancel confirmation → SUSPECTED survives one non-against sample. Test: `test_detector_tolerates_one_noisy_sample`.
4. A malformed JSON / missing field / non-numeric lat must not crash the transform → DLQ with reason. Test: `test_detector_invalid_to_dlq`.
5. Kafka broker drop: clients retry with backoff and never exit the process (`cf/kafka_io.run_forever`). Checked manually in M0 by restarting the probe.

---

### Task 1: Repo scaffold, config, Kafka I/O, road model
**Files:** `cf/config.py`, `cf/kafka_io.py`, `cf/geo.py`, `road/segment.json`, `scripts/build_road.py`, `tests/test_geo.py`, `requirements.txt`, `requirements-dev.txt`, `Dockerfile`, `.env.example`, `.gitignore`, `LICENSE`
**Interfaces (produces):**
- `config.TOPICS: dict[str,str]` (keys raw, matched, suspects, dlq, warnings, incidents, v2x, vms), `config.kafka_kwargs() -> dict` (kafka-python kwargs).
- `kafka_io.make_consumer(topics: list[str], group: str, offset="latest")`, `kafka_io.make_producer()`, `kafka_io.run_forever(topics, group, on_message: Callable[[str, dict], list[tuple[str,str,dict]]], on_tick: Callable[[], list[...]] | None, tick_s=1.0)`.
- `geo.Road.load(path) -> Road`; `Road.project(lat, lon) -> Proj(chainage_m: float, lateral_m: float, bearing_deg: float)`; `Road.point_at(chainage_m, lateral_m) -> (lat, lon)`; `Road.bearing_at(chainage_m) -> float`; `Road.length_m`; `Road.gantries: list[dict(id, chainage_m, carriageway)]`; lateral is positive to the LEFT of increasing chainage.
- [ ] Tests: `test_project_roundtrip` (`point_at(c, l)` → project ≈ (c, l) within 1 m for c in 0..L, l in ±15), `test_lateral_sign_left_positive`, `test_far_point_large_lateral`.
- [ ] Implement, run `pytest tests/test_geo.py`, commit.

### Task 2: cf-detector
**Files:** `cf/detector.py`, `tests/test_detector.py`
**Interfaces:** `Detector(road).process(raw: dict) -> list[(topic_key, key, value)]` where topic_key ∈ {matched, suspects, dlq}. Matched schema as in the blueprint §D, plus `carriageway` ("MYS" for +1, "BLR" for −1). Suspect message `{vehicle_id, state: SUSPECTED|CONFIRMED|CLEARED, prev_state, reason, ts, first_against_ts, t_gen_first, chainage_m, carriageway, dir_actual, speed_kmph}`.
- [ ] Tests: `test_normal_vehicle_never_suspected`, `test_wrong_way_confirmed_after_5s` (1 Hz against-flow pings → SUSPECTED at the first, CONFIRMED at ts ≥ first+5000), `test_glitch_two_samples_cleared_not_confirmed`, `test_service_road_ignored`, `test_detector_tolerates_one_noisy_sample`, `test_detector_out_of_order_dropped`, `test_detector_invalid_to_dlq`, `test_confirmed_cleared_after_stop_10s`.
- [ ] Implement, test, commit.

### Task 3: cf-threat
**Files:** `cf/threat.py`, `cf/main.py`, `tests/test_threat.py`
**Interfaces:** `ThreatEngine(road).on_matched(m)`, `.on_suspect(s) -> list[out]`, `.tick() -> list[out]` (stream time = max ts seen). Outputs to warnings (`target_type` vehicle|gantry, plus `severity, gap_m, tte_s, message, incident_id, ww_vehicle_id, t_gen_ww, t_emit`) and incidents (`incident_id, state SUSPECTED|DISMISSED|CONFIRMED|RESOLVED, ww_vehicle_id, carriageway, chainage_m, dir_actual, path_from_m, path_to_m, targets_now, targets_warned_total, gantries_now, t_suspected, t_confirmed, t_resolved, t_gen_first, t_emit`). `CF_ROUTE_DIRECT=1` also writes warnings straight to v2x/vms (fallback when Split is unavailable). `cf/main.py` dispatches on `CF_ROLE`.
- [ ] Tests: `test_targets_only_ahead_same_carriageway`, `test_tte_and_severity_bands`, `test_gantries_ahead_within_5km`, `test_suspect_then_cleared_is_dismissed`, `test_threat_incident_auto_resolves_without_updates`.
- [ ] Implement, test, commit.

### Task 4: Simulator, scenario test, probe
**Files:** `sim/simulator.py`, `scripts/probe.py`, `scripts/create_topics.py`, `tests/test_scenario.py`
**Interfaces:** `Scenario(road, n=60, seed=7).step(t_s: int, now_ms: int) -> list[raw]`; sinks `http|kafka|stdout`; env `CF_HTTP_URL`, `CF_HTTP_HEADERS` (JSON). Timeline: glitch at 20 s, service-road vehicle from 35 s, wrong-way vehicle at 50 s (stops at 110 s, gone at 140 s), loops every 180 s.
- [ ] Test `test_demo_scenario_end_to_end`: Scenario → Detector → ThreatEngine in process; asserts 0 confirmations before 50 s, wrong-way confirmed within 4–7 s of entry, ≥ 5 vehicle targets, glitch DISMISSED, wrong-way RESOLVED by 125 s.
- [ ] Implement, test, commit.

### Task 5: Read-only gateway and console
**Files:** `gateway/app.py`, `gateway/static/{index.html,app.js,style.css}`, `gateway/requirements.txt`
**Interfaces:** consumes matched, incidents, v2x, vms, dlq (group `enma_cg_gateway`, offset latest); `GET /events` SSE `snapshot` at 2 Hz; `GET /api/road`; `GET /healthz`. No detection logic.
- [ ] Manual check: with the simulator on the stdout→local pipeline (`scripts/local_pipeline.py` runs detector+threat in process for UI dev only, clearly labelled not-for-demo), the console shows the moving dots, incident card and countdowns.
- [ ] Commit.

### Task 6: Condense deployment (with the user, in the console) and submission docs
Steps follow blueprint §I and §L; README, declarations, diagrams.
