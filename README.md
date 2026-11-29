# Counterflow

**Seconds-scale wrong-way driver warnings for a whole expressway corridor, running on Condense.**

Counterflow watches vehicle telemetry on a 25 km stretch of the NH-275 Bengaluru–Mysuru Expressway. When a
vehicle drives against the traffic on its carriageway for 5 seconds, it confirms the incident, works out which
vehicles and roadside gantries are in the wrong-way driver's path, and sends each one a targeted warning with
its own time to encounter. All of that runs as a stream pipeline on Condense. An external, read-only console
shows the result.

Built solo for Configure 2026 (Condense × Bosch Mobility Platforms & Solutions). Team CFG-QBYF.

> **All vehicle data in this project is simulated.** There are no real vehicles, gantries or in-cab devices.
> The warnings are messages on Kafka topics; nothing is sent to real infrastructure.

![Counterflow console during a live wrong-way incident on the Condense pipeline](docs/screenshots/console/live-condense-confirmed-1440.png)

*The read-only console during a live run through Condense (29 Nov, 14:36 IST). The data is simulated.*

## Why it matters

India's road-accident report for 2023 (MoRTH, *Road Accidents in India 2023*) ranks driving on the wrong side
or lane indiscipline as the third-highest traffic-violation cause of road deaths: 9,432 fatalities, 5.46% of the
total. On a divided expressway, a wrong-way car and an oncoming car close at 150–200 km/h, so a 1 km gap
disappears in about 20 seconds. A warning that arrives minutes later, from a batch job or a phone call to the
control room, arrives after the crash.

Wrong-way detection itself is not new. Bosch already sells a cloud-based wrong-way driver warning that
advertises notification within about eight seconds. Counterflow does not claim to have invented the idea. What
it adds, and what this prototype demonstrates, is:

- **A corridor-wide threat model, not just a ramp check.** It tracks the wrong-way car along the whole stretch
  and keeps recomputing who is ahead of it, so a mid-corridor U-turn is handled the same way as a wrong
  exit-ramp entry.
- **Carriageway-aware map matching.** Each ping is projected onto the road to get distance along the road
  (chainage), a signed lateral offset (which carriageway, or off the road), and legal versus actual direction.
- **False-positive suppression.** A 5-second confirmation window with at least 4 samples, one noisy sample
  tolerated, and a dead-letter queue for bad records. A GNSS heading glitch is dismissed, and a car on the
  parallel service road 32 m away is ignored.
- **Per-vehicle fan-out with time to encounter.** Every vehicle ahead of the wrong-way car on its carriageway,
  within 3 km, gets its own warning with TTE = gap ÷ closing speed, banded CRITICAL (< 20 s), WARNING (< 45 s)
  or ADVISORY.
- **VMS routing.** Gantry signs within 5 km ahead get a sign message on a separate topic from in-cab (V2X)
  warnings.

## Architecture

![Counterflow architecture](docs/screenshots/architecture.png)

The deployed Condense pipeline (`cf-ingest` 1.0.1, `cf-detector` and `cf-threat` on `cfengine` 1.0.2, all running):

![Condense pipeline canvas](docs/screenshots/condense-pipeline.png)

```mermaid
flowchart LR
  subgraph Local["Outside Condense (allowed)"]
    SIM["sim/simulator.py<br/>120 simulated vehicles, 1 Hz<br/>scripted wrong-way car + 2 decoys"]
    GW["gateway/app.py<br/>READ-ONLY consumer<br/>FastAPI + SSE, MapLibre console"]
  end
  subgraph Condense["Condense pipeline (3 of 10 connectors)"]
    IN["cf-ingest<br/>custom Input app, HTTPS"]
    DET["cf-detector<br/>custom Transform, stateful<br/>map-match, 5 s window, DLQ"]
    THR["cf-threat<br/>custom Transform, stateful<br/>threat path, TTE, routing"]
  end
  subgraph Kafka["Shared Kafka, enma_ prefix (7 of 10 topics)"]
    RAW[(enma_cf_raw)]
    MAT[(enma_cf_matched)]
    SUS[(enma_cf_suspects)]
    DLQ[(enma_cf_dlq)]
    INC[(enma_cf_incidents)]
    V2X[(enma_cf_v2x_out)]
    VMS[(enma_cf_vms_out)]
  end
  SIM -- "HTTPS POST, JSON batch per second" --> IN --> RAW --> DET
  DET --> MAT & SUS & DLQ
  MAT & SUS --> THR
  THR --> INC & V2X & VMS
  MAT & INC & V2X & VMS & DLQ -. read only .-> GW
```

Every decision (map matching, confirmation, clearing, threat path, TTE, severity, V2X/VMS routing) is made by
`cf-detector` and `cf-threat` running on Condense. The console does no detection: it reads the output topics and
draws them. The simulator is an external data generator, as the rules allow.

This Condense v3 workspace has no HTTP Input connector and no Split or Alerts utility in its library, so
ingestion is our own Condense Input app (`cf-ingest`) and routing to the V2X and VMS topics happens inside
`cf-threat`. Topic contracts, app settings and environment variables: [docs/CONDENSE_SETUP.md](docs/CONDENSE_SETUP.md).

## How it works

**cf-detector** ([cf/detector.py](cf/detector.py)) keeps per-vehicle state:

- Validates each ping and dead-letters bad ones: not an object, missing fields, wrong types, more than 30 s
  stale, more than 5 s in the future, or out of order.
- Projects the ping onto the road polyline. A lateral offset over 25 m means off the road (the service road),
  and those vehicles are never flagged.
- Counts a ping as against the flow when it is on a carriageway, heading within about 60° of the road axis but
  the wrong way, 1–22 m from the centre line, and moving at 15 km/h or more.
- SUSPECTED on the first such ping, CONFIRMED after 5 s with at least 4 samples. One noisy sample is
  tolerated; a second one clears it as `not_sustained`.
- A confirmed incident clears after 10 s stopped, 5 s of legal direction, or leaving the road. While confirmed,
  it emits a heartbeat every 5 s so a restarted cf-threat can recover the incident.

**cf-threat** ([cf/threat.py](cf/threat.py)) keeps the latest position of every vehicle and the incident
lifecycle. Its clock is stream time (the largest event timestamp seen), so staleness does not depend on the
container clock. Positions older than 10 s are dropped, and an incident with no updates for 15 s auto-resolves.
Every second, for each confirmed wrong-way car, it:

- finds the vehicles ahead of it on its carriageway within 3 km, including stopped ones, and the gantries within
  5 km;
- computes each vehicle's TTE from the gap and the combined speed;
- publishes one warning per target to `enma_cf_v2x_out` (vehicles) or `enma_cf_vms_out` (gantries), plus an
  incident update.

**Simulator** ([sim/simulator.py](sim/simulator.py)) runs a deterministic 180 s timeline:

| Time | Event | Expected behaviour |
|---|---|---|
| 20 s | GNSS glitch: one normal car reports a reversed heading for 2 samples | suspected, then dismissed |
| 35 s | a car on the parallel service road, 32 m off, drives "against" the expressway | ignored |
| 50 s | wrong-way car enters the Mysuru-bound carriageway at the km 15.5 ramp | confirmed in about 5 s; vehicles and gantries ahead warned |
| 110 s | it brakes to a stop | resolved (`stopped`) |

Oncoming simulated drivers within 400 m of it keep left and slow down on their own. This is scripted behaviour,
not a reaction to Counterflow's warnings.

## Results

There are two kinds of numbers below, and they mean different things.

**1. Offline benchmark (reproducible, simulated).** `python scripts/benchmark.py` runs the same detector and
threat code in one process on the scripted scenario for seeds 1–10. It scores the results against the
simulator's true positions, using stream time throughout, so clocks don't matter. Result on this commit:

| Measure | Result |
|---|---|
| Wrong-way car confirmed | 10/10 seeds, 5.0 s after its first ping |
| False confirmations (any other vehicle) | 0 |
| GNSS glitch decoy dismissed | 10/10 |
| Service-road decoy ignored | 10/10 |
| Warned-target precision, per second while confirmed | 0.994–1.000 |
| Warned-target recall, per second while confirmed | 0.996–1.000 |

Read these for what they are. The scenario and the thresholds were written by the same person, so this shows
the logic is consistent and repeatable, not that it is accurate on real roads. The few misses are vehicles at
the 3 km edge of the path, where GNSS noise moves them across the boundary.

**Against simple baselines, on identical input.** `python scripts/baseline_comparison.py` feeds the same raw pings
for each seed to Counterflow and to two single-sample rules. Baseline A uses Counterflow's own map matching
without the 5 s confirmation; Baseline B uses a loose 50 m road snap. An alert is the moment a method would warn
other road users, counted per episode, not per ping. Method and limits: [docs/BASELINE_COMPARISON.md](docs/BASELINE_COMPARISON.md).

| Seeds 1–10 | Detected | False alert episodes | GNSS-glitch false alerts | Service-road false alerts | Detection delay |
|---|---:|---:|---:|---:|---:|
| Counterflow | 10/10 | 0 | 0 | 0 | 5.0 s |
| Baseline A (no confirmation window) | 10/10 | 11 | 10 | 0 | 0 s |
| Baseline B (loose road snap) | 10/10 | 26 | 10 | 10 | 0 s |

The 5 s delay is the price of not warning a corridor of drivers about a GPS glitch. It is a trade-off, and the
baselines are faster.

**2. Live run on Condense (measured, simulated input).** With the simulator on a laptop posting to cf-ingest
on Condense, and the console gateway on the same laptop, `scripts/live_capture.py` recorded one full cycle on
29 Nov 2026, 12:49–12:53 IST. The raw log is in [docs/evidence/live-run-2026-11-29.txt](docs/evidence/live-run-2026-11-29.txt).

| Measure | Result |
|---|---|
| Throughput through Condense | 120 positions/s (120 vehicles at 1 Hz), 0 dead-lettered |
| End-to-end latency, simulator → Condense → Kafka → console | p50 192–340 ms, p95 313–859 ms |
| GNSS glitch decoy | suspected 12:50:11, dismissed 12:50:15 (`not_sustained`) |
| Service-road decoy | never raised an incident |
| Wrong-way car | suspected 12:50:41, confirmed 12:50:47 |
| First warning after the car's first wrong-way ping | 5.2 s (the 5 s confirmation window plus pipeline time) |
| Vehicles warned during the incident | 12 (up to 9 at once); gantry G-MYS-12.5 lit |
| Resolution | 12:51:55, `stopped` |

Latency is measured on one clock. The simulator stamps `t_gen` and the gateway timestamps receipt on the same
machine, so the figure includes the internet round trip to Condense and has no clock skew. It does not measure
an in-cab device, because there isn't one.

After the transforms were updated to `cfengine` 1.0.1, a second cycle (13:05–13:07 IST) gave the same picture:
- glitch dismissed in 2 s;
- wrong-way car confirmed 4 s after it was suspected;
- first warning after 5.2 s;
- 11 vehicles warned and G-MYS-12.5 lit;
- end-to-end p50 173–315 ms.

The log is [docs/evidence/live-run-2026-11-29-v1.0.1.txt](docs/evidence/live-run-2026-11-29-v1.0.1.txt). Its
first lines show the restart replay described in the setup doc.

After the security update (`cfengine` 1.0.2, and `cfingest` 1.0.1 with a required token), a third cycle
(14:00–14:03 IST) ran entirely on authenticated ingest:
- wrong-way car confirmed 6 s after it was suspected;
- first warning after 6.3 s;
- 12 vehicles warned and G-MYS-12.5 lit;
- glitch dismissed;
- end-to-end p50 154–350 ms.

The log is [docs/evidence/live-run-2026-11-29-v1.0.2.txt](docs/evidence/live-run-2026-11-29-v1.0.2.txt). Its
first lines are the console's history from earlier cycles.

**Deployed version versus this commit.** The live runs above used `cfengine` 1.0.2, built from commit `541cda1`.
Commit `e8f35ba` added further pipeline fixes, all covered by tests and the offline benchmark:

- the threat path no longer reverses when a confirmed vehicle turns round;
- stale lifecycle events can't reopen incidents after a restart;
- malformed numbers are rejected.

Those fixes are not yet republished to Condense, so the live evidence does not cover them.

## Run it

Requirements: Python 3.11+, the event's Kafka SASL credential, and network access to the Condense sandbox.

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
cp .env.example .env            # once; then put the SASL credential in .env (scripts/set_kafka_password.sh)
.venv/bin/python -m pytest -q   # 126 tests, no network needed (2 use node if installed)
.venv/bin/python scripts/benchmark.py
```

Live, against the pipeline deployed on Condense:

```bash
set -a; . ./.env; set +a
.venv/bin/python scripts/probe.py                                # one ping through Condense, end to end
.venv/bin/python -m sim.simulator --sink http --url "$CF_HTTP_URL"
.venv/bin/uvicorn gateway.app:app --port 8000                    # console at http://127.0.0.1:8000
```

The console reads the output topics without a consumer group, so any number of copies can run at once.
`scripts/dev_ui_harness.py` runs the pipeline logic in-process to work on the UI without Kafka. Use
`--state idle|suspected|confirmed|resolved|stale|disconnected|waiting` to hold one deterministic UI state. It is
for development only and is not how the demo runs. Screenshots of every state at 375, 768 and 1440 px are in
[docs/screenshots/console/](docs/screenshots/console/).

| Variable | Used by | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME` | all | shared Kafka connection (defaults match the event cluster, user `enma`) |
| `KAFKA_SASL_PASSWORD` | all | SASL credential; required; never committed |
| `CF_TOPIC_PREFIX` | all | default `enma_cf_` |
| `CF_ROLE` | Condense apps | `ingest`, `detector`, `threat` (or `passthrough` for a smoke test) |
| `portNumber` / `PORT` | cf-ingest | listening port (Condense injects `portNumber`) |
| `CF_INGEST_TOKEN` | cf-ingest, simulator, probe | shared token; cf-ingest refuses to start without it and rejects POSTs without a matching `X-CF-Token` |
| `CF_INGEST_ALLOW_NO_TOKEN` | cf-ingest | `1` allows an unauthenticated endpoint; local development only |
| `CF_HTTP_URL`, `CF_HTTP_HEADERS` | simulator, probe | cf-ingest URL and optional headers |

## Limitations

- **Simulated data only.** No real telematics, no real gantries, no real V2X. The thresholds have not been
  tested against real GNSS traces.
- **Connected vehicles only.** The wrong-way car must be reporting its position. Inferring an unconnected
  wrong-way car from the evasive reactions of connected ones is designed but not built (the detector already
  flags `evasive` manoeuvres; nothing consumes the flag yet).
- **Single-instance state.** Detector and threat state lives in memory in one instance each. After a restart,
  the detector re-confirms within about 5 s and cf-threat recovers confirmed incidents from the heartbeat, but
  scaling out would need keying by road segment so one instance sees a whole stretch.
- **At-most-once delivery.** `kafka-python` with auto-commit and `acks=1`. A warning can be lost on a broker
  failure; the next one follows within a second.
- **Ingest authentication is a single shared token** (`X-CF-Token`), with no rotation, per-device identity
  or rate limiting. See [docs/SECURITY_REVIEW.md](docs/SECURITY_REVIEW.md).
- **One road.** One 25 km polyline with hand-placed gantries and one ramp.

## Declarations

**AI assistance.** Claude Code (Anthropic) wrote most of the code, tests, documentation and console under the
author's direction during the 48-hour window. It also drove the Condense console through the Claude in Chrome
extension to publish and deploy the apps. Every behaviour claimed here is covered by the test suite
(`pytest`), the benchmark script or the live run described above.

**Third-party software and data.**

| Item | Licence | Use |
|---|---|---|
| kafka-python 3.0.13 (vendored wheel) | Apache-2.0 | Kafka client in the Condense apps |
| FastAPI, Uvicorn, httpx, pytest | MIT / BSD-3-Clause | console gateway, simulator HTTP sink, tests |
| MapLibre GL JS 4.7.1 | BSD-3-Clause | console map |
| CARTO Dark Matter basemap | CARTO attribution terms; data © OpenStreetMap contributors | console basemap tiles |
| OpenStreetMap data, via an OSRM route | ODbL 1.0, © OpenStreetMap contributors | road geometry in `road/segment.json` |
| Barlow, Doto (Google Fonts) | SIL Open Font License 1.1 | console fonts |

Counterflow itself is MIT-licensed ([LICENSE](LICENSE)).
