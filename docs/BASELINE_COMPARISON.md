# Baseline comparison: Counterflow versus simple wrong-way rules

All traffic here is simulated. These results describe the scripted simulator scenario only and say nothing about
real-world accuracy.

Reproduce:

```bash
python scripts/baseline_comparison.py --json docs/evidence/baseline-comparison.json
```

Raw output: [evidence/baseline-comparison.txt](evidence/baseline-comparison.txt) and
[evidence/baseline-comparison.json](evidence/baseline-comparison.json). Tests: `tests/test_baseline_comparison.py`.

## Method

For each of the ten seeds used by `scripts/benchmark.py`, the simulator generates one 180 s cycle of raw pings
**once**. The same list is passed to all three methods, and a test asserts this. Ground truth comes from the simulator:

- `SIM-DL3C-0007` is the only wrong-way vehicle.
- Every other vehicle is legal traffic, including the GNSS-glitch decoy (2 reversed-heading samples at t = 20 s)
  and the service-road car 32 m off the expressway at t = 35 s.

| Method | What it is |
|---|---|
| **Counterflow** | `cf.detector` + `cf.threat` from this repository, unmodified, run offline. This includes the `e8f35ba` fixes, which are not yet republished to Condense (Condense runs `cfengine` 1.0.2). Detection logic is the same in both; the comparison does not exercise the fixed paths (U-turn, restart replay, malformed input). |
| **Baseline A** | A single-sample rule on Counterflow's own map matching. It alerts on the first ping that is on the road, has a known carriageway, is heading opposite that carriageway's legal direction and is at ≥ 15 km/h. Matching is identical; there is no confirmation window. |
| **Baseline B** | The same single-sample rule with a loose 50 m road snap. The carriageway is the side of the centreline, with no 1–22 m lateral gate. |

The baselines live only in `scripts/baseline_comparison.py`. Production code was not changed to make the comparison work.

**Definitions**

- An **alert** is the event that would warn other road users. For Counterflow that is an incident reaching CONFIRMED. SUSPECTED warns nobody, so it is not an alert. For a baseline it is any ping meeting its rule.
- An **alert episode** starts when a vehicle's alert condition turns on and ends when it turns off. Episodes are counted, never pings; per-ping counts are in the raw output under `alert_pings`.
- A **false alert** is an alert episode for any vehicle other than the wrong-way car.
- **Detection delay** is the start of the first true episode minus the wrong-way car's first ping, in stream time.

## Results (seeds 1–10)

| Method | Detected | Missed | False alert episodes | GNSS-glitch false alerts | Service-road false alerts | Detection delay |
|---|---:|---:|---:|---:|---:|---:|
| Counterflow | 10/10 | 0 | **0** | **0** | **0** | 5.0 s |
| Baseline A | 10/10 | 0 | 11 | 10 | 0 | 0.0 s |
| Baseline B | 10/10 | 0 | 26 | 10 | 10 | 0.0 s |

The JSON evidence names every falsely alerted vehicle for each seed.

## What this shows, and what it does not

- **Sustained confirmation** removes the glitch alerts: Baseline A raises one per seed and Counterflow none. It also removes one further heading-noise alert (seed 4).
- **Carriageway-aware map matching** (the lateral gate) is what ignores the service road. Baseline A shares Counterflow's matching and also ignores it; Baseline B does not.
- **The cost is time.** Counterflow alerts 5 s after the wrong-way car's first ping, by design. Both baselines alert at once. At a 144 km/h closing speed, 5 s is about 200 m of road. That is the price of not warning a corridor of drivers about a 2-sample GPS glitch, and it is a design trade-off, not a free win.
- **Same recall:** all three methods detect the scripted wrong-way car every time. The scenario has one sustained wrong-way driver per cycle, so it cannot separate the methods on recall.
- **Not compared:** threat-path targeting, per-target time to encounter and VMS routing. The baselines only decide *whether* there is a wrong-way vehicle. The target precision and recall in `scripts/benchmark.py` cover the rest.
- **Limits of the evidence:** ten seeds of one scripted scenario, on simulated data. The baselines are simple rules chosen to isolate one mechanism each, not reimplementations of any product or competitor.
