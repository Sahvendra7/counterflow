"""The baseline comparison must feed identical input to every method, score them the same way, and reproduce."""
from scripts import baseline_comparison as bc
from tests.test_core import ROAD

T0, WW = bc.T0, bc.WW_ID
WW_START = T0 + bc.WW_AT * 1000


def test_scoring_counts_episodes_against_ground_truth():
    starts = {WW: [T0 + 1000, WW_START + 5000, WW_START + 9000],   # pre-scenario blip ignored, 2 true episodes
              "GLITCH": [T0 + 20000], bc.SVC_ID: [T0 + 35000, T0 + 36000], "OTHER": [T0 + 3]}
    s = bc.score(starts, 42, "GLITCH")
    assert s == {"detected": True, "delay_s": 5.0, "false_alert_episodes": 4,
                 "false_alert_vehicles": ["GLITCH", "OTHER", bc.SVC_ID], "glitch_false_alerts": 1,
                 "service_road_false_alerts": 2, "true_alert_episodes": 2, "alert_pings": 42}
    miss = bc.score({}, 0, "GLITCH")
    assert miss["detected"] is False and miss["delay_s"] is None and miss["false_alert_episodes"] == 0


def test_episodes_start_on_rising_edge_only():
    e = bc.Episodes()
    for alert, ts in [(True, 1), (True, 2), (False, 3), (True, 4)]:
        e.update("V", alert, ts)
    assert e.starts == {"V": [1, 4]} and e.pings == 3


def test_every_method_gets_the_same_frames_and_results_reproduce(monkeypatch):
    seen = []
    real = dict(bc.METHODS)

    def spy(fn):
        def run(road, frames):
            seen.append(id(frames))
            return fn(road, frames)
        return run

    monkeypatch.setattr(bc, "METHODS", {k: spy(v) for k, v in real.items()})
    first = bc.compare(ROAD, 7)
    assert len(seen) == 3 and len(set(seen)) == 1          # one shared input object for all three methods
    assert bc.generate(ROAD, 7)[0] == bc.generate(ROAD, 7)[0]
    assert bc.compare(ROAD, 7) == first                     # deterministic, not hardcoded constants
    cf, a = first["counterflow"], first["baseline_a"]
    assert cf["detected"] and cf["false_alert_episodes"] == 0 and cf["delay_s"] >= 5.0
    assert a["glitch_false_alerts"] >= 1                     # the single-sample rule alerts on the glitch decoy


def test_aggregate_is_computed_from_rows():
    r = {"detected": True, "delay_s": 5.0, "false_alert_episodes": 1, "glitch_false_alerts": 1,
         "service_road_false_alerts": 0}
    miss = dict(r, detected=False, delay_s=None, false_alert_episodes=0, glitch_false_alerts=0)
    agg = bc.aggregate({1: {k: r for k in bc.METHODS}, 2: {k: miss for k in bc.METHODS}})
    assert agg["counterflow"] == {"detected": 1, "missed": 1, "recall": 0.5, "false_alert_episodes": 1,
                                  "glitch_false_alerts": 1, "service_road_false_alerts": 0,
                                  "delay_s_min": 5.0, "delay_s_max": 5.0}
