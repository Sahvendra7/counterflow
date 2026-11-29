import os

os.environ["GATEWAY_NO_KAFKA"] = "1"
from gateway.app import State  # noqa: E402


def test_latency_uses_local_receive_clock_and_dismissals_are_counted():
    s = State()
    # t_matched comes from a skewed Condense clock; it must not affect the figure
    s.ingest("matched", {"vehicle_id": "A", "t_gen": 1000, "t_matched": 999_999, "on_road": True}, now=1150)
    s.ingest("incidents", {"incident_id": "I1", "state": "SUSPECTED", "ww_vehicle_id": "G"}, now=1200)
    s.ingest("incidents", {"incident_id": "I1", "state": "DISMISSED", "ww_vehicle_id": "G"}, now=1300)
    s.ingest("v2x", {"target_id": "A", "target_type": "vehicle", "incident_id": "I2", "t_gen_first": 500,
                     "t_emit": 9_999_999}, now=6000)
    assert list(s.lat) == [150] and s.first_warn["I2"] == 5500 and s.dismissed == {"I1"}


def test_rates_decay_when_topic_goes_quiet():
    s = State()
    s.ingest("dlq", {"reason": "stale"}, now=0)
    assert "dlq" not in {k for k, v in s.snapshot()["stats"]["rates"].items() if v}
