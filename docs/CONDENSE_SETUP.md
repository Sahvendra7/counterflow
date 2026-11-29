# Condense setup (as deployed)

This is how Counterflow runs in our Condense Core v3.0.0 workspace. It replaces an earlier plan written for
Condense v2 (HTTP Input connector + Split utility), neither of which exists in this workspace's library.

## Kafka topics

Created once in the Kafka Portal (`kafka-sandbox.condense.io` → Hackathon cluster → Topics → Bulk create).
Our SASL user can read and write `enma_*` topics but has no CREATE permission, so `scripts/create_topics.py`
cannot create them. Portal defaults: 2 partitions, 30-minute retention.

| Topic | Written by | Read by | Key | Contents |
|---|---|---|---|---|
| `enma_cf_raw` | cf-ingest | cf-detector | vehicle_id | simulator pings as received, plus `t_ingest` |
| `enma_cf_matched` | cf-detector | cf-threat, console | vehicle_id | ping + chainage, lateral offset, carriageway, legal and actual direction, `on_road`, `wrong_dir`, `against_flow`, `evasive` |
| `enma_cf_suspects` | cf-detector | cf-threat | vehicle_id | SUSPECTED / CONFIRMED (+5 s heartbeat) / CLEARED with reason |
| `enma_cf_dlq` | cf-detector | console | vehicle_id | rejected record + reason (`not_json_object`, `missing:…`, `bad_types`, `stale`, `future_ts`, `out_of_order`) |
| `enma_cf_incidents` | cf-threat | console | incident_id | incident lifecycle: SUSPECTED → DISMISSED, or CONFIRMED → RESOLVED, with path, targets, min TTE |
| `enma_cf_v2x_out` | cf-threat | console | target vehicle_id | in-cab warning per vehicle in the threat path: gap, TTE, severity, message |
| `enma_cf_vms_out` | cf-threat | console | gantry id | gantry sign message for gantries within 5 km ahead |

7 of the 10 allowed topics. Every record carries `"v": 1`; simulated records carry `"sim": true`.

## Applications (3 of the 10 allowed connectors)

Both apps are built by Condense from this public repository (cloned into `/home/condense/workspace` in the
code-server dev environment). Condense builds the root `Dockerfile`; the `kafka-python` wheel is vendored
in `wheels/` because the builder cannot reach PyPI.

| Pipeline block | App (version) | Published as | Settings |
|---|---|---|---|
| `cf-ingest` | `cfingest` 1.0.1 | Input connector | Expose HTTPs Server on, port 8080, `CF_ROLE=ingest` |
| `cf-detector` | `cfengine` 1.0.2 | Transform | `CF_ROLE=detector` (consumer group `enma_cg_detector`) |
| `cf-threat` | `cfengine` 1.0.2 | Transform | `CF_ROLE=threat` (consumer group `enma_cg_threat`) |

Environment variables on every block: `KAFKA_BOOTSTRAP_SERVERS=20.219.168.118:9093`,
`KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT`, `KAFKA_SASL_MECHANISM=SCRAM-SHA-512`, `KAFKA_SASL_USERNAME=enma`,
and `KAFKA_SASL_PASSWORD` (type Password; the SASL credential, never the portal login).

cf-ingest also needs `CF_INGEST_TOKEN` (type Password). From the code after `28426f2` onward, cf-ingest refuses to
start without it, and every POST must send the same value as `X-CF-Token`. Put the same value in local `.env`
so the simulator and probe send it. When republishing cfingest, set the token in the same save as the version
switch (or before it), never after: the new image will not start without it. Deployed since 29 Nov, 13:58 IST
(cfingest 1.0.1): no token → 401, wrong token → 401, valid token → 202.

The apps read and write the shared Kafka directly (the pattern other teams verified with the organisers);
the pipeline canvas shows the three blocks and their logs and metrics.

## Feeding it

```bash
python -m sim.simulator --sink http --url "https://app.condense.io/<cf-ingest id>/ingest"
```

The URL is shown on the cf-ingest connector. `scripts/probe.py` sends one marked ping and waits for it on
`enma_cf_matched`, which proves the ingest → Kafka → transform path in one command.

## Updating

`cfengine` 1.0.1 (from `fcdece8`), and later 1.0.2 and `cfingest` 1.0.1 (both from `541cda1`), were published from the dev environment with **Publish Application
→ Update Existing**. Each transform was then switched to 1.0.1 in place: open the block, **Edit**, pick the
version, **Save**. The environment variables, including the password, carry over. Before saving, check that the
form shows the existing values: twice on 29 Nov it opened with every field blank (stale page), and saving would
have cleared them. Reloading the pipeline page and opening the Environment Variables tab first fixed it.

On restart a transform resumes from its group's last committed offset. On 29 Nov it replayed about a minute of
backlog: cf-detector sent 991 replayed pings older than 30 s to `enma_cf_dlq` as `stale`, and cf-threat
replayed a few old incident transitions. It was back to live processing within seconds.
