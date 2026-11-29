# Condense setup runbook (M0 → full pipeline)

Workspace **Enma** · team CFG-QBYF · repo `Sahvendra7/counterflow` (private until submission). Never paste the SASL password into Discord, screenshots, code or this file.

## Step 1: credentials (2 min)
1. Kafka Portal (https://kafka-sandbox.condense.io/) → **Connection Details → SASL Credentials**. This is **not** the portal login password.
2. Copy `counterflow/.env.example` to `counterflow/.env` and put that credential in `KAFKA_SASL_PASSWORD=`. `.env` is git-ignored.

## Step 2: topics (5 min)
Either tell Claude ".env is ready" (it runs `scripts/create_topics.py`), or create these in the Kafka Portal with 1 partition each:

`enma_cf_raw` · `enma_cf_matched` · `enma_cf_suspects` · `enma_cf_dlq` · `enma_cf_warnings` · `enma_cf_incidents` · `enma_cf_v2x_out` · `enma_cf_vms_out`

## Step 3: HTTP Input connector, connector #1 (10 min)
Pipeline canvas → add Input → **HTTP** (Webhook mode).
- Name: `cf-http-in`
- Payload format: JSON
- Output Kafka topic: `enma_cf_raw`
- Auth: API Key if offered (keep the key out of git). Otherwise None.
- Deploy. Copy the **webhook URL** into `.env` as `CF_HTTP_URL=`. If an API-key header is needed: `CF_HTTP_HEADERS={"x-api-key":"..."}` (exact header name as shown).

## Step 4: custom transform `cfdetector`, connector #2 (15 min)
Applications → New Application:
- Name: `cfdetector` (lowercase letters only, the safest reading of the naming rules)
- Git: GitHub → `Sahvendra7/counterflow` → branch `main`. Clone path, if asked: `/home/condense/workspace`.
- ENVs:
  `CF_ROLE=detector` · `KAFKA_BOOTSTRAP_SERVERS=20.219.168.118:9093` · `KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT` · `KAFKA_SASL_MECHANISM=SCRAM-SHA-512` · `KAFKA_SASL_USERNAME=enma` · `KAFKA_SASL_PASSWORD=<SASL credential, Password/secret type>` · `CF_GROUP=enma_cg_detector`
  If the form insists on Input/Output Topic fields, use `enma_cf_raw` → `enma_cf_matched`.
- Build: Docker image name `counterflow` (name only, no registry URL), tag `v0.1.0`. Watch the logs; pip uses the Tsinghua mirror.
- **Publish** as Transform `v1` straight away (drafts die after 3 h idle).
- Pipeline → Add Transform → Custom → `cfdetector v1` → input `enma_cf_raw`, outputs `enma_cf_matched` (+ suspects, dlq) → Deploy.

## Step 5: prove it (Claude runs this)
`python scripts/probe.py` posts one ping to `cf-http-in` and waits for it on `enma_cf_matched`. Success means the external simulator → Condense HTTP Input → Condense transform → output topic → local read-only consumer path works.

## Step 6: rest of the pipeline (after M0 passes)
- **`cfthreat`**, connector #3: same repo and image tag, but `CF_ROLE=threat`, `CF_GROUP=enma_cg_threat`. Inputs `enma_cf_matched` + `enma_cf_suspects`; outputs `enma_cf_warnings` + `enma_cf_incidents`.
- **Split utility `cf-route-split`**, connector #4 if it counts: source `enma_cf_warnings`, strategy First Match. Profile `vehicle`: `target_type` Equals `vehicle` → `enma_cf_v2x_out`. Profile `gantry`: `target_type` Equals `gantry` → `enma_cf_vms_out`.
  - If Split isn't available, set `CF_ROUTE_DIRECT=1` on `cfthreat` instead and say so in the README.

## Write down while you're in there (needed for the README / budget)
- [ ] Connector count shown after each deploy
- [ ] Does Split count as a connector?
- [ ] Is there a message-level "Alerts" utility (duration + group by)? (Optional extra, not needed)
- [ ] Exact HTTP Input URL format (no keys)
