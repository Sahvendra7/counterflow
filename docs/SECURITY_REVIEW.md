# Security and reliability review (29 Nov 2026, ~13:45 IST)

Baseline: commit `28426f2`. Condense transforms run `cfengine` 1.0.1 (source `fcdece8`); `cf-ingest` runs
`cfingest` 1.0.0. The scope was the findings of an external three-pass review, checked against the code. Nothing
here adds features, and ghost inference is still not built.

## Findings

| # | Finding | Severity | Status |
|---|---|---|---|
| S1 | Stored XSS in the console | High | Fixed in repo; takes effect on console reload |
| S2 | Ingest authentication optional; open when the token is unset | High | Fixed in repo; **deployed cf-ingest is still open** until republished with a token |
| S3 | Non-ASCII `X-CF-Token` header crashed the handler | Medium | Fixed in repo (same deployment note as S2) |
| R1 | Malformed `Content-Length` crashed the handler; missing length not handled | Medium | Fixed in repo |
| R2 | Kafka send failure escaped the handler; producer swapped out under concurrent requests | Medium | Fixed in repo |
| R3 | Requests could block 60 s on a broker outage | Medium | Fixed in repo |
| R4 | Listen backlog of 5: parallel clients got connection resets | Medium | Found by the new concurrency test; fixed in repo |
| R5 | Shared request counters updated without a lock | Low | Fixed in repo |
| C1 | cf-threat let an older position overwrite a newer one | Medium (correctness) | Fixed in repo; **needs cfengine 1.0.2** |
| C2 | Incident ids reused after a cf-threat restart | Low | Fixed in repo; needs cfengine 1.0.2 |
| C3 | Warnings lacked `v`; `sim` hard-coded to true | Low | Fixed in repo; needs cfengine 1.0.2 |
| C4 | cf-detector per-vehicle state never pruned | Low | Fixed in repo; needs cfengine 1.0.2 |
| U1 | Console regression introduced during the S1 fix (a stray "null"), plus stale cached assets | Low | Fixed and tested |

### S1. Stored XSS in the console (`gateway/static/app.js`)

**Root cause.** The incident card, target list, gantry signs and timeline were built as HTML strings and assigned
to `innerHTML`. They interpolated values from Kafka that start life in an HTTP POST to the ingest endpoint:
vehicle ids, states, reasons, severities and messages. Before S2, anyone who could reach the ingest endpoint
could plant a vehicle id such as `<img src=x onerror=…>`, and it would run in every operator's console. Raw ids
pass through cf-detector into `matched`, `incidents` and the warning topics.

**Fix.** Rendering now builds DOM nodes with a small `h()` helper.
- Every untrusted value is written as a text node.
- CSS classes come from allowlists: incident states, and severities `critical`/`warning`/`advisory`.
- Numbers go through `num()`, which drops anything that isn't a finite number.
- The only style written is a computed percentage.

No `innerHTML`, `outerHTML`, `insertAdjacentHTML` or `document.write` is left. Vehicle ids also reach the map,
but only as GeoJSON properties, which MapLibre never parses as HTML.

**Regression tests.**
- `tests/console_render.test.js`, run by `tests/test_console_xss.py`, loads the real `app.js` in Node with a
  minimal DOM where any `innerHTML` access throws.
- It feeds `<img src=x onerror=alert(1)>` and `"><script>alert(2)</script>` through every field and renderer.
- It asserts that no `IMG` or `SCRIPT` element is created, that the strings appear as plain text, and that no
  class or style value carries data.
- `test_console_has_no_html_sinks` greps the code for the four sinks.
- Against the previous `app.js` the Node test fails (checked).

**U1.** The rewrite first passed `null` to `replaceChildren`, which browsers render as the text "null". The
live console showed it. The fake DOM now behaves like a browser here, and a test asserts a normal confirmed
incident shows no "null", "undefined" or "NaN"; that test fails on the unfixed code (checked). Asset links now
carry a version query (`?v=4` at present), so a browser cannot keep running an old `app.js` after an update.

### S2 and S3. Ingest authentication (`cf/ingest.py`)

**Root cause.** The token check ran only `if token`, so an unset `CF_INGEST_TOKEN` meant no authentication.
The deployed connector has no token: the field is empty, as Vapr reported and the README stated. Separately,
`hmac.compare_digest` raises `TypeError` on non-ASCII `str` input, and `http.server` hands over header bytes
decoded as Latin-1.

**Fix.**
- `make_handler` raises if the token is empty unless `allow_no_token=True` is passed.
- `serve()` exits with code 2 if `CF_INGEST_TOKEN` is unset, unless `CF_INGEST_ALLOW_NO_TOKEN=1` is set
  explicitly for local development (it then logs a warning).
- `token_ok` compares bytes in constant time and returns False for a missing header, an empty config or any
  encoding.
- The token is never logged; the startup log says only "auth on/off".
- The simulator and `scripts/probe.py` send `X-CF-Token` from `CF_INGEST_TOKEN`. That variable lives only in
  git-ignored `.env` and the Condense Password field.

**Regression tests** (`tests/test_ingest.py`):
- valid token accepted;
- token missing, empty, wrong, one character long or one character short → 401;
- raw `\xff\xfe\xc3\xa9` header → 401 with no crash;
- empty or `None` config raises, and `serve()` with no token exits before opening a port;
- explicit dev mode accepts.

### R1 to R5. Request handling and the producer (`cf/ingest.py`, `cf/kafka_io.py`)

- **R1.** `int(Content-Length)` raised on junk, so the client got a dropped connection. Now:
  - missing length → 411;
  - non-numeric, negative or zero → 400;
  - over 1 MB → 413;
  - a short body → 400;
  - empty arrays and non-object items → 400.

  The handler has a 15 s socket timeout, so a client that never sends its promised body cannot hold a thread.
  Rejected requests close the connection, because their body may be unread.
- **R2.** A send exception propagated out of `do_POST`. The producer was also set to `None` and rebuilt while
  other threads might still be using it, and the old one was never closed. Now:
  - one `KafkaProducer` per process (thread-safe, and it reconnects by itself), created on first use under a
    lock with double-checked initialisation;
  - never replaced; closed once, at shutdown;
  - a failed send returns **503** `{"error": "Kafka unavailable, retry", "accepted": k}`.

  When a client retries a partly queued batch, cf-detector drops the repeats as `out_of_order`.
- **R3.** `max_block_ms` was kafka-python's default of 60 s, so during an outage every request thread hung for a
  minute. Ingest now uses 2 s, and the request gets its 503 quickly. The transforms' producers are unchanged.
- **R4.** The new 16-way concurrency test got `ECONNRESET`, because `ThreadingHTTPServer` listens with a backlog
  of 5. The `Server` subclass raises it to 128 and uses daemon threads.
- **R5.** `accepted`, `rejected` and `failed` counters live behind a lock; `/healthz` reports a snapshot.

**Regression tests.**
- A partial failure gives 503 with accurate counts, and the next request still succeeds.
- 80 concurrent requests of 5 records each give exactly 400 records and 400 counted.
- 32 threads × 200 `LazyProducer.get()` calls create one producer, and `close()` is idempotent.
- Malformed, negative, zero, huge and missing `Content-Length` each return the right code.

**Known limit.** 202 means queued in the producer, not acknowledged by the broker (`acks=1`, 5 retries). A
broker loss after queueing can still drop a batch. This is the at-most-once behaviour the README already states.

### C1 to C4. Threat and detector (`cf/threat.py`, `cf/detector.py`)

- **C1. Reachable, not theoretical.** cf-detector drops out-of-order pings only within its own in-memory state.
  When a transform restarts, its consumer resumes from the last committed offset and replays recent records. On
  29 Nov at 13:04 this replayed about a minute of backlog. The replayed `matched` records reach cf-threat after
  newer ones, and `on_matched` overwrote unconditionally, so for a moment a vehicle could be placed at an old
  position: wrong gap, wrong TTE, or dropped from the path. An old ping of the wrong-way car also refreshed its
  incident's timeout.

  **Fix.** Ignore a position whose `ts` is not newer than the stored one.

  **Tests:**
  - `test_older_position_does_not_overwrite_newer` (T2, then T1, then the same T2 with other data): position,
    gap 600 m, TTE 15.0 s and CRITICAL all unchanged.
  - `test_stale_replay_does_not_keep_an_incident_alive`.
- **C2.** Ids were `INC-{per-process counter}-{vehicle}`. After a cf-threat restart the counter starts at 1 again,
  so a new incident for the same vehicle got an old incident's id and merged with it in the console.

  **Fix.** `INC-{vehicle}-{first wrong-way ping ts}`. This is unique across restarts, and a heartbeat recovery of
  the same incident gets the same id back.

  **Test:** `test_incident_ids_unique_across_restart_and_stable_for_recovery`.
- **C3.** Warnings had no `v` and always said `sim: true`. Now:
  - warnings and incidents carry `v: 1`;
  - `sim` comes from the input record (the detector now passes `sim` on suspect events);
  - a confirmation refreshes it.

  **Test:** `test_warning_outputs_carry_schema_version_and_sim_flag`, covering simulated and real input.
- **C4.** cf-detector kept state for every vehicle id it ever saw. Every 5,000 records it now drops vehicles
  silent for over 2 minutes. That is safe because anything that old is rejected as `stale` before state is
  consulted. **Test:** `test_detector_forgets_idle_vehicles`.

  cf-threat's state was already bounded: positions expire after 10 s, and incidents time out after 15 s.

Detection and targeting behaviour are otherwise unchanged. The benchmark gives identical results on all 10 seeds
(seed 7, for example: confirm 5.0 s, precision 1.0, recall 1.0, 10 warned).

## Verification (executed 29 Nov, project venv `.venv`, Python 3.11.17)

| Command | Result |
|---|---|
| `python -m pytest tests/test_core.py -v` | 34 passed |
| `python -m pytest tests/test_gateway.py -v` | 2 passed |
| `python -m pytest tests/test_ingest.py -v` | 22 passed (also run 3 times in a row: no flakes) |
| `python -m pytest tests/test_console_xss.py -v` | 2 passed (needs `node`; skipped, not failed, without it) |
| `python -m pytest -v` | 60 passed, 0 failed, 0 errors, 60 collected |
| `node tests/console_render.test.js` | passed |
| `python scripts/benchmark.py` | 10/10 detected, 0 false confirmations, decoys 10/10, precision 0.994–1.000, recall 0.996–1.000 |

There were no collection or dependency failures. The dependencies are the declared `requirements-dev.txt` plus
the vendored `kafka-python` wheel. The reviewer's figure of "29 passing" was the core file alone.

The live console was checked in a browser during a real incident: card, steps, 8 targets, 14 timeline rows and
lit gantries rendered, with no "null".

## Deployment status (updated 29 Nov, 14:05 IST)

Everything above is deployed. `cfengine` 1.0.2 and `cfingest` 1.0.1 were both built from `541cda1`. cf-detector
and cf-threat run `counterflow:1.0.2`; cf-ingest runs 1.0.1 with `CF_INGEST_TOKEN` set.

Checked against the live HTTPS endpoint:
- no token → **401**;
- wrong token → **401**;
- valid token → **202**.

A full live cycle then ran on authenticated traffic
([docs/evidence/live-run-2026-11-29-v1.0.2.txt](evidence/live-run-2026-11-29-v1.0.2.txt)). Live records show
`v: 1`, `sim: true`, and incident ids of the form `INC-SIM-DL3C-0007-<first ping ts>`.

## Deployment implications (as written before the redeploy)

- **cfengine source changed** (`cf/threat.py`, `cf/detector.py`, `cf/kafka_io.py`). The running transforms
  (1.0.1, from `fcdece8`) do **not** contain C1 to C4. Bringing them in line needs a 1.0.2 build and the same
  in-place version switch used for 1.0.1. Expect the restart replay described in `docs/CONDENSE_SETUP.md`; with
  C1 deployed, that replay no longer moves positions backwards.
- **cfingest must be republished** for S2, S3 and R1 to R5. The order matters, because the new image refuses to
  start without a token:
  1. generate a token into local `.env` as `CF_INGEST_TOKEN`;
  2. set the same value in the cf-ingest connector's `CF_INGEST_TOKEN` field (type Password);
  3. switch the connector to the new version;
  4. restart the simulator with the token in its environment.

  Until then, **the deployed ingest endpoint is unauthenticated**. Its URL is not in the repository, but it is
  not secret either.
- The console change (S1, U1) needs only a gateway restart and browser reload; it is not part of any Condense app.

## Remaining risks

- The token is a single shared secret with no rotation or per-client identity, and the token is all that stops
  a client posting fake telemetry. For a demo that is proportionate; production would use per-device credentials.
- No rate limiting on ingest; a token holder can flood `enma_cf_raw`.
- The console has no authentication and binds to 127.0.0.1 by default. Exposing it publicly would show live
  positions to anyone.
- Deferred on purpose: container runs as root; CDN scripts without SRI (MapLibre from unpkg, fonts from Google);
  cosmetic frontend cleanup.
