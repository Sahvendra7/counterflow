#!/usr/bin/env bash
# Writes counterflow/.env with the Kafka SASL credential. Input is hidden and nothing is printed.
set -euo pipefail
cd "$(dirname "$0")/.."
read -r -s -p "Paste the Kafka SASL credential (hidden), then press Enter: " PW; echo
[ -n "$PW" ] || { echo "Nothing entered; .env unchanged."; exit 1; }
[ -f .env ] || cp .env.example .env
python3 - "$PW" <<'PY'
import sys, re, pathlib
p = pathlib.Path(".env"); pw = sys.argv[1]
s = p.read_text()
s = re.sub(r"(?m)^KAFKA_SASL_PASSWORD=.*$", lambda _: "KAFKA_SASL_PASSWORD=" + pw, s)
p.write_text(s)
PY
chmod 600 .env
echo "Saved to .env (git-ignored)."
