#!/bin/bash
# Run on the private Mac checkout. Only aggregate counts leave the server.
set -euo pipefail
: "${RELAY_HOST:?configure the authorized SSH alias}"
scanner=${GITLEAKS:-.local/gitleaks}
"$scanner" version
"$scanner" git --redact --no-banner --log-opts=--all .
# Scan all nonignored working files including uncommitted files.
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
git ls-files --cached --others --exclude-standard -z | tar -c -f - --null -T - | tar -x -C "$stage" -f -
"$scanner" dir --redact --no-banner "$stage"
# Additional checks for ignored local diagnostic logs.
find .local -type f -name '*.log' -exec cat {} + | "$scanner" stdin --redact --no-banner
# This script does not return the credentials, fingerprints or raw log lines.
ssh "$RELAY_HOST" 'cd datamart-relay && python3 -' <<'PY'
from pathlib import Path
import os,stat,subprocess as sp
env=Path('.env')
assert stat.S_IMODE(env.stat().st_mode)==0o600
cfg=dict(line.split(b'=',1) for line in env.read_bytes().splitlines())
needles=[cfg[b'KAFKA_KEY'],cfg[b'KAFKA_SECRET']]
assert all(len(n)>12 for n in needles)
logs=sp.check_output(['docker','compose','logs','--no-color'],stderr=sp.STDOUT)
files=[Path('compose.yaml'),Path('nginx.conf'),*Path('data').glob('*.json'),*Path('.').glob('*.log')]
for data in [logs]+[p.read_bytes() for p in files]:
    if any(k in data for k in needles):raise SystemExit('private literal found')
print('remote .env 0600, exact Kafka ID / secret matches 0 in',len(logs.splitlines()),'Docker log lines and',len(files),'runtime metadata / diagnostic files')
PY
ssh "$RELAY_HOST" 'cd datamart-relay && docker compose logs --no-color' | "$scanner" stdin --redact --no-banner
echo 'PASS history, worktree, diagnostics and running service logs'
