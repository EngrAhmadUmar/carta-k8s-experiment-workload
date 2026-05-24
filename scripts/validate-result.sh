#!/usr/bin/env bash
# Validate a freshly produced result JSON against basic sanity checks.
set -euo pipefail
FILE="${1:?Usage: validate-result.sh path/to/result.json}"

python3 - "$FILE" << 'PY'
import json, sys
path = sys.argv[1]
with open(path) as f:
    data = json.load(f)

errors = []
sessions = data.get("userSessions") or data.get("userSessionSummary") or []
if not sessions:
    errors.append("no user sessions recorded")

zero_action_users = 0
for s in sessions:
    total = s.get("totalActions", 0)
    if total == 0:
        zero_action_users += 1

if zero_action_users:
    errors.append(f"{zero_action_users} user(s) with zero actions")

perf = data.get("performance") or {}
sr = perf.get("successRate")
if sr is not None and sr < 50:
    errors.append(f"very low success rate: {sr}%")

if errors:
    print("INVALID:", "; ".join(errors))
    sys.exit(1)

print("OK:", path)
print(f"  sessions={len(sessions)} successRate={sr}")
PY
