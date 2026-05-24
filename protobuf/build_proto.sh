#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
ROOT="$(cd .. && pwd)"
mkdir -p build

PBJS="${ROOT}/node_modules/protobufjs-cli/bin/pbjs"
PBTS="${ROOT}/node_modules/protobufjs-cli/bin/pbts"

if [[ ! -x "$PBJS" ]]; then
  echo "protobufjs-cli not found. Run: npm install" >&2
  exit 1
fi

echo "Building CARTA protobuf modules..."
"$PBJS" -p shared -p control -p request -p stream -t static-module -o build/index.js --wrap es6 \
  shared/*.proto control/*.proto request/*.proto stream/*.proto
"$PBTS" -o build/index.d.ts build/index.js
echo "Done: protobuf/build/index.js"
