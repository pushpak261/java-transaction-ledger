#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
build="$(mktemp -d)"
trap 'rm -rf "$build"' EXIT
find src/main/java src/test/java -name '*.java' -print0 | xargs -0 javac --release 21 -d "$build"
java -cp "$build" dev.portfolio.ledger.LedgerTest
