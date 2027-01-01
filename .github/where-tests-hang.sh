#!/usr/bin/env bash
# Runs the tests on macOS. If they fail because one hangs, this tells what its threads were doing.
#
#   where-tests-hang.sh zig build test --test-timeout 90s
set -uo pipefail

interval=20 # seconds, several times in the time that a test may take
samples=$(mktemp -d)

take_samples() {
  while sleep "$interval"; do
    pid=$(pgrep -nf 'zig-cache/o/[0-9a-f]+/test ') || continue
    sample "$pid" 1 100 -file "$samples/$(date +%s)" > "$samples/sample.log" 2>&1
  done
}
take_samples &
watcher=$!
"$@"
code=$?
kill "$watcher"
[ "$code" = 0 ] && exit 0

# A test that hangs is in three of them, one after another
last=""
count=0
for file in "$samples"/[0-9]*; do
  name=$(grep -oEm1 '[a-z_]+\.test\.[^(]+' "$file" | sed 's/ *$//')
  if [ "$name" = "$last" ]; then count=$((count + 1)); else count=1; fi
  last=$name
  if [ -n "$name" ] && [ "$count" = 3 ]; then
    echo "::group::The threads of '$name'"
    sed '/^Binary Images/,$d' "$file"
    echo "::endgroup::"
  fi
done
exit "$code"
