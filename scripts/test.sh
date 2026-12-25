#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"

bash "$repo_root/scripts/build.sh"

find test -name '*.java' > out/test-sources.txt
echo "[test.sh] Compiling $(wc -l < out/test-sources.txt) test files..."
javac --release 17 -Xlint:all -Werror -cp out -d out-test @out/test-sources.txt

echo "[test.sh] Running the suites..."
java -cp "out:out-test" com.sluice.proxy.AllTests "$@"
echo "[test.sh] All suites passed."
