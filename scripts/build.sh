#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"

rm -rf out out-test
mkdir -p out out-test

find src -name '*.java' > out/sources.txt
echo "[build.sh] Compiling $(wc -l < out/sources.txt) source files into out/..."
javac --release 17 -Xlint:all -Werror -d out @out/sources.txt
echo "[build.sh] Compilation succeeded."
