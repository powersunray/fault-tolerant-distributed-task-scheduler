#!/usr/bin/env bash
# Build in Linux temporary storage to avoid Windows/IDE locks on generated targets.
set -euo pipefail
source_dir=$(cd "$(dirname "$0")/.." && pwd)
build_dir=$(mktemp -d /tmp/worker-recovery.XXXXXX)
printf 'Verification workspace: %s\n' "$build_dir"
tar -C "$source_dir" --exclude=.git --exclude=target --exclude=__pycache__ -cf - . |
    tar -C "$build_dir" -xf -
cd "$build_dir"
java -version
mvn -version
mvn -B -ntp clean verify
printf '\nMeasurements (also retained in %s/worker/target):\n' "$build_dir"
cat worker/target/worker-recovery-metrics.csv
