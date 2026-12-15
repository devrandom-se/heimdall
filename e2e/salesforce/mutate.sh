#!/usr/bin/env bash
set -euo pipefail

# Applies the second phase of the E2E dataset (updates, deletes, a new file
# version), to run between two Heimdall backup runs.
#
#   ./mutate.sh <target-org-alias>

if [ $# -ne 1 ]; then
  echo "Usage: $0 <target-org-alias>"
  exit 1
fi
DIR="$(cd "$(dirname "$0")" && pwd)"

sf apex run --file "$DIR/apex/mutate.apex" --target-org "$1"
