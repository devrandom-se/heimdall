#!/usr/bin/env bash
set -euo pipefail

# Seeds the E2E source org with the fixed Heimdall test dataset.
# Removes earlier HE2E records first, so it can be re-run at any time.
#
#   ./seed.sh <target-org-alias>

if [ $# -ne 1 ]; then
  echo "Usage: $0 <target-org-alias>"
  exit 1
fi
ORG="$1"
DIR="$(cd "$(dirname "$0")" && pwd)"

for cmd in sf jq base64; do
  command -v "$cmd" > /dev/null || { echo "Error: $cmd is required"; exit 1; }
done

echo "Removing earlier HE2E records from $ORG..."
sf apex run --file "$DIR/apex/reset.apex" --target-org "$ORG" > /dev/null

echo "Importing records..."
sf data import tree --plan "$DIR/data/plan.json" --target-org "$ORG"

ACCOUNT_ID=$(sf data query --target-org "$ORG" --json \
  --query "SELECT Id FROM Account WHERE Name = 'HE2E Nordic Outdoor AB' LIMIT 1" \
  | jq -r '.result.records[0].Id')

upload() {
  local title="$1" file="$2"
  sf data create record --target-org "$ORG" --sobject ContentVersion --json --values \
    "Title='$title' PathOnClient='$(basename "$file")' FirstPublishLocationId='$ACCOUNT_ID' VersionData='$(base64 < "$file" | tr -d '\n')'" \
    | jq -r '"  \(.result.id // .message)"'
}
echo "Uploading files to $ACCOUNT_ID..."
upload "HE2E note" "$DIR/files/heimdall-e2e-note.txt"
upload "HE2E pixels" "$DIR/files/heimdall-e2e-pixels.png"

echo "Seeded $ORG."
