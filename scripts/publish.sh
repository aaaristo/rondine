#!/usr/bin/env bash
# Publishes every crate of the workspace to crates.io, dependencies first.
#
# Safe to run again: versions already on crates.io are skipped. crates.io accepts 5 brand-new
# crates at once and then one every 10 minutes, so the very first release waits and retries.
#
# Needs `cargo login` or CARGO_REGISTRY_TOKEN. Run `cargo publish --workspace --dry-run --locked`
# first: it builds every package, which this script therefore doesn't repeat.
set -euo pipefail
cd "$(dirname "$0")/.."

CRATES=(
  rondine-macros rondine rondine-fetch rondine-workflows rondine-jobs rondine-models rondine-mcp rondine-conformance rondine-deploy rondine-local rondine-s3 rondine-postgres rondine-k8s
  rondine-aws rondine-azure rondine-gcp rondine-cloudflare rondine-cli
  rondine-sandbox rondine-email
)

meta=$(cargo metadata --no-deps --format-version 1 --locked)
publishable=$(jq -r '.packages[] | select(.publish != []) | .name' <<<"$meta" | sort)
if [ "$publishable" != "$(printf '%s\n' "${CRATES[@]}" | sort)" ]; then
  echo "error: CRATES in $0 does not match the publishable crates of the workspace" >&2
  exit 1
fi
version=$(jq -r '.packages[] | select(.name == "rondine") | .version' <<<"$meta")

published() { # crate
  local body code
  body=$(mktemp)
  code=$(curl -sS --retry 3 -A rondine-release -o "$body" -w '%{http_code}' "https://index.crates.io/${1:0:2}/${1:2:2}/$1")
  case $code in
    200) jq -e --arg v "$version" -s 'any(.[]; .vers == $v)' "$body" >/dev/null ;;
    404) return 1 ;;
    *) echo "error: crates.io index answered $code for $1" >&2; exit 1 ;;
  esac
}

for crate in "${CRATES[@]}"; do
  if published "$crate"; then
    echo "$crate $version is already published"
    continue
  fi
  log=$(mktemp)
  until cargo publish -p "$crate" --locked --no-verify 2>&1 | tee "$log"; do
    grep -qiE '429|too many' "$log" || exit 1
    echo "crates.io rate limit reached; trying $crate again in 10 minutes"
    sleep 610
  done
done
echo "all crates are published at $version"
