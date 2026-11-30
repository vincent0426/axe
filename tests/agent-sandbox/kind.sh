#!/usr/bin/env bash
# Runs upstream's sandboxd example templates (topology A: the runtime image;
# topology B: the binary copied into node:22-slim) on a kind cluster that
# already runs the agent-sandbox controller with extensions
# (`EXTENSIONS=true make deploy-kind` in the upstream checkout, which must be
# at the agent-sandbox commit pinned in tests/pins.sh). Each
# template runs once with sandboxd's image and once with axed's, changing
# only the image reference, and is driven by upstream's Go client example and
# by sdk-e2e.ts through the TypeScript SDK.
#
#   tests/run.sh kind <upstream checkout> <kind cluster> [sides...]
# sides default to "sandboxd axed".
set -euo pipefail
shopt -s inherit_errexit
[ $# -ge 2 ] || { echo "usage: tests/run.sh kind <upstream checkout> <kind cluster> [sides...]" >&2; exit 2; }
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
upstream="$(cd "$1" && pwd)"
cluster="$2"
shift 2
sides=("$@")
# shellcheck source=tests/pins.sh
. "$repo/tests/pins.sh"
head="$(git -C "$upstream" rev-parse HEAD)"
[ "$head" = "$AGENT_SANDBOX_COMMIT" ] || {
  echo "$upstream is at $head, not the pinned $AGENT_SANDBOX_COMMIT (tests/pins.sh)" >&2; exit 1; }
[ ${#sides[@]} -gt 0 ] || sides=(sandboxd axed)
published=us-central1-docker.pkg.dev/k8s-staging-images/agent-sandbox/sandboxd:latest-main
deploy="$upstream/examples/sandboxd-sandbox/deploy"
sdk="$upstream/clients/typescript/agentic-sandbox-client"

tmp="$(mktemp -d)"
applied=""

log() { printf '== %s\n' "$*" >&2; }
kctl() { kubectl --context "kind-$cluster" "$@"; }
cleanup() {
  [ -z "$applied" ] || kctl delete --ignore-not-found -f - <<<"$applied" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
# The Go client example and the SDK's port-forward use the default kubeconfig.
kind get kubeconfig --name "$cluster" > "$tmp/kubeconfig"
export KUBECONFIG="$tmp/kubeconfig"

build_image() { # side; sets image
  case "$1" in
    sandboxd) image=kind.local/sandboxd:e2e
              docker build -q -t "$image" -f "$upstream/packages/sandboxd/Dockerfile" "$upstream" >/dev/null ;;
    axed) image=kind.local/axed:e2e
          docker build -q -t "$image" "$repo" >/dev/null ;;
    *) echo "unknown side $1" >&2; exit 2 ;;
  esac
}

# Always rebuilt: a dist/ left from another checkout state would test the wrong SDK.
(cd "$sdk" && rm -rf dist && npm ci --silent && npm run -s build)
tsconfig="$tmp/tsconfig.json"
cat >"$tsconfig" <<JSON
{ "compilerOptions": { "strict": true, "noEmit": true, "module": "nodenext", "target": "es2023", "skipLibCheck": true,
    "types": ["node"], "typeRoots": ["$sdk/node_modules/@types"],
    "paths": { "agentic-sandbox-client": ["$sdk/dist/index.d.ts"] } },
  "files": ["$here/sdk-e2e.ts"] }
JSON
"$sdk/node_modules/.bin/tsc" -p "$tsconfig"
docker pull -q node:22-slim >/dev/null
kind load docker-image --name "$cluster" node:22-slim >/dev/null

failed=0
for side in "${sides[@]}"; do
  build_image "$side"
  kind load docker-image --name "$cluster" "$image" >/dev/null
  for topology in a-runtime-image b-inject-binary; do
    log "$side $topology"
    manifest="$(sed "s|$published|$image|g" "$deploy/$topology.yaml")"
    if ! grep -q "$image" <<<"$manifest" || grep -q "$published" <<<"$manifest"; then
      echo "image substitution failed for $topology" >&2; exit 1
    fi
    before="$(kctl get pods -n default -o name | sort)"
    applied="$manifest"
    kctl apply -f - <<<"$manifest" >/dev/null
    kctl wait --for=jsonpath='{.status.readyReplicas}'=1 sandboxwarmpool/sandboxd-warmpool --timeout=180s >/dev/null
    (cd "$upstream" && go run ./examples/sandboxd-sandbox/client -warmpool sandboxd-warmpool -namespace default \
      -cmd "$([ "$topology" = b-inject-binary ] && echo 'npm --version' || echo 'ls /bin/sh')") \
      || { log "FAIL $side $topology: Go client example"; failed=1; }
    kctl wait --for=jsonpath='{.status.readyReplicas}'=1 sandboxwarmpool/sandboxd-warmpool --timeout=180s >/dev/null
    node "$here/sdk-e2e.ts" "$sdk/dist" sandboxd-warmpool default || { log "FAIL $side $topology: sdk-e2e"; failed=1; }
    created="$(comm -13 <(echo "$before") <(kctl get pods -n default -o name | sort))"
    kctl delete -f - --wait=true <<<"$manifest" >/dev/null
    applied=""
    # shellcheck disable=SC2086
    [ -z "$created" ] || kctl wait --for=delete -n default --timeout=120s $created >/dev/null
  done
done
exit "$failed"
