# shellcheck shell=bash
# Pinned upstream sources and verified downloads, shared by the end-to-end
# suites and the benchmark. Sourcing this also sources tests/pins.sh.

# shellcheck source=tests/pins.sh
. "$(dirname "${BASH_SOURCE[0]}")/../pins.sh"
upstream_cache="${AXE_UPSTREAM_CACHE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.cache}"

# Exports the tree of one pinned commit (or only the given paths) into dest,
# replacing whatever dest held. The commit comes from a partial clone cached
# under tests/.cache, fetched by SHA when the cache does not have it yet.
export_pinned() { # url sha dest [paths...]
  local url="$1" sha="$2" dest="$3" src
  shift 3
  [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || { echo "pin for $url is not a full commit SHA: $sha" >&2; return 1; }
  src="$upstream_cache/$(basename "$url" .git)"
  if [ ! -e "$src/.git" ]; then
    rm -rf "$src"
    mkdir -p "$(dirname "$src")"
    git clone --quiet --filter=blob:none --no-checkout "$url" "$src"
  fi
  if ! git -C "$src" cat-file -e "$sha^{commit}" 2>/dev/null; then
    git -C "$src" fetch --quiet origin "$sha"
  fi
  rm -rf "$dest"
  mkdir -p "$dest"
  git -C "$src" archive "$sha" "$@" | tar -x -C "$dest"
}

# Prints the digest to check a download against: the pinned one when value is
# the pinned version, nothing when AXE_ALLOW_UNPINNED=1, and fails otherwise.
pinned_digest() { # what value pinned-value digest
  if [ "$2" = "$3" ] && [ -n "$4" ]; then
    echo "$4"
  elif [ "${AXE_ALLOW_UNPINNED:-0}" = 1 ]; then
    echo "warning: $1 $2 has no pinned digest; not verifying it (AXE_ALLOW_UNPINNED=1)" >&2
  else
    echo "$1 $2 has no pinned digest in tests/pins.sh; add one, or set AXE_ALLOW_UNPINNED=1" >&2
    return 1
  fi
}

# Downloads url to dest, checking its SHA-256 or SHA-512 digest first when
# one is given. dest appears only once the download is verified.
fetch_verified() { # url dest [sha256:hex | sha512:hex]
  local url="$1" dest="$2" want="${3:-}" got bits
  curl -fsSL -o "$dest.part" "$url"
  if [ -n "$want" ]; then
    bits="${want%%:*}"; bits="${bits#sha}"
    if command -v "sha${bits}sum" >/dev/null; then
      got="$("sha${bits}sum" "$dest.part" | cut -d' ' -f1)"
    else
      got="$(shasum -a "$bits" "$dest.part" | cut -d' ' -f1)"
    fi
    if [ "$got" != "${want#*:}" ]; then
      rm -f "$dest.part"
      echo "digest mismatch for $url: got $got, want ${want#*:}" >&2
      return 1
    fi
  fi
  mv "$dest.part" "$dest"
}

# Builds upstream sandboxd at the pinned commit with upstream's Dockerfile,
# labelled with the commit it was built from.
build_sandboxd() { # image-tag
  local src
  src="$(mktemp -d "${TMPDIR:-/tmp}/axe-sandboxd.XXXXXX")"
  export_pinned "$AGENT_SANDBOX_URL" "$AGENT_SANDBOX_COMMIT" "$src" go.mod go.sum internal packages/sandboxd
  docker build -q -f "$src/packages/sandboxd/Dockerfile" --build-arg GIT_SHA="${AGENT_SANDBOX_COMMIT:0:12}" \
    --label org.opencontainers.image.revision="$AGENT_SANDBOX_COMMIT" -t "$1" "$src" >/dev/null
  rm -rf "$src"
}
