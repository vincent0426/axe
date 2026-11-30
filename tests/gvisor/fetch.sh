# shellcheck shell=bash
# Sourced by run.sh and checkpoint.sh: the gVisor release pinned in
# tests/pins.sh, or GVISOR_RELEASE.
# shellcheck source=tests/lib/upstream.sh
. "$(dirname "${BASH_SOURCE[0]}")/../lib/upstream.sh"
gvisor_release="${GVISOR_RELEASE:-$GVISOR_RELEASE_PINNED}"

# Downloads the release bundle for an architecture, checks it against the
# pinned digest, and unpacks it into dest.
fetch_gvisor() { # dest arch
  local dest="$1" arch="$2" url digest tmp
  [ -x "$dest/runsc" ] && return
  url="https://storage.googleapis.com/gvisor/releases/release/$gvisor_release/$arch/gvisor.tar.bz2"
  local pin="GVISOR_SHA512_$arch"
  digest="$(pinned_digest "gVisor release" "$gvisor_release" "$GVISOR_RELEASE_PINNED" "${!pin:-}")"
  mkdir -p "$(dirname "$dest")"
  tmp="$(mktemp -d "$(dirname "$dest")/.gvisor.XXXXXX")"
  fetch_verified "$url" "$tmp/gvisor.tar.bz2" "${digest:+sha512:$digest}"
  mkdir "$tmp/out"
  tar -xjf "$tmp/gvisor.tar.bz2" -C "$tmp/out"
  rm -rf "$dest"
  mv "$tmp/out" "$dest"
  rm -rf "$tmp"
}
