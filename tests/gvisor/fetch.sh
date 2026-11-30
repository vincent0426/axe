# shellcheck shell=bash
# Sourced by run.sh and checkpoint.sh: the pinned gVisor release.
gvisor_release="${GVISOR_RELEASE:-20261123.2}"

# Downloads the release bundle for an architecture, checks it against the
# .sha512 gVisor publishes next to it, and unpacks it into dest.
fetch_gvisor() { # dest arch
  local dest="$1" url="https://storage.googleapis.com/gvisor/releases/release/$gvisor_release/$2" tmp
  [ -x "$dest/runsc" ] && return
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/axe-gvisor.XXXXXX")"
  curl -fsSL -o "$tmp/gvisor.tar.bz2" "$url/gvisor.tar.bz2"
  curl -fsSL -o "$tmp/gvisor.tar.bz2.sha512" "$url/gvisor.tar.bz2.sha512"
  if command -v sha512sum >/dev/null; then
    (cd "$tmp" && sha512sum -c --quiet gvisor.tar.bz2.sha512)
  else
    (cd "$tmp" && shasum -a 512 -c --quiet gvisor.tar.bz2.sha512)
  fi
  mkdir "$tmp/out"
  tar -xjf "$tmp/gvisor.tar.bz2" -C "$tmp/out"
  mkdir -p "$(dirname "$dest")"
  rm -rf "$dest"
  mv "$tmp/out" "$dest"
  rm -rf "$tmp"
}
