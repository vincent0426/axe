#!/usr/bin/env bash
# Tests for the shared shell helpers in tests/lib. Run by scripts/lint.
set -euo pipefail
shopt -s inherit_errexit
# shellcheck source=tests/lib/upstream.sh
. "$(dirname "$0")/upstream.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/axe-libtest.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
failed=0
check() { # description command...
  local what="$1"; shift
  if "$@" >/dev/null 2>&1; then echo "ok: $what"; else echo "FAIL: $what"; failed=1; fi
}
fails() { ! "$@"; }

printf 'payload' > "$tmp/file"
sha256="$(shasum -a 256 "$tmp/file" | cut -d' ' -f1)"
url="file://$tmp/file"

check "a matching digest is accepted" fetch_verified "$url" "$tmp/good" "sha256:$sha256"
check "and the download lands at dest" test -s "$tmp/good"
check "a mismatched digest is refused" fails fetch_verified "$url" "$tmp/bad" "sha256:${sha256//?/0}"
check "and nothing lands at dest" fails test -e "$tmp/bad"
check "nor a partial file" fails test -e "$tmp/bad.part"

check "the pinned version yields its digest" test "$(pinned_digest x 1.0 1.0 abc)" = abc
check "an override without a digest fails" fails pinned_digest x 2.0 1.0 abc
check "a pinned version without a digest fails" fails pinned_digest x 1.0 1.0 ""
check "an override is allowed with AXE_ALLOW_UNPINNED=1" env AXE_ALLOW_UNPINNED=1 bash -c \
  '. "$1" && [ -z "$(pinned_digest x 2.0 1.0 abc 2>/dev/null)" ]' _ "$(dirname "$0")/upstream.sh"
check "a digest failure inside \$(...) stops the script" fails bash -c \
  'set -euo pipefail; shopt -s inherit_errexit; . "$1"; d="$(pinned_digest x 2.0 1.0 abc)"; echo "$d"' _ "$(dirname "$0")/upstream.sh"

check "export_pinned refuses an abbreviated SHA" fails export_pinned https://example.invalid/x.git 28041b5 "$tmp/x"

exit "$failed"
