#!/usr/bin/env bash
# Points Casks/rune.rb at the latest published GitHub release.
#
# Reads the latest release of compilererrors/Rune, downloads its zip, checks
# the file against the digest GitHub reports, and writes the version and
# sha256 into the cask. Nothing else in the cask changes.
#
# Usage: scripts/update-homebrew-cask.sh           update the cask
#        scripts/update-homebrew-cask.sh --check   only report; exit 1 if behind
#
# CASK_FILE overrides the cask path (used by tests).

set -euo pipefail

repo="compilererrors/Rune"
cd "$(dirname "$0")/.."
cask="${CASK_FILE:-Casks/rune.rb}"
check_only=0
[ "${1:-}" = "--check" ] && check_only=1

fail() { printf 'update-homebrew-cask.sh: %s\n' "$*" >&2; exit 1; }
command -v gh >/dev/null || fail "Needs the GitHub CLI (gh)."
[ -f "$cask" ] || fail "No cask at $cask."

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

gh api "repos/$repo/releases/latest" > "$work/release.json" || fail "Couldn't read the latest release."

# Prints: version build asset_name asset_url digest
read -r version build asset url digest < <(python3 -I - "$work/release.json" <<'EOF'
import json, re, sys
release = json.load(open(sys.argv[1]))
tag = release["tag_name"]
match = re.fullmatch(r"v(\d+(?:\.\d+)+)-build(\d+)", tag)
if not match or release.get("draft") or release.get("prerelease"):
    sys.exit(f"The latest release {tag} isn't a published vX.Y-buildN release.")
version, build = match.groups()
name = f"Rune-{version}-macOS-arm64.zip"
assets = [a for a in release["assets"] if a["name"] == name]
if not assets:
    sys.exit(f"The release {tag} has no {name}.")
digest = (assets[0].get("digest") or "").removeprefix("sha256:")
if not re.fullmatch(r"[0-9a-f]{64}", digest):
    sys.exit(f"GitHub reports no sha256 digest for {name}.")
print(version, build, name, assets[0]["browser_download_url"], digest)
EOF
) || fail "The latest release can't be used."

current_version="$(sed -nE 's/^  version "([^"]+)"$/\1/p' "$cask")"
current_sha="$(sed -nE 's/^  sha256 "([0-9a-f]{64})"$/\1/p' "$cask")"
[ -n "$current_version" ] && [ -n "$current_sha" ] || fail "The cask has no version or sha256 line in the expected form."

if [ "$current_version" = "$version,$build" ] && [ "$current_sha" = "$digest" ]; then
    echo "The cask already points at $version (build $build)."
    exit 0
fi

echo "The cask points at $current_version; the latest release is $version (build $build)."
if [ "$check_only" = 1 ]; then
    echo "  version \"$version,$build\""
    echo "  sha256 \"$digest\""
    exit 1
fi

# The cask's url template must resolve to the release's own file.
expected_url="https://github.com/$repo/releases/download/v$version-build$build/$asset"
[ "$url" = "$expected_url" ] || fail "The release file is at $url, not $expected_url."
curl -fsSL --proto '=https' -o "$work/$asset" "$url" || fail "Couldn't download $asset."
actual="$(shasum -a 256 "$work/$asset" | cut -d' ' -f1)"
[ "$actual" = "$digest" ] || fail "The downloaded $asset has sha256 $actual, but GitHub reports $digest."

sed -E -i '' \
    -e "s/^  version \"[^\"]+\"$/  version \"$version,$build\"/" \
    -e "s/^  sha256 \"[0-9a-f]{64}\"$/  sha256 \"$digest\"/" \
    "$cask"
echo "Updated $cask to $version (build $build), sha256 $digest."
