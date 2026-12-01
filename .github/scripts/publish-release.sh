#!/usr/bin/env bash
# Usage: publish-release.sh <os> <expected-archive-count>
#
# Attaches dist/mautrix-mattermost-<os>-*.tar.gz (and their .sha256 files) to
# the release for $GITHUB_REF_NAME, creating the release if it does not exist.
#
# Idempotent: a release that already exists for this tag (the other platform
# published first, a re-run, or one published by hand while CI was stalled)
# gets these files added or replaced and keeps its notes.
set -euo pipefail

os=$1
expected=$2
: "${GITHUB_REF_NAME:?}" "${GITHUB_REPOSITORY:?}"

ls -l dist
shopt -s nullglob
archives=(dist/mautrix-mattermost-"$os"-*.tar.gz)
if [ "${#archives[@]}" -ne "$expected" ]; then
  echo "expected $expected $os archives, found ${#archives[@]}" >&2
  exit 1
fi
files=(dist/mautrix-mattermost-"$os"-*)

# Check every archive against its checksum before it is published.
(cd dist && for a in "${archives[@]##*/}"; do shasum -a 256 -c "$a.sha256"; done)

if gh release view "$GITHUB_REF_NAME" --repo "$GITHUB_REPOSITORY" >/dev/null 2>&1; then
  gh release upload "$GITHUB_REF_NAME" "${files[@]}" --repo "$GITHUB_REPOSITORY" --clobber
else
  # Two publish jobs can race to create the release; if the other one won,
  # fall back to uploading into it.
  gh release create "$GITHUB_REF_NAME" "${files[@]}" \
    --repo "$GITHUB_REPOSITORY" \
    --title "$GITHUB_REF_NAME" \
    --generate-notes ||
    gh release upload "$GITHUB_REF_NAME" "${files[@]}" --repo "$GITHUB_REPOSITORY" --clobber
fi
