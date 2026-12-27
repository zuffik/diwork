#!/usr/bin/env bash
# Creates the tag v$VERSION on the commit $GITHUB_SHA and the GitHub release with the files in
# `files` and the text in `notes.md`. If an earlier attempt, or the owner by hand, has published
# exactly that already, there is nothing left to do.
set -euo pipefail

tag=v$VERSION

fail() {
    echo "::error::$1 See docs/releasing.md."
    exit 1
}

(cd files && sha256sum -c -- *.sha256)

# For an annotated tag, the second line is the commit.
tagged=$(git ls-remote origin "refs/tags/$tag" "refs/tags/$tag^{}" | tail -n 1 | cut -f 1)
if [ -n "$tagged" ] && [ "$tagged" != "$GITHUB_SHA" ]; then
    fail "The tag $tag is on another commit, $tagged."
fi

errors=$(mktemp)
if release=$(gh api "repos/$GITHUB_REPOSITORY/releases/tags/$tag" 2>"$errors"); then
    assets=$(jq -er '.assets | map("\(.digest) \(.name)") | join("\n")' <<<"$release")
    wrong=
    for file in files/*; do
        sum=$(sha256sum "$file" | cut -d ' ' -f 1)
        name=${file#files/}
        if ! grep -Fxq "sha256:$sum $name" <<<"$assets"; then wrong+=" $name"; fi
    done
    if [ -n "$wrong" ]; then
        fail "The release $tag is published, but these files are missing or different:$wrong."
    fi
    echo "The release $tag is published already, with all files."
elif grep -q 'HTTP 404' "$errors"; then
    gh release create "$tag" --repo "$GITHUB_REPOSITORY" --target "$GITHUB_SHA" \
        --title "$tag" --notes-file notes.md files/*
else
    cat "$errors" >&2
    exit 1
fi
