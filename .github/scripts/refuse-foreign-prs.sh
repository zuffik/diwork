#!/usr/bin/env bash
# release-plz takes any open pull request from a branch `release-plz-…` for its own, also one
# from a fork: it would give foreign code the title of a release. Fails if there is one.
set -euo pipefail

answer=$(gh api --paginate "repos/$GITHUB_REPOSITORY/pulls?state=open&per_page=100")
# Each page is an array. A fork that was deleted has no repository any more.
foreign=$(jq -rse --arg repo "$GITHUB_REPOSITORY" '
    if length == 0 then error("GitHub gave an empty answer") else add end
    | map(select((.head.ref | startswith("release-plz-"))
        and .head.repo.full_name != $repo) | "#\(.number)")
    | join(" ")' <<<"$answer")
if [ -n "$foreign" ]; then
    echo "::error::Not from this repository, but named like the release pull request: $foreign. Do not merge, close it and run this again, see docs/releasing.md."
    exit 1
fi
