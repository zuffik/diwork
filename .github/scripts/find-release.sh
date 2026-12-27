#!/usr/bin/env bash
# Is the commit $GITHUB_SHA the merge of a release pull request? Then writes `release=true`
# and `version=…` to $GITHUB_OUTPUT. Fails if that cannot be told, or if it must not be released.
set -euo pipefail

fail() {
    echo "::error::$1 See docs/releasing.md."
    exit 1
}

# Right after a merge GitHub may not know the pull request yet, or not that it is merged. For
# a commit that was pushed without one, the answer stays empty.
pulls=
for attempt in 1 2 3 4; do
    if [ "$attempt" -gt 1 ]; then sleep 5; fi
    pulls=
    if answer=$(gh api "repos/$GITHUB_REPOSITORY/commits/$GITHUB_SHA/pulls"); then
        pulls=$(jq -ce arrays <<<"$answer") || pulls=
    fi
    # An empty text is no input for jq, and -e makes that a failure too.
    if jq -e --arg repo "$GITHUB_REPOSITORY" '
        length > 0 and all(.merged_at != null or .head.repo.full_name != $repo
            or (.head.ref | startswith("release-plz-") or startswith("release-fix-") | not))
        ' <<<"$pulls" >/dev/null; then break; fi
done
if [ -z "$pulls" ]; then fail "GitHub does not say which pull request this commit is from."; fi

version=$(cargo metadata --no-deps --format-version 1 | jq -er '.packages[0].version')
code=0
git ls-remote --exit-code origin "refs/tags/v$version" || code=$?

# A fork can use the same name for a branch, so the repository is compared as well.
pull=$(jq -r --arg repo "$GITHUB_REPOSITORY" --arg sha "$GITHUB_SHA" '
    [.[] | select(.merged_at != null and .merge_commit_sha == $sha
        and .base.ref == "main" and .head.repo.full_name == $repo
        and (.head.ref | startswith("release-plz-") or startswith("release-fix-")))][0]
    | select(. != null) | "\(.number) \(.head.ref)"' <<<"$pulls")
if [ -z "$pull" ]; then
    echo "This commit is not the merge of a release pull request: nothing to release."
    if [ "$code" = 2 ]; then
        echo "::warning::There is no tag v$version yet. If this was the merge of a release, see docs/releasing.md."
    fi
    exit 0
fi
number=${pull%% *}
branch=${pull#* }

# release-plz changes only the first three, and the README may go along with a release. What
# somebody makes by hand on a branch `release-fix-…` may change anything.
if [[ $branch == release-plz-* ]]; then
    files=$(gh api --paginate "repos/$GITHUB_REPOSITORY/pulls/$number/files?per_page=100")
    other=$(jq -rse '
        if (add | length) > 0 then add else error("GitHub names no files") end
        | map(.filename, .previous_filename // empty)
        - ["Cargo.toml", "Cargo.lock", "CHANGELOG.md", "README.md"] | join(", ")' <<<"$files")
    if [ -n "$other" ]; then
        fail "Not released: pull request #$number also changed $other."
    fi
fi

case $code in
0) fail "There is a tag v$version already." ;;
2) ;; # no such tag
*) exit "$code" ;;
esac

echo "Releasing $version from pull request #$number."
echo "version=$version" >>"$GITHUB_OUTPUT"
echo "release=true" >>"$GITHUB_OUTPUT"
