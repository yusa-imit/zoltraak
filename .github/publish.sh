#!/usr/bin/env bash
# Publishes the newest version of CHANGELOG.md: its tag, and the page of its release. The workflow
# `publish.yml` runs it, and only when somebody presses "Run workflow".
#
#   publish.sh plan              what there is to do, for the other jobs of the workflow
#   publish.sh publish [file...] do it, with the files for download
#
# The tag goes to the commit that gave build.zig.zon the version, so what came into main since then
# waits for the next one. A tag or a page that is there stays as it is, so all of it can run twice.
#
#   DRY_RUN  anything but "false" only shows the commit, the tag and the text
#   NOTES    "whole" for the whole part of CHANGELOG.md about the version, or "summary" for what
#            stands before its lists, and "Known issues"
#   CLOSING  the last sentence of the page: "changelog" and "README" in brackets become links
#   MORE     a file with more text for the page
set -euo pipefail

version=$(sed -nE 's/^## \[([0-9]+\.[0-9]+\.[0-9]+)\].*/\1/p' CHANGELOG.md | sed -n 1p)
if ! grep -qF ".version = \"$version\"" build.zig.zon; then
  echo "::error::CHANGELOG.md is at version '$version', and build.zig.zon is not"
  exit 1
fi
tag="v$version"
pages="https://github.com/$GITHUB_REPOSITORY/blob/$tag"

if git rev-parse --quiet --verify "refs/tags/$tag" >/dev/null; then
  has_tag=true
  commit=$(git rev-parse "refs/tags/$tag^{commit}")
else
  has_tag=false
  commit=$(git log -1 --format=%H -S".version = \"$version\"" -- build.zig.zon)
fi
if gh api "repos/$GITHUB_REPOSITORY/releases/tags/$tag" >/dev/null 2>&1; then
  has_page=true
else
  has_page=false
fi

# The part of CHANGELOG.md about the version, as Markdown for a page of a release.
notes() {
  printf '%s\n\n' "$(changes | one_line_each | absolute | sed '/./,$!d')"
  echo "$CLOSING" |
    sed 's|\[changelog\]|[changelog](CHANGELOG.md)|; s|\[README\]|[README](README.md)|' |
    absolute
  if [ -n "${MORE:-}" ]; then
    echo
    cat "$MORE"
  fi
}

changes() {
  git show "$commit:CHANGELOG.md" |
    awk -v head="## [$version]" -v whole="$([ "$NOTES" = whole ] && echo 1 || echo 0)" '
      index($0, "## [") == 1 { version = index($0, head) == 1; on = version; next }
      index($0, "### ") == 1 { on = version && (whole || $0 == "### Known issues") }
      on'
}

# Such a page shows the end of a line as one, so a paragraph has to be one line.
one_line_each() {
  awk '
    function flush() { if (line != "") print line; line = "" }
    /^ *```/ { flush(); print; in_code = !in_code; next }
    in_code || /^#/ || /^$/ { flush(); print; next }
    line == "" || /^ *- / || /^ *[0-9]+\. / { flush(); line = $0; next }
    { sub(/^ +/, ""); line = line " " $0 }
    END { flush() }'
}

# On that page, a link has to say where the file is.
absolute() {
  sed -E "s|\]\(([A-Za-z0-9_./-]+\.md)(#[^)]*)?\)|]($pages/\1\2)|g"
}

plan() {
  echo "$tag at $commit ($(git log -1 --format=%s "$commit"))"
  echo "tag there: $has_tag, page there: $has_page"
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    { echo "tag=$tag"; echo "commit=$commit"; echo "has_page=$has_page"; } >>"$GITHUB_OUTPUT"
  fi
}

publish() {
  plan
  local title="$tag" text blocked
  text=$(notes)
  if [ -z "$(echo "$text" | sed '$d')" ]; then
    echo "::error::CHANGELOG.md of $commit says nothing about $version"
    exit 1
  fi
  case "$text" in '**This version is experimental.**'*) title="$tag (experimental)" ;; esac

  if [ "$has_page" = true ]; then
    echo "There is nothing to do."
    return
  fi
  # https://docs.github.com/en/rest/releases/releases#create-a-release
  blocked=$(git diff --name-only --diff-filter=AM HEAD "$commit" -- .github/workflows)
  if [ "$has_tag" = false ] && [ -n "$blocked" ]; then
    echo "::error::GitHub lets no workflow tag a commit whose workflows are not those of main:" \
      "$blocked. Make the tag by hand, and run this again:" \
      "git tag -a $tag -m 'Release $tag' $commit && git push origin $tag"
    exit 1
  fi
  if [ "${DRY_RUN:-true}" != false ]; then
    printf '\nIt would publish "%s"%s with this text:\n\n%s\n' "$title" "${*:+ and $*}" "$text"
    return
  fi

  if [ "$has_tag" = false ]; then
    local object
    object=$(gh api "repos/$GITHUB_REPOSITORY/git/tags" -f tag="$tag" -f message="Release $tag" \
      -f object="$commit" -f type=commit --jq .sha)
    # Without this, the page makes a tag that has no message of its own.
    gh api "repos/$GITHUB_REPOSITORY/git/refs" -f ref="refs/tags/$tag" -f sha="$object" --silent ||
      echo "::warning::GitHub did not take the tag, so the page makes a plain one"
  fi
  printf '%s\n' "$text" >"$RUNNER_TEMP/notes.md"
  gh release create "$tag" "$@" --repo "$GITHUB_REPOSITORY" --target "$commit" \
    --title "$title" --notes-file "$RUNNER_TEMP/notes.md"
  echo "[$title](https://github.com/$GITHUB_REPOSITORY/releases/tag/$tag)" >>"$GITHUB_STEP_SUMMARY"
}

"$@"
