#!/usr/bin/env bash
# Check that a commit can become a release, and write the text of the release on GitHub from its changelog.
#
#   scripts/release/github_release.sh VERSION COMMIT ENGINE            before the tag: only checks
#   scripts/release/github_release.sh VERSION COMMIT ENGINE tagged     after the tag, PyPI and the website: only checks
#   scripts/release/github_release.sh VERSION COMMIT ENGINE publish    the same checks, then the release is on GitHub FOR EVERYBODY
#
# ENGINE is the commit whose engine has been measured and qualified. Between it and COMMIT, only documents, examples, tests and the
# version may differ. A release that only repairs the last one comes from a branch of its tag: QUIXOTE_RELEASE_BRANCH=release/0.10.1 asks
# that branch in place of main. The script never makes a tag. It needs gh, and writes to build/release-check, or to
# $QUIXOTE_RELEASE_WORK/release-check.
set -uo pipefail

usage="usage: github_release.sh VERSION COMMIT ENGINE [tagged|publish]"
version=${1:?$usage} commit=${2:?$usage} engine=${3:?$usage} mode=${4:-check}
case $mode in check | tagged | publish) ;; *) echo "$usage"; exit 1 ;; esac
repository=kenn-io/quixote
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../.." || exit 1
work=${QUIXOTE_RELEASE_WORK:-$PWD/build}/release-check
mkdir -p "$work" || exit 1
bad=0

# say WHAT COMMAND...: whether the command succeeds.
say() {
  local what=$1
  shift
  if "$@"; then echo "ok: $what"; else echo "NO: $what"; bad=1; fi
}

branch=${QUIXOTE_RELEASE_BRANCH:-main}
git fetch -q origin "+refs/heads/$branch:refs/remotes/origin/$branch" || { echo "NO: git fetch"; exit 1; }
for name in "$commit" "$engine"; do
  [ "$(git rev-parse --verify --quiet "$name^{commit}")" = "$name" ] || { echo "NO: this is not a commit with all its 40 digits: $name"; exit 1; }
done
say "it is on $branch" git merge-base --is-ancestor "$commit" "origin/$branch"
say "it calls itself $version" grep -qxF "version = \"$version\"" <(git show "$commit:pyproject.toml")
# Everything but these files can change what is in a package: the sources, the build scripts, the workflows that build and publish
# the packages, and the versions of the libraries.
matters() {
  grep -vE '^(docs|examples|tests|benchmarks|scripts/release|\.github/assets)/|^[A-Z]+\.md$|^(zensical\.toml|renovate\.json)$|^(pyproject\.toml|uv\.lock)$|^\.github/workflows/(ci|docs|nightly|sanitizers|windows)\.yml$'
}
changed=$(git diff --name-only "$engine" "$commit" | matters)
say "the packages are built from the sources and with the scripts of ${engine:0:9}${changed:+, but these differ: $changed}" [ -z "$changed" ]
changed=$(git diff -U0 "$engine" "$commit" -- pyproject.toml uv.lock | grep '^[-+][^-+]' | grep -v '^[-+]version = ')
say "pyproject.toml and uv.lock differ only in the version${changed:+, but: $changed}" [ -z "$changed" ]

# A tag with a text of its own points to an object, and only the line with ^{} names the commit.
tag=$(git ls-remote --tags origin "refs/tags/v$version" "refs/tags/v$version^{}" | sort -k 2 | tail -n 1 | cut -f 1)
if [ "$mode" = check ]; then
  later=$(git diff --name-only "$commit" "origin/$branch" | matters)
  say "$branch has changed nothing in the packages since then${later:+, except: $later}" [ -z "$later" ]
  say "there is no tag v$version yet" [ -z "$tag" ]
  # Without a reviewer, the tag alone brings the packages to PyPI, before anybody has tried them.
  rules=$(gh api "repos/$repository/environments/pypi" --jq '[.protection_rules[].type] | join(" ")')
  say "somebody has to approve the upload to PyPI (rules of the environment pypi: ${rules:-none})" grep -qw required_reviewers <<< "$rules"
else
  say "the tag v$version is on this commit" [ "$tag" = "$commit" ]
  latest=$(curl -sf https://pypi.org/pypi/quixote-engine/json | python3 -c 'import json, sys; print(json.load(sys.stdin)["info"]["version"])')
  say "PyPI gives this version to whoever installs" [ "$latest" = "$version" ]
  say "the website has its changelog" grep -qE "id=\"?${version//./}\"?[ >]" <(curl -sf https://quixote.sh/changelog/)
fi
releases=$(gh api "repos/$repository/releases" --jq ".[] | select(.tag_name == \"v$version\") | .html_url") || releases="gh fails"
say "GitHub has no release or draft of it yet${releases:+: $releases}" [ -z "$releases" ]
for workflow in ci.yml docs.yml wheels.yml windows.yml sanitizers.yml; do
  # A label on a pull request starts more runs of its commit, which end as skipped.
  # GitHub sometimes gives an empty list to the first question, although there is a run.
  for _ in 1 2 3; do
    state=$(gh run list --repo "$repository" --workflow "$workflow" --commit "$commit" --limit 20 --json status,conclusion \
      --jq '[.[] | select(.conclusion != "skipped")][0] // empty | "\(.status) \(.conclusion)"')
    [ -z "$state" ] || break
    sleep 2
  done
  say "$workflow: ${state:-no run}" [ "$state" = "completed success" ]
done
# The programs that the run of publish.yml has built at the tag. publish_check.sh has tried them and left them here.
programs=$work/staged/candidate/command
if [ "$mode" != check ]; then
  right() { (cd "$programs" && [ "$(find . -name "quixote-*" | wc -l)" = 4 ] && [ "$(find . -type f | wc -l)" = 5 ] && sha256sum --quiet --strict --check SHA256SUMS); }
  say "the four programs are in $programs, with the right checksums" right
  attested() { for file in "$programs"/quixote-*; do gh attestation verify "$file" --repo "$repository" --source-digest "$commit" > /dev/null || return 1; done; }
  say "GitHub attests that they were built from this commit" attested
fi
text=$work/release-$version.md
write_text() { python3 -I "$here/release_text.py" "$version" "$commit" > "$text"; }
say "the text is in $text, and its links lead somewhere" write_text

if [ "$bad" != 0 ]; then
  echo "NOT READY. Nothing was created."
  exit 1
fi
echo "All is well."
if [ "$mode" = publish ]; then
  gh release create "v$version" --repo "$repository" --verify-tag --latest --title "Quixote $version" --notes-file "$text" "$programs"/*
else
  echo "Nothing was created."
fi
