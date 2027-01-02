#!/usr/bin/env bash
# Try exactly the files that a run of publish.yml would upload to PyPI, before somebody approves the upload. It approves nothing.
#
#   scripts/release/publish_check.sh RUN COMMIT VERSION [EARLIER_RUN]
#
# EARLIER_RUN is a run of wheels.yml at the same commit, if something was measured with its packages. Then it also compares the code.
# It waits until the run has built and verified the packages, runs candidate.sh on them, and stages the files as the run does.
# Their checksums are then in build/release-check/SHA256SUMS-VERSION, for from_pypi.sh. It takes gh and all that candidate.sh takes.
set -uo pipefail

usage="usage: publish_check.sh RUN COMMIT VERSION [EARLIER_RUN]"
run=${1:?$usage} commit=${2:?$usage} version=${3:?$usage} earlier=${4:-}
repository=kenn-io/quixote
here=$(cd "$(dirname "$0")" && pwd)
work=${QUIXOTE_RELEASE_WORK:-$(cd "$here/../.." && pwd)/build}/release-check
mkdir -p "$work" || exit 1

view() { gh run view "$run" --repo "$repository" --json "$1" --jq "$2"; }

# A run of wheels.yml at the tag has packages, too, but others than those that wait for the approval.
started=$(view workflowName,headBranch,headSha '"\(.workflowName), \(.headBranch), \(.headSha)"') || exit 1
[ "$started" = "Publish to PyPI, v$version, $commit" ] || { echo "This is not a run of publish.yml for v$version at $commit: $started"; exit 1; }

# About 40 minutes, so it asks seldom.
while true; do
  verified=$(view jobs '[.jobs[] | select(.name | contains("verify"))][0].conclusion // ""')
  [ "$verified" = success ] && break
  failed=$(view jobs '.jobs[] | select(.conclusion == "failure" or .conclusion == "cancelled" or .conclusion == "timed_out") | "\(.databaseId) \(.name)"')
  [ -z "$failed" ] || { echo "Failed: $failed"; exit 1; }
  sleep 120
done
windows=$(view jobs '[.jobs[] | select(.name | contains("windows"))][0].databaseId')
gh api "repos/$repository/actions/jobs/$windows/logs" --allow-escape-sequences | grep -a -o 'QUIXOTE_BARE_WINDOWS_OK [0-9.]*' ||
  { echo "The Windows job did not use its wheel in a bare container."; exit 1; }

"$here/candidate.sh" "$run" || exit 1

staged=$work/staged
rm -rf "$staged"
mkdir -p "$staged/scripts"
gh run download "$run" -R "$repository" -n quixote-release-bundle -D "$staged/candidate" || exit 1
for script in stage_pypi_dist.py wheel_manifest.py; do
  git -C "$here" show "$commit:scripts/$script" > "$staged/scripts/$script" || exit 1
done
python3 "$staged/scripts/stage_pypi_dist.py" --candidate "$staged/candidate" --output "$staged/dist" --revision "$commit" --tag "v$version" || exit 1

checksums() { sha256sum "$@" | sed 's|  .*/|  |' | sort; }
if checksums "$work"/packages/quixote-wheels-*/*/quixote-*.{tar.gz,zip} | cmp - <(sort "$staged/candidate/command/SHA256SUMS"); then
  echo "The four programs for the release on GitHub are byte for byte those that were tried."
else
  echo "OTHER PROGRAMS would be in the release on GitHub than those that were tried."
  exit 1
fi
checksums "$staged"/dist/* > "$work/SHA256SUMS-$version"
if checksums "$work"/packages/quixote-wheels-*/*/*.whl "$work"/packages/quixote-source/*.tar.gz | cmp - "$work/SHA256SUMS-$version"; then
  echo "The $(wc -l < "$work/SHA256SUMS-$version") files that would be uploaded are byte for byte those that were tried."
else
  echo "OTHER FILES would be uploaded than those that were tried."
  exit 1
fi

if [ -n "$earlier" ]; then
  ended=$(gh run view "$earlier" --repo "$repository" --json headSha,conclusion --jq '"\(.headSha) \(.conclusion)"')
  [ "$ended" = "$commit success" ] || { echo "Run $earlier is not a good one of this commit: $ended"; exit 1; }
  rm -rf "$work/earlier"
  gh run download "$earlier" -R "$repository" -p 'quixote-wheels-*' -D "$work/earlier" || exit 1
  python3 -I "$here/same_code.py" "$work/earlier" "$work/packages" || { echo "Run $earlier had other code than the files that would be uploaded."; exit 1; }
fi
