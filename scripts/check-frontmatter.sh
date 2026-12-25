#!/usr/bin/env bash
# Run from the repository root. Without a base, check the staged change.
set -euo pipefail

base=$(git rev-parse --verify --end-of-options "${1-HEAD}^{commit}")
paths=$(mktemp)
trap 'rm -f "$paths"' EXIT
git diff --cached --name-only -z --diff-filter=ACMRT "$base" -- '*.md' > "$paths"

# An empty argument list would check every tracked page.
files=()
while IFS= read -r -d '' file; do
  files+=("$file")
done < "$paths"
((${#files[@]})) || exit 0

# kennlint reads the working tree, so don't validate a different draft.
if ! git --literal-pathspecs diff --exit-code --name-only -- "${files[@]}"; then
  echo "Stage or stash unstaged edits to the listed pages before checking." >&2
  exit 1
fi

if ! go run go.kenn.io/kit/cmd/kennlint@v0.71.0 frontmatter \
  -exclude docs/release-bundle.md -exclude tests/consumer/numeric.parquet.md \
  -exclude CONTRIBUTING.md \
  -- "${files[@]}"; then
  echo "Check type, title, description and generated (set generated.at on new pages; do not advance it on edits), then stage and rerun scripts/check-frontmatter.sh." >&2
  exit 1
fi
