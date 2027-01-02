set -euo pipefail
dir=docker/server-cli
if [[ "$GITHUB_EVENT_NAME" = pull_request ]]; then
  BASE=$(git rev-parse HEAD^1)
fi
if git rev-parse --verify -q "${BASE}^{commit}" >/dev/null && git diff --quiet "$BASE" HEAD -- "$dir"; then
  exit 0
fi
if [[ "$GITHUB_EVENT_NAME" = pull_request ]] && git cat-file -e "$BASE:$dir/package-lock.json"; then
  if ! git diff --quiet "$BASE" HEAD -- "$dir/package.json" "$dir/package-lock.json"; then
    if [[ "$HEAD_REPO" != "$GITHUB_REPOSITORY" || "$AUTHOR_TYPE" != Bot || "$GITHUB_HEAD_REF" != chore/refresh-server-cli/* ]]; then
      echo "::error::Use the server CLI refresh command to propose new versions."
      exit 1
    fi
  fi
  git show "$BASE:$dir/verify-lock.mjs" > "$RUNNER_TEMP/verify-lock.mjs"
  cp "$dir/package.json" "$dir/package-lock.json" "$RUNNER_TEMP/"
  node "$RUNNER_TEMP/verify-lock.mjs"
else
  node "$dir/verify-lock.mjs"
fi
