# Test waste checks

The `Test waste checks` workflow runs on GitHub-hosted runners. It checks pull
requests into `smarty/main` and pushes to that branch. The workflow needs only
read access to repository contents.

- `Python test ratchet` checks changes to Python tests, such as new cases,
  mocks, sleeps, skips and retries. The classified `keep-list.txt` names
  existing checks for checkout ownership, artifact isolation and report
  accounting. A keep entry allows new cases, not additional mocks, sleeps,
  skips or retries.
- `test-lint` selects changed JavaScript and TypeScript test files. It reports
  applicable findings on added lines, including focused tests (`.only` or
  `only: true`). It also checks removal of protected test triggers. If no test
  files changed, it does not install the lint tools.

## How the comparison works

On a pull request, the range starts at the tested merge's first parent. On a
push, it starts at the event's previous commit. Each job fetches the public
upstream `master` ref. The range helper finds the newest common ancestor of
that ref and the tested commit. It never uses upstream changes that are not in
the candidate. If that ancestry is already in the range base, the checks use the
original range.

Otherwise, Git merges the imported history into the range base. For ordinary
content and modify/delete conflicts in regular files, the helper builds clean
comparison trees with Git's `-X ours` and `-X theirs` merge options. If the
candidate exactly takes either side or either clean merge result for a path,
that choice adds no new lines. For an edited result, it uses the clean
projection with the fewest added and deleted lines; ties favor the range base
side. An edited modify/delete result is compared with the surviving file.

The checkers get complete files, not conflict markers. Edits to mixed
resolutions can still report lines from the side not chosen for comparison.
An exact side choice does not report old findings on that side, including a
protected trigger removed by taking that side. The Python ratchet still uses
net per-file counts, not added lines.

The helper compares the baseline tree with the exact candidate tree using
local commits in the disposable checkout. No branch moves and no commit is
published. It stops if history is shallow, ancestry is ambiguous, or a conflict
cannot be represented as a supported path (for example, competing renames).
No pull request labels or titles change the range.

Merge upstream sync pull requests with a merge commit. A squash or rebase
merge drops the upstream ancestry, so the push checks would judge the upstream
changes as fork changes and report their findings.
