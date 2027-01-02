# Server CLI releases

From the root of a clean checkout at the tip of `origin/future-line`, use
Node 24, npm 11 and authenticated Git and GitHub CLI connections to the fork.
The weekly operator runs one command:

```sh
node docker/server-cli/refresh.mjs --draft
```

Omit `--draft` to preview without writing to the checkout or GitHub. The
command resolves stable versions in a temporary directory without running
package scripts. It checks the npm publish time, tarball URL and SHA-512
sum of **every** entry, including platform packages. The minimum age is
72 hours, with no exceptions. No changes means a message and exit code 0.

If there are changes, `--draft` creates a local branch under
`chore/refresh-server-cli/`, commits only these two JSON files, pushes the
branch and opens a draft against `future-line` with the `v2-review` label.
It never runs pnpm or merges. The count includes added, removed and changed
package paths, not the project root. Review the diff, build the production
image and check the commands before marking the draft ready:

```sh
docker build --target production -t server-cli-test .
node tests/e2e/server-cli-image.mjs server-cli-test
```

The check starts all five commands offline as two users. It also checks
that a changed sum, a missing Codex tarball URL and a mismatched manifest
each stop the build.

## Urgent repair

Use the same checkout and connection. Select the package and the exact
release to install. For example, to return Codex to 0.179.0:

```sh
node docker/server-cli/refresh.mjs --only @openai/codex@0.179.0 --draft
```

This keeps the other four direct versions fixed. Inspect transitive changes
too. A release under 72 hours old still fails. Choose an older working
release instead. Never change the Dockerfile to install an unpinned version.
