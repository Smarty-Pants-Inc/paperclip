# Fast flows

A flow does what a person does in the app, in a real browser against the real server, and takes a picture of each step.

| Where | What |
|---|---|
| `flows/<area>.flow.ts` | the flows, one file for each area |
| `product.ts` | all that knows Paperclip: start the server, sign in, make a company, read what is stored |
| `kit/` | everything else; nothing of Paperclip is in it |
| `outside.mjs` | keeps the server's own calls on this machine; `kit/main.ts` does the same for the browser |
| `answers.mjs` | the agent that answers in Slack |
| `plugins/` | two made-up plug-ins, for the pages of a plug-in |
| `times.json` | measured seconds, for even shares |
| `known-reds.json` | temporary exceptions for failures reproduced on the line |

## Run

Linux, Python 3.9 or newer and Node as in `.nvmrc`. Once, and after each change of the page: build the app's pages to where the
server looks first.

```sh
node scripts/ensure-plugin-build-deps.mjs                                                                     # in the repository
NODE_ENV=production node ui/node_modules/vite/bin/vite.js build ui --outDir ../server/ui-dist --emptyOutDir   # there, too
npm ci --ignore-scripts && npx e2e-web install chromium                                                       # here, once
```

```sh
node run.ts here                             # every flow, on this machine
node run.ts here --only 'task: comment'      # some: a pattern on `flow | role | window size`
```

While you write, one server stays and every round gets new companies:

```sh
node run.ts make /tmp/state && node run.ts serve /tmp/state          # in one terminal
node run.ts try /tmp/state /tmp/out --only 'task: comment' --times 5 # in another
```

In CI (`.github/workflows/fast-flows.yml`) one machine plans and starts the server once, and each of the others takes a share. Every
machine creates its own administrator, signs out after setup and signs back in to make its companies. The shared database has
no accounts or sessions. Only the number of worlds is carried forward between rounds of `try`. Each machine runs a few flows
to warm up, and then the time is taken.

When **Fast flows** is required, a failed check stops the merge. A skipped draft job does not post that check.
On readiness, **Which flows to run** uses the base revision's rules. If only docs, unrelated tests or other non-inputs
changed, **Fast flows** passes with a reason. Uncertain changes run everything. A new head stops the previous run.
Each landing gets its own full run with 50 workers.

A ready head can reuse its browser results on the same target branch. The plan records the head and base commits.
If the base moved, every intervening landing must be outside the app and flow runner. Missing history or an
uncertain comparison means a new run. The verdict always uses the current base's scorer and list.
To start again, apply the `count-again` label, even on a draft. If still present, remove it first.
This also starts Count. Use it for **NOT RUN** (exit 2): a worker never got its package, so the check fails and there
is no complete result to reuse.

```sh
node run.ts make /tmp/state --machines 150                      # prints RUN and the run's number
node run.ts share /tmp/state /tmp/out --run ID --share 7
node run.ts sum /tmp/state/plan.json /tmp/out --run ID          # the verdict
```

Every planned flow must arrive exactly once from this run. Green flows must have their pictures. A new red, a warm-up
failure or a broken delivery fails the check (exit 1). To apply a list locally add `--known known-reds.json` to `sum`.
Without it, every red counts.

`node run.ts list` shows every flow, `node run.ts shares 100 190` how long each machine would need, and `node run.ts times /tmp/out`
takes the seconds out of results into `times.json`. A flow without a time counts as an average one. Take them from GitHub's machines:
a crowded one makes flows that start an agent look three times as long as they are.

## Add a flow

Change one file, `flows/<area>.flow.ts`. Its default export is a list; a flow is one entry:

```ts
{
  name: 'task: comment',
  covers: ['pages/IssueDetail.tsx'],             // files under ui/src; with any one of them switched off, this flow has to go red
  roles: { owner: comment, operator: comment, viewer: commentRefused },
  sizes: ['phone'],                              // left out: every window size
  prepare: async ({ world, maker, me, admin }) => ({ card: await maker.post(...) }),
}
```

- Every flow has a person, a company and a browser of its own, for each role and window size. The company has an agent (`x.agent`), a
  project (`x.project`), a task in it (`x.task`) and one outside it (`x.other`). What else it needs, `prepare` makes; what that
  returns stands in `x.extra`.
- `x.go(path)` opens an address, `x.step(what, does)` is one thing the person does and the check of what they then see,
  `x.see(text)` finds text in the main part, `x.stored(path)` reads what the server holds.
- Check both: what the person sees, and what is stored. Where a role may not do something: the person reads why, the server refuses the
  same request past the page (`x.tries`), and nothing has changed.
- What stands on every page (a menu, a title, the agent's name) says nothing about the page. Look for words that only its own part has, and
  for the one thing that would be missing if it didn't work.
- Find buttons and fields by the name a person reads. Those names stand once, in `NAME` at the top of the area's file.
- What the app talks to outside is made up in `product.ts`: an app with four actions (`connectApp`), a Slack with one person in it
  (`connectSlack`, `Paula`), a program that calls from an address of its own (`Elsewhere`). The flows show that the app's own pages are
  right, not that the real Slack plays along. The server can't look up a name on the internet; its log says `kept inside: <name>`.
- Never a fixed wait, never a retry. A step ends when the page is at rest; `expect` and `expect.poll` wait for what is stored.
- `x.out(path)` opens a page outside the company, `signedOut(x, path)` does so as somebody who has to sign in first.
- Every step is photographed twice, light and dark. The checks run once: the second picture is for comparing.

## When a flow is red

The line names flow, role, window size and step, what went wrong, and the picture of that moment:

```
RED task: comment | viewer | phone | step 3 refused, and says why
```

A red flow never runs twice. Every picture lies under `.e2e/`, the server's log beside the result.

## A failure on the line

First reproduce the same failure on the target branch and open a fix with an owner. Propose only a change to
`known-reds.json`, a JSON array. The reviewer verifies the failed run and that the fix is open and assigned.
An addition needs the `review` commit status to be `success` on the exact pull request head. A mark on an earlier
commit does not count. Apply `count-again` after review. Keep names of people, tracking references
and private details out of the file. Remove the entry as soon as the fix closes or loses its owner.

Each entry has seven strings: `flow`, `role`, `size`, `step` (the whole label, including its number), `errorPrefix`
(the distinctive, literal beginning of the message), `entered` and `expires`. Use UTC dates (`YYYY-MM-DD`).
The exception ends at the **start** of `expires`, one to seven days after `entered`. Invalid, future or expired
entries fail the check. Do not renew an entry to extend that period.

Only the merge's first parent supplies exceptions for a pull request. The proposed list is checked, not applied.
A matching failure is **KNOWN**, not counted as a green flow. Another step or error is still red.
**GREEN AGAIN** means remove the entry. A list-only change checks the list without running the app.

## Not covered

| What | Why there is no flow |
|---|---|
| Claiming a server: "Claim ownership", and signing in first | The app offers it only while the built-in local administrator is the only one. This server has a real one, so there is only a flow for an old link. |
| The assistant's connection page on a server without a public address | This server has one, and the other assistant flows need it. |
| A terminal's request for access that has expired | It expires after ten real minutes. |

## In another repository

Copy `kit/`, `run.ts`, `all.e2e.ts`, `e2e.config.ts` and `package.json`, and write a `product.ts` and flows of your own. What a product
has to give is in `kit/types.ts` (`Product`): start and stop a server, make people and worlds on it, say when a page has arrived and is at
rest. `example/` is a whole small one. A program that `product.ts` starts goes through `launch` in `kit/end.ts`: it ends with everything
it has started, also when the run itself is stopped.
