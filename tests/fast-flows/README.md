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

The workflow reports once per ready head alongside Count start, or again with the `count-again` label (also on drafts).
A new head stops the previous report. **Which flows to run** uses the base revision's rules and explains when only docs,
CI or unrelated tests changed. Uncertain changes run everything. A pull request uses 50 workers. Each landing gets its
own full run with 150 workers.

```sh
node run.ts make /tmp/state --machines 150                      # prints RUN and the run's number
node run.ts share /tmp/state /tmp/out --run ID --share 7
node run.ts sum /tmp/state/plan.json /tmp/out --run ID          # the verdict
```

`sum` is green only when every flow of the plan came once, from this run, green and with its pictures. Its exit code counts.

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
- The pictures of two runs of one build have to be the same. While one is taken, the page stands still, and fixed words stand where a time, a
  date or an id stands (`moving` in `product.ts`): so a wrong time doesn't show in a picture, only in a check. Let a step end in a state that
  lasts: wait for the last thing that comes. What the server does side by side, or what belongs to other flows, is chance; name it as third
  argument, `x.step(what, does, 'a selector')`, and the picture leaves it out.

## What looks different

In CI the job "Pictures" puts each step's picture beside the one of the last run on the main line. Its summary lists the steps that look
different, and links a page with before and after side by side. It only reports. The same change on many steps (a menu) is shown once.

```sh
node run.ts pictures /tmp/out /tmp/before/album /tmp/new    # results, what they are compared with, where the page and the new album go
```

- A step is known by its words. With other words it's a new one, with nothing to compare.
- Fewer than 100 pixels, none of them by more than 8 of 255 shades, count as equal: the browser itself doesn't always round an edge the same way.
- A flow that is red in a run on the line keeps its older pictures.
- Notes that go away by themselves are left out of every picture, and so is what the mouse lights up.

## When a flow is red

The line names flow, role, window size and step, what went wrong, and the picture of that moment:

```
RED task: comment | viewer | phone | step 3 refused, and says why
```

A red flow never runs twice. Every picture lies under `.e2e/`, the server's log beside the result.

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
