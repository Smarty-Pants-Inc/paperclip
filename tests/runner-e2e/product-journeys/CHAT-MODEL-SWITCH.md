# Chat and task model switch

`chat-model-switch` is an opt-in Product E2E journey for an authenticated,
isolated TEST deployment. Run **two campaigns**, one with `SWITCH_PATH=chat`
and one with `SWITCH_PATH=task`. Each uses a different fresh agent and permits
exactly three native Pi turns. Never use an existing person's agent, a shared
work directory, real customer data or a production target.

## Prepare

Use a synthetic board user with permission to inspect installs and pause the
test agent. Provision a disposable, idle agent named `Switch QA <unique suffix>`
on the target's managed environment. It must have no history or chat. Install
two connected company-wide shared gateways with unrestricted grants: Messages
for the Claude default and Responses for the visiting OpenAI model. Use a pack
offering both models, with different supported levels for the two choices.
Enable Agent Chat and isolated issue workspaces. Run on the controller or mount
only the TEST instance's isolated workspace directory at the campaign host.
The controller must sync that directory before each turn.

Set the following in the campaign environment (never put sign-in details in
the target JSON or the output):

- `SWITCH_TEST_ONLY=yes`, `SWITCH_ORIGIN` (HTTPS origin, or HTTP on 127.0.0.1),
  `SWITCH_COMMIT` (full deployed revision), `SWITCH_COMPANY` and `SWITCH_AGENT`
  (IDs), `SWITCH_EMAIL` and `SWITCH_PASSWORD` (synthetic board login).
- `SWITCH_PATH`, `SWITCH_WORKSPACES` (absolute root containing
  `<companyId>/<issueId>` for this TEST instance).
- `SWITCH_HOME_CONNECTION` and `SWITCH_VISIT_CONNECTION` (connection IDs);
  `SWITCH_HOME_MODEL` and `SWITCH_VISIT_MODEL` (qualified `paperclip/<id>` names);
  `SWITCH_HOME_LEVEL` and `SWITCH_VISIT_LEVEL` (lowercase level IDs).

Use a private target file. The existing-cloud mode selects an attached adapter;
the adapter reads the deployed identity from the server. The example model
allowance is an accounting threshold, not a spending authorization or cash cap.

```json
{
  "version": 1, "id": "switch-test", "mode": "existing-cloud",
  "adapterModule": "./tests/runner-e2e/product-journeys/chat-model-switch-target.ts",
  "executionEnvironment": "local", "journeys": ["chat-model-switch"],
  "baseline": { "features": { "enableAgentChat": true }, "connections": [] },
  "limits": { "durationMs": 900000, "modelBudgetCents": 100, "maxRuns": 3 },
  "headed": false
}
```

From the repository root, with Chromium and Playwright's video recorder installed:

```sh
pnpm test:e2e:runner -- --target-config "$TARGET" --output "$NEW_DIRECTORY"
```

For a third campaign on a deployment with two packs, use a fresh agent with
`SWITCH_PATH=older-chat` and `SWITCH_MAPPED_MANIFEST` pointing to the controller's
mapped pack manifest. Start on the older pack. When the private story says
`await-pack-change`, map the new pack, replacing the manifest path atomically
in its directory. Keep the old pack available for resume. The first admission
must match the original digest. Retain the changed mapping and all three run
digests. Without two packs report this case as partial, not passed.

## Evidence and cleanup

A fresh chat or backlog task receives a random name and a request to read
`notes/p1.txt`. Only the file contains the random word. After the first reply
the journey removes its file, picks the visiting model, asks for both facts,
then selects Use agent default and repeats the question. The task uses
Properties and task comments, not the chat picker. The two answers must be
attributed to the corresponding runs after reload, without further tool use.
Check both session identities, the position and run binding of each switch
divider, absence of a new session, the actual grant, connection, gateway,
model, level and usage receipt, including cache reads and writes. No cache
lifetime or process restart is inferred.

Keep the private story (turn receipts, timing, screenshots, video, trace),
ownership log, usage and normalized results together. Review before sharing.
The adapter pauses the owned agent and hides the owned task after collection.
Chat history, runs and traces are not deleted. The operator owns the isolated
deployment and the preconfigured gateways. A loopback protocol run exercises
the application but does not establish provider recall.
