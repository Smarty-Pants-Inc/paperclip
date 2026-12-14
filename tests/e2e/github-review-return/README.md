# Black-box specs for the review-writer return (A5, A6, A9, A10, A11)

Real: one in-process Paperclip stack per Playwright worker (embedded Postgres, webhook ingress, heartbeat
queue, tool gateway, publication worker, the return ledger and its gates), started by the shared
`fixtures/harness.mjs`. Simulated: `api.github.com` only, by the shared preload `fixtures/github-fixture.mjs`,
plus the writer task and its busy run, which the shared harness seeds by SQL; the writer's pull request is registered through
the real create route, signed as the writer's own run.
Round and sha of both shared files are in `fixtures/FIXTURE-SHA.txt`; they are byte-for-byte copies, never edited here.
No real GitHub App, key or installation token exists anywhere in these specs.

`harness.ts` is a thin Playwright wrapper over the shared harness. `playwright.config.ts` starts each worker with the
fixture and the server's TypeScript loader preloaded (`NODE_OPTIONS`), one worker, one project per spec file (so each file runs in its own worker and stack: the fixture's single GitHub App can back only one bot connection per stack), no web server. `global-setup.ts` builds the
workspace packages the server imports (plugin SDK, shared, runner types) when their output is missing.

```sh
npx playwright test --config tests/e2e/github-review-return/playwright.config.ts            # all specs
npx playwright test --config tests/e2e/github-review-return/playwright.config.ts a11-idle-history.spec.ts
# A10 also needs a native writer with a real model through the existing gateway (HARNESS_GATEWAY_PROTOCOL chat, responses or messages), on a host where the native Runner works:
HARNESS_GATEWAY_BASE_URL=... HARNESS_GATEWAY_KEY_FILE=<mode-600 file> HARNESS_MODEL_ID=... npx playwright test --config ... a10-delivery-forms.spec.ts
```

These specs are excluded from the default e2e lane (`testIgnore`, `IGNORED_SPECS`): they use their own config.
Heavy runs go to the proof host, not a lane.

Each spec file's GitHub request log (every request the stack made to the GitHub family, blocked ones included) is kept
as `test-results/github-requests-<spec>.jsonl` when its worker ends.

## What each spec reads

| Spec | Case | Reads |
|---|---|---|
| `a5-a6-retire` | success, neutral, incomplete, score 0 | one `retire` row, born final (`processed`, `result.state=recorded`); 0 wakes and 0 runs on T_w; public bytes equal the opt-in-off control |
| `a9-authority-ends` | opt-in off; then each change while a return is open (config saved, tools removed, repository disabled / re-enabled, reconnect with rotated key, requester revoked), and while the pull read is held (the gate's proof, not the fence's) | opt-in off: no row, and public bytes equal an opt-in-on control's; otherwise (native writer without a model) the row is final (`disabled` or `connection_changed`), not `processed`, no new writer run, no read-only GitHub request after the change, and not resurrected |
| `a12-access-revision` | one repository disabled then re-enabled, a same-value write, a refresh adding a repository, toggle-all off and on, a repository leaving the installation, a rename with the same id, a direct write to the column | `chat_endpoint_resources.authority_revision`: +2 for disable then re-enable; +0 for same-value writes and unchanged refreshes; toggle-all moves only rows whose value changes; removal and rename move it; a direct write leaves it unchanged |
| `a12-access-outbound` | complete failure, idle writer; a wider grant from GitHub; a 401 on the return's check-run read; a mint secret rotated while the check-run read is held | exactly one read-only mint (repository_ids = the one repository, granted = requested), then exactly the check-run GET and the pull GET with that token, in order; no agent, board or identity key and only the three mint secrets read during the read; wider token never used; no request after the 401 in that attempt; no read-only pull GET after the rotation, and the row ends `connection_changed` |
| `a10-delivery-forms` | unpublished finding, info-only, 300 × 12,000, one oversized, zero findings | `delivered_full` / `delivered_partial` (`included < total`, whole findings, later small ones kept) / `notice_only`; no finding text on the row; public bytes equal the control |
| `a7e-delivered-then-newer` | a newer success on the same pull request after a delivered failure (needs the model writer) | the delivered row is unchanged in every field but its update time (status, result, payload), once its follow-up is done; the newer review stages one `retire` row, `recorded`; no further return wake or run |
| `a11-idle-history` | idle report, read as the owner of a short idle hold (the product reports persisted work only to that owner) | `chat_actions` check is `none` after a retire row and after an end state; `present` while a row is open |

Public bytes are compared after `publicFingerprint` replaces only per-case values: the PR number, head, ids,
id-keyed marker hashes (each marker keeps its kind) and the response-version timestamp. Everything else must match.
Cases that need an open return row use a native writer without a model (`nativeWriter`): the ledger ends a return
for a writer that is not native at once (`runtime_unsupported`).

## Names these specs assume from the ledger design

- ledger `chat_actions.kind = 'github_review_writer_return'`, `provider_action_id = 'github_review_writer_return:<assessmentActionId>'`
- `payload`: `version: 1`, `disposition: 'deliver' | 'retire'`, `reviewId`
- `result.state`: open `received | parked | admitted | sealed`; end `recorded | delivered_full | delivered_partial | notice_only | superseded | stale_head | owner_missing | … | disabled | connection_changed | expired | delivery_failed`
- `result.final = true` on an end state; an ended `deliver` row is `cancelled` or `failed` with `result.retryable = false` unless delivered
- partial receipts: `result.included`, `result.total`, `result.omittedKeys` (ordinals only: never reviewer-authored keys)
- one opt-in, the per-repository policy `returnFailuresToRegisteredTask` (absent means off); there is no instance switch
- idle-history completeness (`chat-channels/github/idle-history-proof.ts`) uses exactly the states above

## Not covered here

- A10 "low-trust reviewer" framing and "untrusted data": read from the gateway's capture of the real request (A1's operator), not from the ledger.
- A10 "raw provider trace on": no switch by that name exists at the fix-line head; it becomes a case once it is named.
- A9 "secret rotated" is the same route as "reconnect"; "admitted" is whatever state the queue reports for an open row (the specs accept any open state).
- A7(e) (`retired_by` after delivery) is proved once `readReturnOrder` lands.
- A12 stale-before-mint (zero requests, the mint included) is `a9-authority-ends`' "while parked" cases.
