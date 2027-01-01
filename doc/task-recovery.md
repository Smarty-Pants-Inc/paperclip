# Automatic task recovery

Infrastructure recovery belongs to the system. A task shows one working state,
one scheduled retry, or an ordinary **Retry** action. Approval, credentials,
assignment, budget and deliberate pause remain separate user decisions.

## Admission and execution

`POST /api/issues/:id/retry` accepts `{ idempotencyKey, observedRunId }`.
It requires authenticated board task-mutation authority. It records an
`agent_wakeup_requests` receipt before physical work. Company/key uniqueness
covers completed and failed receipts as well as pending ones. Concurrent clicks
attach to accepted work. A new deliberate click after exhaustion can create a
new generation; a repeated HTTP request cannot. A click does not renew an
exhausted generation that already requires an alternative strategy and has no
fresh attempt. The click binds to that generation and continues without
repeating the failed step. A Retry never silently drops the agent's work:

- If the run ended because the store doesn't have the task's saved files, a
  Retry looks for them again. Only a Retry with `withoutSavedFiles`, from a
  person's own session, goes on without them.
- If the task's own local workspace (a git worktree or isolated directory) is
  safe to reuse, the Retry continues there with a fresh session. Uncommitted
  files, Git history and the task branch stay in place. Reuse requires the same
  one local directory the failed run used, still bound to and owned by this
  task, not a shared project workspace, and not under remote storage authority.
  The prior executor must be stopped, its leases released, and the recovery
  generation settled. No other lease, failed cleanup or running workspace
  operation may hold the directory. A restart orphan does not count: an
  operation of the stopped source that started before the source settled and
  before the current server process started. Operations with no run, of
  another run, or started in the current process still block reuse. Its Git status must still be readable from
  that directory itself. Workspace-export failures keep their repair path.
- Under remote workspace storage, the Retry continues the task's own remote
  workspace at its next epoch when the stopped run's record names it, the
  workspace was created for this task with no shared project workspace behind
  it, no other task is bound to it, it is open, and its last save is committed,
  published by this task and followed by no unsaved epoch. The saved root is
  kept when the sandbox that holds it resumes; otherwise preparation restores
  the last committed save into a root on the new sandbox. Otherwise the Retry
  starts a fresh attempt as below.
  A run that ended before it had that workspace, because the store or the
  sandbox provider refused, changed nothing in it. Its Retry chooses the
  workspace as a person's message does.
  A workspace choice still waiting for the task's next start also keeps that
  fresh attempt.
- Otherwise the Retry continues in a fresh isolated attempt seeded from
  committed files. The previous directory is retained unmodified. The retried
  run's continuation context names it in `priorWorkspace`: its path, branch
  and a bounded list of its uncommitted files, read without Git optional locks.
  This hint is given only for a task-owned local directory with a settled
  recovery generation, no pending workspace repair and no other writer. The
  file list is given only when Git resolves to that directory itself.

A Retry asks for a fresh session, with one exception. After a Pi run broke off in
its turn, a person's Retry goes on in the saved session if that session is still
the run's own, no resume of it was refused and the task has no external chat.
When the server's own second try, or an earlier Retry in that session, broke off
too, it does so as long as one of the session's last two runs got something done:
words, thinking or a tool call. After two runs that did nothing, after a refusal
and after a request that the provider rejected, the Retry starts fresh.

Either choice consumes the generation's one alternative attempt. Preparing the
same attempt again after a restart reuses the directory that attempt already
created and bound; it does not ask for another fresh directory. A native
restart re-prepares from its admitted workspace. When that is the task's
current task directory, it keeps the directory strategy; a task directory is
never the base of a new git worktree. A git worktree base is always the
project's checkout or the task's own worktree. If a restart's re-preparation
still fails before the provider starts, the run settles its native coordinator
as a terminal failure, so a later Retry is admitted instead of waiting on an
open recovery claim.

The existing exact-run retry endpoint retains its source-bound contract.
Connected conversations use their existing inbound authorization owner. A board
Retry preserves external principal, conversation access and publication checks.
A GitHub Retry selects already-saved, undelivered input before replaying the
failed run's older request. The selected receipts transfer to the retry owner
under the dispatch transaction. They link to its one successor, including after
a restart or a lost dispatch response. Rejected, unadmitted retries release the
saved input for another deliberate Retry.

A deliberate GitHub Retry can admit saved input after the same App reconnects.
It verifies the App binding in the accepted delivery or its historical working
comment receipt, then checks current sender, repository, conversation and task
access. The retry records the current runtime generation and credential-reference
fingerprint. Another reconnect invalidates that admission. Historical deliveries,
stale webhook callbacks and the exact-run retry contract retain their fences.
Legacy input that predates saved App IDs can also use an earlier processed
response ledger from the same company, endpoint, conversation and agent. Its
server-owned App binding must predate that input and retain a processed delivery
and inbound source link. The endpoint's non-null App claim cannot be replaced;
this proves historical identity without replaying the earlier response. Missing
proof or an explicit conflicting App binding still rejects Retry.

Task Retry keeps the complete saved-input batch, including batches larger than
the exact-run endpoint's limit. Source rows, receipts and invalidations are read
in batches. Within one transaction, messages with the same principal and automatic
policy context share a current-access check; every message still proves its App,
destination, comment link and immutable source. Different automatic policy contexts
receive separate access checks. Input in another conversation remains queued.

A connected-conversation Retry can save its exact request while the matching
system recovery generation verifies the old executor. Saving that wait grants
no execution authority. The chat owner rechecks the same board intent, external
principal and source batch when it resumes the deferred receipt. Containment,
current access, task eligibility, pause and budget gates must still pass before
one successor starts. Restarts reuse the receipt; they do not create another
Retry generation or another external publication.

Resuming a chat Retry preserves its exact authorized input batch. Independent
board messages keep their own queue receipts and enter a separate turn. If an
older queue merged those messages and dispatch refused the batch before any
provider work, a new deliberate Retry can restore the undelivered receipts.
Restoration requires the exact bootstrap failure, no execution or allocation,
current chat authority, unchanged board input and no prior delivery. It records
an audit event and retains the failed run and original skipped receipts.

A person's answer to a question can wait behind a recovery hold without a
separate comment. After that hold resolves, the queue checks the saved answer,
its author and the current assignee before promoting the original
`question-response` receipt. A Stop on the first queued run holds older
input in either order: comment then answer, or answer then comment. A
person's later Retry can resume that input. Open prerequisites allow a
bounded answer only while the dependency block or the block awaiting that
answer is current. A newer board block keeps the answer saved.

Several retained recovery holds can describe the same failed execution. A
historical hold without a system recovery record uses the current exact Retry's
workspace strategy for that run. It does not borrow another run's strategy or
skip any hold's independent containment and effect checks. Attaching a Retry to
active automatic recovery preserves its generation, attempt count and deadline.

A deliberate Retry can bind that intent to failed historical predecessors within
a 32-run chain of persisted retry edges. Every run must retain the same company, task and
agent, a terminal state and an ordered creation time. Missing, cyclic, contradictory
or overlong lineage stays held; transcript hints confer no authority. Completed
ancestors retain their existing recovery generation. A failed historical native
source with an inherited session requires verified saved work, settled ownership
and exact stop receipts before a fresh user turn. Its bounded host preparation
settlement must prove no provider work; input, result, process, output and provider
usage evidence still prevent admission. Prior action outcomes remain recorded and
are never replayed by this authorization.

A new user message, a saved undelivered message, or a deliberate board Retry can
continue a failed native preparation after its saved remote workspace is verified.
The source must retain its unresolved native adapter claim and the server's
failed-preparation settlement records, with no
provider execution, session, input or result evidence, and no active controller
or native coordinator. An inherited `sessionIdBefore` is prior context, not proof
that this attempt started a provider. An admitted continuation starts a fresh
session. The saved message is consumed once when execution starts, and the new
run clears the prior failure notice.
Every source lease must have exact stop and cleanup proof. The saved snapshot
must match the source, workspace epoch, generation and clean writer state. Resolving the
preservation action does not discard the canonical Retry source. The same
request resumes through normal admission and current repository access checks.
Unknown execution, operator Stop, changed ownership and missing receipts keep
the request held. Preservation alone does not authorize automatic replay.

A person can stop a Pi run before any provider turn and write again while that
run's files are still being saved. The comment route does not reopen a task
whose workspace repair is unverified, so the message is saved behind the stopped
run's no-replay hold. Once the save is verified and the stopped run's log is
final, `savedStopMessageMayStart` decides whether the message may start a run.
The recovery callback, admission and the release drain all ask it, under the
task lock:

- The message may start while the task is Todo, In progress or In review, or
  while it is blocked only by that hold. Any newer block, and Done, Cancelled or
  Backlog, keep the message saved.
- When a person blocked the task or moved it to Backlog, a message written
  after that step lets the saved ones go on: admission reopens the task with the
  run, and the oldest message starts first. A message written before the step does
  not count. A task that waits for another open task stays blocked. Nobody else
  reopens a chat for a new message, so there a gate's block gives way as well.
- The hold is the one the message's wait names, also under a Pause. It stays
  locked until the decision commits. A message is matched to a hold by time only
  when its wait names none.
- Admission lifts the hold's block as its last step, together with the run it
  queues. When a gate refuses (a daily limit, a budget, a paused agent, another
  run of the task), the task keeps its block and the message stays saved. A gate
  that blocks the task itself, for workspace settings that cannot run, replaces
  the hold's block with its own, and the message then waits for a person.
- Once the save is verified, the message's wait carries `awaitsStart`. The
  periodic pass over resolved holds sends the message by that mark until it
  starts, also when a gate has written its own reason into the wait. The first
  refusal stays as the record. A later one that leaves the task as it was is
  rolled back, so trying again adds no request, activity or comment.
- The recovery callback makes the stopped run's log final once the save is
  verified, whatever else refuses the message then. If that fails, admission asks
  for the log again after each refusal for it, outside the task lock, and the next
  pass starts the message. A failed repair pauses first, for 30 seconds up to ten
  minutes, so the message can start that much later.
  Each try is written down before the storage is asked, and without that record
  there is no try. After 24 tries since the person's latest message nobody asks by
  itself any more: their next message, or a read of the log, asks again.
- A saved conversation that cannot be verified is not such a refusal. The message
  is handed back once, with one notice, and that stays also when the task did not
  change. The owner's next message then starts it, in a new conversation.
- The run carries the task version it was admitted at, and dispatch checks it
  until the first turn. If dispatch hands the message back, the run records the
  version it still owned, its own checkout included. The message starts again by
  itself only while the task is still at that version. After any other change it
  waits for new input from a person: their next message, a Retry, or a move that
  starts a run of its own, which takes the message along. A message that was held
  back because the task was set aside goes out as soon as the task is open again.
- A chat's turn moves the chat to In progress itself, before any checkout. Under
  the same task lock it first asks whether the saved decision still holds. If a
  person changed the chat since the claim, it writes nothing, and dispatch hands
  the message back. Otherwise the run's decision moves to the version that the
  turn's own step made, so no later check takes that step for a person's change.
  That step also clears the text of the block it ends. A text left on an open chat
  would make the next hold's block look like a person's, and nothing would lift it.
  A block that already took such a text over is lifted all the same, while the chat
  is still at the version that the hold's receipt names and nobody has written a new
  text since the block was set.
- A newer message that already waits is such input, whether it was written before
  or after the change. The older message then starts first, so a newer one never
  overtakes it.

The hold keeps refusing replay of the stopped work.

### A task that is set aside after a message

A person writes, the run for it has to wait, and then a person blocks the task or
moves it to Backlog. The newer word wins: the run does not start, the task and the
block's text stay, and the message waits. `askPersonDecision` compares the times,
under the task lock:

- Blocked counts from the person's own record of it, which is saved with the block,
  also when they only change its text or name a task to wait for. The task's page
  saves the history entry of a move to Backlog together with the move.
- A person's word is a message the run carries, a Retry, an answer to a card, a
  decision on an approval, Send on a waiting message, or Run now. A message counts
  by the time it was written, not by the time of its request. A message that still
  waits counts too.
- The check before a queued run is claimed, the checkout, a chat's start, admission,
  the release drain and the adoption of saved messages all ask it. The server's own retry of a
  start that failed before any provider work repeats the words it was asked with.
- A run that failed behind the block keeps its message. When the task is open again,
  recovery looks at it at once, not at the next hourly check.
- A refused run gives each person's message back on that person's own request, or on
  a new one in that person's name, never on somebody else's, and
  records that no provider work began. What admission had given the run goes back
  with it: the permission to go on after an ended run, and the order to begin a new
  conversation. The next run that takes the message along gets both. The message
  goes out when the task is open again. A refused Retry of the task waits in the
  same way, a person's and the one that the server makes after a lost run. A click
  on Retry joins it and lets it go at once. A Retry from the page of one run gives
  nothing back; it can be pressed again.
- A refused run that gave something back is no attempt at the task. When the person
  takes the message back and moves the task on, the recovery passes look past that
  run at the one before it (`notHeldBackSql`).
- The message's run can have taken what the server had begun after a run that failed
  or was lost (`serverGoesOnWithoutMessage`). When the message is taken back, the
  Retry of that run waits again. Without one, the server's own next try, which the
  message had joined, counts as the refused try that it is, and recovery repeats it
  without the message. A next try that carried no message is never marked as held
  back, so recovery repeats it like any other refused start. The same holds when the
  person takes the message back while its run still waits for a busy agent.
- After a person's Stop neither comes back by itself. Only a Retry that a person
  pressed later does.
- The page says under the waiting message that the task is set to Blocked or in the
  backlog, from that step on, also while the message's run is still queued.
- A block, or a move to Backlog, by the server or an agent keeps its own rules. A
  person's block that names the assigned agent as the one to clear it holds nothing
  back, and one that only names other tasks ends with them.
- A review or an issue that GitHub sends by itself is nobody's message. It keeps its
  own rules, and it does not open the task for an older message.
- Another agent's comment, or the server's own wake on such a task, still starts a
  run. That run does not take the held message along: not with its wake, not into
  its first turn or a live one, and not as history either. It does take the task
  out of Blocked, as before, so the held message then goes out in a run of its own. In a chat, the move out of
  Blocked or Backlog starts no run of its own while a held message waits: the
  message is what goes on.
- When a run ends without a result on a task that a person moved to Backlog since
  the run was made, the task stays in Backlog and is not set to Blocked.

Preparation can initialize an object run log before provider dispatch. A finalized
log with zero bytes and the SHA-256 digest of empty content is compatible with
the no-output proof when its reference binds the exact company, agent and run.
Output progress and nonempty excerpts still block admission. Unknown size or
digest, another log backend, and incomplete preparation settlement remain held.

Agent Chat additionally requires the current conversation owner and enabled
Agent Chat. Admission and dispatch both recheck these conditions under the
issue lock. An unadmitted receipt from a former owner cannot own the current
owner's Retry.

The normal dispatch queue rechecks task eligibility and claims saved input.
An accepted native result goes back to its existing finalizer. Recovery does
not create a second agent to reproduce that result.

If a dependency finishes while a run owns the task, the queue can save its
wake before a recovery hold exists. The wake records the run and the task's
decision. After recovery, the queue delivers it once only if the decision
still applies or recovery still owns the dependency block. Older receipts
need one unambiguous run and no newer block. A board instruction, a Stop,
unfinished cleanup or an active execution hold still prevents release.
Resolving any hold for the same run as blocked also prevents release, even
when the task status stays the same. A worker can repeat checkout only on
its own unchanged task. Saved dependency and person requests recheck the
same decision at claim, checkout, dispatch, Runner launch and the first
native turn. Refusal before handoff returns the original receipt to the
queue. A Stop prevents the dependency sweep from regenerating the same
request. After a native session opens, the existing coordinator owns a wait
for a new prerequisite. Saving files alone does not resolve a reconciliation hold.

## Files, ownership and effects

The source recovery action holds a validated `systemRecovery` record. Its
revision and generation fence late bookkeeping writes. Physical exports still
use the existing workspace ownership lock and controller stop receipts.

The export owner can reopen its exact stopped sandbox through the environment
runtime's recovery path. This path checks the current source action, run,
environment, allocation, stop-only intent, and physical ownership claim before
calling the provider. The retained-source fence still blocks ordinary resume
and destruction. Recovery does not clear it to gain access to the saved files.

The reopen moves the original stop receipt into the stop-only intent before it
calls the provider. The lease shows no receipt while the reopen is in progress.
When the provider returns the reopened allocation, recovery discards the old
receipt, and the allocation needs a fresh stop. If the reopen fails, recovery
asks the provider to stop the allocation. If that stop also fails, recovery
restores the original receipt and lease state, so a stopped source never stays
without a receipt. A reopen that fails because the sandbox disk is full ends the
generation with `source_unavailable`. Saved input and Retry then continue in a
fresh isolated workspace.

Execution containment and file preservation are independent facts:

- Another agent needs authoritative containment of the old executor.
- Copyback needs a quiescent writer and a verified destination.
- A fresh attempt uses a new execution workspace and the separate
  `isolated-workspace-attempts` namespace. It does not modify the original
  directory or satisfy that source's preservation/cleanup obligation. It is
  used only when the task's own workspace cannot safely continue the work.

A missing managed sandbox cannot answer another stop request. Core can request
a signed absence observation from Cloud under a host-bound server capability.
Cloud reads the exact allocation in the historical credential's organization.
Only a fresh signature for the exact stack, company, issue, run, lease,
allocation and physical recovery owner can settle execution absence. Permission
failures, a changed organization, unsigned answers and provider timeouts remain
inconclusive. This protocol requires Cloud support before the Core consumer.

An absence receipt does not recover files or complete the task. The original run
stays failed and its source remains protected. Existing authorized input may use
normal fresh workspace admission only after every executor is contained. Known
publications and uncertain external effects retain their normal receipt fences.

Fresh attempts currently require Core-managed storage. Plugin-owned storage
does not yet support importing these preserved snapshots. Preparation stops
before calling that provider or acquiring an environment. It retains the
original workspace rather than reopening it as a fresh attempt.

Valid native baselines use the existing merge. A bound historical source
without a merge baseline is exported to configured storage as an immutable,
verified snapshot. Upload operations have stable identities and manifests.
Recovered snapshots attach separately with provenance; they never become an
invented baseline for overwriting newer files.

When that owned files-only export reports a full sandbox disk, recovery can
reclaim a verified inactive native provider installation and retry the same save
once. The failed source must have a terminal coordinator with no controller
owner or resumable failure, and its Core-verified provider-pack admission must
match the exact run, company, agent, workspace and lease. Unverified historical
installations remain held for operator repair.

Only the reserved provider-pack `node_modules` and `provider-assets` directories
are eligible. The installation manifest, task files, Git history, sessions,
checkpoints and action receipts stay intact. A read-only inspection supplies
manifest and directory identities for a source-bound journal in Core's database.
That journal commits before cache contents change. Where directory creation
times are available, cleanup needs only reads and deletion, so it can start even
when archive-helper writes fail for lack of space.

On filesystems without creation times, deleting children changes the directory's
fallback timestamp. Recovery first releases blocks by truncating only regular
installation files with no additional hard links through verified file handles. It
skips files without write permission and stops scanning as soon as marker space
is available, including when an earlier eligible cache supplied that space. It
then moves the cache to an operation-specific path and pins a small identity
marker in the existing Core journal before recursive deletion. An interrupted
cleanup can resume against that marker without accepting a new installation,
a replacement staged directory or a copied marker. The emptied staged directory
and its marker remain in reserved runtime storage as generation evidence; the
canonical installation path stays absent so later installation rebuilds it.
Neither task files nor sessions enter this staging path. Changed identities or
symlinks keep the original export failure.

Inspection, optional staging and deletion each have a bounded remote call. The
block-release scan visits at most 8,192 entries across the eligible caches and
stops once 256 KiB is available for the markers. If capacity cannot be read, it
uses a bounded 256 KiB estimate of released blocks. Journal creation and
cleanup record separate terminal operations; neither is a file-save receipt or
a new background obligation. An uncertain acknowledgement never proves that
files were saved. This adds no provider turn, recovery generation or retry budget,
and the normal save and stop receipts still govern continuation.

A restore of the last save can also find a full disk. When the sandbox was
resumed from an earlier run, its own files are the cause, not the saved
workspace. The run's lease then drops its reuse scope and records
`reusableSandboxLeaseSuperseded` with reason `sandbox_disk_full`. The restore
is retried within the normal bootstrap budget. That retry's acquisition treats
the full sandbox as obsolete and cleans it up through the obsolete-lease path,
which keeps its export and parked-file protections. Then it restores on a new
sandbox. A sandbox created for the run has nothing from an earlier run, and a
new one has the same disk, so a full disk there still goes to the board.

When a final workspace save on a managed sandbox needs the read-only fallback
or finishes with less than 2 GiB free, Paperclip also retires the reusable
sandbox lease after the snapshot commits so the next run starts on a fresh
sandbox. During disk-full save recovery on managed sandboxes, if inactive
provider-pack reclamation does not free space, Paperclip also reclaims
well-known package-manager caches under `$HOME` and untracked dependency
directories (`node_modules` next to `package.json`, Python virtualenvs with
`pyvenv.cfg`) that workspace snapshots already exclude before retrying the save.

Known publication receipts and exact API mutation receipts carry forward.
Uncertain API mutations and upstream tool mutations remain fenced across run
replacement. Reads and independent work remain available. Generic upstream
tools have no universal result-query protocol, so their unknown mutations
require authoritative reconciliation rather than a new call key. Existing
GitHub publication reconciliation stays with its dedicated receipt owner.

## Retry policy and historical adoption

Maintenance allows an initial attempt and five retries at 30, 60, 120, 240 and
480 seconds with persisted ±20% jitter. Scheduling stops 30 minutes after the
first failure. A longer provider cooldown takes precedence. Restarts, phase
changes and rescans do not replenish the budget. Existing stricter execution
retry limits remain separate.

The maintenance sweep classifies at most 50 historical records per tick.
Indexed source queries and durable policy markers prevent repeat adoption.
It includes retained leases, legacy runs without native descriptors, exhausted
actions and resolved actions that still owe preservation. Historical failure
evidence remains intact.

Saved authorized follow-ups may continue through normal dispatch. A task with
no waiting request requires Retry before another agent turn. Completed,
cancelled, deliberately paused and superseded tasks do not reopen merely
because old files need maintenance.

`historicalRecoveryCounts` reports classification, preservation, input delivery,
waiting-for-Retry and unresolved-source counts for protected diagnostics.
Adoption alone is not proof that files were recovered.

## Local diagnostics and presentation

Recovery and its durable failure evidence stay inside the stack. Exhausted
attempts remain on the system-owned source recovery record with their failure
code, evidence fingerprint and retry budget. The existing local server log
records preservation failures. Recovery does not add a Cloud incident endpoint,
notification worker or outbound reporting channel.

The task interruption projection drives thread, composer and list status.
Thinking is optimistic presentation, not a fake run or provider-start record.
Unknown admission reconciles the same request key. Backoff and real user gates
replace Thinking when work is not active. Saved input is editable; Steer and
Interrupt require a live target. Technical diagnostics remain inspectable.

In Agent Chat, a Pi startup refusal that requires a different model can
be retried from the composer. Choose the replacement model and level, then
press **Retry** to run the unanswered message again without posting another
comment. The admitted run owns that selection; the chat remembers it and the
agent's defaults do not change. Retry still waits for the existing execution
and cleanup checks. Paperclip does not offer this action for a Stop or an
unverified previous run.

## Qualification

Run the focused PostgreSQL/filesystem suites from `server/`:

```sh
../node_modules/.bin/vitest run --config vitest.config.ts \
  src/services/system-recovery-state.test.ts \
  src/services/task-retry.test.ts \
  src/services/workspace-recovery-retry-copyback.test.ts \
  src/services/workspace-recovery-preparation.test.ts \
  src/services/workspace-recovery-preparation-proof.test.ts \
  src/services/workspace-recovery-preparation-dispatch.test.ts \
  src/services/workspace-recovery-preparation-gates.test.ts \
  src/services/workspace-recovery-warm-handoff.test.ts \
  src/services/workspace-recovery-admission.test.ts \
  src/services/explicit-native-continuation.test.ts \
  src/services/heartbeat/workspace-preparation.test.ts \
  src/services/native-runtime/native-chat-workspace.test.ts
```

`server/scripts/workspace-recovery-provider.test.mjs` is an opt-in controlled
Daytona probe. It requires `PAPERCLIP_RECOVERY_LIVE=1`, `DAYTONA_API_KEY`,
`PAPERCLIP_DAYTONA_SDK_PATH` and an immutable `PAPERCLIP_RECOVERY_IMAGE`.
An immutable provider snapshot UUID in `PAPERCLIP_RECOVERY_SNAPSHOT_ID` can
replace the image digest. The probe checks its ID and active state first.
It interrupts export,
joins the first controller, starts a second controller and verifies files,
preservation receipts, agent-start count and external-operation count before
cleanup. It does not claim an abrupt controller kill or a live LLM/GitHub test.

The local browser fixture uses the actual API, PostgreSQL and native runner
with a deterministic model process. Verify immediate Thinking with delayed
HTTP, one successor, the independent directory, unchanged source files, a
useful result and stable completion after reload.

Neither this probe nor a green build proves hosted recovery. Hosted acceptance
requires the actual served revision, the original saved input, readable
preserved files, and confirmation that completed publications were not repeated.
