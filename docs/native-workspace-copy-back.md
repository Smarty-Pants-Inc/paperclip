# Turn settlement and workspace copy-back

The sparse sandbox path separates an accepted provider turn from the later
workspace download and host merge. This is not a background provider turn, a
successful-workspace receipt, or permission to reuse another task's sandbox.

## Ordering and ownership

1. The provider finishes and publishes its session/result through the existing
   native execution path. The live heartbeat still owns its normal reservation.
2. Before releasing that reservation, capture immutable Git delta bundles and
   run `checkpoint.mjs` against the run-start baseline. Its return is the box-side
   capture boundary. Fetch and persist the END manifest and descriptor, then
   publish the durable copy-back fact. No next writer is admitted before this.
3. Commit the provider result with `workspaceFinalizeStatus: "pending"`. There is
   **no** successful `workspace_finalize` operation yet. Ordinary heartbeat
   completion saves the session, settles the run, releases the issue execution
   claim, and promotes deferred messages. Copy failure does not later revise that
   accepted result or close/reset its conversation.
4. The next run takes logical ownership of the same physical sandbox, for the
   same company, agent, task and workspace. Its inbound mode is `adopt_remote`:
   no stale host workspace is staged. Its own baseline is the prior captured END,
   including its Git tips. This is true whether the prior copy is pending or won
   the race and already saved. Manifests are copied into the new run's own state
   directory; retention cannot delete its baseline out from under it.
5. The existing durable workspace worker downloads the frozen scratch output,
   not the live workspace. It validates manifest/payload, fsyncs the complete
   private download and marker, and only then releases the sandbox transfer pin.
   Remote scratch is removed **after** syncOut resolves. A restart can replay
   these local bytes without preparing, probing, or restaging the live workspace.
6. A copy waits for its explicit predecessor to be saved. The target merge lock,
   per-run physical ownership fencing and afterApply barrier remain in force.
   Only real successful restore/merge creates a successful workspace operation
   and advances `lastWholeCopyAt`. A synchronous successor fallback also cannot
   jump ahead of its frozen predecessor. Once saved, that fallback advances the
   baseline tail to its ordinary verified lease stamp/host state; a later sparse
   turn must not reuse the older captured END.

The execution claim belongs to the provider turn; pending file recovery belongs
to the execution workspace. Logical lease handoff is not provider release: a
physical provider allocation stays pinned until **every** bound source checkpoint
has durable local bytes. Per-turn keep, stop, release and destroy all honor that
pin. The separate default-OFF guarded provider-absence receipt below is the only
new exception: proven lost bytes are labeled incomplete, never transferred or
saved. The ordinary export guard continues protecting non-captured sources.

Frozen capture scratch lives **outside the agent's editable workspace**, in
`<workspace-parent>/.paperclip-copy-back/<workspace-path-sha256>/checkpoint-<uuid>`.
The server reserves it with no symlink ancestors and verifies the same filesystem
before selecting sparse capture; checkpoint publication renames stay atomic.
`git clean -fdx` or removal of the workspace's `.paperclip-runtime` cannot erase
an earlier turn's held capture. A root workspace, unsafe/unwritable parent,
cross-device placement, or a provider which confines sync to the editable root
keeps synchronous full export instead. Existing descriptors still point to
old captures where applicable; no in-flight capture is silently relocated.

Ordinary adapter assets remain in framework-reserved `.paperclip-runtime`. A
root repository's local `.git/info/exclude` is extended with that reserved path
before a next turn can `git add .`; a person's `.gitignore` is not edited. Existing
exclude lines are preserved. Symlinked exclude paths and already tracked runtime
files fail closed rather than being followed or silently changed. Frozen export
refs are removed after bundle capture; the external bundle owns its objects.

## Interrupted captured-copy ownership (BUGS-42)

A committed result is not a completed file obligation. The captured-copy
consumers retain `native_workspace_finalization_owner_unverified` actions until
that run's bound copy is **saved** by real fenced file work. Ordinary
finalization and the existing incomplete-copy replay/full-export recovery all
publish this authoritative saved fact; a full export can save older copies
without a workspace-operation receipt for each. The existing result-commit
notice resolver is unchanged; both the finalizer and notice worker call it
through this captured-copy guard. Every saved path wakes notice work.

For a captured pending copy only, `owner_unverified` stays scheduled at a
30-second ownership recheck. Each check still uses the existing parent and
child/platform stop proof, physical advisory lock and exact-owner CAS. An
ownership wait spends neither a copy attempt nor another recovery-action
attempt. Synchronous unprovable-owner holds retain their board-only behavior.
Startup discovery also finds a pending copy whose old action was prematurely
resolved: normal acquisition republishes an active hold for its unchanged
owner, preserving the resolved action as history, or copies only after full
stop proof. It never rewrites a copy to saved or clears arbitrary owner JSON.

The existing board stop-confirmation door also admits a completed captured run
when its immutable accepted result, completion contract, workspace and original
source lease/allocation still match. A successor may own the issue execution
lock; that does not transfer the older frozen copy's identity. The action must
still be active/escalated and board-owned, its owner fingerprint and token must
match, the physical copy fence must be free, and an observable live controller
still contradicts the attestation. The confirmation records the operator's
controller-and-copy-children stop evidence and queues the ordinary worker; it
does not copy files, rerun the provider or change the settled result/session.
The existing predecessor, frozen-capture, confinement and merge-conflict guards
remain in force. The required real daily-work acceptance for this follow-up is
row B B1 on aws5; local integration tests are not that acceptance.

## Fact for the page

The page should read **`executionWorkspace.metadata.copyBack`**:

```ts
{
  state: "pending" | "saved" | "incomplete";
  runId: string;
  startedAt: string;           // ISO UTC
  finishedAt?: string;         // ISO UTC, saved or incomplete
  lastWholeCopyAt?: string;    // ISO UTC; not advanced by partial writes
  reason?: string;             // bounded server-owned reason, not raw stderr
}
```

The compact task-detail workspace projection exposes only this bounded copyBack
object, not the rest of the workspace metadata or arbitrary copyBack fields.
Publication and state transitions emit the existing issue-update live event after
the transaction commits; replay of an already-settled fact emits no duplicate.

Pending is not saved. An older successful copy can advance lastWholeCopyAt while
leaving the newer pending fact visible. A successor failure uses the newest saved
predecessor time, not the time remembered when that successor was captured.

Generic incomplete settlement creates exactly one system comment for that run:

> Some files from the last turn could not be saved.

The timestamp remains in `metadata.copyBack.lastWholeCopyAt`, so the page can
show it in the reader's local time rather than duplicating raw ISO time here.
If a later admission learns a more specific unreachable/gone fact, its specific
notice below is additional information, not a duplicate of this earlier generic
notice; earlier conversation comments are never rewritten or removed.

Current reasons include `sandbox_copy_unavailable`, `workspace_copy_failed`, and
`previous_copy_incomplete`. The durable internal run fact is separately versioned
as `runnerProfileJson.nativeWorkspaceCopyBack` with schema
`paperclip.native-workspace-copy-back.v1`. It includes source bindings,
predecessor, transfer completion and an independent three-attempt copy retry
budget (30-second retry floor). At sparse capture publication it also records
`changedFiles`, `payloadBytes` and `scannedFiles` from that frozen checkpoint's
own receipt (`files`, `bytes` and `scanned`); `scannedFiles` counts scanned entries,
including directories. These per-run counts survive later captures and copy
settlement. Reading the count receipt is best-effort: unavailable or invalid
counts are `null`, and older persisted captures/records may omit them. There is
no extra filesystem scan, path list or file content in these new fields.
Synchronous full-export fallback is unchanged: it does not fabricate a captured
copy-back record or sparse counts. It is not the page DTO and is not a substitute
for an applied-workspace receipt. Workspace metadata's
`nativeWorkspaceCopyBackTail.runId` is also internal baseline ownership; its
`synchronous: true` marker means a verified full-export successor superseded the
older captured baseline, not that a pending capture may be skipped.

## Continuing after an incomplete copy

An incomplete copy is not a permanent task gate. Before admitting the next
native sandbox turn, the server probes only that copy's exact bound source, at
most three calls of at most 18 seconds (54 seconds total provider-call budget).
A reachable source takes the existing synchronous **full live export** road,
against a fresh whole-host baseline, under every outstanding source copy's
physical-owner fence. This repairs all earlier captured deltas on that
allocation before normal admission. A durable local download is replayed first;
a potentially partial failed merge is never mistaken for a whole host baseline.
Actual filesystem/merge conflicts still fail closed rather than overwrite a
person's competing edit.

If the source cannot be reached, the next turn uses a replacement from the last
whole host copy, with the existing verified harness backup/session. The old
source stays physically pinned, even after the new turn succeeds: its files are
a trace, not cleanup permission. The copy records `reason: "source_unreachable"`
and the person receives this notice once:

> Some files from the last turn are still on the previous sandbox, which is kept. They could not be copied here.

The selected next agent input also carries one server note:

> The files from your last turn are still on the previous sandbox, which is kept; they could not be copied here. The workspace is at the last whole copy from <ISO time>; redo any work from that turn that is not there.

There is no promise of a later automatic copy. A durable
assignment makes same-run retries idempotent; setup that never dispatches cannot
consume the note. Fresh, plain-text continued, and JSON-delta inputs retain it.
An early host snapshot prepared before repair is discarded, not uploaded after
the repair. This continuation does not revise the earlier result or session.
If that warned successor completes by synchronous full export instead of sparse
capture, its real completed export advances the WHOLE workspace tail. The old
run stays incomplete (and an unreachable source stays pinned); later messages
must not re-export that obsolete source over the successor's newer saved work.
Finalized-descriptor replay also finishes this tail update idempotently.
Missing source bindings, missing verified session backup, real merge errors, or
an unverified live physical copy owner remain separate safety failures, not
permission to discard source files.

## Provider-confirmed gone (default OFF)

`PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION=true` enables the lost-source
replacement road. It defaults **OFF**: **turn on only with a boat4 plug-in >= 0.4.12**,
which distinguishes proven absence from a live box's workspace-sentinel refusal.
Leave this switch OFF with any older plug-in, including 0.4.11; the current
rollout minimum is 0.4.12.
The server accepts only a normalized resume reply with no provider lease,
`metadata.expired: true`, no mismatched workspace identity, and an explicit
`metadata.absence` proof with one of these values:

- `not_found_proven`: three agreeing 404 reads, including list-by-id under the
  same key. The plug-in must not set this before completing that proof.
- `data_expired`: the provider explicitly answered that the sandbox data expired.
- `cancelled`: the provider explicitly answered that the sandbox was cancelled.

The plug-in must set a gone proof only for that three-read 404 proof or an
explicit data-expired/cancelled provider answer, never for an unrecorded or
mismatched workspace sentinel. `absence: "sentinel_unrecorded"`,
`absence: "sentinel_mismatch"`, a missing field, and any unknown value are **not**
gone evidence, even with `{ providerLeaseId: null, metadata: { expired: true } }`.
They keep pending copies fail-closed and incomplete copies on the F1
`source_unreachable` continuation above: the source lease is not expired or
released, its files stay physically pinned, and the next agent is told it is
continuing from the last whole copy. Error strings, timeouts, 5xx and identity
mismatches are never gone evidence either.

With the switch ON, the bound pending/incomplete copies become incomplete with
`reason: "source_sandbox_gone"` and a separate internal `sourceGoneAt` receipt
under all physical copy-owner fences. No transfer or successful export is
fabricated. Admission is bound to the same company-scoped issue execution lock
that admitted the successor and its context issue. Acquisition precedes the native
run binding: `nativeIssueId` may still be null, but a non-null different task is
always refused. The existing agent, lease, workspace, physical-copy fences and
verified lease-bound harness backup remain required. Refusals log a fixed
`preservationFailure` code, without provider messages or file content.
The exact one system notice is:

> The sandbox was deleted. The conversation continues from its last save, at <savedAt>. Files changed in that sandbox after <lastWholeCopyAt> could not be recovered.

Only then may the next turn use the last whole host copy on the existing
replacement/session-backup road. The old logical lease expires without a stop or
destroy RPC; the allocation is proven absent, and an id might later be recycled.
The selected actual agent input contains this one server system note:

> The sandbox was deleted. The conversation continues from its last save, at <savedAt>. Files changed in that sandbox after <lastWholeCopyAt> could not be recovered.

`savedAt` is the verified source lease backup stamp's `completedAt`, not the
copy-back time or the replacement's creation time. It is persisted with the
recovery fact so retries carry the same notice. Older gone facts without that
field remain readable and explicitly say `(save time unavailable)`; no timestamp
is invented and historical comments are not rewritten.

The result and conversation are unchanged. Replay does not duplicate the notice
or live transition event. A durable local download must be replayed, not discarded
as gone. If replacement creation fails after the proof, the durable source copy
still binds the last-whole baseline and original session backup for retry.
With the switch OFF, a **pending** source retains fail-closed behavior. An already
**incomplete** source uses the bounded unreachable continuation above, remaining
pinned (STEER 4), even if the provider reports absence. Disabling the switch does
not undo a previously recorded guarded proof or resurrect a gone allocation.

## Safety boundaries and limitations

- Non-sparse/full-export transports keep synchronous restore: their export reads
  the live workspace and is not allowed to overlap a later writer. Unsupported
  SQLite or missing sync transport does not authorize detached copy-back.
- Remote-object-store workspaces, plugin-owned workspace finalization, additional
  restored adapter assets and SSH paths are not newly parallelized here.
- Capture itself, Git bundle creation, the small END-manifest download, manifest
  fsync and publication still precede admission. The large payload download,
  extraction and host merge are off the message path. Their real aws2 latency
  remains an acceptance measurement, not an inference from these local tests.
- Host edits competing with copy-back are rejected, not silently overwritten.
  Three failed copy attempts produce incomplete and preserve recovery material.
  An unreachable incomplete source with no durable transfer remains pinned, even
  indefinitely. Continuing the conversation is not permission to discard its disk.
- Merge is atomic **per file**, not a whole-tree transaction. SIGKILL can leave a
  mixture of complete old/new files. It cannot publish afterApply/current before
  completion. Keep the immutable local checkpoint for replay; never label a
  partial tree current or promise whole-tree rollback from the merge alone.
- Initial `lastWholeCopyAt` is the verified starting host baseline's capture time;
  later values advance only after real copy completion. It is not a provider
  answer time or a browser confirmation.
- v1/v2/v3 pre-existing sync descriptors retain their old synchronous behavior.
  Captured v3 descriptors carry explicit `copyBackCaptured: true`; adopted
  successors also carry `predecessorRunId`. Invalid capture/baseline bindings fail
  with named errors. There is no database migration.
- **Do not run an older binary alongside this writer or roll back to an older
  binary while captured copies are pending/incomplete.** Older v3 readers do not
  understand these added semantics. Drain and verify all captured copies saved
  with this binary before a backward rollback. Forced old-binary recovery of
  outstanding captures is NOT made safe by the optional v3 fields. Restart on
  this binary uses the existing physical-owner recovery/stop proof, never a TTL
  guess. This change is a local candidate for lead review, not a mixed-version
  rollout authorization.

## Local evidence and aws2 handoff

`workspace-copy-back.test.ts` in adapter-utils uses actual local filesystem,
SQLite checkpoints and Git, a held transfer, corrupt/lost-source injection,
durable-local replay, host edit conflict, and a real SIGKILL merge child. The
server suite of the same name uses disposable PostgreSQL plus real capture and
merge, substituting only the provider transport boundary. Queue tests exercise
real admission, issue locks, saved task-session resolution and run claim across
before-settlement, pending-copy and saved-copy arrival times. The heartbeat test
proves accepted result commitment after capture without an inline download/merge
or a false successful workspace receipt. These are not real-client or real-model
acceptance rows.

Testing-lead must run the following on an authorized daily repository task on
aws2, not a stand-in org. Record openable run/task/trace URLs, IDs, capture/transfer/
merge boundaries, session identities, source lease and provider IDs, file hashes,
copyBack before/after and notice IDs. Do not perform destructive injections on a
person's sole workspace or without the lead's approval and a preserved disk.

| Cell | Procedure | Required visible evidence |
| --- | --- | --- |
| a / rf-5 | Hold N's download after checkpoint_capture returns. Send N+1 a message that changes N's same file, then capture N+1 while N is held. Resume copies. | N+1 model-start before N transfer/merge end, same sandbox, N merge applies only N bytes, N+1 merge starts after N saved, final host N+1 hash. |
| b | With approved recoverable material, SIGKILL the copy worker mid-merge and restart this binary. | Every affected file matches complete old/new hash; no success/current receipt before afterApply; replay completes from frozen material and only then saved advances. |
| c | During held transfer, exercise normal per-turn release and approved stop/release/expiry/replacement requests. | Source physical provider ID survives; no destructive provider call before all source transfers are durable; logical handoff does not destroy/recreate the allocation. Stop with retained disk is not data loss. |
| d1 | After immutable capture but before successful transfer, make the source unavailable using an approved retained-disk fault. | Previous whole host hashes remain, copyBack incomplete with run/time/reason, one exact system notice and last-whole time; accepted result/session unchanged. |
| d2 | After durable download but before merge, make the provider unavailable and restart. | Recovery uses local immutable bytes without staging/probing a replacement workspace; replay saves whole files despite unavailable source. |
| e | Give host and sandbox intentionally different N states; send next edit while N transfer is held. | No stage.workspace upload of stale host, next baseline equals N END manifest, box retains N and N+1 edits, sequential host versions match both captures. Include a real Git commit in each turn and `git add .` while old scratch exists. |
| f | Send a message immediately before provider finish, during capture, during held transfer, during merge, and after saved. Repeat with two quick messages. | Same normalized and provider session/task-session generation; FIFO messages acknowledged exactly once, no reset, no lost conversation; same sandbox allocation unless explicit safe recovery is required. |
| timing | Compare at least three no-copy and three held-copy turns on the same daily repo/task/model. Send the next message 30 seconds after each answer. | Answer/comment timestamp, ingress timestamp and actual model-start trace; held-copy ingress-to-model latency in the same seconds as no-copy, not 80–120 seconds. Record capture cost separately; no claim from only queue-admission time. |
| fallback | Disable sparse capability on an approved disposable copy of the same task's preserved environment. | Restore stays synchronous, no later live writer overlaps live export, a successor full export cannot overtake an earlier frozen copy, and a later sparse turn uses the saved fallback's baseline (three-turn sequence). |

No aws2/server rows, deployments, GitHub writes or pushes were performed by this
bounded task agent. The accompanying task artifacts contain exact before/after
test commands, counts, logs, base/commit SHAs and the local patch/bundle.
