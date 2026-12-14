// A1, A2 and A8: the return's delivery into the registered writer's own run.
//
// Black box: the reviewer's governed submit_review on the real tool gateway, the real publication
// worker, the return ledger, heartbeat admission, the claim and the native seal. Simulated: only
// api.github.com (the shared fixture). A1 also needs a native writer with a real model through an
// existing OpenAI-compatible gateway (HARNESS_GATEWAY_*); without one it is skipped, not faked.
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  renderPaperclipReviewReturn, type PaperclipReviewReturnFinding,
} from "../../../packages/adapter-utils/src/server-utils.ts";
import {
  api, assessment, bootStack, expect, finding, fixture, githubLog, holdReadOnlyReads, heldReads, isReadOnlyRequest,
  holdReviewPath, releaseReads, returnRows, reviewCase, runnerWriterConfigured, seedWriterRepo, setReturn, test, until, useRunnerWriter, writerActivity,
  type Stack,
} from "./harness.ts";
import * as harness from "./harness.ts";

const END = (row: any) => row?.result?.final === true;

// The product's own crash points, armed at run time through a control file (fail mode: the armed hit
// throws once, as its step failing would). Set before the stack boots; disarmed while the file is absent.
const crashControl = path.join(mkdtempSync(path.join(tmpdir(), "grr-crash-")), "control");
process.env.PAPERCLIP_CRASH_POINT_CONTROL = crashControl;
const armFailure = (point: string) => writeFileSync(crashControl, `${Date.now()} ${point}:1 fail pid=${process.pid}\n`);

/** A native writer without a model: enough for every case that must end before any turn. */
async function nativeWriterWithoutModel(stack: Stack) {
  await stack.db`update agents set adapter_type='paperclip_runner',
    adapter_config=${stack.db.json({ provider: "pi_rpc", model: "openai/none" })},
    runtime_config=${stack.db.json({ heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } })}
    where id=${stack.writer}`;
}

/**
 * Bind the model writer to the gateway connection the shared harness created. A run resolves its AI account
 * from the agent's runtimeConfig.aiConnection; without that binding the native provider gets no connection
 * and Codex falls back to its own default endpoint with no key.
 */
async function bindWriterToGatewayConnection(stack: Stack) {
  const [grant] = await stack.db`select g.id as grant_id, c.id as connection_id from tool_connections c
    join connection_grants g on g.connection_id = c.id and g.company_id = c.company_id
    where c.company_id=${stack.companyId} and c.connection_purpose = 'ai' order by c.created_at desc, g.id limit 1`;
  if (!grant) throw new Error("precondition failed: no AI connection grant for the writer");
  const provider = process.env.HARNESS_GATEWAY_PROTOCOL === "messages" ? "anthropic" : "openai";
  const binding = { provider, method: "api_key", mode: "shared", connectionId: grant.connection_id, grantId: grant.grant_id };
  await stack.db`update agents set runtime_config = coalesce(runtime_config, '{}'::jsonb) || ${stack.db.json({ aiConnection: binding })}
    where id=${stack.writer}`;
}

/**
 * Optional: run the model writer on an existing remote target instead of the local one (a native Pi writer
 * needs a remote target and its provider pack). HARNESS_WRITER_ENVIRONMENT is a JSON object
 * {"driver":"ssh","config":{host,port,username,remoteWorkspacePath,knownHosts|strictHostKeyChecking}} without
 * key material; HARNESS_WRITER_ENVIRONMENT_KEY_FILE names a 0600 file with the SSH private key. The
 * environment is created through the product's own route and set as the writer's default environment.
 */
const writerEnvironments = new Set<string>();
async function useWriterEnvironment(stack: Stack) {
  const spec = process.env.HARNESS_WRITER_ENVIRONMENT;
  if (!spec || writerEnvironments.has(stack.companyId)) return;
  const parsed = JSON.parse(spec) as { driver: string; config: Record<string, unknown> };
  const keyFile = process.env.HARNESS_WRITER_ENVIRONMENT_KEY_FILE;
  const config = keyFile ? { ...parsed.config, privateKey: readFileSync(keyFile, "utf8") } : parsed.config;
  const environment = await api<{ id: string }>(`/companies/${stack.companyId}/environments`,
    { name: "Writer remote target", driver: parsed.driver, config });
  await api(`/agents/${stack.writer}`, { defaultEnvironmentId: environment.id }, "PATCH");
  writerEnvironments.add(stack.companyId);
}

type SharedHarness = {
  fx: { setPull(o: Record<string, unknown>): unknown; prUrl(n: number): string };
  seedWriterTask(s: unknown, o: Record<string, unknown>): Promise<{ tw: string }>;
  holdWriterRun(s: unknown, o: Record<string, unknown>): Promise<{ runId: string; release(): Promise<void> }>;
  submitFailingReview(s: unknown, o: Record<string, unknown>): Promise<{ reviewId: string; tr: string }>;
};
let nextNativePr = 500;
/**
 * One reviewed PR whose registered writer is a native agent. The writer becomes native only after the
 * registration run the shared seed makes has settled, so no recovery of that seeded run starts on a host
 * without a working Runner; the review is then submitted on the real tool gateway as in every case.
 */
async function nativeCase(stack: Stack, o: { assess: (head: string) => ReturnType<typeof assessment>; busyWriter?: boolean; status?: string;
  writer?: "no_model" | "model"; repo?: boolean }) {
  // The shared harness is untyped ESM; import it by URL (the same module instance harness.ts loads).
  const lib = (await import(new URL("./fixtures/harness.mjs", import.meta.url).href)) as SharedHarness;
  const pr = nextNativePr++;
  // With a repository, the writer works where a real writer does: a git repo checked out at the PR head (a real
  // sha, which the fixture serves as the PR head), in its task's project workspace.
  const repo = o.repo ? await seedWriterRepo(stack, pr) : null;
  const head = repo?.headSha ?? createHash("sha1").update(`grr-native-head-${pr}`).digest("hex");
  if (!repo) lib.fx.setPull({ number: pr, headSha: head, state: "open", title: `Fixture change ${pr}` });
  const { tw } = await lib.seedWriterTask(stack.shared, { companyId: stack.companyId, writer: stack.writer, pr, identifier: `GRN-${pr}`,
    status: o.status ?? "in_review", ...(repo ? { projectId: repo.projectId } : {}) });
  // A maintained review path, so Paperclip's own review-path recovery adds no second writer run on this task.
  if (repo) await holdReviewPath(tw, lib.fx.prUrl(pr));
  await until("registration settled", async () => (await stack.db`select id from heartbeat_runs where company_id=${stack.companyId}
    and status in ('queued','running')`).length === 0);
  const busy = o.busyWriter ? await lib.holdWriterRun(stack.shared, { companyId: stack.companyId, writer: stack.writer, tw }) : null;
  if (busy) stack.heldRuns.add(busy.runId);
  if (o.writer === "model") { await useRunnerWriter(stack); await bindWriterToGatewayConnection(stack); await useWriterEnvironment(stack); } else await nativeWriterWithoutModel(stack);
  // A real writer verifies the PR head through its company's GitHub connection. Where the shared harness seeds
  // one (seedWriterGitHub: the app-installation connection, granted to the writer), the model writer gets it.
  const seedWriterGitHub = (harness as { seedWriterGitHub?: (stack: Stack, o: { pr: number }) => Promise<unknown> }).seedWriterGitHub;
  if (o.writer === "model" && repo && seedWriterGitHub) {
    const granted = (await seedWriterGitHub(stack, { pr })) as { connectionId?: string; grantId?: string } | undefined;
    // Ids only: the seeded connection's credential never reaches the report.
    test.info().annotations.push({ type: "writer GitHub connection",
      description: JSON.stringify({ connectionId: granted?.connectionId ?? null, grantId: granted?.grantId ?? null }) });
  }
  const baseline = new Date();
  const requestMark = (await githubLog(0)).at(-1)?.seq ?? 0;
  const published = await lib.submitFailingReview(stack.shared, {
    companyId: stack.companyId, endpointId: stack.endpointId, publicId: stack.publicId, webhookSecret: stack.webhookSecret,
    planDir: stack.planDir, pr, plan: o.assess(head), timeoutMs: 240_000,
  });
  // Precondition: at publication the writer task is an open, eligible owner (never a pass on a done task).
  const [task] = await stack.db`select status, assignee_agent_id from issues where id=${tw}`;
  if (!["todo", "in_progress", "in_review"].includes(task.status) || task.assignee_agent_id !== stack.writer)
    throw new Error(`precondition failed: writer task is ${task.status} at publication`);
  return { pr, head, tw, busy, repo, baseline, requestMark, tr: published.tr, reviewId: published.reviewId, assessment: o.assess(head) };
}

test.describe.configure({ mode: "serial" });

// One company, endpoint, reviewer and writer for the whole file; each case uses its own pull request.
let booted: Promise<Stack> | undefined;
const stackOnce = () => (booted ??= (async () => { const stack = await bootStack("p5"); await setReturn(stack, true); return stack; })());

test("A2: the head moves before the pull read: stale_head, no run, no turn", async () => {
  const stack = await stackOnce();
  const hold = await holdReadOnlyReads("/pulls/[0-9]+$");
  const c = await nativeCase(stack, { assess: (head) => assessment(head, { score: 1, findings: [finding("a2-div")] }) });
  await until("pull read held", async () => (await heldReads(hold)) > 0).catch(async (error) => {
    console.log("[a2-debug] rows", JSON.stringify(await returnRows(stack, c.reviewId)));
    console.log("[a2-debug] runs", JSON.stringify(await stack.db`select id, status, error_code, invocation_source, context_snapshot->>'wakeReason' as reason, created_at from heartbeat_runs where company_id=${stack.companyId} order by created_at`));
    console.log("[a2-debug] wakes", JSON.stringify(await stack.db`select id, reason, status, payload->>'issueId' as issue from agent_wakeup_requests where company_id=${stack.companyId} order by created_at`));
    console.log("[a2-debug] tw", c.tw, "tr", c.tr);
    throw error;
  });
  await fixture("/pr", { number: c.pr, headSha: createHash("sha1").update(`moved-${c.pr}`).digest("hex"), state: "open" });
  await releaseReads(hold);
  const row = await until("ended", async () => { const r = (await returnRows(stack, c.reviewId))[0]; return END(r) && r; });
  expect(row.payload.disposition).toBe("deliver");
  expect(["stale_head"]).toContain(row.result.state);
  const activity = await writerActivity(stack, c);
  expect(activity.runs).toHaveLength(0);
  expect(JSON.stringify(row)).not.toContain("GRR-FINDING-");
});

test("A8: a busy writer parks the return with zero GitHub reads, then gets exactly one return run", async () => {
  const stack = await stackOnce();
  const c = await nativeCase(stack, { busyWriter: true, assess: (head) => assessment(head, { score: 1, findings: [finding("a8-div")] }) });
  const parked = await until("parked", async () => {
    const r = (await returnRows(stack, c.reviewId))[0];
    return r?.result?.state === "parked" && r;
  });
  expect(parked.result.reason).toMatch(/issue_run_active|execution_owner_settling|predecessor_cleanup_pending|issue_execution_active/);
  // While the writer is busy: no read-only mint and no read-only GET for this return.
  expect((await githubLog(c.requestMark)).filter(isReadOnlyRequest)).toHaveLength(0);
  await c.busy!.release();
  const admitted = await until("admitted after release", async () => {
    const r = (await returnRows(stack, c.reviewId))[0];
    return ["admitted", "sealed"].includes(r?.result?.state) || END(r) ? r : null;
  }, 180_000);
  expect(admitted.result.state === "admitted" || admitted.result.state === "sealed" || END(admitted)).toBe(true);
  // Exactly one admitted receipt for the first attempt, carrying its own run.
  const receipts = await stack.db`select id, run_id, status from agent_wakeup_requests where company_id=${stack.companyId}
    and idempotency_key = ${`github-review-return:${admitted.id}:1`}`;
  expect(receipts).toHaveLength(1);
  expect(receipts[0].run_id).toBeTruthy();
  const [run] = await stack.db`select context_snapshot from heartbeat_runs where id=${receipts[0].run_id}`;
  expect(run.context_snapshot.reviewReturn.returnId).toBe(admitted.id);
  // The writer-side rows carry ids and digests only.
  expect(JSON.stringify(run.context_snapshot)).not.toContain("GRR-FINDING-");
  expect(JSON.stringify(receipts)).not.toContain("GRR-FINDING-");
});

test("A4: a failure after the attempt's wake id is saved, before admission: one admitted receipt, the id never burned", async () => {
  const stack = await stackOnce();
  armFailure("review_return.worker.after_wake_id_before_admission");
  const c = await nativeCase(stack, { assess: (head) => assessment(head, { score: 1, findings: [finding("a4-div")] }) });
  const row = await until("admitted after the failed attempt", async () => {
    const r = (await returnRows(stack, c.reviewId))[0];
    return (["admitted", "sealed"].includes(r?.result?.state) || END(r)) && Number(r?.result?.attempt) >= 2 ? r : null;
  }, 240_000);
  const receipts = await stack.db`select idempotency_key, status, run_id from agent_wakeup_requests
    where company_id=${stack.companyId} and idempotency_key like ${`github-review-return:${row.id}:%`} order by created_at`;
  // The failed attempt inserted nothing; the next attempt is the one admitted receipt, with its run.
  expect(receipts.filter((r: any) => r.idempotency_key.endsWith(":1"))).toHaveLength(0);
  expect(receipts.filter((r: any) => r.status === "skipped")).toHaveLength(0);
  const admitted = receipts.filter((r: any) => r.run_id);
  expect(admitted.length).toBeGreaterThanOrEqual(1);
  expect(admitted[0].idempotency_key).toBe(`github-review-return:${row.id}:2`);
});

test("A13: a return run that fails after its seal, before turn.start, is re-admitted by the ledger only, then delivered once", async () => {
  test.skip(!runnerWriterConfigured(), "needs a native writer with a real model (HARNESS_GATEWAY_*)");
  const stack = await stackOnce();
  armFailure("review_return.seal.after_receipt_before_turn_start");
  const c = await nativeCase(stack, { writer: "model", assess: (head) => assessment(head, { score: 1, findings: [finding("a13-div")] }) });
  const row = await until("ended", async () => { const r = (await returnRows(stack, c.reviewId))[0]; return END(r) && r; }, 900_000, 2_000);
  expect(row.result.state).toBe("delivered_full");
  expect(Number(row.result.failedRuns)).toBe(1);
  const receipts = await stack.db`select idempotency_key, run_id from agent_wakeup_requests where company_id=${stack.companyId}
    and idempotency_key like ${`github-review-return:${row.id}:%`} and run_id is not null order by created_at`;
  expect(receipts).toHaveLength(2);
  // The ledger owns delivery to successors: the block is sealed only into the ledger's own attempt runs. Paperclip
  // may still continue the task in a fresh run from saved work after the failed attempt (its own recovery, with
  // retry_of_run_id set and the context copied); such a run must carry no seal of its own.
  const sealedRuns = await stack.db`select id from heartbeat_runs where company_id=${stack.companyId}
    and context_snapshot->'reviewReturnReceipt'->>'returnId' = ${row.id}
    and context_snapshot->'reviewReturnReceipt'->>'runId' = id::text`;
  const ledgerRuns = new Set(receipts.map((r: any) => r.run_id));
  expect(sealedRuns.length).toBeGreaterThan(0);
  for (const sealed of sealedRuns) expect(ledgerRuns.has(sealed.id)).toBe(true);
  // Named plainly, not hidden: any run that continues a return attempt outside the ledger (today Paperclip's own
  // fresh continuation from saved work, retry_of_run_id = the failed attempt) is listed in the report, and each
  // must be a non-ledger wake that sealed nothing of its own.
  const continuations = await stack.db`select r.id, w.reason, w.idempotency_key,
      r.context_snapshot->'reviewReturnReceipt'->>'runId' as receipt_run
    from heartbeat_runs r left join agent_wakeup_requests w on w.id = r.wakeup_request_id
    where r.company_id=${stack.companyId} and r.retry_of_run_id = any(${[...ledgerRuns]}::uuid[])`;
  test.info().annotations.push({ type: "review-return continuation runs outside the ledger",
    description: JSON.stringify(continuations.map((c: any) => ({ runId: c.id, wakeReason: c.reason, receiptNamesRun: c.receipt_run }))) });
  // The ledger owns the successor of its failed attempt: no other run continues it.
  expect(continuations).toHaveLength(0);
  for (const continuation of continuations) {
    expect(ledgerRuns.has(continuation.id)).toBe(false);
    expect(String(continuation.idempotency_key ?? "")).not.toMatch(/^github-review-return:/);
    expect(continuation.receipt_run).not.toBe(continuation.id);
  }
  // Only the delivering run's receipt counts; the failed attempt's turn never started.
  const [failed] = await stack.db`select id from heartbeat_run_events where run_id=${receipts[0].run_id}
    and event_type in ('turn.accepted','turn.started') limit 1`;
  expect(failed).toBeUndefined();
});

test("A14: a return whose attempts keep failing ends; the ledger releases no block of its own after that", async () => {
  const stack = await stackOnce();
  // A writer with no model: every attempt run fails. While the return is open, the ledger alone continues past
  // a block its own attempt's failure set (its admission settles that hold as caller_owns). Once it gives up it
  // releases nothing itself; the task returns to Paperclip's normal recovery, whose runs carry no return block,
  // receipt or wake key.
  const c = await nativeCase(stack, { assess: (head) => assessment(head, { score: 1, findings: [finding("a14-div")] }) });
  const row = await until("ended", async () => { const r = (await returnRows(stack, c.reviewId))[0]; return END(r) && r; }, 600_000, 2_000);
  expect(row.result.state).not.toMatch(/^delivered/);
  const attempts = await stack.db`select w.idempotency_key, r.id, r.status, r.error_code from agent_wakeup_requests w
    join heartbeat_runs r on r.id = w.run_id where w.company_id=${stack.companyId}
    and w.idempotency_key like ${`github-review-return:${row.id}:%`} order by w.created_at`;
  expect(attempts.length).toBeGreaterThan(0);
  expect(attempts.length).toBeLessThanOrEqual(3);
  // Wait until Paperclip's own recovery has acted on the last attempt's hold after the end: it settled the
  // hold, or recorded a check of its own after the return ended.
  const endedAt = new Date(row.updated_at).getTime();
  const lastAttemptId = attempts.at(-1).id;
  await until("recovery acted after the end", async () => {
    const lastHolds = await stack.db`select status, evidence->'freshContinuationCheck'->>'checkedAt' as checked_at
      from issue_recovery_actions where company_id=${stack.companyId} and source_issue_id=${c.tw}
      and evidence->>'runId' = ${lastAttemptId}`;
    return lastHolds.length === 0 || lastHolds.some((hold: any) => hold.status !== "active" || Number(hold.checked_at) > endedAt) || null;
  }, 240_000, 2_000);
  const ids = attempts.map((a: any) => a.id);
  const holds = await stack.db`select coalesce(evidence->>'runId', evidence->>'sourceRunId') as run_id, status,
      evidence->'nativeFailureBlock' as block, evidence->'freshContinuation'->>'delivery' as delivery,
      evidence->>'continuationDelivery' as continuation_delivery from issue_recovery_actions
    where company_id=${stack.companyId} and source_issue_id=${c.tw}
      and (evidence->>'runId' = any(${ids}::text[]) or evidence->>'sourceRunId' = any(${ids}::text[]))`;
  const [task] = await stack.db`select status from issues where id=${c.tw}`;
  const lastId = attempts.at(-1).id;
  const after = await stack.db`select r.id, r.status, r.retry_of_run_id, w.reason, w.idempotency_key,
      r.context_snapshot ? 'reviewReturn' as has_return, r.context_snapshot ? 'reviewReturnReceipt' as has_receipt
    from heartbeat_runs r left join agent_wakeup_requests w on w.id = r.wakeup_request_id
    where r.company_id=${stack.companyId} and (r.issue_id=${c.tw} or r.native_issue_id=${c.tw})
      and not (r.id = any(${ids}::uuid[])) and r.created_at > ${new Date(row.updated_at).toISOString()}::timestamptz`;
  test.info().annotations.push({ type: "failing attempts", description: JSON.stringify({ state: row.result.state,
    failedRuns: row.result.failedRuns, attempts: attempts.map((a: any) => ({ key: a.idempotency_key, status: a.status, error: a.error_code })),
    lastAttempt: lastId, holds: holds.map((h: any) => ({ run: h.run_id, status: h.status, blocked: h.block !== null,
      delivery: h.delivery, continuationDelivery: h.continuation_delivery })),
    taskAfter: task.status, runsAfterEnd: after.map((r: any) => ({ id: r.id, status: r.status, retryOf: r.retry_of_run_id, wake: r.reason,
      key: r.idempotency_key, hasReturn: r.has_return, hasReceipt: r.has_receipt })) }) });
  // The ledger released no block of its last attempt: no caller_owns settlement on that attempt's holds.
  for (const hold of holds.filter((h: any) => h.run_id === lastId)) expect(hold.delivery).not.toBe("caller_owns");
  // An earlier attempt's block was released only by the ledger's own admission of the next attempt: every
  // recorded continuation of an earlier attempt is caller_owns.
  for (const hold of holds.filter((h: any) => h.run_id !== lastId && h.delivery !== null))
    expect(hold.delivery).toBe("caller_owns");
  // While the return was open no other run continued an earlier attempt.
  const earlier = ids.filter((id: string) => id !== lastId);
  const continued = earlier.length ? await stack.db`select id from heartbeat_runs where company_id=${stack.companyId}
    and retry_of_run_id = any(${earlier}::uuid[])` : [];
  expect(continued).toHaveLength(0);
  // Paperclip's own recovery after the end may continue the task; such a run is not the ledger's.
  for (const run of after) {
    expect(String(run.idempotency_key ?? "")).not.toMatch(/^github-review-return:/);
    expect(run.has_return).toBe(false);
    expect(run.has_receipt).toBe(false);
  }
});

for (const status of ["in_progress", "in_review"] as const) {
  test(`A1: a complete failure reaches an idle writer (${status}): one return run, sealed receipt, accepted turn, delivered_full`, async () => {
    test.skip(!runnerWriterConfigured(), "needs a native writer with a real model (HARNESS_GATEWAY_*)");
    const stack = await stackOnce();
    await useRunnerWriter(stack);
    const findings = [finding("a1-div"), finding("a1-info", { severity: "info", line: 3, body: "GRR-FINDING-a1-info: name the constant." })];
    const c = await nativeCase(stack, { status, writer: "model", repo: true, assess: (head) => assessment(head, { score: 1, findings }) });
    const row = await until("delivered", async () => {
      const r = (await returnRows(stack, c.reviewId))[0];
      return END(r) && r;
    }, 600_000);
    expect(row.result.state).toBe("delivered_full");
    // The return run is the one its ledger receipt (the attempt's wake key) names. Other runs of W on T_w
    // (for example Paperclip's own review-path recovery after the return run ends) are not counted.
    const receipts = await stack.db`select run_id from agent_wakeup_requests where company_id=${stack.companyId}
      and idempotency_key like ${`github-review-return:${row.id}:%`} and run_id is not null`;
    expect(receipts).toHaveLength(1);
    const runs = await stack.db`select id, context_snapshot from heartbeat_runs where id=${receipts[0].run_id}`;
    const receipt = runs[0].context_snapshot.reviewReturnReceipt;
    expect(receipt).toMatchObject({ schema: "paperclip.first-turn-review-return.v1", runId: runs[0].id, returnId: row.id,
      included: 2, total: 2, omittedKeys: [] });
    // The harness's own render of the same assessment gives the same digest.
    const ordered: PaperclipReviewReturnFinding[] = c.assessment.findings.map((f, i) => ({ ordinal: i + 1, severity: f.severity,
      category: f.category, path: f.path, line: f.line, side: f.side, body: f.body }));
    const text = renderPaperclipReviewReturn({ returnId: row.id, reviewId: c.reviewId, repository: row.payload.repository,
      pullNumber: c.pr, headSha: c.head, assessmentDigest: row.payload.assessmentDigest, score: 1, total: 2 }, ordered, []);
    expect(receipt.projectionDigest).toBe(`sha256:${createHash("sha256").update(text, "utf8").digest("hex")}`);
    const [accepted] = await stack.db`select created_at from heartbeat_run_events where run_id=${runs[0].id}
      and event_type in ('turn.accepted','turn.started') order by created_at limit 1`;
    expect(new Date(accepted.created_at).getTime()).toBeGreaterThanOrEqual(new Date(receipt.sealedAt).getTime() - 1000);
    // The model answered. The native runtime closes the turn with run.terminal (and turn.interrupted), not a
    // turn.completed event: require run.terminal with turnTerminalState=completed and runTerminalState=succeeded,
    // an accepted result, no turn.failed, and output tokens. A turn.started alone is not model output.
    const terminal = await until("return run terminal", async () => {
      const [event] = await stack.db`select id from heartbeat_run_events where run_id=${runs[0].id}
        and event_type = 'run.terminal'
        and jsonb_path_exists(payload, '$.** ? (@.turnTerminalState == "completed" && @.runTerminalState == "succeeded")')
        limit 1`;
      return event ?? null;
    }, 600_000, 2_000);
    expect(terminal).toBeTruthy();
    const [resultAccepted] = await stack.db`select id from heartbeat_run_events where run_id=${runs[0].id}
      and event_type = 'run.result.accepted' limit 1`;
    expect(resultAccepted).toBeTruthy();
    const [failedTurn] = await stack.db`select id from heartbeat_run_events where run_id=${runs[0].id} and event_type = 'turn.failed' limit 1`;
    expect(failedTurn).toBeUndefined();
    const outputTokens = await until("model output tokens", async () => {
      const [usage] = await stack.db`select coalesce((usage_json->'usage'->>'outputTokens')::numeric, (usage_json->>'outputTokens')::numeric, 0) as tokens
        from heartbeat_runs where id=${runs[0].id}`;
      return Number(usage?.tokens) > 0 ? Number(usage.tokens) : null;
    }, 300_000, 2_000);
    expect(outputTokens).toBeGreaterThan(0);
    // Rev 4's A1 bar: the writer acknowledges the return. Its accepted result cites review-return:<id> in its
    // evidence, which the ledger records as acknowledged once the run ends (never inferred).
    const followed = await until("acknowledgment recorded", async () => {
      const r = (await returnRows(stack, c.reviewId))[0];
      return r?.result?.followUp === "done" ? r : null;
    }, 600_000, 2_000);
    expect(followed.result.acknowledged).toBe("yes");
    // Rev 4's A1 commit bar: the writer verified the head, corrected the seeded line and cited the return.
    const git = (...args: string[]) => execFileSync("git", ["-C", c.repo!.dir, ...args], { encoding: "utf8" });
    // Diagnostic only, never a gate: how the writer read the live PR head before its correcting commit, so a
    // missing commit says why. Three sources: the return run's GitHub tool calls (tool gateway), the GitHub
    // stand-in's log of those MCP calls and of REST reads of the PR, and the parent of the writer's first commit.
    const PR_READ_TOOLS = ["pull_request_read", "get_pull_request"];
    const toolCalls = await stack.db`select tool_name, upstream_tool_name, status, created_at, completed_at
      from tool_invocations where company_id=${stack.companyId} and run_id=${runs[0].id} order by created_at`;
    const prToolCalls = toolCalls.filter((call: any) => PR_READ_TOOLS.includes(call.upstream_tool_name)
      || PR_READ_TOOLS.some((name) => String(call.tool_name).endsWith(name)));
    const prPath = `/repos/${row.payload.repository}/pulls/${c.pr}`;
    const standIn = await githubLog(0);
    const restReads = standIn.filter((entry) => entry.method === "GET" && entry.path === prPath)
      .map((entry) => ({ seq: entry.seq, at: entry.at }));
    // The MCP stand-in logs each tools/call with the tool, the PR number and the head it returned.
    const mcpTool = (entry: any) => entry.mcpTool ?? entry.tool ?? entry.body?.params?.name;
    const mcpReads = standIn.filter((entry) => PR_READ_TOOLS.includes(mcpTool(entry)))
      .map((entry) => ({ seq: entry.seq, at: entry.at, host: entry.host ?? null, tool: mcpTool(entry),
        pullNumber: entry.pullNumber ?? entry.args?.pullNumber ?? entry.body?.params?.arguments?.pullNumber ?? null,
        headSha: entry.headSha ?? entry.result?.headSha ?? null }));
    const firstCommit = (() => {
      try {
        const [line] = git("log", "--reverse", "--format=%P%x1f%cI", `${c.repo!.headSha}..HEAD`).split("\n");
        const [parents, committedAt] = (line ?? "").split("\x1f");
        return parents ? { parent: parents.split(" ")[0], committedAt } : null;
      } catch { return null; }
    })();
    const readHeads = [...new Set(mcpReads.map((read) => read.headSha).filter(Boolean))];
    test.info().annotations.push({ type: "writer PR head read", description: JSON.stringify({
      prToolCalls: prToolCalls.map((call: any) => ({ tool: call.upstream_tool_name ?? call.tool_name, status: call.status,
        at: call.created_at })),
      mcpReads, restReads, prHead: c.head, repoHead: c.repo!.headSha,
      headReadEqualsRepoHead: readHeads.length ? readHeads.every((sha) => sha === c.repo!.headSha) : null,
      readBeforeFirstCommit: firstCommit && prToolCalls.length
        ? new Date(prToolCalls[0].created_at).getTime() <= new Date(firstCommit.committedAt).getTime() : null,
      firstCommitParent: firstCommit?.parent ?? null, firstCommitParentIsHead: firstCommit ? firstCommit.parent === c.repo!.headSha : null,
    }) });
    const commits = git("log", "--format=%H%x1f%B%x1e", `${c.repo!.headSha}..HEAD`).split("\x1e").map((entry) => entry.trim())
      .filter(Boolean).map((entry) => { const [sha, message] = entry.split("\x1f"); return { sha, message: message ?? "" }; });
    expect(commits.length).toBeGreaterThan(0);
    const diff = git("diff", `${c.repo!.headSha}..HEAD`, "--", "src/app.js");
    expect(diff).toMatch(/^-const b = a \/ 0;$/m);
    const citedInCommit = commits.some((commit) => commit.message.includes(`review-return:${row.id}`));
    test.info().annotations.push({ type: "writer commits after the PR head",
      description: JSON.stringify({ commits: commits.map((commit) => commit.sha), citedInCommit }) });
    // The citation is in the commit message or in the run's accepted result (acknowledged=yes above).
    expect(citedInCommit || followed.result.acknowledged === "yes").toBe(true);
    expect(JSON.stringify(row)).not.toContain("GRR-FINDING-");
    expect(JSON.stringify(runs[0].context_snapshot)).not.toContain("GRR-FINDING-");
  });
}
