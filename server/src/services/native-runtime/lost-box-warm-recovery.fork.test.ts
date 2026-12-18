// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream warm-recovery suite so upstream syncs merge cleanly
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { inspectRemoteWarmSessionRecovery, isCutRemoteWarmControlState } from "./remote-warm-session-recovery.js";
import { dispatchLostBoxSettle } from "./lost-box-dispatch.js";
import { canonicalJson, heldProposalFromJournal, provenHeldProposal, proveHeldResult } from "./lost-box-held-result.js";
import { abandonLostBoxSettle, advanceLostBoxClaim, claimLostBoxCustody, isKeptContinuationCandidate, lostBoxOwnerAdmission, lostBoxSettleIncomplete, readLostBoxClaim, recordLostBoxSettleFailure } from "./lost-box-owner.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("lost-box-warm-recovery-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

/**
 * Warm session recovery for a result-less owner whose box the product stopped. Real Postgres, NOT end to end: no Runner, no provider, no sandbox. The owner (a failed Pi run cut
 * mid-turn) is admitted for its one stamped continuation by its own sealed evidence; every refusal of the ordinary recovery that does not apply to such an owner is replaced,
 * every other one stays.
 */
const BOX = "box-lost-1";
const CWD = "/workspace/lost";
const TRANSPORT_LOSS = { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false };

type Options = { stamp?: boolean; journal?: "cut" | "terminal" | "pending" | "trailing_stop" | "trailing_stop_and_suspend" | "trailing_drain" | "trailing_stop_delivered"; checkpoint?: "open" | "other_run" | "pending_request"; leaseCwd?: string };

async function world(options: Options = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), ownerId = randomUUID(), keptId = randomUUID(), environmentId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `W${companyId.replaceAll("-", "").slice(0, 12)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
  await db.insert(environments).values({ id: environmentId, name: `Lost box ${ownerId}`, driver: "sandbox" });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId, status: "in_progress" });
  const at = (second: number) => new Date(Date.UTC(2026, 8, 8, 0, 0, second));
  const execution = buildNativeExecutionInput({ companyId, runId: ownerId, issue: { id: issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" }, taskPrompt: "x",
    agentId, workspace: { id: ownerId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: sessionId, provider: "pi_rpc",
    completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Test", criteria: [{ id: "objective", requirement: "Answer" }] } }, runtimeContext: nativeRuntimeContextFixture() });
  execution.session.lifecyclePolicy = { mode: "warm", idleTimeoutMs: 60_000 };
  const identity = { runId: ownerId, normalizedSessionId: sessionId, runnerInstanceId: randomUUID(), environmentLeaseId: randomUUID(), turnId: "turn-1", itemId: "item-1" };
  await db.insert(heartbeatRuns).values({ id: ownerId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "failed",
    errorCode: "native_provider_terminal_failed", nativeSessionId: sessionId, createdAt: at(0), startedAt: at(0), finishedAt: at(100), responsibleUserId: "person-a", contextSnapshot: { issueId },
    runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread-1", providerSessionId: "provider-thread-1",
      identity: { runId: ownerId, sessionId, companyId, issueId, agentId }, activeTurnId: "turn-1" } } });
  await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
  await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "session.failed", seq: 2, payload: { error: { code: "notification_transport_failed", message: "closed" } } });
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: ownerId, phase: "terminal_failure", attempt: 1, resultId: null, failureCode: "native_provider_terminal_failed", failureDetail: TRANSPORT_LOSS,
    controllerBootId: randomUUID(), controllerPid: 2 ** 22 + 1, controllerProcessStartedAt: new Date(0) });
  const lease = { companyId, id: randomUUID(), issueId, heartbeatRunId: ownerId, provider: "boat", providerLeaseId: BOX };
  const receipt = { ...remoteTerminationReceipt(lease, { providerLeaseId: BOX, state: "stopped" })!, confirmedAt: at(101).toISOString() };
  await db.insert(environmentLeases).values({ ...lease, environmentId, status: "expired", createdAt: at(10), metadata: { remoteCwd: options.leaseCwd ?? CWD, remoteExecutionTermination: receipt } });
  await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "running", nativeSessionId: sessionId,
    createdAt: at(1_000), contextSnapshot: { issueId, retryOfRunId: ownerId, ...(options.stamp === false ? {} : { keptSessionContinuation: true }) } });
  const controller = await currentNativeControllerIdentity();
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: keptId, phase: "observed", leaseOwner: "owner", leaseExpiresAt: new Date(Date.now() + 60_000),
    controllerBootId: controller.bootId, controllerPid: controller.pid, controllerGeneration: 1 });
  const keptLeaseId = randomUUID();
  await db.insert(environmentLeases).values({ companyId, id: keptLeaseId, issueId, heartbeatRunId: keptId, environmentId, provider: "boat", providerLeaseId: BOX, status: "active", createdAt: at(1_001),
    metadata: { remoteCwd: CWD } });
  await db.update(issues).set({ executionRunId: keptId }).where(eq(issues.id, issueId));
  const command = (type: string, controllerSeq: number, status = "completed") => ({ type, controllerSeq, status, commandId: `c${controllerSeq}` });
  const envelope = { runId: ownerId, normalizedSessionId: sessionId };
  const journal = options.journal === "terminal" ? { identity, commands: [command("run.prepare", 1), command("session.open", 2), command("turn.start", 3)], committedEvents: [{ eventType: "run.terminal", envelope }] }
    : options.journal === "trailing_stop" ? { identity, commands: [command("run.prepare", 1), command("session.open", 2), command("turn.start", 3), command("turn.stop", 4, "pending")], committedEvents: [{ eventType: "session.opened", envelope }] }
    : options.journal === "trailing_stop_and_suspend" ? { identity, commands: [command("run.prepare", 1), command("session.open", 2), command("turn.start", 3), command("turn.stop", 4, "pending"), command("runner.suspend", 5, "pending")], committedEvents: [{ eventType: "session.opened", envelope }] }
    : options.journal === "trailing_drain" ? { identity, commands: [command("run.prepare", 1), command("session.open", 2), command("turn.start", 3), command("runner.drain", 4, "pending")], committedEvents: [{ eventType: "session.opened", envelope }] }
    : options.journal === "trailing_stop_delivered" ? { identity, commands: [command("run.prepare", 1), command("session.open", 2), command("turn.start", 3), command("turn.stop", 4, "completed")], committedEvents: [{ eventType: "session.opened", envelope }] }
    : options.journal === "pending" ? { identity, commands: [command("run.prepare", 1), command("session.open", 2), command("turn.start", 3, "pending")], committedEvents: [] }
    : { identity, commands: [command("run.prepare", 1), command("session.open", 2), command("turn.start", 3)], committedEvents: [{ eventType: "session.opened", envelope }] };
  const checkpoint = { identity: { runId: options.checkpoint === "other_run" ? randomUUID() : ownerId, companyId, issueId, agentId, sessionId }, driverKind: "pi_rpc",
    providerSessionId: "provider-thread-1", activeTurnId: "turn-1", pendingRuntimeRequests: options.checkpoint === "pending_request" ? [{ id: "request" }] : [] };
  const inspect = (lostBox: boolean) => inspectRemoteWarmSessionRecovery({ db: db as never, identity, matchesExecution: () => true, canReuseProcess: () => true,
    execution: { binding: { runId: keptId, companyId, agentId, issueId } } as never,
    target: { kind: "remote", transport: "sandbox", leaseId: keptLeaseId, environmentId, providerKey: "boat", remoteCwd: CWD, sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: BOX } } as never,
    readControlState: () => journal as never, loadCheckpoint: () => checkpoint as never, ...(lostBox ? { lostBoxKeptRunId: keptId } : {}) });
  return { inspect, ownerId, keptId, companyId, issueId, ownerLeaseId: lease.id, keptLeaseId, environmentId, bootId: controller.bootId, agentId };
}

describe("warm session recovery of a result-less owner whose box the product stopped", () => {
  it("admits it: the lost-box recovery, never a live adoption, on the owner's own box", async () => {
    const w = await world();
    const recovery = await w.inspect(true);
    expect(recovery).toMatchObject({ lostBoxOwner: true, reuseProcess: false, remote: { providerLeaseId: BOX, remoteCwd: CWD } });
    expect(recovery!.identity.runId).toBe(w.ownerId);
  }, 60_000);

  it("refuses the same owner for the ordinary recovery: no result, not succeeded", async () => {
    await expect((await world()).inspect(false)).rejects.toThrow("warm_recovery_refused=owner_unsettled");
  }, 60_000);

  it("refuses an owner row that names no controller (the unowned checks every owner passes)", async () => {
    const w = await world();
    await db.update(nativeRunFinalizations).set({ controllerPid: null }).where(eq(nativeRunFinalizations.runId, w.ownerId));
    await expect(w.inspect(true)).rejects.toThrow("warm_recovery_refused=owner_unsettled");
  }, 60_000);

  it.each([
    ["a continuation without the keep stamp", { stamp: false }, "owner_unsettled"],
    ["a journal with a terminal (the turn finished: not a cut)", { journal: "terminal" as const }, "journal_unsettled"],
    ["a journal with a command still pending", { journal: "pending" as const }, "journal_unsettled"],
    ["a checkpoint of another run", { checkpoint: "other_run" as const }, "checkpoint_unsettled"],
    ["a checkpoint that owes a runtime request", { checkpoint: "pending_request" as const }, "checkpoint_unsettled"],
    ["a box whose recorded workspace is another allocation", { leaseCwd: "/elsewhere/other" }, "prior_lease_mismatch"],
  ] as Array<[string, Options, string]>)("still refuses %s", async (_name, options, reason) => {
    await expect((await world(options)).inspect(true)).rejects.toThrow(`warm_recovery_refused=${reason}`);
  }, 60_000);

  it("revalidates under the current run's claim, and refuses once the owner changed", async () => {
    const w = await world();
    const recovery = (await w.inspect(true))!;
    await expect(recovery.revalidate("owner")).resolves.toBeUndefined();
    await db.update(nativeRunFinalizations).set({ failureCode: "native_something_else" }).where(eq(nativeRunFinalizations.runId, w.ownerId));
    await expect(recovery.revalidate("owner")).rejects.toThrow("warm_recovery_refused=owner_changed");
    // A different controller boot on the owner row is also a change (the same boot id is kept through the claim).
    const again = (await w.inspect(true).catch(() => null));
    expect(again).toBeNull();
  }, 60_000);

  it("refuses the revalidation when the continuation no longer owns the task", async () => {
    const w = await world();
    const recovery = (await w.inspect(true))!;
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, w.issueId));
    await expect(recovery.revalidate("owner")).rejects.toThrow("warm_recovery_refused=current_run_not_admitted");
  }, 60_000);
});

describe("the journal a cut owner's own controller extended after its transport died", () => {
  it("admits a trailing pending turn.stop and runner.suspend, and hands their ids on to be proven undelivered", async () => {
    const stop = await (await world({ journal: "trailing_stop" })).inspect(true);
    expect(stop).toMatchObject({ lostBoxOwner: true, lostBoxTrailingCommandIds: ["c4"] });
    const both = await (await world({ journal: "trailing_stop_and_suspend" })).inspect(true);
    expect(both).toMatchObject({ lostBoxOwner: true, lostBoxTrailingCommandIds: ["c4", "c5"] });
  }, 60_000);
  it("hands on no ids for the journal as persisted at the cut", async () => {
    expect(await (await world()).inspect(true)).toMatchObject({ lostBoxOwner: true, lostBoxTrailingCommandIds: [] });
  }, 60_000);
  it.each([
    ["a trailing pending runner.drain", "trailing_drain"],
    ["a trailing turn.stop that completed (it reached the box)", "trailing_stop_delivered"],
  ] as Array<[string, Options["journal"]]>)("refuses %s", async (_name, journal) => {
    await expect((await world({ journal })).inspect(true)).rejects.toThrow("warm_recovery_refused=journal_unsettled");
  }, 60_000);
  const identity = { runId: "run-owner", normalizedSessionId: "session-1" };
  const turn = (seq: number, status = "completed") => ({ type: "turn.start", controllerSeq: seq, status, commandId: `t${seq}` });
  const control = (commands: unknown[]) => ({ identity, commands, committedEvents: [{ eventType: "session.opened", envelope: identity }] });
  it.each([
    ["a pending turn.stop with no command id", [{ type: "run.prepare", status: "completed" }, turn(2), { type: "turn.stop", controllerSeq: 3, status: "pending" }]],
    ["a pending business command", [{ type: "run.prepare", status: "completed" }, turn(2), { type: "turn.start", controllerSeq: 3, status: "pending", commandId: "x" }]],
    ["a pending turn.stop BEFORE the turn start", [{ type: "turn.stop", controllerSeq: 1, status: "pending", commandId: "x" }, turn(2)]],
    ["five trailing pending commands", [{ type: "run.prepare", status: "completed" }, turn(2), ...[3, 4, 5, 6, 7].map(seq => ({ type: "turn.stop", controllerSeq: seq, status: "pending", commandId: `s${seq}` }))]],
    ["a pending session.snapshot after the turn start", [{ type: "run.prepare", status: "completed" }, turn(2), { type: "session.snapshot", controllerSeq: 3, status: "pending", commandId: "x" }]],
  ] as Array<[string, unknown[]]>)("refuses %s", (_name, commands) => {
    expect(isCutRemoteWarmControlState(control(commands) as never, identity)).toBe(false);
  });
  it("accepts one trailing pending turn.stop after the turn start", () => {
    expect(isCutRemoteWarmControlState(control([{ type: "run.prepare", status: "completed" }, turn(2), { type: "turn.stop", controllerSeq: 3, status: "pending", commandId: "s3" }]) as never, identity)).toBe(true);
  });
});

describe("the journal of a run cut mid-turn", () => {
  const identity = { runId: "run-owner", normalizedSessionId: "session-1" };
  const base = { identity, commands: [{ type: "run.prepare", controllerSeq: 1, status: "completed" }, { type: "turn.start", controllerSeq: 2, status: "completed" }],
    committedEvents: [{ eventType: "session.opened", envelope: identity }] };
  it("accepts a journal whose last command is a completed turn start with no terminal", () => {
    expect(isCutRemoteWarmControlState(base, identity)).toBe(true);
  });
  it("accepts a journal whose every tool call has its answered result", () => {
    const answered = { ...base, commands: [...base.commands.slice(0, 1), { type: "semantic_tool.result", controllerSeq: 3, status: "completed" }, base.commands[1]],
      committedEvents: [...base.committedEvents, { eventType: "semantic_tool.input", envelope: identity }] };
    expect(isCutRemoteWarmControlState(answered, identity)).toBe(true);
  });
  it.each([
    ["no commands", { ...base, commands: [] }],
    ["a close after the turn start", { ...base, commands: [...base.commands, { type: "runner.suspend", controllerSeq: 3, status: "completed" }] }],
    ["a terminal event", { ...base, committedEvents: [{ eventType: "run.terminal", envelope: identity }] }],
    ["an event of another run", { ...base, committedEvents: [{ eventType: "session.opened", envelope: { ...identity, runId: "run-other" } }] }],
    ["another identity", { ...base, identity: { ...identity, runId: "run-other" } }],
    ["a tool call no result answered", { ...base, committedEvents: [...base.committedEvents, { eventType: "semantic_tool.input", envelope: identity }] }],
    ["more tool calls than answered results", { ...base, commands: [...base.commands.slice(0, 1), { type: "semantic_tool.result", controllerSeq: 3, status: "completed" }, base.commands[1]],
      committedEvents: [...base.committedEvents, { eventType: "semantic_tool.input", envelope: identity }, { eventType: "mcp_app.tool_input", envelope: identity }] }],
  ])("refuses %s", (_name, control) => {
    expect(isCutRemoteWarmControlState(control as never, identity)).toBe(false);
  });
});

describe("the result a cut run had already filed, proven twice", () => {
  const proposal = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done.", runnerFallback: undefined,
    completionClaim: { contractRevision: "1", objectiveSatisfied: true, criteria: [{ criterionId: "output", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
    evidence: [], verification: [], attentionRequests: [], artifacts: [] };
  const journalWith = (ownerId: string, bodies: unknown[]) => ({ identity: {}, commands: [], committedEvents: [{ eventType: "session.opened", envelope: {} },
    ...bodies.map(body => ({ eventType: "run.result.proposed", envelope: { kind: "event", payload: { runId: ownerId, eventType: "run.result.proposed", payload: body } } }))] });
  const insertProposal = async (w: Awaited<ReturnType<typeof world>>, body: unknown, seq: number) => {
    await db.insert(heartbeatRunEvents).values({ companyId: w.companyId, runId: w.ownerId, agentId: w.agentId, seq, eventType: "run.result.proposed", stream: "system", level: "info",
      payload: { prpEvent: { eventType: "run.result.proposed", runId: w.ownerId, payload: body } } as never, sourceInstanceId: "runner-1", sourceEventId: `src-${seq}`, sourceSeq: seq });
  };
  it("compares canonically: key order does not matter", () => {
    expect(canonicalJson({ b: 1, a: { d: [2, { y: 1, x: 2 }], c: null } })).toBe(canonicalJson({ a: { c: null, d: [2, { x: 2, y: 1 }] }, b: 1 }));
  });
  it("is the one proposal in the kept journal AND in the run's events, the same bytes", async () => {
    const w = await world();
    await insertProposal(w, { ...proposal }, 5);
    const proven = await provenHeldProposal(db as never, { companyId: w.companyId, runId: w.ownerId, custodyJournal: journalWith(w.ownerId, [{ ...proposal }]) });
    expect(proven).toMatchObject({ ok: true, proposal: { summary: "Done." } });
  }, 60_000);
  it.each([
    ["none in the kept journal", (id: string) => journalWith(id, []), "held_proposal_not_in_journal", true],
    ["two in the kept journal", (id: string) => journalWith(id, [{ a: 1 }, { a: 2 }]), "held_proposal_not_unique_in_journal", true],
    ["one that differs from the database's", (id: string) => journalWith(id, [{ ...proposal, summary: "Other." }]), "held_proposal_differs_between_custody_and_database", true],
    ["none in the database", (id: string) => journalWith(id, [{ ...proposal }]), "held_proposal_not_in_run_events", false],
  ] as Array<[string, (id: string) => unknown, string, boolean]>)("refuses %s", async (_name, journal, reason, inDatabase) => {
    const w = await world();
    if (inDatabase) await insertProposal(w, { ...proposal }, 5);
    expect(await provenHeldProposal(db as never, { companyId: w.companyId, runId: w.ownerId, custodyJournal: journal(w.ownerId) })).toEqual({ ok: false, reason });
  }, 60_000);
  it("proves the proposal and the reply together from a kept original, and refuses when either is missing", async () => {
    const w = await world();
    await insertProposal(w, { ...proposal }, 5);
    const dir = mkdtempSync(join(tmpdir(), "held-result-"));
    try {
      const pi = (replyText: string | null) => `${[{ type: "session", version: 3, id: "provider-thread-1", timestamp: "t", cwd: "/w" },
        { type: "message", id: "u1", parentId: null, timestamp: "t", message: { role: "user", content: "Run sleep, then reply TAG", timestamp: 1 } },
        ...(replyText === null ? [] : [{ type: "message", id: "a1", parentId: "u1", timestamp: "t", message: { role: "assistant", content: [{ type: "text", text: replyText }], stopReason: "stop", timestamp: 2 } }])]
        .map(entry => JSON.stringify(entry)).join("\n")}\n`;
      writeFileSync(join(dir, "control-plane-state.json"), JSON.stringify(journalWith(w.ownerId, [{ ...proposal }])));
      writeFileSync(join(dir, "pi-session.jsonl"), pi("TAG-B"));
      const input = { companyId: w.companyId, ownerRunId: w.ownerId, custodyDirectory: dir, expectedProviderSessionId: "provider-thread-1" };
      expect(await proveHeldResult(db as never, input)).toMatchObject({ ok: true, proposal: { summary: "Done." }, reply: { text: "TAG-B", entryId: "a1" } });
      writeFileSync(join(dir, "pi-session.jsonl"), pi(null));
      expect(await proveHeldResult(db as never, input)).toEqual({ ok: false, reason: "held_reply_pi_session_last_message_is_not_an_assistant_reply" });
      writeFileSync(join(dir, "pi-session.jsonl"), pi("TAG-B"));
      expect(await proveHeldResult(db as never, { ...input, expectedProviderSessionId: "other" })).toEqual({ ok: false, reason: "held_reply_pi_session_not_the_owners" });
      writeFileSync(join(dir, "control-plane-state.json"), JSON.stringify(journalWith(w.ownerId, [])));
      expect(await proveHeldResult(db as never, input)).toEqual({ ok: false, reason: "held_proposal_not_in_journal" });
      rmSync(join(dir, "pi-session.jsonl"));
      expect(await proveHeldResult(db as never, input)).toEqual({ ok: false, reason: "held_result_custody_unreadable" });
    } finally { rmSync(dir, { recursive: true, force: true }); }
  }, 60_000);
  it("refuses two proposals in the database, and one of another run in the journal", async () => {
    const w = await world();
    await insertProposal(w, { ...proposal }, 5);
    await insertProposal(w, { ...proposal, summary: "again" }, 6);
    expect(await provenHeldProposal(db as never, { companyId: w.companyId, runId: w.ownerId, custodyJournal: journalWith(w.ownerId, [{ ...proposal }]) }))
      .toEqual({ ok: false, reason: "held_proposal_not_unique_in_run_events" });
    expect(heldProposalFromJournal(journalWith("another-run", [{ ...proposal }]), w.ownerId)).toEqual({ ok: false, reason: "held_proposal_not_in_journal" });
  }, 60_000);
});

describe("the admission names the gate that refused", () => {
  const ask = (w: Awaited<ReturnType<typeof world>>) => lostBoxOwnerAdmission(db as never, { companyId: w.companyId, issueId: w.issueId, priorRunId: w.ownerId, keptRunId: w.keptId });
  it("admits the stopped box's owner for its stamped continuation", async () => {
    expect(await ask(await world())).toEqual({ admitted: true });
  }, 60_000);
  it("names a missing keep stamp, a missing stop receipt, and a foreign owner", async () => {
    expect(await ask(await world({ stamp: false }))).toEqual({ admitted: false, refusedBy: "continuation_has_no_keep_stamp" });
    const noReceipt = await world();
    await db.update(environmentLeases).set({ metadata: { remoteCwd: CWD } }).where(eq(environmentLeases.id, noReceipt.ownerLeaseId));
    expect(await ask(noReceipt)).toEqual({ admitted: false, refusedBy: "no_lost_box_evidence_no_confirmed_stop_receipt_on_the_owners_leases" });
    const w = await world();
    expect(await lostBoxOwnerAdmission(db as never, { companyId: w.companyId, issueId: w.issueId, priorRunId: randomUUID(), keptRunId: w.keptId }))
      .toEqual({ admitted: false, refusedBy: "owner_not_a_resultless_provider_terminal_failure" });
  }, 60_000);
});

describe("a settle that failed with nothing left running does not wedge the conversation", () => {
  // The claim as a dispatched settle leaves it, and the settler's own lease on the SAME box as the product leaves it after the failed run.
  async function dispatched(state: "dispatch_intent" | "dispatch_consumed" = "dispatch_consumed") {
    const w = await world();
    const claim = { companyId: w.companyId, leaseId: w.ownerLeaseId, settlerRunId: w.keptId };
    expect(await claimLostBoxCustody(db as never, claim)).toBe(true);
    for (const [from, to] of [["claimed", "copied"], ["copied", "dispatch_intent"], ...(state === "dispatch_consumed" ? [["dispatch_intent", "dispatch_consumed"]] : [])] as Array<[never, never]>) {
      expect(await advanceLostBoxClaim(db as never, { ...claim, from, to })).toBe(true);
    }
    return w;
  }
  const restop = async (w: Awaited<ReturnType<typeof world>>, confirmedAt: Date) => {
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, w.keptLeaseId));
    const receipt = { ...remoteTerminationReceipt(lease as never, { providerLeaseId: BOX, state: "stopped" })!, confirmedAt: confirmedAt.toISOString() };
    await db.update(environmentLeases).set({ status: "released", releasedAt: confirmedAt, cleanupStatus: "success", metadata: { ...(lease!.metadata ?? {}), remoteExecutionTermination: receipt } })
      .where(eq(environmentLeases.id, w.keptLeaseId));
  };
  const holds = (w: Awaited<ReturnType<typeof world>>) => lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId });
  it.each(["dispatch_intent", "dispatch_consumed"] as const)("records the failure on the claimant's own claim at %s, and nowhere else", async state => {
    const w = await dispatched(state);
    expect(await recordLostBoxSettleFailure(db as never, { companyId: w.companyId, runId: randomUUID(), code: "x" })).toBe(0);
    expect(await recordLostBoxSettleFailure(db as never, { companyId: w.companyId, runId: w.keptId, code: "runner_state_identity_mismatch: remote_warm_session_unproven" })).toBe(1);
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, w.ownerLeaseId));
    expect((row!.metadata as { lostBoxCustody: { settleFailure: unknown } }).lostBoxCustody.settleFailure).toMatchObject({ code: "runner_state_identity_mismatch: remote_warm_session_unproven", at: expect.any(String) });
  }, 60_000);
  it("records nothing for a saved settle, an unstamped run or a run with no claim", async () => {
    const w = await dispatched();
    const claim = { companyId: w.companyId, leaseId: w.ownerLeaseId, settlerRunId: w.keptId };
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "dispatch_consumed", to: "saved" })).toBe(true);
    expect(await recordLostBoxSettleFailure(db as never, { companyId: w.companyId, runId: w.keptId, code: "x" })).toBe(0);
    const plain = await world({ stamp: false });
    expect(await recordLostBoxSettleFailure(db as never, { companyId: plain.companyId, runId: plain.keptId, code: "x" })).toBe(0);
  }, 60_000);
  it.each(["dispatch_intent", "dispatch_consumed"] as const)("RELEASES a recorded failure once the product re-stopped the settler's box after it, saying so, from %s", async state => {
    const w = await dispatched(state);
    await recordLostBoxSettleFailure(db as never, { companyId: w.companyId, runId: w.keptId, code: "runner_state_identity_mismatch: remote_warm_session_unproven" });
    expect(await holds(w), "holds until the box is re-stopped").toBe(true);
    await restop(w, new Date(Date.now() + 5_000));
    expect(await holds(w)).toBe(false);
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, w.ownerLeaseId));
    expect(row!.metadata).toMatchObject({ lostBoxCustody: { state: "abandoned", releasedBy: "settle_failed_box_restopped", claimedBy: w.keptId, settleFailure: { code: expect.any(String) } } });
    // one try: the claim is spent, nothing offers a second settle
    expect(await claimLostBoxCustody(db as never, { companyId: w.companyId, leaseId: w.ownerLeaseId, settlerRunId: randomUUID() })).toBe(false);
    expect(await holds(w)).toBe(false);
  }, 60_000);
  it("keeps holding when the box was stopped BEFORE the failure (that stop proves nothing about what ran after it)", async () => {
    const w = await dispatched();
    await restop(w, new Date(Date.now() - 60_000));
    await recordLostBoxSettleFailure(db as never, { companyId: w.companyId, runId: w.keptId, code: "x" });
    expect(await holds(w)).toBe(true);
  }, 60_000);
  it("pages every time it holds: one error line naming the owner and the state, none when there is nothing to hold", async () => {
    const { logger } = await import("../../middleware/logger.js");
    const spy = vi.spyOn(logger, "error").mockImplementation((() => undefined) as never);
    try {
      const w = await dispatched("dispatch_intent");
      expect(await holds(w)).toBe(true);
      expect(spy).toHaveBeenCalledWith(expect.objectContaining({ ownerRunId: w.ownerId, state: "dispatch_intent", claimedBy: w.keptId }), expect.stringContaining("settle is held"));
      spy.mockClear();
      const free = await world();
      expect(await holds(free)).toBe(false);
      expect(spy).not.toHaveBeenCalled();
    } finally { spy.mockRestore(); }
  }, 60_000);
  it("keeps holding a failure with no stop receipt, and a stop receipt with no recorded failure", async () => {
    const failedOnly = await dispatched();
    await recordLostBoxSettleFailure(db as never, { companyId: failedOnly.companyId, runId: failedOnly.keptId, code: "x" });
    expect(await holds(failedOnly)).toBe(true);
    const stoppedOnly = await dispatched();
    await restop(stoppedOnly, new Date(Date.now() + 5_000));
    expect(await holds(stoppedOnly), "a settle whose outcome nobody recorded may have run").toBe(true);
  }, 60_000);
  it("keeps holding when the stop receipt is another run's or not bound to the settler's lease", async () => {
    const w = await dispatched();
    await recordLostBoxSettleFailure(db as never, { companyId: w.companyId, runId: w.keptId, code: "x" });
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, w.keptLeaseId));
    const foreign = { ...remoteTerminationReceipt({ ...lease, id: randomUUID() } as never, { providerLeaseId: BOX, state: "stopped" })!, confirmedAt: new Date(Date.now() + 5_000).toISOString() };
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success", metadata: { ...(lease!.metadata ?? {}), remoteExecutionTermination: foreign } }).where(eq(environmentLeases.id, w.keptLeaseId));
    expect(await holds(w)).toBe(true);
  }, 60_000);
});

describe("a continuation that may need its preimages kept", () => {
  it("is a candidate only with the keep stamp that retries a run", async () => {
    const stamped = await world();
    expect(await isKeptContinuationCandidate(db as never, { companyId: stamped.companyId, issueId: stamped.issueId, runId: stamped.keptId })).toBe(true);
    const plain = await world({ stamp: false });
    expect(await isKeptContinuationCandidate(db as never, { companyId: plain.companyId, issueId: plain.issueId, runId: plain.keptId })).toBe(false);
    expect(await isKeptContinuationCandidate(db as never, { companyId: stamped.companyId, issueId: stamped.issueId, runId: randomUUID() })).toBe(false);
  }, 60_000);
});

describe("the settle's one attempt, shared across servers", () => {
  it("is claimed once; only its claimant moves it, in order; an unsaved dispatch is incomplete until saved", async () => {
    const w = await world();
    const claim = { companyId: w.companyId, leaseId: w.ownerLeaseId, settlerRunId: w.keptId };
    expect(await claimLostBoxCustody(db as never, claim)).toBe(true);
    expect(await claimLostBoxCustody(db as never, { ...claim, settlerRunId: randomUUID() })).toBe(false);
    expect(await readLostBoxClaim(db as never, claim)).toEqual({ claimedBy: w.keptId, state: "claimed" });
    // another run cannot move it; nothing moves out of order or twice
    expect(await advanceLostBoxClaim(db as never, { ...claim, settlerRunId: randomUUID(), from: "claimed", to: "copied" })).toBe(false);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "copied", to: "dispatch_intent" })).toBe(false);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "dispatch_intent", to: "dispatch_consumed" })).toBe(false);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "claimed", to: "copied", extra: { directory: "d" } })).toBe(true);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "claimed", to: "copied" })).toBe(false);
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(false);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "copied", to: "dispatch_intent" })).toBe(true);
    // the intent alone already holds: the launch may have happened
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(true);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "dispatch_intent", to: "dispatch_consumed" })).toBe(true);
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(true);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "dispatch_consumed", to: "saved" })).toBe(true);
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(false);
    // a saved attempt is not a hold, so there is nothing to release
    expect(await abandonLostBoxSettle(db as never, { companyId: w.companyId, ownerRunId: w.ownerId, releasedBy: "person" })).toBe(false);
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, w.ownerLeaseId));
    // the record added fields only: the lease's own metadata is untouched
    expect(row!.metadata).toMatchObject({ remoteCwd: CWD, lostBoxCustody: { claimedBy: w.keptId, state: "saved", directory: "d" } });
  }, 60_000);
});

describe("the hold on a dispatched settle that never saved has one recorded way out", () => {
  it("a person's release moves dispatch_consumed to abandoned, who and when recorded, and the hold is gone", async () => {
    const w = await world();
    const claim = { companyId: w.companyId, leaseId: w.ownerLeaseId, settlerRunId: w.keptId };
    expect(await claimLostBoxCustody(db as never, claim)).toBe(true);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "claimed", to: "copied" })).toBe(true);
    expect(await abandonLostBoxSettle(db as never, { companyId: w.companyId, ownerRunId: w.ownerId, releasedBy: "person" })).toBe(false);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "copied", to: "dispatch_intent" })).toBe(true);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "dispatch_intent", to: "dispatch_consumed" })).toBe(true);
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(true);
    expect(await abandonLostBoxSettle(db as never, { companyId: w.companyId, ownerRunId: w.ownerId, releasedBy: "a-person" })).toBe(true);
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(false);
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, w.ownerLeaseId));
    expect(row!.metadata).toMatchObject({ remoteCwd: CWD, lostBoxCustody: { claimedBy: w.keptId, state: "abandoned", releasedBy: "a-person" } });
    // it cannot be released twice, and nothing moves it on from there
    expect(await abandonLostBoxSettle(db as never, { companyId: w.companyId, ownerRunId: w.ownerId, releasedBy: "again" })).toBe(false);
    expect(await advanceLostBoxClaim(db as never, { ...claim, from: "dispatch_consumed", to: "saved" })).toBe(false);
  }, 60_000);
});

describe("the dispatch fence of the settle's one Runner spawn", () => {
  async function fenced(options: Options = {}) {
    const w = await world(options);
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, w.ownerLeaseId));
    await db.update(environmentLeases).set({ releasedAt: new Date(), cleanupStatus: "success",
      metadata: { ...(row!.metadata ?? {}), lostBoxCustody: { claimedBy: w.keptId, state: "copied", directory: "x", objectStore: false } } }).where(eq(environmentLeases.id, w.ownerLeaseId));
    return w;
  }
  const owner = (w: Awaited<ReturnType<typeof world>>, leaseOwner = "owner") => ({ companyId: w.companyId, issueId: w.issueId, runId: w.keptId, authorityRunId: w.keptId, bootId: w.bootId, leaseOwner, generation: 1 }) as never;
  // The attempt's two durable writes around the spawn: the INTENT, committed before it; the LAUNCH, after it.
  const hooks = (w: Awaited<ReturnType<typeof world>>, counter: { intents: number } = { intents: 0 }, launchFails = false) => ({
    recordIntent: async (tx: unknown) => {
      if (!await advanceLostBoxClaim(tx as never, { companyId: w.companyId, leaseId: w.ownerLeaseId, settlerRunId: w.keptId, from: "copied", to: "dispatch_intent" })) throw new Error("exited_idle_predecessor_changed");
      counter.intents += 1;
    },
    recordLaunched: async () => {
      if (launchFails) throw new Error("database unavailable after the spawn");
      if (!await advanceLostBoxClaim(db as never, { companyId: w.companyId, leaseId: w.ownerLeaseId, settlerRunId: w.keptId, from: "dispatch_intent", to: "dispatch_consumed" })) throw new Error("lost_box_dispatch_not_recorded");
    },
  });
  const stateOf = async (w: Awaited<ReturnType<typeof world>>) => (await readLostBoxClaim(db as never, { companyId: w.companyId, leaseId: w.ownerLeaseId })).state;
  const call = (w: Awaited<ReturnType<typeof world>>, over: { recheck?: () => Promise<boolean>; leaseOwner?: string; spawn?: () => Promise<string>; launchFails?: boolean } = {}) => {
    const counter = { intents: 0 };
    let started = 0;
    const run = dispatchLostBoxSettle({ db: db as never, owner: owner(w, over.leaseOwner), ownerRunId: w.ownerId, ownerLeaseId: w.ownerLeaseId, leaseId: w.keptLeaseId, environmentId: w.environmentId,
      remoteCwd: CWD, providerLeaseId: BOX, recheck: over.recheck ?? (async () => true), signal: new AbortController().signal, ...hooks(w, counter, over.launchFails) },
    async () => { started += 1; return over.spawn ? over.spawn() : "spawned"; });
    return { run, counts: () => ({ consumed: counter.intents, started }) };
  };
  it("holds the claim: the owner's lease is stamped, the successor's lease active on the same cwd, the cut unchanged: it records its intent, spawns once, and the claim reads dispatch_consumed", async () => {
    const w = await fenced();
    const c = call(w);
    await expect(c.run).resolves.toBe("spawned");
    expect(c.counts()).toEqual({ consumed: 1, started: 1 });
    expect(await stateOf(w)).toBe("dispatch_consumed");
  }, 60_000);
  it("commits the intent BEFORE the spawn: while the Runner is being launched another connection already reads dispatch_intent, and no row lock is held", async () => {
    const w = await fenced();
    let during: unknown;
    const c = call(w, { spawn: async () => { during = await stateOf(w); await db.update(environmentLeases).set({ updatedAt: new Date() }).where(eq(environmentLeases.id, w.ownerLeaseId)); return "spawned"; } });
    await expect(c.run).resolves.toBe("spawned");
    expect(during).toBe("dispatch_intent");
  }, 60_000);
  it.each([
    ["the spawn throws (a launch reply lost after the child was detached)", { spawn: async () => { throw new Error("launch reply lost"); } }, "launch reply lost"],
    ["the launch cannot be recorded after the spawn (the controller's database gave out)", { launchFails: true }, "database unavailable after the spawn"],
  ] as Array<[string, { spawn?: () => Promise<string>; launchFails?: boolean }, string]>)("HOLDS, never rolling back to copied, when %s: the intent stays, a second settler is refused, the hold is visible and has its one release", async (_name, over, message) => {
    const w = await fenced();
    await expect(call(w, over).run).rejects.toThrow(message);
    expect(await stateOf(w)).toBe("dispatch_intent");
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(true);
    const second = call(w);
    await expect(second.run).rejects.toThrow("exited_idle_predecessor_changed");
    expect(second.counts()).toEqual({ consumed: 0, started: 0 });
    expect(await abandonLostBoxSettle(db as never, { companyId: w.companyId, ownerRunId: w.ownerId, releasedBy: "a-person" })).toBe(true);
    expect(await stateOf(w)).toBe("abandoned");
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(false);
  }, 60_000);
  it.each([
    ["the box no longer reads as the cut", { recheck: async () => false }],
    ["the successor's claim is another owner's", { leaseOwner: "someone-else" }],
  ] as Array<[string, { recheck?: () => Promise<boolean>; leaseOwner?: string }]>)("refuses and starts nothing when %s, leaving the claim at copied", async (_name, over) => {
    const w = await fenced();
    const c = call(w, over);
    await expect(c.run).rejects.toThrow("exited_idle_predecessor_changed");
    expect(c.counts()).toEqual({ consumed: 0, started: 0 });
    expect(await stateOf(w)).toBe("copied");
  }, 60_000);
  it("two settlers on different roots started together: exactly one spawns, the other is refused before any spawn", async () => {
    const w = await fenced();
    const box = { cut: "the-cut" };
    const settlers = [0, 1].map(() => {
      const c = call(w, { recheck: async () => box.cut === "the-cut", spawn: async () => { await new Promise(resolve => setTimeout(resolve, 300)); box.cut = "suspended"; return "spawned"; } });
      return { run: c.run.then(value => ({ value }), (error: Error) => ({ error: error.message })), counts: c.counts };
    });
    const results = await Promise.all(settlers.map(settler => settler.run));
    expect(results.filter(result => "value" in result)).toHaveLength(1);
    expect(results.filter(result => "error" in result).map(result => (result as { error: string }).error)).toEqual([expect.stringContaining("exited_idle_predecessor_changed")]);
    const counts = settlers.map(settler => settler.counts());
    expect(counts.reduce((sum, count) => sum + count.started, 0)).toBe(1);
    expect(counts.reduce((sum, count) => sum + count.consumed, 0)).toBe(1);
  }, 60_000);
  it("two settlers of ONE claim whose box still reads as the cut: the shared claim in the database lets exactly one dispatch", async () => {
    const w = await fenced();
    const settlers = [0, 1].map(() => {
      const c = call(w);
      return { run: c.run.then(value => ({ value }), (error: Error) => ({ error: error.message })), started: () => c.counts().started };
    });
    const results = await Promise.all(settlers.map(settler => settler.run));
    expect(results.filter(result => "value" in result)).toHaveLength(1);
    expect(settlers.reduce((sum, settler) => sum + settler.started(), 0)).toBe(1);
    expect(await stateOf(w)).toBe("dispatch_consumed");
    expect(await lostBoxSettleIncomplete(db as never, { companyId: w.companyId, ownerRunId: w.ownerId })).toBe(true);
  }, 60_000);
  it("refuses when the owner's ended lease carries no custody stamp", async () => {
    const w = await world();
    await db.update(environmentLeases).set({ releasedAt: new Date(), cleanupStatus: "success" }).where(eq(environmentLeases.id, w.ownerLeaseId));
    const c = call(w);
    await expect(c.run).rejects.toThrow("exited_idle_predecessor_changed");
    expect(c.counts()).toEqual({ consumed: 0, started: 0 });
  }, 60_000);
  it("refuses when the continuation is no longer the admitted one", async () => {
    const w = await fenced({ stamp: false });
    const c = call(w);
    await expect(c.run).rejects.toThrow("exited_idle_predecessor_changed");
    expect(c.counts()).toEqual({ consumed: 0, started: 0 });
  }, 60_000);
  it("refuses when the successor's own lease is no longer active", async () => {
    const w = await fenced();
    await db.update(environmentLeases).set({ status: "released" }).where(eq(environmentLeases.id, w.keptLeaseId));
    const c = call(w);
    await expect(c.run).rejects.toThrow("exited_idle_predecessor_changed");
    expect(c.counts()).toEqual({ consumed: 0, started: 0 });
  }, 60_000);
});
