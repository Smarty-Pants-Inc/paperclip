// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream finalizer suites so upstream syncs merge clean
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, statusDecisions } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { heldProposalHoldsOwnerValue, maskHeldReply, heldResultAnswersOwnerInputs, checkRecoveredCompletion, completeRecoveredHeldResult as completeUnder, continuationStoreBinding, LOST_BOX_RECOVERED_RESULT_EVENT, postRecoveredReply, recoveredTerminalFromEventsLog } from "./lost-box-recovered-result.js";

let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
const companyId = randomUUID(), agentId = randomUUID(), userId = "recovered-result-user";
beforeAll(async () => {
  temporary = await startEmbeddedPostgresTestDatabase("lost-box-recovered-result-");
  db = createDb(temporary.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Recovered result", issuePrefix: "RCV" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "test-model" } });
  await db.insert(authUsers).values({ id: userId, name: "Person", email: "person@example.test", createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member" });
}, 60_000);
afterAll(async () => { await temporary?.cleanup(); });

/** This continuation's own control plane, as the executor builds it: the real port for the run, its owner fences as given (none unless a case says). */
const planeFor = (binding: Awaited<ReturnType<typeof continuationStoreBinding>> & object, options: ConstructorParameters<typeof PaperclipControlPlanePort>[2] = {}) => new PaperclipControlPlanePort(db as never,
  { companyId: binding.companyId, issueId: binding.issueId, runId: binding.runId, agentId: binding.agentId, sessionId: binding.normalizedSessionId, completionContractId: binding.completionContractId,
    completionContractSha256: binding.completionContractSha256, sourceInstanceId: binding.runnerSourceInstanceId, controlPlaneSourceInstanceId: "control-plane-test" }, options);
/** The held result completed under the continuation, with the reply text that came with it (unless the case gives one). */
const completeRecoveredHeldResult = (_db: unknown, input: Omit<Parameters<typeof completeUnder>[1], "controlPlane" | "replyText"> & { replyText?: string; controlPlane?: Parameters<typeof completeUnder>[1]["controlPlane"] }) =>
  completeUnder(db as never, { ...input, controlPlane: input.controlPlane ?? planeFor(input.binding) as never, replyText: input.replyText ?? "The filed reply." });

const TERMINAL = { schema: "paperclip.prp.terminal.v1", provider: "pi_rpc", reportedWorkDisposition: "done", runTerminalState: "succeeded", turnTerminalState: "completed" } as const;

/** A task with the cut owner (failed, no result) and the continuation (running, prepared with its own completion contract on the same task). */
async function world(options: { contractAfterOwner?: boolean; ownerContract?: "same" | "other_requirement" | "none"; keptWakeCommentIds?: string[]; ownerWakeCommentIds?: string[]; ownerMessages?: Array<Record<string, unknown>>; keptMessages?: Array<Record<string, unknown>>; ownerAnswers?: unknown; keptAnswers?: unknown; commentUpdatedAt?: Record<string, Date>; noCommentRows?: boolean; noOwnerExecutionInput?: boolean } = {}) {
  const issueId = randomUUID(), ownerId = randomUUID(), keptId = randomUUID();
  await db.insert(issues).values({ id: issueId, companyId, title: "Recovered", status: "in_progress", workMode: "standard", assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId });
  await db.insert(heartbeatRuns).values({ id: ownerId, companyId, agentId, responsibleUserId: userId, status: "failed", runtimeMode: "native", nativeIssueId: issueId, errorCode: "native_provider_terminal_failed",
    startedAt: new Date(Date.now() - 600_000), finishedAt: new Date(Date.now() - 300_000), contextSnapshot: { issueId } });
  await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, responsibleUserId: userId, contextSnapshot: { issueId, retryOfRunId: ownerId, keptSessionContinuation: true } });
  const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
  const [run] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date() }).where(eq(heartbeatRuns.id, keptId)).returning();
  await db.update(issues).set({ executionRunId: keptId }).where(eq(issues.id, issueId));
  const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: randomUUID() });
  await db.insert(nativeRunFinalizations).values({ runId: keptId, companyId, issueId, phase: "observed" });
  const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
  const contractInput = buildNativeCompletionContract(issue, { revision: contract!.revision });
  const proposal = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done.", attentionRequests: [], artifacts: [], evidence: [], verification: [],
    completionClaim: { contractRevision: contractInput.revision, objectiveSatisfied: true,
      criteria: contractInput.criteria.map((criterion: { id: string }) => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] } };
  // The cut owner answered the same inputs under the same contract unless a case says otherwise.
  const ownerContract = options.ownerContract ?? "same";
  if (ownerContract !== "none") {
    let contractRow = contract!;
    if (ownerContract === "other_requirement") {
      const changed = { ...(contract!.contractJson as Record<string, unknown>), criteria: ((contract!.contractJson as { criteria: Array<Record<string, unknown>> }).criteria).map(criterion => ({ ...criterion, requirement: `${String(criterion.requirement)} (an older wording)` })) };
      [contractRow] = await db.insert(completionContracts).values({ ...contract!, id: randomUUID(), revision: contract!.revision + 1000, contractJson: changed, canonicalSha256: `sha256:${randomUUID().replaceAll("-", "").padEnd(64, "0")}` } as never).returning();
    }
    await db.update(heartbeatRuns).set({ completionContractId: contractRow!.id, completionContractSha256: contractRow!.canonicalSha256 }).where(eq(heartbeatRuns.id, ownerId));
  }
  const withInputs = (base: Record<string, unknown>, messages?: Array<Record<string, unknown>>) => ({ ...base, ...(messages ? { paperclipWake: { executionContinuation: { messages } } } : {}) });
  if (options.ownerMessages) await db.update(heartbeatRuns).set({ contextSnapshot: withInputs({ issueId, ...(options.ownerWakeCommentIds ? { wakeCommentIds: options.ownerWakeCommentIds } : {}) }, options.ownerMessages) }).where(eq(heartbeatRuns.id, ownerId));
  if (options.keptMessages) await db.update(heartbeatRuns).set({ contextSnapshot: withInputs({ issueId, retryOfRunId: ownerId, keptSessionContinuation: true, ...(options.keptWakeCommentIds ? { wakeCommentIds: options.keptWakeCommentIds } : {}) }, options.keptMessages) }).where(eq(heartbeatRuns.id, keptId));
  if (options.ownerAnswers !== undefined) await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { interactionResponses: options.ownerAnswers } } }).where(eq(heartbeatRuns.id, ownerId));
  if (options.keptAnswers !== undefined) await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { interactionResponses: options.keptAnswers } } }).where(eq(heartbeatRuns.id, keptId));
  if (options.ownerWakeCommentIds && !options.ownerMessages) await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, wakeCommentIds: options.ownerWakeCommentIds } }).where(eq(heartbeatRuns.id, ownerId));
  if (options.keptWakeCommentIds && !options.keptMessages) await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, retryOfRunId: ownerId, keptSessionContinuation: true, wakeCommentIds: options.keptWakeCommentIds } }).where(eq(heartbeatRuns.id, keptId));
  // The recorded executed input of each run (what its turn was given), and the comments both carry (a task's messages, last edited before the cut run took its input in unless a case says otherwise).
  for (const [runId, none, answers] of [[ownerId, options.noOwnerExecutionInput, options.ownerAnswers], [keptId, false, options.keptAnswers]] as const) {
    if (answers !== undefined || none) continue;
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { interactionResponses: [] } } }).where(eq(heartbeatRuns.id, runId));
  }
  const carried = [...new Set([...(options.ownerWakeCommentIds ?? []), ...(options.keptWakeCommentIds ?? []), ...(options.ownerMessages ?? []).map(message => String(message.id)), ...(options.keptMessages ?? []).map(message => String(message.id))])];
  if (!options.noCommentRows) for (const id of carried) {
    await db.insert(issueComments).values({ id, companyId, issueId, authorType: "user", authorUserId: userId, body: "A message", createdAt: new Date(Date.now() - 7_200_000),
      updatedAt: options.commentUpdatedAt?.[id] ?? new Date(Date.now() - 3_600_000) });
  }
  const binding = (await continuationStoreBinding(db as never, { companyId, issueId, runId: keptId, agentId, normalizedSessionId: native.normalizedSessionId, runnerSourceInstanceId: native.runnerInstanceId }))!;
  return { issueId, ownerId, keptId, proposal, binding, native };
}

describe("a held result completed under the continuation", () => {
  it("builds the continuation's own binding from its own contract", async () => {
    const w = await world();
    expect(w.binding).toMatchObject({ runId: w.keptId, completionContractRevision: expect.any(String), completionContractCriterionIds: expect.any(Array) });
    expect(w.binding.completionContractCriterionIds.length).toBeGreaterThan(0);
  }, 60_000);

  it("commits the filed proposal as the continuation's result through the ordinary door, once, with its provenance; the owner stays failed", async () => {
    const w = await world();
    const done = await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "custody-dir", proposal: w.proposal, proposalSha256: "p".repeat(64),
      terminal: TERMINAL as never, replySha256: "r".repeat(64) });
    expect(done).toMatchObject({ ok: true, disposition: "committed" });
    const again = await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "custody-dir", proposal: w.proposal, proposalSha256: "p".repeat(64),
      terminal: TERMINAL as never, replySha256: "r".repeat(64) });
    expect(again).toMatchObject({ ok: true, disposition: "duplicate" });
    const results = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, w.keptId));
    expect(results).toHaveLength(1);
    expect(results[0]).toMatchObject({ schemaStatus: "accepted", callerDedupeKey: `lost-box-recovered:${w.ownerId}` });
    // the owner has no result and stays failed
    expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, w.ownerId))).toEqual([]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, w.ownerId)))[0]).toMatchObject({ status: "failed" });
    // provenance: one run event of the continuation and the result-record merge
    const events = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, w.keptId), eq(heartbeatRunEvents.eventType, LOST_BOX_RECOVERED_RESULT_EVENT)));
    expect(events).toHaveLength(1);
    expect(events[0]!.payload).toMatchObject({ recoveredFromRunId: w.ownerId, custodyDirectory: "custody-dir" });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, w.keptId)))[0]!.resultJson).toMatchObject({ lostBoxRecoveredFrom: { recoveredFromRunId: w.ownerId } });
  }, 90_000);

  it("finalizes through the ordinary finalizer: a status decision, the task settled from the filed result", async () => {
    const w = await world();
    expect(await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "d", proposal: w.proposal, proposalSha256: "p", terminal: TERMINAL as never, replySha256: "r" }))
      .toMatchObject({ ok: true });
    const finalized = await finalizeNativeRun({ db: db as never, runId: w.keptId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(finalized?.phase).toBe("committed");
    const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, w.keptId));
    expect(decisions).toHaveLength(1);
    const comments = await db.select().from(issueComments).where(and(eq(issueComments.issueId, w.issueId), eq(issueComments.companyId, companyId)));
    // The task is settled from the filed result like any run's. The filed reply was committed WITH the result (one comment); the finalizer posts no second one for a run that had no turn.
    expect((await db.select().from(issues).where(eq(issues.id, w.issueId)))[0]).toMatchObject({ status: "done" });
    expect(comments.map(comment => comment.body)).toEqual(["The filed reply."]);
  }, 90_000);

  it.each([["a task", false], ["a conversation", true]])("posts the filed reply once as the agent's comment on %s, whatever the number of calls", async (_name, conversation) => {
    const w = await world();
    if (conversation) {
      await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", conversationSessionGeneration: 0 }).where(eq(issues.id, w.issueId));
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: w.issueId, conversationSessionGeneration: 0, retryOfRunId: w.ownerId } }).where(eq(heartbeatRuns.id, w.keptId));
    }
    const first = await postRecoveredReply(db as never, { companyId, issueId: w.issueId, agentId, runId: w.keptId, ownerRunId: w.ownerId, text: "TAG-B" });
    const second = await postRecoveredReply(db as never, { companyId, issueId: w.issueId, agentId, runId: w.keptId, ownerRunId: w.ownerId, text: "TAG-B" });
    expect(first.posted).toBe(true);
    expect(second).toEqual({ commentId: first.commentId, posted: false });
    const comments = await db.select().from(issueComments).where(and(eq(issueComments.issueId, w.issueId), eq(issueComments.companyId, companyId)));
    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({ body: "TAG-B", authorAgentId: agentId, createdByRunId: w.keptId, clientRequestId: `lost-box-recovered:${w.ownerId}` });
  }, 90_000);

  it("posts the filed reply MASKED, as every reply the server writes from a run's text is: a credential the model wrote in it never reaches a comment", async () => {
    const w = await world();
    const secret = "sk-proj-abcdefghijklmnopqrstuvwxyz0123456789ABCD";
    const posted = await postRecoveredReply(db as never, { companyId, issueId: w.issueId, agentId, runId: w.keptId, ownerRunId: w.ownerId, text: `The key is ${secret} and the work is done.` });
    const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, posted.commentId));
    expect(comment!.body).not.toContain(secret);
    expect(comment!.body).toBe("The key is ***REDACTED*** and the work is done.");
  }, 90_000);

  describe("the result, its provenance and the reply commit together, through the continuation's own control plane", () => {
    it("a reply that cannot be posted rolls the acceptance back with it: no result, no provenance, no reply (a restart can never leave an accepted result without its reply); the retry then completes everything", async () => {
      const w = await world();
      // a reply the database refuses to take (a fixture trigger on the real comments table that raises, removed again below)
      await db.execute(sql`create or replace function fixture_refuse_comment() returns trigger language plpgsql as $$ begin raise exception 'fixture: the comment is refused'; end $$`);
      await db.execute(sql`create trigger fixture_refuse_comment before insert on issue_comments for each row execute function fixture_refuse_comment()`);
      const failed = await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "d", proposal: w.proposal, proposalSha256: "p", terminal: TERMINAL as never, replySha256: "r", replyText: "A reply." });
      expect(failed.ok).toBe(false);
      expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, w.keptId))).toEqual([]);
      expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, w.keptId), eq(heartbeatRunEvents.eventType, LOST_BOX_RECOVERED_RESULT_EVENT)))).toEqual([]);
      expect(await db.select().from(issueComments).where(eq(issueComments.issueId, w.issueId))).toEqual([]);
      await db.execute(sql`drop trigger fixture_refuse_comment on issue_comments`);
      const retried = await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "d", proposal: w.proposal, proposalSha256: "p", terminal: TERMINAL as never, replySha256: "r", replyText: "Done, with the numbers." });
      expect(retried).toMatchObject({ ok: true, disposition: "committed" });
      expect((await db.select().from(issueComments).where(eq(issueComments.issueId, w.issueId))).map(comment => comment.body)).toEqual(["Done, with the numbers."]);
    }, 90_000);

    it("a continuation that no longer holds its lease is refused by its own control plane's owner fence, and nothing is committed (the earlier store had no such fence)", async () => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
      try {
        const w = await world();
        const owner = { companyId, issueId: w.issueId, runId: w.keptId, agentId, authorityRunId: w.keptId, bootId: `boot-${randomUUID()}`, leaseOwner: `lease-${randomUUID()}`, generation: 1 };
        // the coordinator row names ANOTHER controller as the lease holder
        await db.update(nativeRunFinalizations).set({ controllerBootId: "another-boot", controllerGeneration: 2, leaseOwner: "another-lease", leaseExpiresAt: new Date(Date.now() + 600_000) }).where(eq(nativeRunFinalizations.runId, w.keptId));
        const refused = await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "d", proposal: w.proposal, proposalSha256: "p", terminal: TERMINAL as never, replySha256: "r",
          controlPlane: planeFor(w.binding, { resultOwner: owner }) as never });
        expect(refused).toMatchObject({ ok: false });
        expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, w.keptId))).toEqual([]);
        expect(await db.select().from(issueComments).where(eq(issueComments.issueId, w.issueId))).toEqual([]);
      } finally { vi.unstubAllEnvs(); }
    }, 90_000);
  });

  it("takes the task row for update BEFORE the run row (coordinator -> task -> run), so a concurrent holder of the task cannot deadlock with the reply it writes in the result's transaction", async () => {
    const w = await world();
    let xHasTask!: () => void, releaseX!: () => void;
    const taskHeld = new Promise<void>(resolve => { xHasTask = resolve; }), gate = new Promise<void>(resolve => { releaseX = resolve; });
    // X: another writer of the task, as any run's result insert is: it holds the task row (a key share, compatible with the result's own), then asks to update it.
    const x = db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, w.issueId)).for("key share");
      xHasTask();
      await gate;
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, w.issueId)).for("update");
    });
    await taskHeld;
    const completing = completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "d", proposal: w.proposal, proposalSha256: "p", terminal: TERMINAL as never, replySha256: "r", replyText: "Done." });
    // The completing transaction is now waiting on a lock X holds; only then does X ask to update the task.
    await vi.waitFor(async () => {
      const rows = await db.execute(sql`select count(*)::int as n from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`) as unknown as Array<{ n: number }>;
      expect(rows[0]!.n).toBeGreaterThan(0);
    }, { timeout: 20_000, interval: 50 });
    releaseX();
    const [settledX, settledCompleting] = await Promise.allSettled([x, completing]);
    expect(settledX.status, "the other writer was not chosen as a deadlock victim").toBe("fulfilled");
    expect(settledCompleting.status).toBe("fulfilled");
    expect(await completing).toMatchObject({ ok: true, disposition: "committed" });
  }, 90_000);

  describe("the filed result (summary, evidence), not only the reply, holds none of the cut run's registered values", () => {
    it("is refused when its summary or its evidence holds a value only the cut run's registry knew", async () => {
      const w = await world();
      const onlyB = "tool-value-only-the-cut-run-knew-in-the-result";
      await createRunOutputSecretStore(db as never).registerAll(companyId, w.ownerId, [onlyB]);
      const inSummary = { ...w.proposal, summary: `Published with ${onlyB}.` };
      const inEvidence = { ...w.proposal, evidence: [{ kind: "note", detail: { nested: [`the value ${onlyB}`] } }] };
      expect(await heldProposalHoldsOwnerValue(db as never, { companyId, ownerRunId: w.ownerId, proposal: inSummary })).toBe(true);
      expect(await heldProposalHoldsOwnerValue(db as never, { companyId, ownerRunId: w.ownerId, proposal: inEvidence })).toBe(true);
      expect(await heldProposalHoldsOwnerValue(db as never, { companyId, ownerRunId: w.ownerId, proposal: w.proposal })).toBe(false);
    }, 90_000);
    it("withholds when the cut run's registry cannot be read", async () => {
      const w = await world();
      await db.update(heartbeatRuns).set({ contextSnapshot: sql`jsonb_set(${heartbeatRuns.contextSnapshot}, '{paperclipOutputSecretRedactions}', '"not-an-array"'::jsonb)` }).where(eq(heartbeatRuns.id, w.ownerId));
      await expect(heldProposalHoldsOwnerValue(db as never, { companyId, ownerRunId: w.ownerId, proposal: w.proposal })).rejects.toThrow("run_secret_registry_unreadable");
    }, 90_000);
  });

  describe("the filed reply is masked with the values of BOTH runs", () => {
    it("masks a value only the cut run's registry knew (a tool value registered on it), a value only the continuation's knew, and the shape of a key", async () => {
      const w = await world();
      const onlyB = "tool-value-only-the-cut-run-knew", onlyH = "tool-value-only-the-continuation-knew";
      await createRunOutputSecretStore(db as never).registerAll(companyId, w.ownerId, [onlyB]);
      await createRunOutputSecretStore(db as never).registerAll(companyId, w.keptId, [onlyH]);
      const masked = await maskHeldReply(db as never, { companyId, runIds: [w.ownerId, w.keptId], redactRunText: text => text,
        text: `B said ${onlyB}, H said ${onlyH}, and a key sk-proj-abcdefghijklmnopqrstuvwxyz0123456789ABCD.` });
      expect(masked).not.toContain(onlyB);
      expect(masked).not.toContain(onlyH);
      expect(masked).toContain("B said");
    }, 90_000);
    it("withholds the reply when a registry cannot be read: it throws, so nothing is posted from it", async () => {
      const w = await world();
      await db.update(heartbeatRuns).set({ contextSnapshot: sql`jsonb_set(${heartbeatRuns.contextSnapshot}, '{paperclipOutputSecretRedactions}', '"not-an-array"'::jsonb)` }).where(eq(heartbeatRuns.id, w.ownerId));
      await expect(maskHeldReply(db as never, { companyId, runIds: [w.ownerId, w.keptId], redactRunText: text => text, text: "x" })).rejects.toThrow("run_secret_registry_unreadable");
    }, 90_000);
  });

  describe("the held result answers exactly the owner's inputs", () => {
    it("binds when the continuation carries exactly the inputs the cut run had and the same contract", async () => {
      const a = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBeNull();
    }, 90_000);
    it("refuses when the continuation carries FEWER inputs than the cut run had (a subset is not the same inputs): the held path answers exactly what it was given", async () => {
      const a = randomUUID(), b = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a, b], keptWakeCommentIds: [a] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("refuses when the continuation carries NONE of the cut run's inputs", async () => {
      const w = await world({ ownerWakeCommentIds: [randomUUID()] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("binds when both carry the same inputs in the same order", async () => {
      const a = randomUUID(), b = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a, b], keptWakeCommentIds: [a, b] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBeNull();
    }, 90_000);
    it("refuses the same inputs in ANOTHER ORDER (the reply answered them in the order the cut run saw them)", async () => {
      const a = randomUUID(), b = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a, b], keptWakeCommentIds: [b, a] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("refuses a message that was EDITED after the cut run took it in (the same id, another revision): the reply never answered the edit", async () => {
      const a = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a], ownerMessages: [{ id: a, updatedAt: "2026-12-17T01:00:00.000Z", deleted: false, body: "Use March" }],
        keptMessages: [{ id: a, updatedAt: "2026-12-17T01:30:00.000Z", deleted: false, body: "Use April" }] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("binds the same message at the same revision", async () => {
      const a = randomUUID();
      const message = { id: a, updatedAt: "2026-12-17T01:00:00.000Z", deleted: false, body: "Use March" };
      const w = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a], ownerMessages: [message], keptMessages: [message], commentUpdatedAt: { [a]: new Date(message.updatedAt) } });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBeNull();
    }, 90_000);
    it("refuses when a person's answer to a question differs between the two (human answers are inputs)", async () => {
      const w = await world({ ownerAnswers: [{ interactionId: "q1", answer: "yes" }], keptAnswers: [{ interactionId: "q1", answer: "no" }] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("binds when the answers are the same", async () => {
      const answers = [{ interactionId: "q1", answer: "yes" }];
      const w = await world({ ownerAnswers: answers, keptAnswers: answers });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBeNull();
    }, 90_000);
    it("a chat task has NO envelope: a message EDITED after the cut run took its input in is refused (the edit was never answered)", async () => {
      const a = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a], commentUpdatedAt: { [a]: new Date() } });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("a chat task with NO envelope binds a message that was not edited since the cut run took its input in", async () => {
      const a = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBeNull();
    }, 90_000);
    it("refuses a message that was DELETED after the cut run took it in", async () => {
      const a = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a] });
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, a));
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("refuses when the evidence is missing: a message that no longer exists, or a run whose executed input was never recorded", async () => {
      const a = randomUUID();
      const gone = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a], noCommentRows: true });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: gone.ownerId, runId: gone.keptId })).toBe("held_result_inputs_unproven");
      const none = await world({ noOwnerExecutionInput: true });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: none.ownerId, runId: none.keptId })).toBe("held_result_inputs_unproven");
    }, 90_000);
    it("refuses when the continuation carries a message the cut run never received (a newer one is answered by the older reply): it stays queued for the ordinary run", async () => {
      const a = randomUUID(), newer = randomUUID();
      const w = await world({ ownerWakeCommentIds: [a], keptWakeCommentIds: [a, newer] });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_inputs_differ");
    }, 90_000);
    it("refuses when the continuation's contract has other requirements under the same criterion ids (a hash of requirements, not their ids, is what binds)", async () => {
      const w = await world({ ownerContract: "other_requirement" });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_contract_differs");
    }, 90_000);
    it("refuses when the cut run has no contract of its own to compare with", async () => {
      const w = await world({ ownerContract: "none" });
      expect(await heldResultAnswersOwnerInputs(db as never, { companyId, ownerRunId: w.ownerId, runId: w.keptId })).toBe("held_result_contract_differs");
    }, 90_000);
  });

  it.each([
    ["a result that is not a result", (p: Record<string, unknown>) => ({ ...p, schema: "nope" }), "native_result_schema_invalid"],
  ] as Array<[string, (p: Record<string, unknown>) => Record<string, unknown>, string]>)("refuses %s, committing nothing", async (_name, mutate, reason) => {
    const w = await world();
    const outcome = await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "d", proposal: mutate(w.proposal), proposalSha256: "p", terminal: TERMINAL as never, replySha256: "r" });
    expect(outcome).toEqual({ ok: false, reason: expect.stringContaining(reason) });
    expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, w.keptId))).toEqual([]);
    expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, w.keptId), eq(heartbeatRunEvents.eventType, LOST_BOX_RECOVERED_RESULT_EVENT)))).toEqual([]);
  }, 90_000);

  it("refuses a terminal whose disposition is not the filed proposal's, committing nothing", async () => {
    const w = await world();
    expect(await completeRecoveredHeldResult(db as never, { binding: w.binding, ownerRunId: w.ownerId, custodyDirectory: "d", proposal: w.proposal, proposalSha256: "p",
      terminal: { ...TERMINAL, reportedWorkDisposition: "needs_review" } as never, replySha256: "r" })).toEqual({ ok: false, reason: expect.stringContaining("native_result_terminal_disposition_mismatch") });
    expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, w.keptId))).toEqual([]);
  }, 90_000);

  it("asks the store's refusals in advance: the same four reasons, and nothing for a result that fits", async () => {
    const w = await world();
    expect(checkRecoveredCompletion(w.binding, w.proposal, TERMINAL as never)).toBeNull();
    expect(checkRecoveredCompletion(w.binding, { ...w.proposal, completionClaim: { ...(w.proposal.completionClaim as object), contractRevision: "99" } }, TERMINAL as never)).toBe("native_result_completion_contract_mismatch");
    expect(checkRecoveredCompletion(w.binding, { ...w.proposal, schema: "nope" }, TERMINAL as never)).toBe("native_result_schema_invalid");
    expect(checkRecoveredCompletion(w.binding, w.proposal, { ...TERMINAL, reportedWorkDisposition: "needs_review" } as never)).toBe("native_result_terminal_disposition_mismatch");
    expect(checkRecoveredCompletion(w.binding, w.proposal, { ...TERMINAL, runTerminalState: "failed" } as never)).toBe("native_result_terminal_not_succeeded");
  }, 60_000);
  it("reads the Runner's recovered terminal from the event log: exactly one, of the owner", () => {
    const dir = mkdtempSync(join(tmpdir(), "recovered-terminal-"));
    try {
      const line = (runId: string, type: string, body: unknown, id: string) => JSON.stringify({ sourceEventId: id, envelope: { kind: "event", runId, payload: { eventType: type, runId, payload: body } } });
      const file = join(dir, "events.jsonl");
      writeFileSync(file, [line("o", "session.reconciled", {}, "1"), line("o", "run.terminal", TERMINAL, "2"), '{"torn'].join("\n"));
      expect(recoveredTerminalFromEventsLog(file, "o")).toMatchObject({ runTerminalState: "succeeded", turnTerminalState: "completed" });
      expect(recoveredTerminalFromEventsLog(file, "another")).toBeNull();
      writeFileSync(file, [line("o", "run.terminal", TERMINAL, "2"), line("o", "run.terminal", TERMINAL, "3")].join("\n"));
      expect(recoveredTerminalFromEventsLog(file, "o")).toBeNull();
      expect(recoveredTerminalFromEventsLog(join(dir, "missing.jsonl"), "o")).toBeNull();
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });
});
