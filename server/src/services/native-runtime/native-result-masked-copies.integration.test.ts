import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, agents, companies, completionContracts, createDb, heartbeatRuns, issueComments, issueThreadInteractions,
  issues, nativeRunFinalizations, nativeRunResults, statusDecisions,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { PrpEvent, PrpStructuredRunResult, PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { acceptedNativeAdapterResult } from "./native-accepted-result-settlement.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { nativeSha256 } from "./canonical.js";
import { issueService } from "../issues.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A run's result is stored as received; the copies people read are masked. Masking can lengthen text, so each copy
// is bounded only where a limit applies, after masking, and compared with what was already posted as written.
suite("masked copies of a native run's result", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    const isolated = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", isolated.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-result-masked-copies-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Masked copies", issuePrefix: `M${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "codex_local", status: "running" });
    return () => { vi.unstubAllEnvs(); isolated.cleanup(); };
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  const openClaim = { contractRevision: "masked-copies", objectiveSatisfied: false,
    criteria: [{ criterionId: "objective", status: "unknown" as const, evidenceRefs: [] }],
    remainingWork: [{ description: "Finish the work.", blocksCompletion: true }] };

  /** A native run through the real control-plane port: its final reply, then its accepted result. */
  async function completedRun(input: {
    result: Partial<PrpStructuredRunResult>;
    finalReply: string | undefined;
    driverKind?: string;
    secret?: string;
    explicitAnswer?: boolean;
    before?: (ids: { issueId: string; runId: string }) => Promise<void>;
  }) {
    const issueId = randomUUID(), runId = randomUUID(), contractId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Masked copies", status: "in_progress",
      assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "masked-copies", risk: "low",
      completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "masked-copies", objective: "Do the work", criteria: [{ id: "objective", requirement: "Do the work" }] },
      canonicalSha256: "masked-copies-contract", createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: contractId,
      completionContractSha256: "masked-copies-contract", driverKind: input.driverKind, contextSnapshot: { issueId }, finishedAt: new Date() });
    await input.before?.({ issueId, runId });
    const secrets = input.secret
      ? await createRunOutputSecretStore(db).registerAndResolveAll(companyId, runId, [input.secret])
      : [];
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId,
      completionContractId: contractId, completionContractSha256: "masked-copies-contract",
      sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "masked-copies-control" }, { secrets });
    await port.openRun({ identity: { companyId, issueId, runId, agentId, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
    const result = { ...structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT), evidence: [], verification: [], attentionRequests: [],
      ...input.result } as PrpStructuredRunResult;
    const terminal = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: result.reportedWorkDisposition } as PrpTerminalState;
    const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
      schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:${sourceSeq}`, sourceInstanceId: runnerId, sourceSeq,
      sourceKind: "runner", runId, normalizedSessionId: sessionId, turnId: "turn-1", eventType, schemaVersion: 1, priority: 0,
      emittedAt: new Date().toISOString(), payload });
    await port.appendEvent(event(1, "run.result.proposed", result as unknown as Record<string, unknown>));
    if (input.finalReply !== undefined) {
      await port.appendEvent(event(2, "item.completed", {
        kind: "agentMessage", channel: "final", text: input.finalReply,
        ...(input.explicitAnswer ? { truncated: false } : {}),
      }));
    }
    await port.completeRun({ result, terminal, turnId: "turn-1", callerResultId: `${runId}:result` });
    return { issueId, runId };
  }

  // A review request that fits the card's 1,000 characters as written can grow past them once masked. The card then
  // carries the whole masked question in its details, as a renewed review does, and a short instruction as its prompt.
  it.each([
    ["a short value last", `${"a".repeat(989)} TOKEN=ab`, "TOKEN=***REDACTED***"],
    ["a short value early and the last sentence after it", `Set TOKEN=ab first. ${"Check the release. ".repeat(60)}`
      .slice(0, 1_000 - " Do not ship.".length) + " Do not ship.", "Do not ship."],
  ])("commits one review card that keeps the whole request (%s), and a second finalization reuses it", async (_case, summary, ending) => {
    expect(summary.length).toBeLessThanOrEqual(1_000);
    const { issueId, runId } = await completedRun({ finalReply: "Please review.", result: { reportedWorkDisposition: "needs_review",
      completionClaim: openClaim, attentionRequests: [{ kind: "review", summary }] } as Partial<PrpStructuredRunResult> });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(finalization?.phase).toBe("committed");
    const cards = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
    expect(cards).toHaveLength(1);
    const payload = cards[0]!.payload as { prompt?: unknown; detailsMarkdown?: unknown };
    const prompt = String(payload.prompt), details = String(payload.detailsMarkdown ?? "");
    expect(prompt.length).toBeLessThanOrEqual(1_000);
    expect(`${prompt}\n${details}`).not.toContain("TOKEN=ab");
    // The whole request, masked: it leads the card's details.
    expect(details.split("\n\n")[0]!.endsWith(ending)).toBe(true);

    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect((await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId))).map(card => card.id))
      .toEqual([cards[0]!.id]);
  }, 120_000);

  // A long review request leads the card's details, ahead of the run's report. Past the details' 20,000 characters the
  // card leaves part of the middle out, marked, and keeps the report's end.
  it("keeps the end of the run's report on a review card whose details overflow", async () => {
    const warning = "WARNING: do not deploy before the migration finishes.";
    const report = `${"Checked the migration. ".repeat(600)}`.slice(0, 12_000 - warning.length - 1) + ` ${warning}`;
    const request = `Set TOKEN=ab first. ${"Please confirm each step. ".repeat(380)}`.slice(0, 9_500);
    const { issueId, runId } = await completedRun({ finalReply: "Please review.", result: { reportedWorkDisposition: "needs_review",
      summary: report, completionClaim: openClaim, attentionRequests: [{ kind: "review", summary: request }] } as Partial<PrpStructuredRunResult> });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const cards = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
    expect(cards).toHaveLength(1);
    const details = String((cards[0]!.payload as { detailsMarkdown?: unknown }).detailsMarkdown ?? "");
    expect(details.length).toBeLessThanOrEqual(20_000);
    expect(details.startsWith("Set TOKEN=***REDACTED*** first.")).toBe(true);
    expect(details).toContain("[content omitted]");
    expect(details.endsWith(warning)).toBe(true);
  }, 120_000);

  it("keeps a long continuation summary whole in the run's masked copy", async () => {
    const lastLine = "NEXT STEP: deploy to staging.";
    const continuationSummary = `Set TOKEN=ab first.\n${"Step detail. ".repeat(1_000)}\n${lastLine}`;
    expect(continuationSummary.length).toBeGreaterThan(12_000);
    const { runId } = await completedRun({ finalReply: "Continuing.", result: { reportedWorkDisposition: "yielded", completionClaim: openClaim,
      continuation: { kind: "same_agent", summary: continuationSummary, idempotencyKey: "masked-copies-continue" } } as Partial<PrpStructuredRunResult> });
    const [accepted] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId));
    const settled = await acceptedNativeAdapterResult(db, { runId, companyId, resultId: accepted!.id, model: null, driverKind: "codex",
      postResultFailure: { stage: "post_result_execution", category: "runner_settlement_incomplete", resultAlreadyAccepted: true } });
    const copy = (settled?.resultJson?.nativeResult as { continuation?: { summary?: string } } | undefined)?.continuation?.summary ?? "";
    expect(copy.endsWith(lastLine)).toBe(true);
    expect(copy).not.toContain("TOKEN=ab");
  }, 120_000);

  it.each([false, true])("posts a continuation's whole summary, masked, on recovery, once (agent posted it itself: %s)", async (agentPostedIt) => {
    // 12,000 characters as written, the protocol's limit; masking the short value early makes it longer.
    const ending = "Do not ship.";
    const summary = `Set TOKEN=ab before the next step. ${"Checked the migration. ".repeat(600)}`.slice(0, 12_000 - ending.length - 1) + ` ${ending}`;
    expect(summary.length).toBe(12_000);
    // The accepted result as the durable coordinator stores it, then finalization and response recovery.
    const issueId = randomUUID(), runId = randomUUID(), turnId = randomUUID(), contractId = randomUUID(), resultId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Masked copies", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "succeeded", contextSnapshot: { issueId }, completionContractId: contractId, finishedAt: new Date() });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "masked-copies", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "masked-copies", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    const resultJson = {
      result: { ...structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT), reportedWorkDisposition: "yielded", summary,
        completionClaim: { contractRevision: "masked-copies", objectiveSatisfied: true, criteria: [], remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [],
        continuation: { kind: "same_agent", summary: "Continue the migration.", idempotencyKey: "masked-copies-live" } },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" },
    };
    const canonicalSha256 = `sha256:${nativeSha256({ result: resultJson.result, terminal: resultJson.terminal, turnId })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, turnId,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson, createdAt: new Date(Date.now() - 5_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
    expect((await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)))[0]?.reasonCode)
      .toBe("live_continuation_registered");
    // The agent's own note, as written, holding the secret: it is not reused, so its text is never delivered as the
    // response; the masked summary is posted once beside it.
    const [own] = agentPostedIt ? await db.insert(issueComments).values({ companyId, issueId, authorType: "agent",
      authorAgentId: agentId, createdByRunId: runId, body: summary }).returning() : [];
    await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    const posted = await db.select().from(issueComments)
      .where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId)));
    const response = posted.filter(comment => comment.id !== own?.id);
    expect(response).toHaveLength(1);
    expect(response[0]!.body.endsWith(ending)).toBe(true);
    expect(response[0]!.body).not.toContain("TOKEN=ab");
    const settled = await acceptedNativeAdapterResult(db, { runId, companyId, resultId, model: null, driverKind: "codex",
      postResultFailure: { stage: "post_result_execution", category: "runner_settlement_incomplete", resultAlreadyAccepted: true } });
    const copy = String((settled?.resultJson?.nativeResult as { summary?: string } | undefined)?.summary);
    expect(Array.from(copy).length).toBeLessThanOrEqual(12_000);
    expect(copy).not.toContain("TOKEN=ab");
    // The run's copy is bounded: it keeps its end and marks what it left out of the middle.
    expect(copy.endsWith(ending)).toBe(true);
    expect(copy).toContain("[content omitted]");
  }, 120_000);

  async function boardAnswer(answer: string | undefined, postOwnAnswer: (input: { issueId: string; runId: string }) => Promise<void>,
    summary = answer, driverKind = "codex_app_server", options: { secret?: string; explicitAnswer?: boolean } = {}) {
    const { issueId, runId } = await completedRun({
      finalReply: answer, driverKind, ...options,
      result: { reportedWorkDisposition: "yielded", summary,
        continuation: { kind: "response_wake", summary: "Wait for the Board's reply.", idempotencyKey: "masked-copies-board" } },
      // A Board comment woke the run, and the agent posted its answer itself before yielding the same answer.
      before: async ({ issueId, runId }) => {
        const asked = new Date(Date.now() - 60_000);
        const [question] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "local-board",
          body: "Is the deploy key set?", createdAt: asked, updatedAt: asked }).returning();
        const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "automation",
          reason: "issue_commented", requestedByActorType: "user", requestedByActorId: "local-board", status: "claimed",
          payload: { issueId, commentId: question!.id } }).returning();
        await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id, startedAt: new Date(Date.now() - 30_000) })
          .where(eq(heartbeatRuns.id, runId));
        await postOwnAnswer({ issueId, runId });
      },
    });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    expect(decision?.reasonCode).toBe("board_response_waiting");
    return db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId)));
  }

  // The run keeps a report past 4,096 bytes as a preview: the whole characters that fit, then a marker.
  const preview = (text: string) => {
    const bytes = Buffer.from(text);
    let end = 4_096;
    while ((bytes[end]! & 0xc0) === 0x80) end -= 1;
    return `${bytes.subarray(0, end).toString()}…[truncated]`;
  };
  const long = "Checked the migration. ".repeat(400).trim();
  // A four-byte letter from byte 4,094, so that the 4,096th byte falls inside it.
  const straddling = `${"a".repeat(4_094)}𝔸${" and the rest.".repeat(100)}`;
  const question = "Shall I ship it on Friday?";
  const otherReport = "Read the release notes. ".repeat(400).trim();
  const marked = "The log line ends in …[truncated]";

  it.each([
    ["a long answer that is also the report, once", long, preview(long), long],
    ["the same with a letter of several bytes at the cut, once", straddling, preview(straddling), straddling],
    ["a short answer that is also the report, once", question, question, question],
    ["a question that stands only in the report, after the message", "I checked it.", question, `I checked it.\n\n${question}`],
    ["another long report, cut, after the message", long, preview(otherReport), `${long}\n\n${preview(otherReport)}`],
    ["a report that ends in the marker by itself, after the message", long, marked, `${long}\n\n${marked}`],
  ])("gives the Board %s", async (_case, message, summary, comment) => {
    const posted = await boardAnswer(message, async () => {}, summary);
    expect(posted.map(one => one.body)).toEqual([comment]);
  }, 120_000);

  describe.each(["muse_external", "openai_dot_mcp", "grok_bot_mcp"])("%s waiting for a Board reply", driverKind => {
    const secret = "example-violet-waterfall";
    it.each([
      ["early", "I checked "],
      ["across the preview boundary", "a".repeat(4_086)],
    ])("posts the full answer once with a registered value %s masked", async (_where, prefix) => {
      const answer = `${prefix}${secret}. ${long}`;
      const posted = await boardAnswer(answer, async () => {}, preview(answer), driverKind, { secret });
      expect(posted).toHaveLength(1);
      expect(posted[0]!.body).not.toContain(secret.slice(0, 10));
      expect(posted[0]!.body).toBe(answer.replace(secret, "***REDACTED***"));
    }, 120_000);

    it.each([
      ["a short answer", question, question, question],
      ["a long answer", long, preview(long), long],
      ["a letter across the cut", straddling, preview(straddling), straddling],
      ["only the report if no final arrived", undefined, question, question],
    ] as const)("posts %s once", async (_case, message, summary, expected) => {
      const posted = await boardAnswer(message, async () => {}, summary, driverKind);
      expect(posted.map(comment => comment.body)).toEqual([expected]);
    }, 120_000);
  });

  it.each([
    ["a report that says something else", long, "The whole answer is beside this report."],
    ["a report that asks a question", "I checked it.", question],
    ["an ending that looks like the cut marker", marked, "The whole answer is beside this report."],
  ])("gives the Board the explicit Muse answer alone, with %s", async (_case, message, summary) => {
    const posted = await boardAnswer(message, async () => {}, summary, "muse_external", { explicitAnswer: true });
    expect(posted.map(one => one.body)).toEqual([message]);
  }, 120_000);

  it("posts one comment when the agent already posted the answer it gives the Board", async () => {
    const answer = "The deploy key is set: TOKEN=ab is in place. Tell me when to ship.";
    const posted = await boardAnswer(answer, ({ issueId, runId }) => db.insert(issueComments).values({ companyId, issueId,
      authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: answer }).then(() => undefined));
    expect(posted.map(comment => comment.body)).toEqual([answer]);
  }, 120_000);

  it("posts one comment when the agent's own answer was stored with its link made relative", async () => {
    // Saving the agent's comment rewrites a link on an invented host; masking changes the value. The answer is the same.
    const answer = "Uploaded [report](https://paperclip.local/api/attachments/29ddbfd9-3dfc-4798-87d4-84fb99e68764/content). TOKEN=ab is set.";
    const posted = await boardAnswer(answer, async ({ issueId, runId }) => {
      await issueService(db).addComment(issueId, answer, { agentId, runId });
    });
    expect(posted).toHaveLength(1);
    expect(posted[0]!.body).toContain("(/api/attachments/29ddbfd9-3dfc-4798-87d4-84fb99e68764/content)");
  }, 120_000);
});
