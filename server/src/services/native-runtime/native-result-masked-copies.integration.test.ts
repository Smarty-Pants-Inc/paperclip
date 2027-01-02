import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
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

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A run's result is stored as received; the copies people read are masked. Masking can lengthen text, so each copy
// is bounded only where a limit applies, after masking, and compared with what was already posted as written.
suite("masked copies of a native run's result", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-result-masked-copies-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Masked copies", issuePrefix: `M${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "codex_local", status: "running" });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  const openClaim = { contractRevision: "masked-copies", objectiveSatisfied: false,
    criteria: [{ criterionId: "objective", status: "unknown" as const, evidenceRefs: [] }],
    remainingWork: [{ description: "Finish the work.", blocksCompletion: true }] };

  /** A native run through the real control-plane port: its final reply, then its accepted result. */
  async function completedRun(input: {
    result: Partial<PrpStructuredRunResult>;
    finalReply: string;
    channel?: "final" | "unknown";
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
      completionContractSha256: "masked-copies-contract", contextSnapshot: { issueId }, finishedAt: new Date() });
    await input.before?.({ issueId, runId });
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId,
      completionContractId: contractId, completionContractSha256: "masked-copies-contract",
      sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "masked-copies-control" });
    await port.openRun({ identity: { companyId, issueId, runId, agentId, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
    const result = { ...structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT), evidence: [], verification: [], attentionRequests: [],
      ...input.result } as PrpStructuredRunResult;
    const terminal = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: result.reportedWorkDisposition } as PrpTerminalState;
    const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
      schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:${sourceSeq}`, sourceInstanceId: runnerId, sourceSeq,
      sourceKind: "runner", runId, normalizedSessionId: sessionId, turnId: "turn-1", eventType, schemaVersion: 1, priority: 0,
      emittedAt: new Date().toISOString(), payload });
    await port.appendEvent(event(1, "run.result.proposed", result as unknown as Record<string, unknown>));
    if (input.finalReply) await port.appendEvent(event(2, "item.completed", { kind: "agentMessage", channel: input.channel ?? "final", text: input.finalReply }));
    // Recovery verifies the accepted result against its control-plane event and the exact turn.
    await port.appendEvent({ ...event(1, "run.result.accepted", { result }), sourceKind: "control_plane",
      sourceInstanceId: "masked-copies-control", sourceEventId: `${runId}:accepted` });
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

  async function boardAnswer(answer: string, beforeYield: (input: { issueId: string; runId: string }) => Promise<void>,
    summary = answer, recover = false, channel: "final" | "unknown" = "final") {
    const { issueId, runId } = await completedRun({
      finalReply: answer, channel,
      result: { reportedWorkDisposition: "yielded", summary,
        continuation: { kind: "response_wake", summary: "Wait for the Board's reply.", idempotencyKey: "masked-copies-board" } },
      before: async ({ issueId, runId }) => {
        const asked = new Date(Date.now() - 60_000);
        const [question] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "local-board",
          body: "Is the deploy key set?", createdAt: asked, updatedAt: asked }).returning();
        const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "automation",
          reason: "issue_commented", requestedByActorType: "user", requestedByActorId: "local-board", status: "claimed",
          payload: { issueId, commentId: question!.id } }).returning();
        await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id, startedAt: new Date(Date.now() - 30_000) })
          .where(eq(heartbeatRuns.id, runId));
        await beforeYield({ issueId, runId });
      },
    });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true,
      skipNativeResponsePresentation: recover });
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    if (recover) {
      expect(decision?.reasonCode).toMatch(/^(governed_response_waiting|board_response_wait_superseded)$/);
      await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
      await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
      expect(await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId)))
        .toMatchObject([{ status: "pending" }]);
    } else {
      expect(decision?.reasonCode).toBe("board_response_waiting");
    }
    return db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId)))
      .orderBy(issueComments.createdAt, issueComments.id);
  }

  const answer = "The report is ready.", question = "Send a PDF?", note = "The charts are attached.";
  const publicAnswer = "Is the draft public? No.", share = "May I share it?", permission = share + " No.";
  const bullets = "- Sales rose.\n- Costs fell.";
  const report = "The report is ready:\n" + bullets;
  const paragraph = note + " " + question;
  const draftQuestion = "This is the draft. " + share, budgetQuestion = "This is the budget. " + share;
  const draftReply = draftQuestion + " No.", budgetReply = budgetQuestion + " No.";
  const draft = "> " + draftQuestion, budget = "> " + budgetQuestion;
  const explained = permission + " It still needs review.";
  const budgetIntro = "This is the budget.";
  const withBudget = draftReply + "\n\n" + budgetIntro;
  const qualifiedDraft = "This is the draft. Confidential. " + permission;
  const explanation = "It still needs review.", split = [share, "No.", explanation];
  const namedDraft = "May I share the draft? No. " + explanation;
  const namedBudget = "May I share the budget?";
  const blockedBudget = namedBudget + " No. " + explanation;
  const splitDraft = ["This is the draft.", ...split, budgetIntro];
  const fullDraft = draftReply + " " + explanation;
  // The prior subject has the longer reply. Only the parts still missing
  // after the newest subject should be written, regardless of the wording.
  const exchanges: Array<{
    scenario: string; posted: string[]; final: string; summary: string; missing: string[]; channel?: "final" | "unknown";
  }> = ["Here is the budget.", "Next quarter's budget:", "What about the budget?",
    "The next decision concerns the operations budget."].flatMap(intro => [
    { scenario: "introduce in final: " + intro, posted: [fullDraft], final: intro, summary: explained,
      missing: [intro + "\n\n" + explained] },
    { scenario: "repeat on new subject: " + intro, posted: [fullDraft, intro], final: explained, summary: explained,
      missing: [explained] },
    { scenario: "new question posted: " + intro, posted: [fullDraft, intro + " " + share], final: permission, summary: explained,
      missing: ["No.\n\n" + explanation] },
    { scenario: "new short answer posted: " + intro, posted: [fullDraft, intro + " " + permission], final: permission, summary: explained,
      missing: [explanation] },
    { scenario: "only question repeated in final: " + intro, posted: [fullDraft, intro + " " + permission], final: share,
      summary: "No. " + explanation, missing: [explanation] },
    { scenario: "already complete: " + intro, posted: [fullDraft, intro + " " + explained], final: explained, summary: explanation,
      missing: [] },
  ]);
  // The two subjects ask the same question. Check which comment the
  // receipt uses even when the visible answer is already complete.
  const outside = "[Budget](https://example.test/report):";
  const inside = "[Budget:](https://example.test/report)";
  const labelledRows = (body: string) => {
    const draftLine = "**Draft:** " + explained;
    const budgetLine = "**Budget:** " + body;
    const linked = outside + " " + body;
    return [
      ...[
        "Budget:", "**Budget:**", "__Budget:__", "*Budget:*", "***Budget:***", "**Budget**:",
        "**Budget：**", "> **Budget:**", "- **Budget:**", "## **Budget:**",
        "[Budget:](https://example.test/report)", "Budget —", "**Budget** –",
        "[Budget](https://example.test/report):", "**[Budget:](https://example.test/report)**",
        "**[Budget](https://example.test/report) —**", "**Budget —**", "**Budget –**", "Budget -",
        "**Budget (12:30):**", "**Budget 1.2:**",
      ].map(label => ({ name: label, posted: ["Draft: " + explained, label + " " + body] })),
      { name: "one subject", posted: [budgetLine] },
      { name: "separate comments", posted: [draftLine, budgetLine] },
      { name: "two paragraphs", posted: [draftLine + "\n\n" + budgetLine] },
      { name: "two bold paragraphs", posted: ["**Draft: " + explained + "**\n\n**Budget: " + body + "**"] },
      { name: "two bullets", posted: ["- " + draftLine + "\n- " + budgetLine] },
      { name: "two numbered items", posted: ["1. " + draftLine + "\n2. " + linked] },
      { name: "hard break", posted: ["- " + draftLine + "\n- " + outside + "  \n  " + body] },
      { name: "separate hard break", posted: ["- " + draftLine, "- " + outside + "  \n  " + body] },
      { name: "backslash break", posted: [draftLine, "1. " + inside + "\\\n   " + body] },
      { name: "paragraph in an item", posted: ["- " + draftLine + "\n- " + outside + "\n  \n  " + body] },
      { name: "hard break after emphasis", posted: [draftLine, "- **Budget:**  \n  " + body] },
      { name: "quoted paragraphs", posted: ["> " + draftLine + "\n>\n> " + budgetLine] },
      { name: "wrapped quotation", posted: [draftLine, "> **Budget:**\n> " + body] },
      { name: "mixed blocks", posted: [draftLine + "\n\n- " + linked] },
    ];
  };
  const labelled: typeof exchanges = [share, permission, explained].flatMap((body, index) =>
    labelledRows(body).map(({ name, posted }) => ({
      scenario: "label " + name + " stage " + index, posted, final: permission, summary: explained,
      missing: [["No.\n\n" + explanation], [explanation], []][index]!,
    })));
  // Move punctuation without changing the model's words or destination.
  // A full match must reuse the right row, not write an identical copy.
  const relabelled: typeof exchanges = [
    [outside, inside], [inside, outside], ["[**Budget:**](https://example.test/report)", outside],
    ["[Budget —](https://example.test/report)", "[Budget](https://example.test/report) —"],
  ].flatMap(([postedLabel, finalLabel]) => [share, permission, explained].map((body, i) => ({
    scenario: "label replay " + i + " " + postedLabel,
    posted: ["**Draft:** " + explained + "\n\n" + postedLabel + " " + body],
    final: finalLabel + " " + permission, summary: explained,
    missing: [["No.\n\n" + explanation], [explanation], []][i]!,
  })));
  // A label in the saved copy must not change the identity of inline
  // content when the final or summary restates it without that label.
  const linkedPrompt = "May I share [it](https://example.test)? No.";
  const inline: typeof exchanges = [
    { name: "prompt", pair: linkedPrompt, detail: explanation },
    { name: "answer", pair: share + " [No](https://example.test).", detail: explanation },
    { name: "explanation", pair: permission, detail: "Read [the policy](https://example.test)." },
    { name: "emphasis", pair: permission, detail: "Read **the policy**." },
    { name: "linked period", pair: share + " [No.](https://example.test)", detail: explanation },
    { name: "linked question mark", pair: "May I share [it?](https://example.test) No.", detail: explanation },
    { name: "code", pair: permission, detail: "Read `the policy`." },
  ].flatMap(({ name, pair, detail }) => [
    { source: "plain", prefix: "", recap: "" },
    { source: "list", prefix: "- " + outside + "  \n  ", recap: "" },
    { source: "quote", prefix: "> **Budget:** ", recap: "" },
    { source: "moved colon", prefix: outside + " ", recap: inside + " " },
  ].flatMap(({ source, prefix, recap }) => [false, true].map(complete => ({
    scenario: "label inline " + name + " " + source + (complete ? " complete" : " partial"),
    posted: [prefix + pair + (complete ? " " + detail : "")], final: recap + pair,
    summary: pair + " " + detail, missing: complete ? [] : [detail],
  }))));
  // In the final the agent can stop after the prompt, the short answer,
  // or the explanation. The longer closing still adds only its new tail.
  const policy = "Read [the policy](https://example.test).";
  const changedPolicy = "Read [the policy](https://example.test/other).";
  const policyReply = permission + " " + policy;
  const labelledPolicy = "Budget: " + policyReply;
  const extended: typeof exchanges = [
    { name: "linked detail", pair: permission, detail: policy },
    { name: "bold detail", pair: permission, detail: "Read **the policy**." },
    { name: "linked prompt", pair: linkedPrompt, detail: "Read the policy." },
  ].flatMap(({ name, pair, detail }) => {
    const reply = pair + " " + detail;
    return [
      { source: "paragraph", posted: ["Budget: " + reply] },
      { source: "separate posts", posted: ["Budget: " + pair, detail] },
      { source: "item", posted: ["- **Budget:**  \n  " + reply] },
    ].flatMap(({ source, posted }) => [pair, reply].map(final => ({
      scenario: "label extended " + name + " " + source + (final === pair ? " short" : " full"),
      posted, final, summary: reply + " " + explanation, missing: [explanation],
    })));
  });
  // The final can appear inside the recap rather than at its start.
  // Retaining the subject must not cause a second question or answer.
  const legal = "Legal has not approved it.";
  const budgetPair = "Budget: " + permission;
  const recaps: typeof exchanges = [
    [labelledPolicy], [budgetPair, policy], ["Budget:", share, "No.", policy],
    ["Draft: " + policyReply, labelledPolicy],
  ].flatMap((posted, n) => [share, permission, policy].flatMap((final, m) => [
    { scenario: "label saved span " + n + ":" + m, posted, final,
      summary: labelledPolicy + " " + legal, missing: [legal] },
    { scenario: "label corrected span " + n + ":" + m, posted, final,
      summary: budgetPair + " " + changedPolicy, missing: [changedPolicy] },
  ]));
  // Repartition the same four visible statements at every possible
  // comment boundary. A summary should not depend on where Save was called.
  const partitions = Array.from({ length: 1 << split.length }, (_, mask) => {
    const rows: string[] = [];
    for (const [i, part] of [...split, note].entries()) {
      if (!i || (mask & (1 << (i - 1)))) rows.push(part);
      else rows[rows.length - 1] += "\n\n" + part;
    }
    return rows;
  });
  const fenced = "Here is the example:\n\n\x60\x60\x60text\nfirst\n\nsecond\n\x60\x60\x60";
  for (const when of ["prior", "own"]) {
    it.each([
      ...exchanges, ...labelled, ...relabelled, ...inline, ...extended, ...recaps,
      { scenario: "label plain recap", posted: [budgetPair + " Read the policy."],
        final: permission, summary: budgetPair + " Read the policy. " + explanation, missing: [explanation] },
      { scenario: "label inside a longer introduction", posted: ["This week. " + labelledPolicy],
        final: permission, summary: "This week. " + labelledPolicy + " " + legal, missing: [legal] },
      { scenario: "label with no previous comment", posted: [],
        final: permission, summary: labelledPolicy + " " + legal, missing: [labelledPolicy + " " + legal] },
      { scenario: "label prompt and closing explanation omit saved answer", posted: [budgetPair, policy],
        final: share, summary: policy + " " + legal, missing: [legal] },
      { scenario: "label only the policy changed after the answer", posted: [labelledPolicy + " Then sign."],
        final: share, summary: changedPolicy + " Then sign.", missing: [changedPolicy + " Then sign."] },
      { scenario: "label reference after its answer", posted: [budgetPair, policy],
        final: permission, summary: legal, missing: [legal] },
      { scenario: "label explanatory follow-up", posted: [budgetPair, "That is because the budget needs review."],
        final: permission, summary: legal, missing: [legal] },
      { scenario: "label reference with a new subject", posted: [budgetPair, "Draft: " + policy],
        final: permission, summary: legal, missing: [permission + "\n\n" + legal] },
      { scenario: "label new heading with its own short answer", posted: [budgetPair, "Draft:"],
        final: permission, summary: legal, missing: [permission + "\n\n" + legal] },
      { scenario: "label ending in a new question", posted: [labelledPolicy],
        final: permission, summary: policyReply + " " + question, missing: [question] },
      { scenario: "label recapped without a final", posted: [labelledPolicy],
        final: "", summary: policyReply + " " + explanation, missing: [explanation] },
      { scenario: "label final is only the question", posted: [labelledPolicy],
        final: share, summary: policyReply + " " + explanation, missing: [explanation] },
      { scenario: "label closing is only the new detail", posted: [labelledPolicy],
        final: permission, summary: explanation, missing: [explanation] },
      { scenario: "label split at answer", posted: ["Budget: " + permission, policy],
        final: share, summary: "No. " + policy + " " + explanation, missing: [explanation] },
      { scenario: "label split at explanation", posted: [permission, policy],
        final: permission, summary: policy + " " + explanation, missing: [explanation] },
      { scenario: "label correct destination in separate detail", posted: ["Budget: " + permission, policy],
        final: permission, summary: permission + " " + changedPolicy, missing: [changedPolicy] },
      { scenario: "label correction keeps following instruction", posted: [labelledPolicy + " Then sign."],
        final: permission, summary: permission + " " + changedPolicy + " Then sign.", missing: [changedPolicy + " Then sign."] },
      { scenario: "label after a different subject is not an extension", posted: ["Draft: " + permission + " Budget:"],
        final: permission, summary: policyReply, missing: [permission + "\n\n" + policy] },
      { scenario: "label heading still starts a new subject without a final",
        posted: ["Draft: " + permission + " Budget:"], final: "", summary: permission, missing: [permission] },
      { scenario: "label same short final and closing after longer answer",
        posted: [labelledPolicy], final: permission, summary: permission, missing: [] },
      { scenario: "label with a second subject after a paragraph", posted: [labelledPolicy, "Here is the draft."],
        final: permission, summary: policyReply, missing: [permission + "\n\n" + policy] },
      ...["https://example.test/other", "https://example.test#two", 'https://example.test "new"'].map<typeof exchanges[number]>(target => {
        const changed = linkedPrompt.replace("https://example.test", target);
        return { scenario: "label retains the new prompt link " + target,
          posted: ["Budget: " + linkedPrompt + " " + explanation], final: changed, summary: changed + " " + explanation,
          missing: [changed + "\n\n" + explanation] };
      }),
      { scenario: "label equivalent punctuation inside links",
        posted: ["Budget: May I share [it](https://example.test)? [No.](https://example.test) " + explanation],
        final: "May I share [it?](https://example.test) [No](https://example.test).",
        summary: "May I share [it?](https://example.test) [No](https://example.test). " + explanation, missing: [] },
      { scenario: "label alone restated in the final", posted: [outside + " " + share],
        final: inside, summary: explained, missing: ["No. " + explanation] },
      { scenario: "label leaves the backslash with the omitted break", posted: [outside],
        final: inside + "\\\n" + permission, summary: explained, missing: [permission + "\n\n" + explanation] },
      { scenario: "label preserves a new hard break as written", posted: [fullDraft],
        final: "- " + inside + "  \n  " + permission, summary: explained,
        missing: ["- " + inside + "  \n  " + permission + "\n\n" + explanation] },
      { scenario: "label moved with a different destination", posted: [outside + " " + explained],
        final: "[Budget:](https://example.test/other) " + permission, summary: explained,
        missing: ["[Budget:](https://example.test/other) " + permission + "\n\n" + explanation] },
      { scenario: "label keeps the new link destination", posted: ["[Budget](https://example.test/one): " + explained],
        final: "[Budget](https://example.test/two): " + permission, summary: explained,
        missing: ["[Budget](https://example.test/two): " + permission + "\n\n" + explanation] },
      { scenario: "label and question both bold", posted: ["Draft: " + explained, "**Budget: " + share + "**"],
        final: permission, summary: explained, missing: ["No.\n\n" + explanation] },
      { scenario: "label and short exchange both bold", posted: ["Draft: " + explained, "**Budget: " + permission + "**"],
        final: permission, summary: explained, missing: [explanation] },
      { scenario: "label and complete exchange both bold", posted: ["Draft: " + explained, "**Budget: " + explained + "**"],
        final: permission, summary: explained, missing: [] },
      { scenario: "labelled emphasis around an unfinished answer", posted: ["Draft: " + explained, "**Budget:** " + share],
        final: "**Budget: " + permission + "**", summary: explained, missing: ["**No.**\n\n" + explanation] },
      { scenario: "labelled emphasis around only the missing explanation", posted: ["Draft: " + explained, "Budget: " + permission],
        final: "**Budget: " + explained + "**", summary: explained, missing: ["**" + explanation + "**"] },
      { scenario: "label in new closing preserves source", posted: ["Draft: " + explained],
        final: "**Budget:** " + permission, summary: explained, missing: ["**Budget:** " + permission + "\n\n" + explanation] },
      { scenario: "a repeat of the last complete answer before an attachment", posted: [fullDraft, "The chart is attached."],
        final: explained, summary: explained, missing: [] },
      { scenario: "the final and closing field overlap across the last question", posted: [fullDraft, budgetQuestion],
        final: budgetReply + " " + explanation, summary: explained, missing: ["No. " + explanation] },
      { scenario: "complete an answer across three posts", posted: [fullDraft, budgetIntro, share, "No."],
        final: explanation, summary: budgetIntro + " " + explained, missing: [explanation] },
      { scenario: "a correction cannot reuse an older answer", posted: [fullDraft, budgetQuestion + " Yes."],
        final: permission, summary: explained, missing: [permission + "\n\n" + explanation] },
      { scenario: "a new subject before an attachment", posted: [fullDraft, budgetIntro, "The chart is attached."],
        final: explained, summary: explained, missing: [explained] },
      { scenario: "extend a second explanation across both fields", posted: [fullDraft + " Keep it private.", budgetReply + " " + explanation],
        final: "No. " + explanation, summary: explained + " Keep it private.", missing: ["Keep it private."] },
      { scenario: "different questions with the same full reply", posted: [], final: namedDraft,
        summary: blockedBudget, missing: [namedDraft + "\n\n" + blockedBudget] },
      { scenario: "distinct question with its full answer in the closing", posted: [namedDraft],
        final: namedBudget, summary: "No. " + explanation, missing: [namedBudget + "\n\nNo. " + explanation] },
      { scenario: "new question with only the explanation left to deliver", posted: [namedDraft],
        final: namedBudget + " No.", summary: explanation, missing: [namedBudget + " No.\n\n" + explanation] },
      { scenario: "only an explanation missing after an explicit post", posted: [draftReply + " " + explanation, budgetReply],
        final: budgetReply, summary: explanation, missing: [explanation] },
      { scenario: "answer in three earlier comments belongs to the earlier question",
        posted: ["May I share the draft?", "No.", explanation, namedBudget],
        final: "No. " + explanation, summary: "No.", missing: ["No. " + explanation] },
      { scenario: "answer and explanation in separate fields", posted: [namedDraft, namedBudget],
        final: "No.", summary: explanation, missing: ["No.\n\n" + explanation] },
      { scenario: "unanswered question with a new subject", posted: [draftQuestion],
        final: budgetIntro, summary: share, missing: [budgetIntro + "\n\n" + share] },
      { scenario: "unanswered question with a posted new subject", posted: [draftQuestion, budgetIntro],
        final: budgetIntro, summary: share, missing: [share] },
      { scenario: "two unanswered questions already saved together", posted: [draftQuestion + " " + budgetQuestion],
        final: draftQuestion + " " + budgetIntro, summary: share, missing: [] },
      { scenario: "two short subject labels", posted: ["Draft. " + share, "Budget."],
        final: "Budget.", summary: share, missing: [share] },
      { scenario: "replay a closing question after a split report", posted: [note, answer + "\n\n" + question],
        final: answer + "\n\n" + note + "\n\n" + question, summary: note, missing: [] },
      { scenario: "reply already written after an inline recap", posted: [question, answer],
        final: answer + " " + question, summary: question, missing: [] },
      { scenario: "repeat the same full answer under a different subject", posted: splitDraft,
        final: explained, summary: explained, missing: [explained] },
      { scenario: "same answer saved already under both subjects", posted: [...splitDraft, explained],
        final: explained, summary: explained, missing: [] },
      { scenario: "same prompt with different explanation already on record", posted: [namedDraft, blockedBudget],
        final: namedBudget, summary: "No. " + explanation, missing: [] },
      { scenario: "qualifier in the closing with the new question", posted: [qualifiedDraft],
        final: budgetIntro, summary: "Confidential. " + permission, missing: [budgetIntro + "\n\nConfidential. " + permission] },
      { scenario: "qualifier after a newly posted subject", posted: [qualifiedDraft, budgetIntro],
        final: "", summary: "Confidential. " + permission, missing: ["Confidential. " + permission] },
      { scenario: "answer continuing the prior prompt before the new subject", posted: [draftQuestion],
        final: "No. " + budgetQuestion, summary: "No.", missing: ["No. " + budgetQuestion + "\n\nNo."] },
      { scenario: "explanations on both subjects", posted: [], final: draftReply + " " + explanation,
        summary: budgetReply + " " + explanation, missing: [draftReply + " " + explanation + "\n\n" + budgetReply + " " + explanation] },
      { scenario: "answer with its explanation in the closing field", posted: [draftReply + " " + explanation],
        final: budgetQuestion, summary: "No. " + explanation, missing: [budgetQuestion + "\n\nNo. " + explanation] },
      { scenario: "closing explanation continues a distinct answer", posted: [draftReply + " " + explanation],
        final: budgetReply, summary: explanation, missing: [budgetReply + "\n\n" + explanation] },
      { scenario: "final repeats just the question from a saved response", posted: [...split, note],
        final: share, summary: explained, missing: [] },
      { scenario: "question from a longer restated answer", posted: [draftReply + " " + explanation],
        final: share, summary: draftReply + " " + explanation, missing: [] },
      { scenario: "new qualifier does not change the earlier subject on replay", posted: [qualifiedDraft, budgetIntro, "Confidential. " + permission],
        final: budgetIntro, summary: "Confidential. " + permission, missing: [] },
      { scenario: "long response keeps a bounded recent window", posted: Array.from({ length: 9 }, (_, i) => "Update " + i + "."),
        final: answer, summary: question, missing: [answer + "\n\n" + question] },
      { scenario: "echoed answer before a new subject", posted: [draftQuestion, "No."],
        final: "No.\n\n" + budgetIntro, summary: permission, missing: [budgetIntro + "\n\n" + permission] },
      { scenario: "echoed inline answer before a new subject", posted: [draftReply],
        final: "No.\n\n" + budgetIntro, summary: permission, missing: [budgetIntro + "\n\n" + permission] },
      { scenario: "echoed answer followed by a question only", posted: [draftQuestion, "No."],
        final: "No.\n\n" + budgetIntro, summary: share, missing: [budgetIntro + "\n\n" + share] },
      { scenario: "prior answer is not independent report content", posted: ["Is the draft public? Not yet.", share],
        final: "Not yet.", summary: share, missing: ["Not yet."] },
      { scenario: "longer earlier reply under a different question", posted: ["Is the draft public? It still needs review.", share],
        final: explanation, summary: share, missing: [explanation] },
      { scenario: "separate topics share a qualifier", posted: ["This is the draft. Confidential.", share, "No.", budgetIntro + " Confidential."],
        final: permission, summary: "No.", missing: [permission] },
      { scenario: "same answer and explanation for a different topic", posted: ["This is the draft.", ...split, budgetIntro],
        final: explained, summary: "No.", missing: [explained] },
      { scenario: "different topic in a single stored reply", posted: ["This is the draft. " + explained, budgetIntro],
        final: explained, summary: "No.", missing: [explained] },
      { scenario: "an independent final before a recap", posted: [...split, note],
        final: "The invoice is attached.", summary: explained, missing: ["The invoice is attached."] },
      { scenario: "a partial last row with additional closing text", posted: [share, "No.", explanation + "\n\n" + note],
        final: note, summary: explained + " " + question, missing: [question] },
      ...partitions.map((posted, i) => ({ scenario: "prior exchange with separate final detail " + i, posted,
        final: note, summary: explained, missing: [] })),
      ...partitions.map((posted, i) => ({ scenario: "repeated exchange ending before a detail " + i, posted,
        final: explained, summary: explained, missing: [] })),
      { scenario: "split subject not covered by an earlier reply", posted: ["This is the draft.", share, "No.", budgetIntro],
        final: permission, summary: "No.", missing: [permission] },
      { scenario: "reply already saved with an explanation in its own post", posted: [publicAnswer, share + " No.", explanation],
        final: share + "\n\nNo.", summary: "No. " + explanation, missing: [] },
      { scenario: "copy of older split reply with additional closing", posted: [...split, note],
        final: explanation, summary: explained + " " + question, missing: [question] },
      { scenario: "new subject following the first exchange on the same line", posted: [],
        final: draftReply + " " + budgetIntro, summary: permission,
        missing: [draftReply + " " + budgetIntro + "\n\n" + permission] },
      { scenario: "two-word answer with another question in a new paragraph", posted: ["Not yet."],
        final: share + "\n\nNot yet.", summary: "Not yet.\n\n" + question,
        missing: [share + "\n\nNot yet.\n\n" + question] },
      { scenario: "answer is the entire closing after a blank line", posted: ["Not yet."],
        final: share + "\n\nNot yet.", summary: "Not yet.", missing: [share + "\n\nNot yet."] },
      { scenario: "longer answer with closing in another paragraph", posted: ["I still need permission."],
        final: share + "\n\nI still need permission.", summary: "I still need permission.\n\n" + question,
        missing: [share + "\n\nI still need permission.\n\n" + question] },
      { scenario: "final repeats a split exchange before a new question", posted: [...split, note], final: explained,
        summary: question, missing: [question] },
      { scenario: "closing restates a split exchange and adds a question", posted: split, final: explanation,
        summary: explained + " " + question, missing: [question] },
      { scenario: "presentation saved before its receipt", posted: [publicAnswer, share + "\n\nNo.\n\n" + explanation],
        final: share + "\n\nNo.", summary: "No. " + explanation, missing: [] },
      { scenario: "separate report before a steered answer", posted: [question, "I started on it.", answer + " " + note],
        final: answer + " " + note, summary: question, missing: [] },
      { scenario: "new subject after the answer in the final", posted: [], final: withBudget, summary: permission,
        missing: [withBudget + "\n\n" + permission] },
      { scenario: "new subject after the answer in a comment", posted: [withBudget], final: share, summary: "No.",
        missing: [share + "\n\nNo."] },
      { scenario: "new subject after a longer answer", posted: [draftReply + " It is private.\n\n" + budgetIntro],
        final: share, summary: "No.", missing: [share + "\n\nNo."] },
      { scenario: "new subject and shared qualifier after an answer", posted: [withBudget], final: "Confidential.",
        summary: permission, missing: ["Confidential.\n\n" + permission] },
      { scenario: "second subject answered before recovery", posted: [withBudget, permission],
        final: share, summary: "No.", missing: [] },
      { scenario: "two-word answer after a blank line", posted: ["Not yet."], final: share + "\n\nNot yet.",
        summary: "Not yet. " + question, missing: [share + "\n\nNot yet.\n\n" + question] },
      { scenario: "longer answer after a blank line", posted: ["It needs another review."],
        final: share + "\n\nIt needs another review.", summary: "It needs another review. " + question,
        missing: [share + "\n\nIt needs another review.\n\n" + question] },
      { scenario: "whole closing repeats three separate comments", posted: split, final: explanation,
        summary: explained, missing: [] },
      { scenario: "whole closing repeats three comments before a note", posted: [...split, note], final: explanation,
        summary: explained, missing: [] },
      { scenario: "identical fields repeat a split exchange before a note", posted: [...split, note], final: explained,
        summary: explained, missing: [] },
      { scenario: "summary only repeats an earlier split exchange", posted: [...split, note], final: "",
        summary: explained, missing: [] },
      { scenario: "split exchange amid unrelated comments", posted: [answer, permission, explanation, note],
        final: explained, summary: explained, missing: [] },
      { scenario: "new subject after a split answer is not a copy", posted: [...split, budgetIntro],
        final: budgetIntro, summary: permission, missing: [permission] },
      { scenario: "a new answer is not an earlier complete copy", posted: [...split, note],
        final: share + " Yes.", summary: share + " Yes.", missing: [share + " Yes."] },
      { scenario: "same complete reply before a later note", posted: [explained, note], final: explained,
        summary: explained, missing: [] },
      { scenario: "same complete reply across comments", posted: [share, "No.", "It still needs review."],
        final: explained, summary: explained, missing: [] },
      { scenario: "explanation in a separate comment", posted: [permission, "It still needs review."],
        final: explained, summary: explained, missing: [] },
      { scenario: "same reply with different paragraph layout", posted: [explained],
        final: share + "\n\nNo.\n\nIt still needs review.", summary: explained, missing: [] },
      { scenario: "quote and plain copies in the same turn", posted: [], final: "> " + explained,
        summary: explained, missing: ["> " + explained] },
      { scenario: "new subject with the same qualifier and affirmative", posted: [draftReply, budgetIntro],
        final: share, summary: "Yes.", missing: [share + "\n\nYes."] },
      { scenario: "identical question with explanation", posted: [], final: explained, summary: explained,
        missing: [explained] },
      { scenario: "identical saved exchange", posted: [explained], final: explained, summary: explained, missing: [] },
      { scenario: "saved exchange with new closing", posted: [explained], final: explained, summary: question,
        missing: [question] },
      { scenario: "unbound value before blank-line reply with new question", posted: ["No."],
        final: share + "\n\nNo.", summary: "No. " + question, missing: [share + "\n\nNo.\n\n" + question] },
      { scenario: "affirmative before blank-line reply with new question", posted: ["Yes."],
        final: share + "\n\nYes.", summary: "Yes. " + question, missing: [share + "\n\nYes.\n\n" + question] },
      { scenario: "new question after an answered prompt", posted: [permission],
        final: "This is the budget.", summary: share, missing: [budgetIntro + "\n\n" + share] },
      { scenario: "different subject above a quote", posted: ["> " + share, "No."],
        final: budgetIntro + "\n\n> " + share, summary: "No.", missing: [budgetIntro + "\n\n> " + share + "\n\nNo."] },
      { scenario: "new introduction and shared qualifier in different fields",
        posted: ["This is the draft. Confidential. " + permission, budgetIntro],
        final: "Confidential.", summary: permission, missing: ["Confidential.\n\n" + permission] },
      { scenario: "a new subject can also have a shared qualifier and a new answer",
        posted: ["This is the draft. Confidential. " + permission, budgetIntro],
        final: "Confidential.", summary: share + " Yes.", missing: ["Confidential.\n\n" + share + " Yes."] },
      { scenario: "plain restatement of quoted prompt", posted: [draft, "No."],
        final: draftQuestion, summary: "No.", missing: [] },
      { scenario: "quoted restatement of plain prompt", posted: [draftQuestion, "No."],
        final: draft, summary: "No.", missing: [] },
      { scenario: "same prompt after earlier explanation", posted: [explained],
        final: share, summary: "No.", missing: [] },
      { scenario: "two-sentence answer before its repeated closing question", posted: [question],
        final: answer + " " + note, summary: question, missing: [answer + " " + note] },
      { scenario: "identical final with part posted", posted: [share],
        final: explained, summary: explained, missing: ["No. It still needs review."] },
      { scenario: "subject alone in final introduces the closing exchange", posted: [draftReply],
        final: "This is the budget.", summary: permission, missing: ["This is the budget.\n\n" + permission] },
      { scenario: "quoted first exchange and plain new subject", posted: [draft, "No."],
        final: budgetQuestion, summary: "No.", missing: [budgetQuestion + "\n\nNo."] },
      { scenario: "first subject in a separate comment", posted: ["This is the draft.", share, "No."],
        final: budgetQuestion, summary: "No.", missing: [budgetQuestion + "\n\nNo."] },
      { scenario: "new subject posted before final", posted: [draftReply, "This is the budget."],
        final: share, summary: "No.", missing: [share + "\n\nNo."] },
      { scenario: "already saved split subjects on replay", posted: [draftReply, "This is the budget.", share + " No."],
        final: budgetQuestion, summary: "No.", missing: [] },
      { scenario: "same exchange for a new subject", posted: [], final: draftReply, summary: budgetReply,
        missing: [draftReply + "\n\n" + budgetReply] },
      { scenario: "second subject in both fields", posted: [draftReply], final: budgetReply, summary: budgetReply,
        missing: [budgetReply] },
      { scenario: "first subject and reply posted separately", posted: [draftQuestion, "No."],
        final: budgetQuestion, summary: "No.", missing: [budgetQuestion + "\n\nNo."] },
      { scenario: "same trailing detail under different subjects", posted: ["Draft. Confidential. " + permission],
        final: "Budget. Confidential. " + permission, summary: "No.", missing: ["Budget. Confidential. " + permission] },
      { scenario: "same subject is a recap", posted: [draftReply], final: draftReply, summary: permission, missing: [] },
      { scenario: "second subject already saved", posted: [draftReply, budgetReply], final: draftReply,
        summary: budgetReply, missing: [] },
      { scenario: "new subject after an unanswered question", posted: [draftQuestion],
        final: budgetQuestion, summary: "No.", missing: [budgetQuestion + "\n\nNo."] },
      { scenario: "blank line before answer", posted: [publicAnswer], final: share + "\n\nNo.",
        summary: "No.", missing: [share + "\n\nNo."] },
      { scenario: "blank line before affirmative", posted: ["Is the draft public? Yes."], final: share + "\n\nYes.",
        summary: "Yes.", missing: [share + "\n\nYes."] },
      { scenario: "blank line and extra closing question", posted: [publicAnswer], final: share + "\n\nNo.",
        summary: "No. " + question, missing: [share + "\n\nNo.\n\n" + question] },
      { scenario: "unbound value before a blank-line answer", posted: ["No."], final: share + "\n\nNo.",
        summary: "No.", missing: [share + "\n\nNo."] },
      { scenario: "receipt after the answer was already saved", posted: ["No. It still needs review.", "> " + share, "No."],
        final: "No.", summary: share, missing: [] },
      { scenario: "bare summary of posted quote", posted: ["No.", "> " + share], final: "No.",
        summary: share, missing: ["No."] },
      { scenario: "recap above quoted question", posted: [note], final: note + "\n\n> " + question,
        summary: note, missing: ["> " + question] },
      { scenario: "recap in final above quoted question", posted: [], final: note + "\n\n> " + question,
        summary: note, missing: [note + "\n\n> " + question] },
      { scenario: "separate subjects with the same question", posted: [draft, "No.", budget],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "answer to the second subject was saved", posted: [draft, "No.", budget, "No."],
        final: "", summary: "No.", missing: [] },
      { scenario: "quoted paragraphs with the same last sentence",
        posted: ["> The draft:\n>\n> " + share, "No.", "> The budget:\n>\n> " + share],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "two plain posts with the same last question",
        posted: ["This is the draft. " + share, "No.", "This is the budget. " + share],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "closing question above a divider", posted: ["No.", "> " + share + "\n\n---"],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "plain closing question above a divider", posted: ["No.", share + "\n\n---"],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "posted paragraph in closing recap", posted: [note], final: note + "\n\n" + question,
        summary: note, missing: [question] },
      { scenario: "posted list in closing recap", posted: [bullets], final: bullets + "\n\n" + question,
        summary: bullets, missing: [question] },
      { scenario: "recap without earlier comment", posted: [], final: note + "\n\n" + question,
        summary: note, missing: [note + "\n\n" + question] },
      { scenario: "recap in a longer final", posted: [note], final: answer + "\n\n" + note + "\n\n" + question,
        summary: note, missing: [answer + "\n\n" + question] },
      { scenario: "recap after list title", posted: [bullets], final: "What changed?\n" + bullets,
        summary: bullets + "\n\n" + question, missing: ["What changed?\n\n" + question] },
      { scenario: "recap after question heading", posted: [note], final: "Where is it?\n\n" + note,
        summary: note + "\n\n" + question, missing: ["Where is it?\n\n" + question] },
      { scenario: "posted question answered in both fields", posted: ["> " + share],
        final: "No.", summary: permission, missing: ["No."] },
      { scenario: "answer and plain question restate a qualified post", posted: [answer, question + " (A4)"],
        final: answer, summary: question, missing: [] },
      { scenario: "answer at the beginning of an earlier post", posted: ["No. It still needs review.", "> " + share],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "unbound post cannot answer a later question", posted: ["No.", "> " + share],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "standalone final after an unbound post", posted: ["No.", "> " + share],
        final: "No.", summary: "No.", missing: ["No."] },
      { scenario: "answer before a quote in one post", posted: ["No.\n\n> " + share], final: "",
        summary: "No.", missing: ["No."] },
      { scenario: "plain question after an unbound reply", posted: ["Yes.", share],
        final: "", summary: "Yes.", missing: ["Yes."] },
      { scenario: "closing repeats the answer after the quote", posted: ["No. It still needs review.", "> " + share, "No."],
        final: "", summary: "No.", missing: [] },
      { scenario: "separate earlier report ending", posted: [note], final: answer + "\n\n" + note,
        summary: note + "\n\n" + question, missing: [answer + "\n\n" + question] },
      { scenario: "replayed split report", posted: [note, answer + "\n\n" + question], final: answer + "\n\n" + note,
        summary: note + "\n\n" + question, missing: [] },
      { scenario: "separate earlier list", posted: [bullets], final: report, summary: bullets + "\n\n" + question,
        missing: ["The report is ready:\n\n" + question] },
      { scenario: "middle paragraph was posted", posted: [note], final: answer + "\n\n" + note + "\n\n" + question,
        missing: [answer + "\n\n" + question] },
      { scenario: "earlier answer between two new paragraphs", posted: ["No."], final: answer + "\n\n" + share + " No.",
        summary: question, missing: [answer + "\n\n" + share + " No.\n\n" + question] },
      { scenario: "extend list at the join", posted: [], final: report,
        summary: bullets + "\n- Revenue doubled.\n\n" + question, missing: [report + "\n- Revenue doubled.\n\n" + question] },
      { scenario: "extend numbered list with nested items", posted: [], final: "Results:\n1. Chart\n   - Weekly\n2. Map",
        summary: "1. Chart\n   - Weekly\n2. Map\n3. Table", missing: ["Results:\n1. Chart\n   - Weekly\n2. Map\n3. Table"] },
      { scenario: "extend a posted list", posted: [report], final: report,
        summary: bullets + "\n- Revenue doubled.\n\n" + question, missing: ["- Revenue doubled.\n\n" + question] },
      { scenario: "quoted question after an answer", posted: [], final: publicAnswer + "\n\n> " + share,
        summary: "No.", missing: [publicAnswer + "\n\n> " + share + "\n\nNo."] },
      { scenario: "closing answer to a posted quote", posted: [publicAnswer, "> " + share],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "answer to a nested formatted quote", posted: [publicAnswer, "> > **" + share + "**"],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "already answered quote", posted: [publicAnswer, "> " + share, "No."],
        final: "> " + share, summary: "No.", missing: [] },
      { scenario: "answer to a list question", posted: [publicAnswer, "- " + share],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "quoted code is not a question", posted: [">     " + question], final: "", missing: [question] },
      { scenario: "list overlaps the closing", posted: [], final: report, summary: bullets + "\n\n" + question,
        missing: [report + "\n\n" + question] },
      { scenario: "posted report overlaps summary", posted: [report], final: "", summary: bullets + "\n\n" + question,
        missing: [question] },
      { scenario: "extension of closing paragraph", posted: [], final: report + "\n\n" + paragraph,
        summary: paragraph + " Or a spreadsheet?", missing: [report + "\n\n" + paragraph + "\n\nOr a spreadsheet?"] },
      { scenario: "plain paragraph overlap", posted: [answer + " " + paragraph], final: "",
        summary: paragraph + " Or a spreadsheet?", missing: ["Or a spreadsheet?"] },
      { scenario: "replay reuses extension", posted: [report + "\n\n" + paragraph + "\n\nOr a spreadsheet?"],
        final: report + "\n\n" + paragraph, summary: paragraph + " Or a spreadsheet?", missing: [] },
      { scenario: "multiple overlapping blocks", posted: [], final: report + "\n\n" + note,
        summary: bullets + "\n\n" + note + "\n\n" + question, missing: [report + "\n\n" + note + "\n\n" + question] },
      { scenario: "question at join", posted: [], final: publicAnswer + " " + share, summary: permission,
        missing: [publicAnswer + " " + share + "\n\nNo."] },
      { scenario: "first answer in earlier post", posted: [publicAnswer], final: share, summary: permission,
        missing: [share + "\n\nNo."] },
      { scenario: "standalone answer belongs to second question", posted: [publicAnswer], final: share, summary: "No.",
        missing: [share + "\n\nNo."] },
      { scenario: "standalone summary answers the last post", posted: [publicAnswer, share],
        final: "", summary: "No.", missing: ["No."] },
      { scenario: "standalone final answers the last post", posted: ["Is the draft public?", "No.", share],
        final: "No.", summary: "No.", missing: ["No."] },
      { scenario: "identical short answers to separate posts", posted: ["Is the draft public?", "No.", share],
        final: share, summary: permission, missing: ["No."] },
      { scenario: "answer already follows its own question", posted: [publicAnswer, share, "No."],
        final: share, summary: permission, missing: [] },
      { scenario: "list with closing paragraph", posted: [], final: report + "\n\n" + question,
        missing: [report + "\n\n" + question] },
      { scenario: "list repeated in closing", posted: [], final: report, summary: report + "\n\n" + question,
        missing: [report + "\n\n" + question] },
      { scenario: "list already saved", posted: [report], final: report, summary: report + "\n\n" + question,
        missing: [question] },
      { scenario: "blank lines inside fenced code", posted: [], final: fenced, summary: fenced + "\n\n" + question,
        missing: [fenced + "\n\n" + question] },
      { scenario: "question is not answered by an example", posted: [], final: "\x60\x60\x60\nSend a PDF?\n\x60\x60\x60",
        missing: ["\x60\x60\x60\nSend a PDF?\n\x60\x60\x60\n\n" + question] },
      { scenario: "live reply committed before recovery", posted: ["Is this public? No.\n\nMay I share it? No."],
        final: "Is this public? No.", summary: "May I share it? No.", missing: [] },
      { scenario: "complete closing after introductory text", posted: [note + "\n\nIs this public? No.\n\nMay I share it? No."],
        final: "Is this public? No.", summary: "May I share it? No.", missing: [] },
      { scenario: "split over two earlier posts", posted: [answer, note + "\n\n" + question], final: answer + " " + note, missing: [] },
      { scenario: "multi-sentence answer already inline", posted: [answer + " " + note + " " + question],
        final: answer + " " + note, missing: [] },
      { scenario: "multi-sentence answer posted before question", posted: [answer + " " + note],
        final: answer + " " + note + " " + question, missing: [question] },
      { scenario: "soft-wrapped negation", posted: ["No"], final: "No\nchanges needed.", summary: "No", missing: ["No\nchanges needed."] },
      { scenario: "answers belong to their questions", posted: [], final: "Is this public? No.", summary: "May I share it? No.",
        missing: ["Is this public? No.\n\nMay I share it? No."] },
      { scenario: "older answer to a different question", posted: ["Is this public? No."], final: "Is this public? No.",
        summary: "May I share it? No.", missing: ["May I share it? No."] },
      { scenario: "title and surname", posted: [], final: "Reviewed by Dr. Smith.", summary: "Send it to Dr. Smith.",
        missing: ["Reviewed by Dr. Smith.\n\nSend it to Dr. Smith."] },
      { scenario: "markdown question already shown", posted: [answer + " **Send a PDF?** " + note], summary: "**Send a PDF?**", missing: [] },
      { scenario: "same question, different answers", posted: [], final: "Ready? No.", summary: "Ready? Yes.",
        missing: ["Ready? No.\n\nReady? Yes."] },
      { scenario: "plain after bold", posted: [answer + " **Send a PDF?** " + note], missing: [] },
      { scenario: "question with context", posted: [answer + " " + question + " (A4)"], missing: [] },
      { scenario: "numbered lists", posted: [], final: "1. Check labels.\n2. Export.", summary: "1. Send a PDF?\n2. Add a chart?",
        missing: ["1. Check labels.\n2. Export.\n\n1. Send a PDF?\n2. Add a chart?"] },
      { scenario: "summary includes unphased answer", posted: [], channel: "unknown" as const,
        summary: answer + " " + question, missing: [answer + " " + question] },
      { scenario: "stored unphased answer", posted: [answer], channel: "unknown" as const, missing: [question] },
      { scenario: "question already inline", posted: [answer + " " + question], final: "", missing: [] },
      { scenario: "answer inline with note", posted: [answer + " " + note], missing: [question] },
      { scenario: "question first", posted: [question + " " + note], final: "", missing: [] },
      { scenario: "three statements", posted: [answer + " " + question + " " + note], missing: [] },
      { scenario: "overlap", posted: [answer], final: answer + " " + question, summary: question + "\n\n" + note,
        missing: [question + "\n\n" + note] },
      { scenario: "overlap without a post", posted: [], final: answer + " " + question, summary: question + "\n\n" + note,
        missing: [answer + " " + question + "\n\n" + note] },
      { scenario: "don't drop a negation", posted: ["No"], final: "No changes needed.", summary: "No", missing: ["No changes needed."] },
      { scenario: "don't remove a word in the middle", posted: ["not"], final: "Do not send it.", summary: "not", missing: ["Do not send it."] },
      { scenario: "comment without a final", posted: [answer], final: "", missing: [question] },
      { scenario: "summary only", posted: [], final: "", missing: [question] },
      { scenario: "summary already posted", posted: [question, note], final: "", missing: [] },
      { scenario: "answer in summary without a final", posted: [answer], final: "", summary: answer + " " + question, missing: [question] },
      { scenario: "same joined text", posted: [answer], final: answer + " " + question, summary: answer + " " + question, missing: [question] },
      { scenario: "both then same joined text", posted: [answer, question], final: answer + " " + question, summary: answer + " " + question, missing: [] },
      { scenario: "different layout", posted: [answer, question], final: answer + " " + question, summary: answer + "\n\n" + question, missing: [] },
      { scenario: "inline above note", posted: [answer + " " + question + "\n\n" + note], missing: [] },
      { scenario: "both then inline", posted: [answer, question], final: answer + " " + question, missing: [] },
      { scenario: "already inline", posted: [answer + " " + question], missing: [] },
      { scenario: "answer then inline", posted: [answer], final: answer + " " + question, missing: [question] },
      { scenario: "question then inline", posted: [question], final: answer + " " + question, missing: [answer] },
      { scenario: "answer in summary", posted: [], summary: answer + "\n\n" + question, missing: [answer + "\n\n" + question] },
      { scenario: "plain", posted: [], missing: [answer + "\n\n" + question] },
      { scenario: "same", posted: [], summary: answer, missing: [answer] },
      { scenario: "masked", posted: [], summary: question + " TOKEN=ab", missing: [answer + "\n\n" + question + " TOKEN=***REDACTED***"] },
      { scenario: "answer posted", posted: [answer], missing: [question] },
      { scenario: "answer before note", posted: [answer, note], missing: [question] },
      { scenario: "both posted separately", posted: [answer, question], missing: [] },
      { scenario: "only question posted", posted: [question], missing: [answer] },
      { scenario: "same after note", posted: [note], summary: answer, missing: [answer] },
      { scenario: "inline question", posted: [note], final: answer + " " + question, missing: [answer + " " + question] },
      { scenario: "partial word is not the summary", posted: [], final: "Order 142", summary: "42", missing: ["Order 142\n\n42"] },
    ])(`recovers a reply once beside the ${when} card: $scenario`, async ({ scenario, final, summary, posted, missing, channel }) => {
      const replies = await boardAnswer(final ?? answer, async ({ issueId, runId }) => {
        const sourceRunId = when === "own" ? runId : randomUUID();
        if (when === "prior") {
          await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, status: "succeeded",
            createdAt: new Date(Date.now() - 120_000) });
          await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));
        }
        await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId, createdByAgentId: agentId,
          status: "pending", kind: "ask_user_questions", title: "Report title", continuationPolicy: "wake_assignee",
          payload: { version: 1, questions: [{ id: "title", prompt: "Which title?", selectionMode: "single",
            required: true, options: [{ id: "short", label: "Short" }, { id: "long", label: "Long" }] }] } });
        for (const body of posted) await issueService(db).addComment(issueId, body, { agentId, runId });
      }, summary ?? question, true, channel);
      expect(replies.map(row => row.body)).toEqual([...posted, ...missing]);
      const last = replies.at(-1);
      if (last && replies.length > 4) {
        const recent = await issueService(db).listRecentCommentWindow({ companyId, id: last.issueId });
        const visible = recent.comments.filter(row => row.createdByRunId === last.createdByRunId);
        expect(visible.map(row => row.id)).toEqual(replies.slice(-7).reverse().map(row => row.id));
        expect(recent.latestCommentId).toBe(last.id);
        expect(recent.hasMore).toBe(replies.length > 7);
      }
      if (last && (missing.length || last.body === "No." || scenario.startsWith("label "))) {
        const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, last.createdByRunId!));
        expect(run?.result?.presentationDecision).toMatchObject({ commentId: last.id });
      }
    }, 120_000);
  }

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
