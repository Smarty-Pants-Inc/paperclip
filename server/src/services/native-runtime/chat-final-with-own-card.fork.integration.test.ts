import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { nativeSha256 } from "./canonical.js";
import { releaseUncoveredSteeredWakes } from "../steered-wake-release.js";
import { conversationOwedInputs } from "../conversation-owed-input.js";
import { settleReportedChatCompletions } from "../chat-completion-delivery.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A chat run answers the person in prose, and in the same turn makes its own approval card or ends "yielded". What the person reads in the chat is what these cases pin down (real
// PostgreSQL, the real finalizer and chat-response recovery). The control case shows the same run with no card and a finished turn: its final text IS saved to the chat.
suite("the final text of a chat run that makes its own card or ends yielded", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-final-own-card-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await temporary?.cleanup(); });
  afterEach(() => { vi.unstubAllEnvs(); });

  const FINAL = "I looked at both projects. The billing one owns this: I made a card to confirm the move, and I am waiting for your answer on it.";

  // What a real Pi chat turn records when the model writes, makes its card, and is parked at the card: the prose is a COMMENTARY item (channel progress), there is no final item,
  // and the run's result is the server's own governed wait (yielded, turn completed).
  const COMMENTARY = "I checked both projects. Billing owns this, so I am asking you to confirm the move.";

  async function chatRun(input: { disposition: "done" | "yielded"; ownCard: boolean; steered?: boolean; setting?: boolean; parked?: boolean; commentary?: string[]; replay?: boolean; ackedSteer?: "read" | "unread"; delivery?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), turnId = randomUUID(), sessionId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Receiver", adapterType: "paperclip_runner", status: "active" });
    // The deployment setting: on for these cases (the upstream rule is the default and is covered by the control below).
    if (input.setting === false) vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", ""); else vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", "1");
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "active", conversationSessionGeneration: 1 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, nativeSessionId: sessionId, runtimeMode: "native", status: "running", responsibleUserId: userId,
      contextSnapshot: { issueId, conversationSessionGeneration: 1 } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    if (input.ownCard) {
      await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: runId, kind: "ask_user_questions", status: "pending", createdByAgentId: agentId,
        title: "Which project?", payload: { version: 1, questions: [{ id: "q1", prompt: "Move it to billing?", selectionMode: "single",
          options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] } });
    }
    const FIRST = "I started on the move.";
    const event = (seq: number, itemId: string, payload: Record<string, unknown>) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType: "item.completed",
      stream: "system", level: "info", sourceEventId: `${runId}:${seq}`, protocolSchemaVersion: 1,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", sourceKind: "runner", sourceEventId: `${runId}:${seq}`, runId,
        normalizedSessionId: sessionId, turnId, itemId, payload: { ...payload, item: { id: itemId, type: payload.kind, status: "completed", ...(payload.channel ? { channel: payload.channel } : {}) } } } } });
    let steerId: string | null = null;
    let queueId: string | null = null;
    let deliveryId: string | null = null;
    if (input.steered) {
      // The opening message and its answer, then the person's steered message entering the turn, then the final answering it (the run's own card, if any, is made after it).
      const [opening] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "Move the work?", createdAt: new Date(Date.now() - 90_000) }).returning();
      const [steer] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "Also check billing.", createdAt: new Date(Date.now() - 60_000) }).returning();
      steerId = steer!.id;
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeCommentId: opening!.id },
        resultJson: { queuedSteeringAcknowledgements: { [steerId]: { status: "acknowledged", turnId, afterEventSeq: 1, acknowledgedAt: new Date(Date.now() - 59_000).toISOString() } } } })
        .where(eq(heartbeatRuns.id, runId));
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", sourceEventId: `${runId}:turn`,
        protocolSchemaVersion: 1, payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId } } });
      await event(2, `${turnId}:m1:b1`, { kind: "agentMessage", channel: "final", text: FIRST, answers: [] });
      await event(3, `${turnId}:input:${steerId}`, { kind: "userMessage", text: "Also check billing." });
      await event(4, `${turnId}:m2:b1`, { kind: "agentMessage", channel: "final", text: FINAL, answers: [steerId] });
    } else if (input.parked) {
      // turn.started, the person's message entering the turn, the model's commentary prose, then the tool call that made the card. The turn is cut there: no final item follows.
      const [asked] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "Should this move to billing?", createdAt: new Date(Date.now() - 90_000) }).returning();
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeCommentId: asked!.id } }).where(eq(heartbeatRuns.id, runId));
      if (input.delivery) {
        // A finished task's completion report is queued for this run to tell the person.
        const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "done", completedAt: new Date(Date.now() - 120_000) }).returning();
        await db.insert(chatTaskHandoffs).values({ taskId: task!.id, companyId, conversationId: issueId, agentId, sessionGeneration: 1 });
        const [delivered] = await db.insert(chatCompletionDeliveries).values({ companyId, taskId: task!.id, statusVersion: 1, status: "queued", targetRunId: runId }).returning();
        deliveryId = delivered!.id;
        await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeCommentId: asked!.id, chatCompletionDeliveryIds: [deliveryId] } }).where(eq(heartbeatRuns.id, runId));
      }
      if (input.ackedSteer) {
        // A second message of the person, acknowledged into the turn (its wake cancelled, as the real acknowledgement leaves it). "read": it reached the model as an input item before the
        // prose. "unread": it was acknowledged while the card's tool call ran and the turn was cut before the model read it: no input item.
        const [steer] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, authorType: "user", body: "And also check billing.", createdAt: new Date(Date.now() - 60_000), updatedAt: new Date(Date.now() - 60_000) }).returning();
        steerId = steer!.id;
        const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId,
          idempotencyKey: `conversation-comment:${steerId}`, finishedAt: new Date(Date.now() - 59_000),
          payload: { issueId, commentId: steerId, _paperclipWakeContext: { issueId, wakeCommentId: steerId, wakeCommentIds: [steerId] } } }).returning();
        queueId = wake!.id;
        await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [steerId]: { status: "acknowledged", queueId, turnId, afterEventSeq: 2, acknowledgedAt: new Date(Date.now() - 59_000).toISOString() } } } })
          .where(eq(heartbeatRuns.id, runId));
      }
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", stream: "system", level: "info", sourceEventId: `${runId}:turn`,
        protocolSchemaVersion: 1, payload: { prpEvent: { turnId, normalizedSessionId: sessionId, runId } } });
      await event(2, `${turnId}:input:opening`, { kind: "userMessage", text: "Should this move to billing?" });
      let seq = 3;
      if (input.ackedSteer === "read") await event(seq++, `${turnId}:input:${steerId}`, { kind: "userMessage", text: "And also check billing." });
      for (const [index, text] of (input.commentary ?? [COMMENTARY]).entries()) {
        await event(seq++, `${turnId}:m${index + 1}:b1`, { kind: "agentMessage", channel: "progress", providerPhase: "commentary", text });
      }
      await event(seq, `${turnId}:tool:card`, { kind: "dynamicToolCall", text: "" });
    } else {
      await event(1, `${turnId}:m2:b1`, { kind: "agentMessage", channel: "final", text: FINAL });
    }
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] },
      canonicalSha256: randomUUID(), createdByActorType: "system", createdByActorId: "test" });
    const resultJson = {
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: input.disposition, summary: FINAL,
        completionClaim: { contractRevision: "test", objectiveSatisfied: input.disposition === "done", criteria: [], remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: input.disposition },
    };
    await db.update(heartbeatRuns).set({ status: "succeeded", completionContractId: contractId, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const canonicalSha256 = `sha256:${nativeSha256({ result: resultJson.result, terminal: resultJson.terminal, turnId })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId, turnId, serverFingerprint, canonicalSha256,
      schemaStatus: "accepted", resultJson, createdAt: new Date(Date.now() - 5_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
    await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    // A retry: the same recovery run again must post nothing more.
    if (input.replay) await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)).orderBy(asc(issueComments.createdAt));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const decision = (run!.resultJson as Record<string, unknown> | null)?.presentationDecision as { reasonCodes?: string[]; chosenSource?: string; commentAction?: string; commentId?: string | null } | undefined;
    // The run's end: the release the wake queue runs (real).
    const released = await releaseUncoveredSteeredWakes(db, { companyId, runId });
    const [wakeAfter] = queueId ? await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queueId)) : [];
    // Whether the person's last message is still owed an answer (a reply of the run's agent that answers it retires it).
    const owed = (await conversationOwedInputs(db, companyId, [issueId])).has(issueId);
    return { decisionAction: decision?.commentAction, decisionCommentId: decision?.commentId, owed, deliveryStatus: deliveryId ? (await db.select({ status: chatCompletionDeliveries.status }).from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, deliveryId)))[0]?.status : undefined, released, wakeStatus: wakeAfter?.status, steerId, bodies: comments.filter(comment => comment.authorAgentId === agentId).map(comment => comment.body), reasons: decision?.reasonCodes ?? [], chosenSource: decision?.chosenSource,
      chat: (await db.select({ status: issues.status, state: issues.conversationState }).from(issues).where(eq(issues.id, issueId)))[0] };
  }

  it("control: a finished turn with no card of its own puts its final text in the chat", async () => {
    const settled = await chatRun({ disposition: "done", ownCard: false });
    process.stdout.write(`CHAT control: bodies=${JSON.stringify(settled.bodies)} reasons=${settled.reasons} source=${settled.chosenSource}\n`);
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);

  it("a run that ends yielded with its own pending card still puts its final text in the chat", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true });
    process.stdout.write(`CHAT own card + yielded: bodies=${JSON.stringify(settled.bodies)} reasons=${settled.reasons} source=${settled.chosenSource}\n`);
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);

  it("a run that makes its own pending card and ends done still puts its final text in the chat", async () => {
    const settled = await chatRun({ disposition: "done", ownCard: true });
    process.stdout.write(`CHAT own card + done: bodies=${JSON.stringify(settled.bodies)} reasons=${settled.reasons} source=${settled.chosenSource}\n`);
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);

  it("control: a steered message answered by a final, with no card, posts both replies", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: false, steered: true });
    process.stdout.write(`CHAT steered, no card: bodies=${JSON.stringify(settled.bodies)} reasons=${settled.reasons}\n`);
    expect(settled.bodies).toEqual(["I started on the move.", FINAL]);
  }, 60_000);

  it("a steered message THEN the run's own card: both replies are posted, the card stays the action", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, steered: true });
    process.stdout.write(`CHAT steered + own card: bodies=${JSON.stringify(settled.bodies)} reasons=${settled.reasons}\n`);
    expect(settled.bodies).toEqual(["I started on the move.", FINAL]);
  }, 60_000);

  it("with the setting off (the default) the upstream rule holds: its own card owns the response", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, setting: false });
    expect(settled.bodies).toEqual([]);
    expect(settled.reasons).toContain("interaction_owns_conversation_response");
  }, 60_000);

  it("a turn parked at its own card posts the commentary prose written before the card, once, beside the card", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, replay: true });
    process.stdout.write(`CHAT parked at own card: bodies=${JSON.stringify(settled.bodies)} reasons=${settled.reasons} source=${settled.chosenSource}\n`);
    expect(settled.bodies).toEqual([COMMENTARY]);
    expect(settled.chat).toMatchObject({ state: "waiting" });
    // The run's response is settled: its decision owes no comment (a "create" with no comment would keep the agent awake for the presentation drain, and so never let it sleep).
    expect(settled.decisionAction).toBe("none");
    expect(settled.decisionCommentId).toBeNull();
  }, 60_000);

  it("the prose beside the card is display only: it does not retire the question the turn was asked, as a card-only turn does not", async () => {
    const withProse = await chatRun({ disposition: "yielded", ownCard: true, parked: true });
    const cardOnly = await chatRun({ disposition: "yielded", ownCard: true, parked: true, commentary: [] });
    expect(withProse.bodies).toEqual([COMMENTARY]);
    expect(cardOnly.owed).toBe(true);
    expect(withProse.owed).toBe(true);
  }, 60_000);

  it("the prose beside the card is no completion report: a queued completion report for the run is not marked delivered by it", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, delivery: true });
    expect(settled.bodies).toEqual([COMMENTARY]);
    expect(settled.deliveryStatus).toBe("queued");
  }, 60_000);

  it("the prose beside the card does not stand for an earlier completion report: no later report is skipped as already reported by it", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), conversationId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Report", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Receiver", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: conversationId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "person",
      conversationState: "waiting", conversationSessionGeneration: 1 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", contextSnapshot: { issueId: conversationId } });
    const result: Record<string, string> = {};
    for (const [label, clientRequestId] of [["display", `native-prose-before-card:${runId}:turn`], ["reply", null]] as const) {
      const [task] = await db.insert(issues).values({ companyId, title: `Task ${label}`, status: "done", identifier: `RPT-${label === "display" ? 1 : 2}`, completedAt: new Date(Date.now() - 120_000) }).returning();
      await db.insert(chatTaskHandoffs).values({ taskId: task!.id, companyId, conversationId, agentId, sessionGeneration: 1 });
      const [delivery] = await db.insert(chatCompletionDeliveries).values({ companyId, taskId: task!.id, statusVersion: 1, status: "pending" }).returning();
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: label === "display" ? 1 : 2, eventType: "chat_handoff.completed_read", stream: "system", level: "info",
        payload: { taskId: task!.id, statusVersion: 1 }, createdAt: new Date(Date.now() - 60_000) });
      await db.insert(issueComments).values({ companyId, issueId: conversationId, authorAgentId: agentId, authorType: "agent", createdByRunId: runId, body: `The work is finished: RPT-${label === "display" ? 1 : 2}.`,
        ...(clientRequestId ? { clientRequestId } : {}), createdAt: new Date(Date.now() - 30_000) });
      await settleReportedChatCompletions(db, { companyId, conversationId, agentId });
      result[label] = (await db.select({ status: chatCompletionDeliveries.status }).from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, delivery!.id)))[0]!.status;
    }
    // Control: an ordinary reply that links the task still reports it. The display prose reports nothing.
    expect(result).toEqual({ display: "pending", reply: "delivered" });
  }, 60_000);

  it("a message acknowledged into the turn but never read by the model is not answered by prose written before it: no prose is posted and its wake is released", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "unread" });
    expect(settled.bodies).toEqual([]);
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.wakeStatus).toBe("deferred_issue_execution");
    expect(settled.owed).toBe(true);
  }, 60_000);

  it("a message the model read before it wrote the prose: the prose is shown beside the card, and the message is still not covered by it (its wake is released)", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, ackedSteer: "read" });
    expect(settled.bodies).toEqual([COMMENTARY]);
    expect(settled.released).toEqual([settled.steerId]);
    expect(settled.wakeStatus).toBe("deferred_issue_execution");
    expect(settled.owed).toBe(true);
  }, 60_000);

  it("every commentary item of the parked turn after the person's last message is posted as one comment, in order", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, commentary: ["First I read the billing project.", "Then I read the other one."] });
    expect(settled.bodies).toEqual(["First I read the billing project.\n\nThen I read the other one."]);
  }, 60_000);

  it("a parked turn whose model wrote no prose posts nothing", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, commentary: [] });
    expect(settled.bodies).toEqual([]);
  }, 60_000);

  it("with the setting off the parked turn's commentary is not posted", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: true, parked: true, setting: false });
    expect(settled.bodies).toEqual([]);
  }, 60_000);

  it("a run that ends yielded with no card puts its final text in the chat", async () => {
    const settled = await chatRun({ disposition: "yielded", ownCard: false });
    process.stdout.write(`CHAT yielded, no card: bodies=${JSON.stringify(settled.bodies)} reasons=${settled.reasons} source=${settled.chosenSource}\n`);
    expect(settled.bodies).toEqual([FINAL]);
  }, 60_000);
});
