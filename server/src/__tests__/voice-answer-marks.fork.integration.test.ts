// Fork suite: an answer that a person gives in a call. The call names only the person's id and no sign-in, so the answer ends what
// the earlier messages in that task's chat could do for the person. Through the call's own tool on a real database.
import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import {
  agents,
  chatConversations,
  chatEndpoints,
  chatPublications,
  chatVoiceSessions,
  companyMemberships,
  issueComments,
  issues,
  issueThreadInteractions,
  toolApplications,
  toolConnections,
} from "@paperclipai/db";
import type { SpekoToolEnvelope } from "../services/voice/speko-protocol.js";
import { voiceSessionStore } from "../services/voice/voice-session-store.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("an answer in a call and the chat's earlier messages (fork)", () => {
  const ctx = useEmbeddedPostgres("voice-answer-marks-");

  it("ends the marks of the person's messages when the person answers a question in a call", async () => {
    const { db } = ctx;
    const { companyId } = await seedCompanyWithBoardAccess(db, "VM");
    const [caller, endpointId, agentId, applicationId, connectionId, issueId, conversationId, question] = Array.from({ length: 8 }, () => randomUUID()) as [
      string, string, string, string, string, string, string, string];
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: caller, status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Call agent", role: "operator", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Pick a color", assigneeAgentId: agentId, status: "in_progress" });
    await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: `chat:speko:${endpointId}`, name: "Calls", type: "chat", status: "active" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Calls", uid: endpointId, connectionPurpose: "channel",
      transport: "voice", config: { provider: "speko" }, status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "speko", publicId: randomUUID(), assignedAgentId: agentId,
      status: "active", setup: { step: "complete", runtimeGeneration: 1 } as never });
    await db.insert(chatConversations).values({ id: conversationId, companyId, endpointId, issueId, externalConversationId: `speko:${conversationId}`,
      externalThreadId: `speko:${conversationId}`, externalLabel: "Voice", isDirectMessage: true });
    const store = voiceSessionStore(db, { allowLocalBoard: false });
    const reserved = await store.reserve({ companyId, endpointId, caller: { id: caller, authority: "member" }, idempotencyKey: randomUUID(),
      requestFingerprint: "request", maxDurationSeconds: 600, prepareBinding: async () => ({ issueId, conversationId }) });
    if (!reserved.created) throw new Error("Expected reservation");
    const providerSessionId = randomUUID();
    await db.update(chatVoiceSessions).set({ state: "active", providerSessionId }).where(eq(chatVoiceSessions.id, reserved.session.id));
    const tool = (name: SpekoToolEnvelope["tool"], args: SpekoToolEnvelope["args"]) => {
      const toolId = randomUUID();
      const envelope = { session_id: providerSessionId, tool_call_id: toolId, idempotency_key: `${providerSessionId}:${toolId}`, tool: name, args } as SpekoToolEnvelope;
      return store.runTool({ companyId, endpointId, sessionId: reserved.session.id, token: reserved.token, envelope, webhookId: `msg_${toolId}`,
        fingerprint: createHash("sha256").update(JSON.stringify(envelope)).digest("hex"), accept: vi.fn(store.stageDelivery) });
    };
    await db.insert(issueThreadInteractions).values({ id: question, companyId, issueId, kind: "ask_user_questions", createdByAgentId: agentId,
      addresseeUserId: caller, effectiveResolverPolicy: "human_only", payload: { version: 1, questions: [{ id: "color", prompt: "Which color?",
        selectionMode: "single", required: true, allowOther: false, options: [{ id: "cobalt", label: "Cobalt" }] }] } });
    const [publication] = await db.insert(chatPublications).values({ companyId, endpointId, conversationId, issueId, idempotencyKey: randomUUID(),
      state: "published", publishedAt: new Date(), payload: { text: "Which color?", interactionId: question, progressState: "waiting_for_input" } }).returning();
    await store.enqueuePublication(companyId, publication!.id);
    const [said] = await db.insert(issueComments).values({ companyId, issueId, body: "Which colors are there?", authorUserId: caller, authorType: "user",
      senderCredential: "session" }).returning();
    const mark = async () => (await db.select({ mark: issueComments.senderCredential }).from(issueComments).where(eq(issueComments.id, said!.id)))[0]!.mark;

    expect(await tool("get_updates", { cursor: 0 })).toMatchObject({ updates: [{ question: { interactionId: question } }] });
    expect(await mark()).toBe("session");
    expect(await tool("answer_question", { interactionId: question, answers: [{ questionId: "color", optionIds: ["cobalt"] }] })).toMatchObject({ status: "answered" });
    expect(await mark()).toBe("session:changed");
  }, 60_000);
});
