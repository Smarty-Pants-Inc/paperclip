import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  issues, issueThreadInteractions,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// Fork: exercise the advertised Runner tool, persisted question and real answer path together.
describe("request_human_input question addressee", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const owner = "garden-owner";
  const member = "garden-member";
  const outsider = "garden-visitor";

  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("runner-addressee-");
    db = createDb(postgres.connectionString);
    await db.insert(authUsers).values([owner, member, outsider].map(id => ({
      id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
  }, 120_000);

  afterAll(async () => { await postgres?.cleanup(); });

  async function task(prefix: string, chat = false) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: prefix, issueCounter: 1 });
    await db.insert(companyMemberships).values([owner, member].map(principalId => ({
      companyId, principalId, principalType: "user", membershipRole: "owner", status: "active",
    })));
    await db.insert(agents).values({
      id: agentId, companyId, name: "Gardener", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc" }, status: "active",
    });
    const [issue] = await db.insert(issues).values({
      id: issueId, companyId, title: "Plan the garden", status: "in_progress", assigneeAgentId: agentId,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" }
        : { issueNumber: 1, identifier: `${prefix}-1` }),
    }).returning();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
    });
    await db.update(issues).set({ executionRunId: runId })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));

    const runner = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    const prompt = "Which plant should we grow?";
    async function ask(addresseeUserId?: string) {
      const result = await runner.execute({
        tool: "request_human_input", callId: "ask-plant",
        arguments: {
          idempotencyKey: "plant", interactionKind: "questions", title: "Choose a plant", prompt,
          ...(addresseeUserId === undefined ? {} : { addresseeUserId }),
          continuationPolicy: "wake_assignee",
          payload: { version: 1, questions: [{
            id: "plant", prompt, selectionMode: "single",
            options: [{ id: "sage", label: "Sage" }, { id: "mint", label: "Mint" }],
          }] },
        },
      }) as { interaction: { id: string } };
      const [card] = await db.select().from(issueThreadInteractions).where(and(
        eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
        eq(issueThreadInteractions.id, result.interaction.id),
      ));
      return card!;
    }
    return { ask, runner, issue: issue!, agentId, runId };
  }

  it("only accepts the named board user's answer, not an agent's or another member's", async () => {
    const { ask, issue, agentId, runId } = await task("HERB");
    const card = await ask(member);
    expect(card).toMatchObject({ kind: "ask_user_questions", addresseeUserId: member, sourceRunId: runId });
    const interactions = issueThreadInteractionService(db);
    const answer = { answers: [{ questionId: "plant", optionIds: ["mint"] }] };
    const mismatch = { status: 403, details: { code: "interaction_addressee_mismatch" } };
    await expect(interactions.answerQuestions(issue, card.id, answer, { agentId, runId })).rejects.toMatchObject(mismatch);
    await expect(interactions.answerQuestions(issue, card.id, answer, { userId: owner })).rejects.toMatchObject(mismatch);
    await expect(interactions.answerQuestions(issue, card.id, answer, { userId: member })).resolves.toMatchObject({
      status: "answered", resolvedByUserId: member,
    });
  });

  it("rejects a real user outside the company", async () => {
    const { ask } = await task("SEED");
    await expect(ask(outsider)).rejects.toMatchObject({
      status: 422, details: { code: "interaction_addressee_user_unavailable" },
    });
  });

  it("rejects another company member in the owner's chat", async () => {
    const { ask } = await task("LEAF", true);
    await expect(ask(member)).rejects.toMatchObject({
      status: 422, details: { code: "interaction_chat_addressee_mismatch" },
    });
  });

  it("still addresses an omitted recipient to the chat owner", async () => {
    const { ask } = await task("ROOT", true);
    expect((await ask()).addresseeUserId).toBe(owner);
  });

  it("still leaves an ordinary task unaddressed when omitted", async () => {
    const { ask } = await task("STEM");
    expect((await ask()).addresseeUserId).toBeNull();
  });

  it("advertises the optional string to the calling run", async () => {
    const { runner } = await task("BUD");
    const tool = runner.definitions().find(def => def.name === "request_human_input");
    expect(tool?.inputSchema).toMatchObject({
      properties: { addresseeUserId: { type: "string" } },
      required: expect.not.arrayContaining(["addresseeUserId"]),
    });
  });
});
