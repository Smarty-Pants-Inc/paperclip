import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog, authUsers, boardApiKeys, companyMemberships, instanceUserRoles, issueAccessGrants, issues,
  issueThreadInteractions, projectAccessMembers, projects,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import type { AttentionFeed } from "@paperclipai/shared";
import { actorMiddleware } from "../../middleware/auth.js";
import { attentionRoutes } from "../../routes/attention.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// Exercise the tool advertised for a real native run, its mutation receipt, and both personal feeds.
describeEmbeddedPostgres("a native human-input card on a task created by someone else", () => {
  const fixture = nativeRestartFixture();

  async function task() {
    const { db, issueId, runId } = await fixture.seedRun(randomUUID());
    const { companyId, agentId } = fixture.current;
    const creator = `setup:${randomUUID()}`, recipient = `person:${randomUUID()}`;
    await db.insert(authUsers).values([creator, recipient].map(id => ({
      id, name: id, email: `${randomUUID()}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companyMemberships).values([creator, recipient].map(principalId => ({
      companyId, principalId, principalType: "user", status: "active", membershipRole: "operator",
    })));
    await db.update(issues).set({ createdByUserId: creator, originKind: "manual" }).where(eq(issues.id, issueId));
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, issueId, agentId, runId });
    const idempotencyKey = randomUUID();
    const ask = (addresseeUserId?: string, interactionKind = "questions") => authority.execute({
      tool: "request_human_input", callId: randomUUID(), arguments: {
        idempotencyKey, interactionKind, title: "Release window", prompt: "Which window should we use?",
        continuationPolicy: "wake_assignee", ...(addresseeUserId === undefined ? {} : { addresseeUserId }),
        ...(interactionKind === "questions" ? { payload: { questionSet: { schema: "paperclip.question_set.v1",
          questions: [{ id: "window", prompt: "Which window?", required: true, answerMode: "text" }],
        } } } : {}),
      },
    }) as Promise<{ interaction: { id: string; addresseeUserId: string | null } }>;
    const app = express();
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", attentionRoutes(db));
    const viewers = new Map([creator, recipient].map(userId => [userId, randomUUID()] as const));
    await db.insert(boardApiKeys).values([...viewers].map(([userId, token]) => ({
      userId, companyId, name: "Test Inbox", keyHash: createHash("sha256").update(token).digest("hex"),
    })));
    const mine = async (userId: string, id: string) => {
      const response = await request(app).get(`/api/companies/${companyId}/attention?view=mine`)
        .auth(viewers.get(userId)!, { type: "bearer" }).expect(200);
      return (response.body as AttentionFeed).items.find(item => item.subject.id === id)?.audience;
    };
    const cards = () => db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
    return { db, issueId, creator, recipient, agentId, authority, ask, mine, cards };
  }

  it("offers the argument and routes a question to the named member's Inbox, not the creator's", async () => {
    const { db, issueId, authority, ask, mine, creator, recipient, cards } = await task();
    const tool = authority.definitions().find(t => t.name === "request_human_input");
    expect.soft(tool?.inputSchema).toMatchObject({ properties: { addresseeUserId: { type: "string" } } });
    const { interaction } = await ask(recipient);
    expect.soft(await mine(recipient, interaction.id)).toMatchObject({ userId: recipient, reason: "addressee" });
    expect.soft(await mine(creator, interaction.id)).toBeUndefined();
    expect.soft(interaction.addresseeUserId).toBe(recipient);
    expect((await ask(recipient)).interaction.id).toBe(interaction.id);
    expect(await cards()).toHaveLength(1);
    const activity = await db.select().from(activityLog).where(eq(activityLog.entityId, issueId));
    expect(activity.filter(row => row.action === "issue.thread_interaction_created")).toMatchObject([
      { details: { interactionId: interaction.id, addresseeUserId: recipient } },
    ]);
  });

  it("still uses the instigator when omitted", async () => {
    const { ask, mine, creator, recipient } = await task();
    const { interaction } = await ask();
    expect(await mine(creator, interaction.id)).toMatchObject({ userId: creator, reason: "instigator" });
    expect(await mine(recipient, interaction.id)).toBeUndefined();
  });

  it("forwards the recipient on confirmations too", async () => {
    const { ask, recipient } = await task();
    expect((await ask(recipient, "confirmation")).interaction.addresseeUserId).toBe(recipient);
  });

  it("does not keep a private project task readable after the recipient loses project access", async () => {
    const { db, issueId, recipient, ask, mine } = await task();
    const { companyId } = fixture.current;
    const projectId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId, name: "Private", visibility: "private" });
    await db.update(issues).set({ projectId, visibility: "private", privacyRootIssueId: issueId }).where(eq(issues.id, issueId));
    const [member] = await db.insert(projectAccessMembers).values({
      companyId, projectId, subjectType: "user", subjectId: recipient,
    }).returning();
    const { interaction } = await ask(recipient);
    expect(await mine(recipient, interaction.id)).toMatchObject({ userId: recipient, reason: "addressee" });
    await db.delete(projectAccessMembers).where(eq(projectAccessMembers.id, member!.id));
    expect.soft(await mine(recipient, interaction.id)).toBeUndefined();
    expect(await db.select().from(issueAccessGrants).where(eq(issueAccessGrants.subjectId, recipient))).toHaveLength(0);
  });

  it("checks the current reader even when the task became private after the question", async () => {
    const { db, issueId, recipient, ask, mine } = await task();
    const { interaction } = await ask(recipient);
    expect(await mine(recipient, interaction.id)).toMatchObject({ userId: recipient, reason: "addressee" });
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: issueId }).where(eq(issues.id, issueId));
    expect(await mine(recipient, interaction.id)).toBeUndefined();
  });

  it("rejects a chat confirmation for a non-owner and still lets the owner receive it", async () => {
    const { db, issueId, creator, agentId, recipient, ask, cards, mine } = await task();
    await db.update(issues).set({
      conversationAgentId: agentId, conversationUserId: creator, conversationState: "active",
    }).where(eq(issues.id, issueId));
    await expect(ask(recipient, "confirmation")).rejects.toMatchObject({
      status: 422, details: { code: "interaction_chat_addressee_mismatch" },
    });
    expect(await cards()).toHaveLength(0);
    const { interaction } = await ask(creator, "confirmation");
    expect(await mine(creator, interaction.id)).toMatchObject({ userId: creator });
    expect(await mine(recipient, interaction.id)).toBeUndefined();
  });

  it("refuses a suspended member before creating a card", async () => {
    const { db, recipient, ask, cards } = await task();
    await db.update(companyMemberships).set({ status: "suspended" }).where(eq(companyMemberships.principalId, recipient));
    await expect(ask(recipient)).rejects.toMatchObject({ status: 403 });
    expect(await cards()).toHaveLength(0);
  });

  it("does not use a card to grant an active member access to a private task", async () => {
    const { db, issueId, recipient, ask, cards } = await task();
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, issueId));
    const previous = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    try {
      await expect(ask(recipient)).rejects.toMatchObject({ status: 422, message: "This person cannot access the task." });
      expect(await cards()).toHaveLength(0);
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
      else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previous;
    }
  });

  it("refuses an agent and a nonmember even with instance privileges, without saving a card", async () => {
    const { db, ask, agentId, cards } = await task();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Nonmember", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
    for (const id of [agentId, userId]) {
      await expect(ask(id)).rejects.toMatchObject({ status: 403 });
      expect(await cards()).toHaveLength(0);
    }
  });
});
