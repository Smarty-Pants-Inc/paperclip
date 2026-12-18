import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { authUsers, companyMemberships, instanceUserRoles, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { attentionService } from "../attention.js";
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
    const mine = async (userId: string, id: string) => (await attentionService(db).list(companyId, { userId, view: "mine" }))
      .items.find(item => item.subject.id === id)?.audience;
    const cards = () => db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
    return { db, creator, recipient, agentId, authority, ask, mine, cards };
  }

  it("offers the argument and routes a question to the named member's Inbox, not the creator's", async () => {
    const { authority, ask, mine, creator, recipient, cards } = await task();
    const tool = authority.definitions().find(t => t.name === "request_human_input");
    expect.soft(tool?.inputSchema).toMatchObject({ properties: { addresseeUserId: { type: "string" } } });
    const { interaction } = await ask(recipient);
    expect.soft(await mine(recipient, interaction.id)).toMatchObject({ userId: recipient, reason: "addressee" });
    expect.soft(await mine(creator, interaction.id)).toBeUndefined();
    expect.soft(interaction.addresseeUserId).toBe(recipient);
    expect((await ask(recipient)).interaction.id).toBe(interaction.id);
    expect(await cards()).toHaveLength(1);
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
