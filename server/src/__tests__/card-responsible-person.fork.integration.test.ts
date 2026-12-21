import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, companies, companyMemberships, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

// A card that names no person: the row a question tool writes on an ordinary task.
describeAttentionEmbeddedPostgres("a card on a task goes to the task's responsible person", () => {
  const h = createAttentionServiceHarness();
  const DECIDER = "decision-owner";
  const REQUESTER = "task-requester";
  const FALLBACK = "default-responsible";

  async function seed() {
    const { companyId, workerId, errorAgentId } = await h.seedCompany("RSP");
    // The shared harness seeds an unrelated agent error. Start with an empty Inbox.
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    await h.db.insert(companyMemberships).values([DECIDER, REQUESTER, FALLBACK].map((principalId) => ({
      companyId, principalType: "user", principalId, status: "active", membershipRole: "admin",
    })));
    await h.db.update(companies).set({ defaultDecisionOwnerUserId: DECIDER, defaultResponsibleUserId: FALLBACK })
      .where(eq(companies.id, companyId));
    return { companyId, workerId };
  }

  async function question(companyId: string, issueId: string, workerId: string, addresseeUserId: string | null = null) {
    const id = randomUUID();
    await h.db.insert(issueThreadInteractions).values({
      id, companyId, issueId, kind: "ask_user_questions", status: "pending", title: `Question ${id.slice(0, 4)}`,
      createdByAgentId: workerId, addresseeUserId, continuationPolicy: "wake_assignee",
      requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      payload: { version: 1, questions: [{ id: "q", prompt: "Which one?", selectionMode: "single", options: [{ id: "a", label: "A" }] }] },
    });
    return id;
  }

  function appFor(companyId: string, userId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))), attentionRoutes(h.db));
    app.use(errorHandler);
    return app;
  }

  async function forYou(companyId: string, userId: string) {
    const body = (await request(appFor(companyId, userId)).get(`/api/companies/${companyId}/attention?view=mine&all=true`)
      .expect(200)).body as { items: Array<{ sourceKind: string; subject: { id: string }; audience: { userId: string | null; reason: string } }> };
    return body.items.filter((item) => item.sourceKind === "issue_thread_interaction")
      .map((item) => ({ id: item.subject.id, userId: item.audience.userId, reason: item.audience.reason }))
      .sort((a, b) => a.id.localeCompare(b.id));
  }

  it("shows an unaddressed card only to the task's responsible person; a named addressee and the default responsible user keep their routes", async () => {
    const { companyId, workerId } = await seed();
    const requesterTask = await h.insertIssue({ companyId, identifier: "RSP-1", title: "The requester's task", status: "in_review",
      assigneeAgentId: workerId, responsibleUserId: REQUESTER });
    const fallbackTask = await h.insertIssue({ companyId, identifier: "RSP-2", title: "Work no person asked for", status: "in_progress",
      assigneeAgentId: workerId, responsibleUserId: FALLBACK });
    const forRequester = await question(companyId, requesterTask, workerId);
    const namedDecider = await question(companyId, requesterTask, workerId, DECIDER);
    const onFallback = await question(companyId, fallbackTask, workerId);

    expect.soft(await forYou(companyId, REQUESTER)).toEqual([
      { id: forRequester, userId: REQUESTER, reason: "responsible" },
    ]);
    expect.soft(await forYou(companyId, DECIDER)).toEqual([
      { id: namedDecider, userId: DECIDER, reason: "addressee" },
      { id: onFallback, userId: DECIDER, reason: "escalation_owner" },
    ].sort((a, b) => a.id.localeCompare(b.id)));
    expect(await forYou(companyId, FALLBACK)).toEqual([]);
  });

  it("does not send a card to a responsible person who is no longer an active member", async () => {
    const { companyId, workerId } = await seed();
    await h.db.update(companyMemberships).set({ status: "suspended" }).where(eq(companyMemberships.principalId, REQUESTER));
    const issueId = await h.insertIssue({ companyId, identifier: "RSP-3", title: "Left behind", status: "in_progress",
      assigneeAgentId: workerId, responsibleUserId: REQUESTER });
    const card = await question(companyId, issueId, workerId);

    expect(await forYou(companyId, DECIDER)).toEqual([{ id: card, userId: DECIDER, reason: "escalation_owner" }]);
  });
});
