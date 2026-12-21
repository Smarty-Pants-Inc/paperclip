import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { beforeAll, describe, expect, it } from "vitest";
import { createDb, issueComments, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import {
  createAttentionServiceHarness,
  describeAttentionEmbeddedPostgres,
} from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("attention feed: pending addressed question after a later comment", () => {
  const h = createAttentionServiceHarness();
  let db!: ReturnType<typeof createDb>;
  beforeAll(() => { db = h.db; });

  function app(actor: Record<string, unknown>) {
    const testApp = express();
    testApp.use(express.json());
    testApp.use((req, _res, next) => {
      (req as any).actor = actor;
      next();
    });
    testApp.use("/api", attentionRoutes(db));
    testApp.use(errorHandler);
    return testApp;
  }

  it("keeps a pending addressed question in the addressee's feed after another person comments", async () => {
    const { companyId, workerId } = await h.seedCompany("AQC");
    const issueId = await h.insertIssue({
      companyId,
      identifier: "AQC-1",
      title: "Choose a release window",
      status: "in_progress",
      assigneeAgentId: workerId,
    });
    const addressee = "addressee-user";
    const otherPerson = "other-commenter";
    const questionCreatedAt = new Date("2026-12-01T10:00:00.000Z");
    const questionId = randomUUID();
    await db.insert(issueThreadInteractions).values({
      id: questionId,
      companyId,
      issueId,
      kind: "ask_user_questions",
      status: "pending",
      title: "Which release window?",
      createdByAgentId: workerId,
      addresseeUserId: addressee,
      requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only",
      payload: {
        version: 1,
        questions: [{
          id: "window",
          prompt: "Which release window should we use?",
          options: [],
          selectionMode: "single",
          required: true,
          allowOther: true,
        }],
      },
      createdAt: questionCreatedAt,
      updatedAt: questionCreatedAt,
    });

    const actor = {
      type: "board",
      source: "session",
      userId: addressee,
      companyIds: [companyId],
    };
    const before = await request(app(actor))
      .get(`/api/companies/${companyId}/attention`)
      .expect(200);
    expect(before.body.items
      .filter((item: { sourceKind: string; subject: { id: string } }) => item.sourceKind === "issue_thread_interaction")
      .map((item: { sourceKind: string; subject: { id: string } }) => item.subject.id)).toContain(questionId);

    await db.insert(issueComments).values({
      companyId,
      issueId,
      authorUserId: otherPerson,
      authorType: "user",
      body: "Any update on this?",
      createdAt: new Date(questionCreatedAt.getTime() + 60_000),
    });

    const after = await request(app(actor))
      .get(`/api/companies/${companyId}/attention`)
      .expect(200);
    const remainingQuestionIds = after.body.items
      .filter((item: { sourceKind: string; subject: { id: string } }) => item.sourceKind === "issue_thread_interaction")
      .map((item: { sourceKind: string; subject: { id: string } }) => item.subject.id);
    expect(remainingQuestionIds).toEqual([questionId]);
  });
});
