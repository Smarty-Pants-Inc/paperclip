// Fork: a person in a Slack whose forms the cloud manages can fill in the form of an agent's question. The server marks a stored question for itself
// (question-answer-mark.fork.ts) and compares it with the one that it hands out before it lets the form open; the mark mustn't stand in the way.
// Real PostgreSQL, the agent's own route and the server's own publication work. Slack and the cloud are the harness's stand-ins, as in slack-form-enrollment-wait.
import { createHash } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import { tmpdir } from "node:os";
import request from "supertest";
import { beforeAll, expect, it } from "vitest";
import { chatActions, chatEndpoints, chatPublications, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { parseSlackFormBinding } from "../../services/chat-channels/slack/cloud-forms.js";
import { reconcileSlackFormEnrollment, stageSlackFormEnrollment } from "../../services/chat-channels/slack/form-owner.js";
import type { InternalSetupState } from "../../services/chat-channels/runtime-types.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createChatChannelHarness } from "./harness.js";
import { describeEmbeddedPostgres, makeMessage, makeThread, type TestDb } from "./providers.js";

describeEmbeddedPostgres("an agent's question as a form in a managed Slack", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });

  it.each([["starts a turn", "wake_assignee", true], ["starts nothing", "none", false]] as const)("the agent asks two questions at once, and the answer %s: the question is posted in Slack, and its form can be opened", async (_what, continuationPolicy, marked) => {
    const fixture = await h.seedCompany(), { companyId, assignedAgentId: agentId } = fixture, { callbacks, endpoint, runtime, service } = await h.configuredSlackEndpoint(fixture);
    try {
      const thread = makeThread({ channelId: "slack:CGARDEN", id: "slack:CGARDEN:1788.300", name: "garden" }).thread;
      await h.deliverMessage({ callbacks, endpointId: endpoint.id, thread, message: makeMessage({ id: "1788.300", text: "@maya plan the garden", mentioned: true }), trigger: "mention" });
      await h.qualifySetupRoundTrip(service, endpoint.id);
      await service.test(endpoint.id);
      const issueId = (await service.listConversations(endpoint.id))[0]!.issueId!;

      // The cloud manages this connection's forms, and it's enrolled.
      const [current] = await db.update(chatEndpoints).set({ providerAccountId: "TPAPERCLIP" }).where(eq(chatEndpoints.id, endpoint.id)).returning();
      const setup = current!.setup as InternalSetupState, runtimeGeneration = Number(setup.runtimeGeneration ?? 1), instanceId = "instance-garden", digest = (text: string) => createHash("sha256").update(text).digest("hex");
      const binding = parseSlackFormBinding({ version: 1, instanceId, companyId, endpointId: endpoint.id, publicId: current!.publicId, connectionId: current!.connectionId, runtimeGeneration, teamId: "TPAPERCLIP", appId: "ATEST",
        eventBindingId: `slack-event:${digest("event")}`, credentialFingerprint: digest("credential") });
      const { credentialFingerprint: _credential, eventBindingId: bindingId, ...base } = binding;
      await db.update(chatEndpoints).set({ setup: { ...setup, slackCloudInstanceId: instanceId, slackCloudSubject: "owner-user",
        slackCloudEvents: { version: 1, bindingId, runtimeGeneration, teamId: binding.teamId, appId: binding.appId } } as InternalSetupState }).where(eq(chatEndpoints.id, endpoint.id));
      const actionId = await db.transaction(tx => stageSlackFormEnrollment(tx, { enrollment: { ...base, bindingId }, subject: "owner-user", environment: "test" }));
      await reconcileSlackFormEnrollment(db, { actionId, identity: { instanceId, environment: "test" }, resolveBotToken: async () => "xoxb-test", protocol: async () => ({ binding }) });

      // The agent asks over its own route, in its turn.
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "automation", startedAt: new Date(), contextSnapshot: { issueId } }).returning();
      await db.update(issues).set({ status: "in_progress", executionRunId: run!.id }).where(eq(issues.id, issueId));
      const app = express();
      app.use(express.json(), (req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "agent", agentId, companyId, runId: run!.id, source: "agent_jwt" }; next(); });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), errorHandler);
      const asked = await request(app).post(`/api/issues/${issueId}/interactions`).send({ kind: "ask_user_questions", continuationPolicy, title: "The garden", payload: { version: 1, title: "The garden", questions: [
        { id: "colour", prompt: "Which colour?", selectionMode: "single", required: true, options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] },
        { id: "why", prompt: "Why?", selectionMode: "single", required: true, options: [{ id: "own", label: "Type an answer", freeText: true }] }] } });
      expect(asked.status, JSON.stringify(asked.body)).toBe(201);
      const [stored] = await db.execute<{ marked: boolean }>(sql`select coalesce(payload->'answerStartsTurn' = 'true'::jsonb, false) as marked from issue_thread_interactions where id = ${asked.body.id}::uuid`);
      expect({ marked: stored!.marked, shown: JSON.stringify(asked.body).includes("answerStartsTurn") }).toEqual({ marked, shown: false });

      // The server's own worker posts it, and lets its form open.
      runtime.endpoints.get(endpoint.id)!.postResultIds.push("1788.901");
      await service.processPendingPublications();
      const posted = await db.select({ state: chatPublications.state }).from(chatPublications).where(and(eq(chatPublications.issueId, issueId), sql`${chatPublications.payload}->>'interactionId' = ${asked.body.id}`));
      const forms = await db.select({ id: chatActions.id }).from(chatActions).where(and(eq(chatActions.endpointId, endpoint.id), eq(chatActions.kind, "slack_form_grant")));
      expect({ posted, forms: forms.length }).toEqual({ posted: [{ state: "published" }], forms: 1 });
    } finally { await h.retirePublicationFixture(service, endpoint.id); }
  }, 120_000);
});
