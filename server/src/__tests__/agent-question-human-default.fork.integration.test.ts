// Ours (fork-only): a question an agent raises on a person's own task can be answered only by a person when
// the caller gives no resolver policy. The existing human_only policy applies; an agent's explicit anyone request
// by the route still wins and the created card and its activity row record that the caller asked for it (the
// request_human_input tool offers no such choice for questions). A repeated create finds its card again. A question a person
// asks, and a question on a task that belongs to no person, keep the default anyone answer policy. Real PostgreSQL,
// the real request_human_input tool execute path, and the real issue routes; nothing is mocked.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { activityLog, agents, heartbeatRuns, issues, issueThreadInteractions } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

type AgentFixture = { id: string; runId: string };

const questionPayload = {
  version: 1 as const,
  questions: [{
    id: "scope",
    prompt: "Which scope?",
    selectionMode: "single" as const,
    required: true,
    options: [
      { id: "current", label: "Current" },
      { id: "all", label: "All" },
    ],
  }],
};

const answers = { answers: [{ questionId: "scope", optionIds: ["current"] }] };

describeEmbeddedPostgres("an agent's question on a person's task answers only to a person by default", () => {
  const ctx = useEmbeddedPostgres("paperclip-agent-question-human-default-");

  async function seedAgent(companyId: string, name: string): Promise<AgentFixture> {
    const agentId = randomUUID();
    const runId = randomUUID();
    await ctx.db.insert(agents).values({
      id: agentId,
      companyId,
      name,
      role: "engineer",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: {},
      permissions: {},
    });
    return { id: agentId, runId };
  }

  async function bindNativeRun(
    companyId: string,
    agent: AgentFixture,
    issueId: string,
  ) {
    await ctx.db.insert(heartbeatRuns).values({
      id: agent.runId,
      companyId,
      agentId: agent.id,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      invocationSource: "assignment",
      triggerDetail: "system",
      startedAt: new Date(),
      contextSnapshot: { issueId },
    });
    await ctx.db.update(issues).set({ executionRunId: agent.runId }).where(eq(issues.id, issueId));
  }

  async function addAgentRun(companyId: string, agent: AgentFixture, issueId: string | null) {
    await ctx.db.insert(heartbeatRuns).values({
      id: agent.runId,
      companyId,
      agentId: agent.id,
      status: "running",
      invocationSource: "manual",
      startedAt: new Date(),
      contextSnapshot: issueId ? { issueId } : {},
    });
  }

  async function seedIssue(companyId: string, values: {
    createdByUserId?: string | null;
    createdByAgentId?: string | null;
    assigneeUserId?: string | null;
    assigneeAgentId?: string | null;
  }) {
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({
      id: issueId,
      companyId,
      title: "A person's task",
      status: "in_progress",
      workMode: "standard",
      priority: "medium",
      createdByUserId: values.createdByUserId ?? null,
      createdByAgentId: values.createdByAgentId ?? null,
      assigneeUserId: values.assigneeUserId ?? null,
      assigneeAgentId: values.assigneeAgentId ?? null,
    });
    return issueId;
  }

  const agentActor = (companyId: string, agent: AgentFixture) => ({
    type: "agent" as const,
    source: "agent_jwt" as const,
    agentId: agent.id,
    companyId,
    runId: agent.runId,
  });

  async function askThroughLiveTool(input: {
    companyId: string;
    agent: AgentFixture;
    issueId: string;
    idempotencyKey: string;
  }) {
    const authority = new PaperclipRunnerToolAuthority(ctx.db, {
      companyId: input.companyId,
      agentId: input.agent.id,
      issueId: input.issueId,
      runId: input.agent.runId,
    });
    return authority.execute({
      tool: "request_human_input",
      callId: `call-${input.idempotencyKey}`,
      arguments: {
        idempotencyKey: input.idempotencyKey,
        interactionKind: "questions",
        title: "Which scope?",
        prompt: "Choose a scope.",
        continuationPolicy: "wake_assignee",
        payload: questionPayload,
      },
    }) as Promise<{ interaction: { id: string; effectiveResolverPolicy: string } }>;
  }

  async function answerThroughRoute(input: {
    actor: Record<string, unknown>;
    issueId: string;
    interactionId: string;
  }) {
    const app = routeApp(ctx.db, input.actor as never, issueRoutes);
    return request(app)
      .post(`/api/issues/${input.issueId}/interactions/${input.interactionId}/respond`)
      .send(answers);
  }

  async function activityRows(companyId: string, issueId: string) {
    return ctx.db
      .select()
      .from(activityLog)
      .where(and(
        eq(activityLog.companyId, companyId),
        eq(activityLog.entityId, issueId),
        eq(activityLog.action, "issue.thread_interaction_created"),
      ));
  }

  it("(a) live tool: an agent's question on a person-created task defaults to human_only; an agent's answer is refused and a person's is accepted", async () => {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Live tool default");
    const asker = await seedAgent(companyId, "Asker");
    const peer = await seedAgent(companyId, "Peer");
    const issueId = await seedIssue(companyId, { createdByUserId: userId, assigneeAgentId: asker.id });
    await bindNativeRun(companyId, asker, issueId);
    await addAgentRun(companyId, peer, issueId);

    const created = await askThroughLiveTool({
      companyId,
      agent: asker,
      issueId,
      idempotencyKey: "live-default",
    });
    const cardId = created.interaction.id;

    const agentAnswer = await answerThroughRoute({
      actor: agentActor(companyId, peer),
      issueId,
      interactionId: cardId,
    });
    expect({ status: agentAnswer.status, code: agentAnswer.body.code })
      .toEqual({ status: 403, code: "interaction_human_only" });

    const personAnswer = await answerThroughRoute({ actor, issueId, interactionId: cardId });
    expect({ status: personAnswer.status, outcome: personAnswer.body.status })
      .toEqual({ status: 200, outcome: "answered" });

    const [stored] = await ctx.db
      .select()
      .from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, cardId));
    expect(stored).toMatchObject({
      requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only",
      resolverPolicyProvenance: "inherited",
      createdByAgentId: asker.id,
    });
    const [activity] = await activityRows(companyId, issueId);
    expect(activity).toMatchObject({ agentId: asker.id, details: { interactionId: cardId, requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only", resolverPolicyProvenance: "inherited" } });
  }, 60_000);

  it("(a) route: an agent's question on a task assigned to a person defaults to human_only; an agent's answer is refused and a person's is accepted", async () => {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Route default");
    const asker = await seedAgent(companyId, "Asker");
    const peer = await seedAgent(companyId, "Peer");
    const issueId = await seedIssue(companyId, {
      createdByAgentId: asker.id,
      assigneeUserId: userId,
    });
    await addAgentRun(companyId, asker, null);
    await addAgentRun(companyId, peer, issueId);

    const app = routeApp(ctx.db, agentActor(companyId, asker) as never, issueRoutes);
    const created = await request(app)
      .post(`/api/issues/${issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        idempotencyKey: "route-default",
        title: "Which scope?",
        continuationPolicy: "wake_assignee",
        payload: questionPayload,
      });
    expect(created.status).toBe(201);

    const agentAnswer = await answerThroughRoute({
      actor: agentActor(companyId, peer),
      issueId,
      interactionId: created.body.id,
    });
    expect({ status: agentAnswer.status, code: agentAnswer.body.code })
      .toEqual({ status: 403, code: "interaction_human_only" });

    const personAnswer = await answerThroughRoute({ actor, issueId, interactionId: created.body.id });
    expect({ status: personAnswer.status, outcome: personAnswer.body.status })
      .toEqual({ status: 200, outcome: "answered" });

    expect(created.body).toMatchObject({
      requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only",
      resolverPolicyProvenance: "inherited",
      createdByAgentId: asker.id,
    });
  }, 60_000);

  it.each(["the person is taken off the task", "the card is from a build whose default was anyone"] as const)(
    "the same create request finds its card again when %s", async (change) => {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Repeated create");
    const asker = await seedAgent(companyId, "Asker");
    const issueId = await seedIssue(companyId, { createdByAgentId: asker.id, assigneeUserId: userId });
    await addAgentRun(companyId, asker, null);
    const create = (extra: Record<string, unknown> = {}) => request(routeApp(ctx.db, agentActor(companyId, asker) as never, issueRoutes))
      .post(`/api/issues/${issueId}/interactions`)
      .send({ kind: "ask_user_questions", idempotencyKey: "repeated", title: "Which scope?", continuationPolicy: "wake_assignee", payload: questionPayload, ...extra });
    const first = await create();
    expect(first.status, JSON.stringify(first.body)).toBe(201);

    const leaves = change === "the person is taken off the task";
    if (leaves) await ctx.db.update(issues).set({ assigneeUserId: null }).where(eq(issues.id, issueId));
    else await ctx.db.update(issueThreadInteractions).set({ requestedResolverPolicy: "anyone", effectiveResolverPolicy: "anyone" })
      .where(eq(issueThreadInteractions.id, first.body.id));

    const again = await create();
    expect({ status: again.status, id: again.body.id, policy: again.body.effectiveResolverPolicy })
      .toEqual({ status: 201, id: first.body.id, policy: leaves ? "human_only" : "anyone" });
    // Naming a policy, or asking something else under the same key, is still another request.
    expect((await create({ resolverPolicy: "not_creator" })).status).toBe(409);
    expect((await create({ title: "Another question" })).status).toBe(409);
    expect(await ctx.db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId)))
      .toEqual([{ id: first.body.id }]);
  }, 60_000);

  it("(b) route: an explicit anyone request still wins and the card and activity row name the requesting agent", async () => {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Route explicit anyone");
    const asker = await seedAgent(companyId, "Asker");
    const peer = await seedAgent(companyId, "Peer");
    const issueId = await seedIssue(companyId, { createdByAgentId: asker.id, assigneeUserId: userId });
    await addAgentRun(companyId, asker, null);
    await addAgentRun(companyId, peer, issueId);

    const app = routeApp(ctx.db, agentActor(companyId, asker) as never, issueRoutes);
    const created = await request(app)
      .post(`/api/issues/${issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        idempotencyKey: "route-anyone",
        title: "Which scope?",
        continuationPolicy: "wake_assignee",
        resolverPolicy: "anyone",
        payload: questionPayload,
      });
    expect(created.status).toBe(201);
    expect(created.body).toMatchObject({
      requestedResolverPolicy: "anyone",
      effectiveResolverPolicy: "anyone",
      resolverPolicyProvenance: "explicit",
      createdByAgentId: asker.id,
    });
    const [activity] = await activityRows(companyId, issueId);
    expect(activity).toMatchObject({
      actorType: "agent",
      actorId: asker.id,
      agentId: asker.id,
      details: {
        interactionId: created.body.id,
        requestedResolverPolicy: "anyone",
        effectiveResolverPolicy: "anyone",
        resolverPolicyProvenance: "explicit",
        effectiveResolverPolicySource: "requested",
      },
    });

    const agentAnswer = await answerThroughRoute({
      actor: agentActor(companyId, peer),
      issueId,
      interactionId: created.body.id,
    });
    expect({ status: agentAnswer.status, outcome: agentAnswer.body.status })
      .toEqual({ status: 200, outcome: "answered" });
  }, 60_000);

  it.each(["created by", "assigned to"] as const)("a question to another agent on a task %s a person can still be answered by that agent", async (how) => {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Agent asks agent");
    const asker = await seedAgent(companyId, "Asker");
    const peer = await seedAgent(companyId, "Peer");
    const issueId = await seedIssue(companyId, how === "created by"
      ? { createdByUserId: userId, assigneeAgentId: asker.id } : { createdByAgentId: asker.id, assigneeUserId: userId });
    await addAgentRun(companyId, asker, how === "created by" ? issueId : null);
    await addAgentRun(companyId, peer, issueId);

    const created = await request(routeApp(ctx.db, agentActor(companyId, asker) as never, issueRoutes))
      .post(`/api/issues/${issueId}/interactions`)
      .send({ kind: "ask_user_questions", idempotencyKey: "to-an-agent", title: "Which scope?", continuationPolicy: "wake_assignee",
        addresseeAgentId: peer.id, payload: questionPayload });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    expect(created.body).toMatchObject({ addresseeAgentId: peer.id, effectiveResolverPolicy: "anyone" });

    const agentAnswer = await answerThroughRoute({ actor: agentActor(companyId, peer), issueId, interactionId: created.body.id });
    expect({ status: agentAnswer.status, outcome: agentAnswer.body.status }).toEqual({ status: 200, outcome: "answered" });
  }, 60_000);

  it("(c) a question a person raises stays answerable by anyone", async () => {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Person raised");
    const asker = await seedAgent(companyId, "Asker");
    const peer = await seedAgent(companyId, "Peer");
    const issueId = await seedIssue(companyId, { createdByUserId: userId, assigneeAgentId: asker.id });
    await addAgentRun(companyId, peer, issueId);

    const app = routeApp(ctx.db, actor as never, issueRoutes);
    const created = await request(app)
      .post(`/api/issues/${issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        idempotencyKey: "person-raised",
        title: "Which scope?",
        continuationPolicy: "wake_assignee",
        payload: questionPayload,
      });
    expect(created.status).toBe(201);
    expect(created.body).toMatchObject({
      requestedResolverPolicy: "anyone",
      effectiveResolverPolicy: "anyone",
      resolverPolicyProvenance: "inherited",
      createdByUserId: userId,
    });

    const agentAnswer = await answerThroughRoute({
      actor: agentActor(companyId, peer),
      issueId,
      interactionId: created.body.id,
    });
    expect({ status: agentAnswer.status, outcome: agentAnswer.body.status })
      .toEqual({ status: 200, outcome: "answered" });
  }, 60_000);

  it("(c) a question an agent raises on a task with no person stays answerable by anyone", async () => {
    const { companyId } = await seedCompanyWithBoardAccess(ctx.db, "No person task");
    const asker = await seedAgent(companyId, "Asker");
    const peer = await seedAgent(companyId, "Peer");
    const issueId = await seedIssue(companyId, { createdByAgentId: asker.id, assigneeAgentId: asker.id });
    await bindNativeRun(companyId, asker, issueId);
    await addAgentRun(companyId, peer, issueId);

    const created = await askThroughLiveTool({
      companyId,
      agent: asker,
      issueId,
      idempotencyKey: "no-person-default",
    });
    expect(created.interaction).toMatchObject({
      requestedResolverPolicy: "anyone",
      effectiveResolverPolicy: "anyone",
      resolverPolicyProvenance: "inherited",
      createdByAgentId: asker.id,
    });

    const agentAnswer = await answerThroughRoute({
      actor: agentActor(companyId, peer),
      issueId,
      interactionId: created.interaction.id,
    });
    expect({ status: agentAnswer.status, outcome: agentAnswer.body.status })
      .toEqual({ status: 200, outcome: "answered" });
  }, 60_000);
});
