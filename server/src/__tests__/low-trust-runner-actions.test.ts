// test-budget:allow-standalone-db: a never-OK guard on the runner's outward actions needs the real authority, run rows, tool policies and interaction service together; the owning suite is an upstream file that fork cases may not extend
/**
 * The runner's outward actions (a card in the task thread, a deliverable, a task
 * title, task dependencies, feedback) ask the tool-access policy before they
 * write, with the run's project, routine, task and trust. A block policy refuses
 * them, and a run whose trust resolves low-trust may use one only if its boundary
 * names the action's class. A trusted run elsewhere is not affected.
 */
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, createDb, heartbeatRuns, issueThreadInteractions, issues, projects, routines, toolPolicies,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

type Db = ReturnType<typeof createDb>;

const INBOUND_DEFAULT_CLASSES = ["git.read", "github.pr.read", "tests.local"];

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the runner's outward actions", () => {
  let db: Db;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let companyId: string;
  let agentId: string;
  let mailProjectId: string;
  let otherProjectId: string;

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-low-trust-runner-actions-");
    db = createDb(temp.connectionString);
    const [company] = await db.insert(companies).values({ name: "Runner actions", issuePrefix: `RA${randomUUID().slice(0, 6).toUpperCase()}` }).returning();
    companyId = company!.id;
    const [agent] = await db.insert(agents).values({
      companyId, name: "Runner agent", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, status: "active",
    }).returning();
    agentId = agent!.id;
    const [mail, other] = await db.insert(projects).values([{ companyId, name: "Intake" }, { companyId, name: "Elsewhere" }]).returning();
    mailProjectId = mail!.id;
    otherProjectId = other!.id;
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  /** A task of agent A in a project, with a native run bound to it. A low-trust task carries the policy outside-text intake writes. */
  async function startTask(input: { projectId: string; lowTrustClasses?: string[]; routineId?: string }) {
    const issueId = randomUUID();
    const executionPolicy = input.lowTrustClasses ? {
      mode: "normal", commentRequired: true, stages: [],
      authorizationPolicy: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        trustBoundary: {
          mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId: issueId, issueIds: [issueId],
          allowedAgentIds: [agentId], allowedToolClasses: input.lowTrustClasses, allowedSecretBindingIds: [],
        },
      },
    } : null;
    await db.insert(issues).values({
      id: issueId, companyId, projectId: input.projectId, title: "Task", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, ...(executionPolicy ? { executionPolicy } : {}),
    });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      invocationSource: "assignment", triggerDetail: "system",
      contextSnapshot: { issueId, projectId: input.projectId, ...(input.routineId ? { routineId: input.routineId } : {}) },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    return { issueId, runId, authority: new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }) };
  }

  const card = (key: string) => ({
    tool: "request_human_input", callId: `call-${key}`,
    arguments: {
      idempotencyKey: key, interactionKind: "checkbox", title: "Pick", prompt: "Which one?", continuationPolicy: "wake_assignee",
      payload: { options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] },
    },
  });
  const cardsOn = (issueId: string) => db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));

  async function block(name: string, selectors: Record<string, unknown>) {
    const [policy] = await db.insert(toolPolicies).values({ companyId, name, policyType: "block", selectors, enabled: true }).returning();
    return policy!;
  }
  const removePolicy = (id: string) => db.delete(toolPolicies).where(eq(toolPolicies.id, id));

  it("RED 1: a block policy on the project refuses a card from a run on a task in it, and writes none", async () => {
    for (const selectors of [
      { projectIds: [mailProjectId], toolNames: ["request_human_input"] },
      { projectIds: [mailProjectId] },
    ]) {
      const policy = await block("Block the intake project", selectors);
      try {
        const { issueId, authority } = await startTask({ projectId: mailProjectId });
        await expect(authority.execute(card("blocked"))).rejects.toMatchObject({ status: 403 });
        expect(await cardsOn(issueId)).toEqual([]);
      } finally {
        await removePolicy(policy.id);
      }
    }
  });

  it("RED 1b: a block policy on a routine refuses a card from that routine's run", async () => {
    const [routine] = await db.insert(routines).values({ companyId, projectId: otherProjectId, title: "Mail intake", assigneeAgentId: agentId }).returning();
    const policy = await block("Block the routine", { routineIds: [routine!.id], toolNames: ["request_human_input"] });
    try {
      const { issueId, authority } = await startTask({ projectId: otherProjectId, routineId: routine!.id });
      await expect(authority.execute(card("routine"))).rejects.toMatchObject({ status: 403 });
      expect(await cardsOn(issueId)).toEqual([]);
    } finally {
      await removePolicy(policy.id);
    }
  });

  it("RED 2: a trusted run elsewhere raises its card as before, with the block in force", async () => {
    const policy = await block("Block the intake project", { projectIds: [mailProjectId] });
    try {
      const { issueId, authority } = await startTask({ projectId: otherProjectId });
      expect(await authority.execute(card("elsewhere"))).toMatchObject({ disposition: "applied", interaction: { kind: "request_checkbox_confirmation", status: "pending" } });
      expect(await cardsOn(issueId)).toHaveLength(1);
    } finally {
      await removePolicy(policy.id);
    }
  });

  it("RED 3: a low-trust run's card is refused unless its boundary names the card class", async () => {
    const refused = await startTask({ projectId: otherProjectId, lowTrustClasses: INBOUND_DEFAULT_CLASSES });
    await expect(refused.authority.execute(card("low-trust"))).rejects.toMatchObject({ status: 403 });
    expect(await cardsOn(refused.issueId)).toEqual([]);
    const allowed = await startTask({ projectId: otherProjectId, lowTrustClasses: ["runner.human_input"] });
    expect(await allowed.authority.execute(card("low-trust-allowed"))).toMatchObject({ disposition: "applied" });
    expect(await cardsOn(allowed.issueId)).toHaveLength(1);
  });

  it("refuses a card, and the decision itself refuses, when the run's trust policy cannot be resolved", async () => {
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId, companyId, projectId: otherProjectId, title: "Task", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, executionPolicy: { authorizationPolicy: { trustPreset: "not-a-preset" } },
    });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId, projectId: otherProjectId },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    await expect(authority.execute(card("unresolved"))).rejects.toMatchObject({ status: 403 });
    expect(await cardsOn(issueId)).toEqual([]);
    // The runner stops this run earlier, on the policy itself. The decision does not rely on that.
    expect(await toolAccessPolicyService(db).decideRunnerAction({
      companyId, actor: { actorType: "agent", actorId: agentId, agentId },
      runContext: { heartbeatRunId: runId, issueId, projectId: otherProjectId },
      request: { toolName: "request_human_input", providerType: "paperclip_runner_action" },
    })).toMatchObject({ allowed: false, reasonCode: "deny_low_trust_boundary" });
  });

  // The other outward actions take the same check. Each is refused for a low-trust run before it reads its
  // arguments, and a block policy on the project refuses it too.
  const otherActions: Array<{ tool: string; arguments: Record<string, unknown>; toolClass: string; effect: (issueId: string) => Promise<unknown> }> = [
    { tool: "set_task_title", arguments: { title: "Renamed", idempotencyKey: "title" }, toolClass: "runner.task_metadata",
      effect: async (issueId) => (await db.select({ title: issues.title }).from(issues).where(eq(issues.id, issueId)))[0]!.title },
    { tool: "set_dependencies", arguments: { blockedByTaskIds: [], idempotencyKey: "deps" }, toolClass: "runner.task_metadata",
      effect: async (issueId) => (await db.select({ version: issues.statusVersion }).from(issues).where(eq(issues.id, issueId)))[0]!.version },
    { tool: "submit_complaint", arguments: { body: "Not working", idempotencyKey: "feedback" }, toolClass: "runner.feedback",
      effect: async () => null },
    { tool: "register_deliverable", arguments: { idempotencyKey: "deliverable" }, toolClass: "runner.deliverable",
      effect: async () => null },
  ];

  it.each(otherActions)("RED 4: $tool is refused for a low-trust run and for a blocked project", async ({ tool, arguments: args, effect }) => {
    const lowTrust = await startTask({ projectId: otherProjectId, lowTrustClasses: INBOUND_DEFAULT_CLASSES });
    const before = await effect(lowTrust.issueId);
    await expect(lowTrust.authority.execute({ tool, callId: `low-${tool}`, arguments: args })).rejects.toMatchObject({ status: 403 });
    expect(await effect(lowTrust.issueId)).toEqual(before);
    const policy = await block("Block the intake project", { projectIds: [mailProjectId] });
    try {
      const blocked = await startTask({ projectId: mailProjectId });
      const blockedBefore = await effect(blocked.issueId);
      await expect(blocked.authority.execute({ tool, callId: `block-${tool}`, arguments: args })).rejects.toMatchObject({ status: 403 });
      expect(await effect(blocked.issueId)).toEqual(blockedBefore);
    } finally {
      await removePolicy(policy.id);
    }
  });

  it.each(otherActions.filter(({ tool }) => tool !== "register_deliverable"))("RED 5: $tool works for a trusted run, and for a low-trust run whose boundary names its class", async ({ tool, arguments: args, toolClass }) => {
    const trusted = await startTask({ projectId: otherProjectId });
    await expect(trusted.authority.execute({ tool, callId: `trusted-${tool}`, arguments: args })).resolves.toBeDefined();
    const allowed = await startTask({ projectId: otherProjectId, lowTrustClasses: [toolClass] });
    await expect(allowed.authority.execute({ tool, callId: `allowed-${tool}`, arguments: args })).resolves.toBeDefined();
  });
});
