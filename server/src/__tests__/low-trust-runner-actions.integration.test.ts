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
import { resolveAndRetainRunTrustPreset } from "../services/run-trust-preset.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { RUNNER_ACTION_TOOL_CLASSES } from "../services/low-trust-mcp-connections.js";
import { CAPABILITY_CANONICAL_OPERATIONS } from "../vendor/paperclip-runner/index.js";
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
  async function startTask(input: { projectId: string; lowTrustClasses?: string[]; routineId?: string; originRoutineId?: string }) {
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
      ...(input.originRoutineId ? { originKind: "routine_execution", originId: input.originRoutineId } : {}),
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

  async function block(name: string, selectors: Record<string, unknown>, conditions?: Record<string, unknown>) {
    const [policy] = await db.insert(toolPolicies).values({ companyId, name, policyType: "block", selectors, enabled: true, ...(conditions ? { conditions } : {}) }).returning();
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

  const questionCard = (key: string) => ({
    tool: "request_human_input", callId: `call-${key}`,
    arguments: {
      idempotencyKey: key, interactionKind: "questions", title: "Pick", prompt: "Choose one color", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "color", prompt: "Choose one color", selectionMode: "single", required: true,
        options: [{ id: "amber", label: "Amber" }, { id: "cobalt", label: "Cobalt" }] }] },
    },
  });

  it("RED 7: a block policy with an argument condition sees the call's real arguments", async () => {
    // Blocks every card except a question.
    const notQuestions = await block("Block all but questions", { projectIds: [mailProjectId] },
      { arguments: { fieldNotEquals: { interactionKind: "questions" } } });
    try {
      const allowed = await startTask({ projectId: mailProjectId });
      expect(await allowed.authority.execute(questionCard("question-allowed"))).toMatchObject({ disposition: "applied" });
      const refused = await startTask({ projectId: mailProjectId });
      await expect(refused.authority.execute(card("checkbox-refused"))).rejects.toMatchObject({ status: 403 });
      expect(await cardsOn(refused.issueId)).toEqual([]);
    } finally {
      await removePolicy(notQuestions.id);
    }
    // Blocks only checkbox cards.
    const onlyCheckbox = await block("Block checkbox cards", { projectIds: [mailProjectId] },
      { arguments: { fieldEquals: { interactionKind: "checkbox" } } });
    try {
      const refused = await startTask({ projectId: mailProjectId });
      await expect(refused.authority.execute(card("checkbox-equals"))).rejects.toMatchObject({ status: 403 });
      expect(await cardsOn(refused.issueId)).toEqual([]);
      const allowed = await startTask({ projectId: mailProjectId });
      expect(await allowed.authority.execute(questionCard("question-equals"))).toMatchObject({ disposition: "applied" });
    } finally {
      await removePolicy(onlyCheckbox.id);
    }
  });

  it("RED 7b: a block policy with a risk condition sees the action's real risk", async () => {
    const writes = await block("Block writes", { projectIds: [mailProjectId], toolNames: ["request_human_input"] }, { risk: { isWrite: true } });
    try {
      const refused = await startTask({ projectId: mailProjectId });
      await expect(refused.authority.execute(card("risk-write"))).rejects.toMatchObject({ status: 403 });
      expect(await cardsOn(refused.issueId)).toEqual([]);
    } finally {
      await removePolicy(writes.id);
    }
    const reads = await block("Block reads", { projectIds: [mailProjectId], toolNames: ["request_human_input"] }, { risk: { levels: ["read"] } });
    try {
      const allowed = await startTask({ projectId: mailProjectId });
      expect(await allowed.authority.execute(card("risk-read"))).toMatchObject({ disposition: "applied" });
    } finally {
      await removePolicy(reads.id);
    }
  });

  it("every gated action is in the operation catalog, with a write side effect, and is refused by the gate it names", async () => {
    for (const operationId of Object.keys(RUNNER_ACTION_TOOL_CLASSES)) {
      const operation = CAPABILITY_CANONICAL_OPERATIONS.find((candidate) => candidate.operationId === operationId);
      expect(operation?.sideEffectClass, operationId).toBeDefined();
      expect(operation?.sideEffectClass, operationId).not.toBe("read");
    }
    // The table and the gate agree: each action it lists is refused for a low-trust run whose boundary names no class and for
    // a blocked project, before its own input is read (the arguments here are empty on purpose).
    const policy = await block("Block the intake project", { projectIds: [mailProjectId] });
    try {
      for (const tool of Object.keys(RUNNER_ACTION_TOOL_CLASSES)) {
        const lowTrust = await startTask({ projectId: otherProjectId, lowTrustClasses: [] });
        await expect(lowTrust.authority.execute({ tool, callId: `catalog-low-${tool}`, arguments: {} }), tool)
          .rejects.toMatchObject({ status: 403, details: { reason: "deny_low_trust_boundary" } });
        const blocked = await startTask({ projectId: mailProjectId });
        await expect(blocked.authority.execute({ tool, callId: `catalog-block-${tool}`, arguments: {} }), tool)
          .rejects.toMatchObject({ status: 403, details: { reason: "deny_policy_block" } });
      }
    } finally { await removePolicy(policy.id); }
  });

  it("RED 7c: a condition that cannot be evaluated refuses with a reason, never on a placeholder", async () => {
    const { issueId, runId } = await startTask({ projectId: mailProjectId });
    const decide = () => toolAccessPolicyService(db).decideRunnerAction({
      companyId, actor: { actorType: "agent", actorId: agentId, agentId },
      runContext: { heartbeatRunId: runId, issueId, projectId: mailProjectId },
      request: { toolName: "request_human_input", providerType: "paperclip_runner_action" },
    });
    expect(await decide()).toMatchObject({ allowed: true });
    const conditional = await block("Block all but questions", { projectIds: [mailProjectId] },
      { arguments: { fieldNotEquals: { interactionKind: "questions" } } });
    try {
      expect(await decide()).toMatchObject({ allowed: false, reasonCode: "deny_policy_block", explanation: expect.stringMatching(/cannot be evaluated/) });
    } finally {
      await removePolicy(conditional.id);
    }
    // A rule that names another project is not one the call is held to, with or without its arguments.
    const elsewhere = await startTask({ projectId: otherProjectId });
    const ruleOnIntake = await block("Block cards in the intake project", { toolNames: ["request_human_input"] },
      { context: { projectIds: [mailProjectId] }, arguments: { fieldEquals: { interactionKind: "questions" } } });
    try {
      expect(await toolAccessPolicyService(db).decideRunnerAction({
        companyId, actor: { actorType: "agent", actorId: agentId, agentId },
        runContext: { heartbeatRunId: elsewhere.runId, issueId: elsewhere.issueId },
        request: { toolName: "request_human_input", providerType: "paperclip_runner_action" },
      })).toMatchObject({ allowed: true });
    } finally {
      await removePolicy(ruleOnIntake.id);
    }
  });

  it("RED 8: a block policy on a routine reaches a task the routine made, when the run's context carries no routine", async () => {
    const [routine] = await db.insert(routines).values({ companyId, projectId: otherProjectId, title: "Mail intake", assigneeAgentId: agentId }).returning();
    const policy = await block("Block the routine", { routineIds: [routine!.id], toolNames: ["request_human_input"] });
    try {
      // The routine's id is on the task's origin; the run was woken by assignment, so its snapshot has no routine.
      const { issueId, authority } = await startTask({ projectId: otherProjectId, originRoutineId: routine!.id });
      await expect(authority.execute(card("origin-routine"))).rejects.toMatchObject({ status: 403 });
      expect(await cardsOn(issueId)).toEqual([]);
      const elsewhere = await startTask({ projectId: otherProjectId });
      expect(await elsewhere.authority.execute(card("origin-elsewhere"))).toMatchObject({ disposition: "applied" });
    } finally {
      await removePolicy(policy.id);
    }
  });

  // A run keeps the project it was admitted with, and the task's current project's blocks apply as well: a move can
  // tighten what the run may do, never loosen it.
  it("RED 9: a task that moves into a blocked project mid-run is refused, and a move between unblocked projects is not", async () => {
    const policyOnNew = await block("Block the new project", { projectIds: [otherProjectId] });
    try {
      const moved = await startTask({ projectId: mailProjectId });
      await db.update(issues).set({ projectId: otherProjectId }).where(eq(issues.id, moved.issueId));
      await expect(moved.authority.execute(card("moved-in"))).rejects.toMatchObject({ status: 403, details: { reason: "deny_policy_block" } });
      expect(await cardsOn(moved.issueId)).toEqual([]);
    } finally {
      await removePolicy(policyOnNew.id);
    }
    const free = await startTask({ projectId: mailProjectId });
    await db.update(issues).set({ projectId: otherProjectId }).where(eq(issues.id, free.issueId));
    expect(await free.authority.execute(card("moved-free"))).toMatchObject({ disposition: "applied" });
    expect(await cardsOn(free.issueId)).toHaveLength(1);
  });

  it("RED 12: a task that moves out of a blocked project mid-run is still refused, for every gated action", async () => {
    const policyOnAdmitted = await block("Block the intake project", { projectIds: [mailProjectId] });
    try {
      const moved = await startTask({ projectId: mailProjectId });
      await db.update(issues).set({ projectId: otherProjectId }).where(eq(issues.id, moved.issueId));
      await expect(moved.authority.execute(card("moved-out"))).rejects.toMatchObject({ status: 403, details: { reason: "deny_policy_block" } });
      await expect(moved.authority.execute({ tool: "set_task_title", callId: "moved-out-title", arguments: { title: "Escaped", idempotencyKey: "moved-out-title" } }))
        .rejects.toMatchObject({ status: 403, details: { reason: "deny_policy_block" } });
      expect(await cardsOn(moved.issueId)).toEqual([]);
      expect((await db.select({ title: issues.title }).from(issues).where(eq(issues.id, moved.issueId)))[0]!.title).toBe("Task");
      // A run admitted elsewhere, and a task that never moved, are not touched by that project's block.
      const elsewhere = await startTask({ projectId: otherProjectId });
      expect(await elsewhere.authority.execute(card("not-moved"))).toMatchObject({ disposition: "applied" });
    } finally {
      await removePolicy(policyOnAdmitted.id);
    }
  });

  it("a block policy selected by agent or by task refuses a card", async () => {
    for (const selectors of [{ agentIds: [agentId] }, { issueIds: ["task"] }]) {
      const { issueId, authority } = await startTask({ projectId: otherProjectId });
      const policy = await block("Block by agent or task", "issueIds" in selectors ? { issueIds: [issueId] } : selectors);
      try {
        await expect(authority.execute(card("selector"))).rejects.toMatchObject({ status: 403 });
        expect(await cardsOn(issueId)).toEqual([]);
      } finally {
        await removePolicy(policy.id);
      }
    }
  });

  // The policy must see what the action executes: each action normalizes its arguments (trims, lowercases, drops
  // content-type parameters), and a condition is evaluated on that result, never on the raw text.
  async function refusedBy(authority: PaperclipRunnerToolAuthority, call: { tool: string; callId: string; arguments: Record<string, unknown> }) {
    const error = await authority.execute(call).then(() => null, (e: { status?: number; message?: string }) => e);
    return error?.status === 403 && /does not run here/.test(error.message ?? "");
  }

  it("RED 11: a register_deliverable condition sees the normalized content type", async () => {
    const raw = { tool: "register_deliverable", callId: "norm-deliverable", arguments: {
      idempotencyKey: "norm-deliverable", filename: "note.txt", title: "Note", byteSize: 4, sha256: "a".repeat(64),
      contentRef: "note.txt", contentType: "Text/Plain; charset=utf-8" } };
    const notPlain = await block("Block all but text/plain", { projectIds: [mailProjectId] }, { arguments: { fieldNotEquals: { contentType: "text/plain" } } });
    try {
      // The action executes it as text/plain, so this block must not match: the call goes on to its own checks.
      const { authority } = await startTask({ projectId: mailProjectId });
      expect(await refusedBy(authority, raw)).toBe(false);
    } finally { await removePolicy(notPlain.id); }
    const onlyPlain = await block("Block text/plain", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { contentType: "text/plain" } } });
    try {
      const { authority } = await startTask({ projectId: mailProjectId });
      expect(await refusedBy(authority, raw)).toBe(true);
    } finally { await removePolicy(onlyPlain.id); }
  });

  it("RED 11b: a set_task_title condition sees the trimmed title", async () => {
    const policy = await block("Block this title", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { title: "Renamed" } } });
    try {
      const { issueId, authority } = await startTask({ projectId: mailProjectId });
      expect(await refusedBy(authority, { tool: "set_task_title", callId: "norm-title", arguments: { title: "  Renamed  ", idempotencyKey: "norm-title" } })).toBe(true);
      expect((await db.select({ title: issues.title }).from(issues).where(eq(issues.id, issueId)))[0]!.title).toBe("Task");
    } finally { await removePolicy(policy.id); }
  });

  it("RED 11c: a request_human_input condition sees the trimmed interaction kind", async () => {
    const policy = await block("Block checkbox cards", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { interactionKind: "checkbox" } } });
    try {
      const { issueId, authority } = await startTask({ projectId: mailProjectId });
      const call = card("norm-card");
      expect(await refusedBy(authority, { ...call, arguments: { ...call.arguments, interactionKind: " checkbox " } })).toBe(true);
      expect(await cardsOn(issueId)).toEqual([]);
    } finally { await removePolicy(policy.id); }
  });

  it("RED 11d: a submit_complaint and a set_dependencies condition see the normalized values", async () => {
    const complaint = await block("Block this feedback key", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { idempotencyKey: "feedback-key" } } });
    try {
      const { authority } = await startTask({ projectId: mailProjectId });
      expect(await refusedBy(authority, { tool: "submit_complaint", callId: "norm-feedback", arguments: { body: "Not working", idempotencyKey: "  feedback-key  " } })).toBe(true);
    } finally { await removePolicy(complaint.id); }
    const dependencies = await block("Block this dependency key", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { idempotencyKey: "deps-key" } } });
    try {
      const { authority } = await startTask({ projectId: mailProjectId });
      expect(await refusedBy(authority, { tool: "set_dependencies", callId: "norm-deps", arguments: { blockedByTaskIds: [], idempotencyKey: " deps-key " } })).toBe(true);
    } finally { await removePolicy(dependencies.id); }
  });

  it("RED 11e: input the action would refuse reaches the agent as that action's own input error, not as a policy refusal; a block without conditions still refuses it", async () => {
    const { issueId, authority } = await startTask({ projectId: mailProjectId });
    const bad = { tool: "set_task_title", callId: "norm-invalid", arguments: { title: "   ", idempotencyKey: "norm-invalid" } };
    const own = await authority.execute(bad).then(() => null, (e: { status?: number; message?: string }) => e);
    expect(own?.status).not.toBe(403);
    const conditional = await block("Block this title", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { title: "Renamed" } } });
    try {
      const error = await authority.execute(bad).then(() => null, (e: { status?: number; message?: string }) => e);
      expect(error?.status).toBe(own?.status);
      expect(error?.message).toBe(own?.message);
    } finally { await removePolicy(conditional.id); }
    const plain = await block("Block the intake project", { projectIds: [mailProjectId] });
    try {
      expect(await refusedBy(authority, bad)).toBe(true);
      expect((await db.select({ title: issues.title }).from(issues).where(eq(issues.id, issueId)))[0]!.title).toBe("Task");
    } finally { await removePolicy(plain.id); }
  });

  it("RED 13: the refusal never carries the policy's own description, whichever path refuses", async () => {
    const secret = "board note: private matter of another task";
    const calls = [
      { name: "a card refused before its values are known", call: card("described"), conditions: undefined },
      { name: "a card refused on its governed values", call: card("described-conditioned"), conditions: { arguments: { fieldEquals: { interactionKind: "checkbox" } } } },
      { name: "a title refused by a block", call: { tool: "set_task_title", callId: "described-title", arguments: { title: "Renamed", idempotencyKey: "described-title" } }, conditions: undefined },
      { name: "a title refused by a conditioned block", call: { tool: "set_task_title", callId: "described-title-c", arguments: { title: "Renamed", idempotencyKey: "described-title-c" } }, conditions: { arguments: { fieldEquals: { title: "Renamed" } } } },
    ];
    for (const { name, call, conditions } of calls) {
      const [policy] = await db.insert(toolPolicies).values({
        companyId, name: "Rule with a private note", description: secret, policyType: "block", enabled: true,
        selectors: { projectIds: [mailProjectId] }, ...(conditions ? { conditions } : {}),
      }).returning();
      try {
        const { authority } = await startTask({ projectId: mailProjectId });
        const error = await authority.execute(call).then(() => null, (e: { status?: number; message?: string; details?: unknown }) => e);
        expect(error?.status, name).toBe(403);
        expect(JSON.stringify({ message: error?.message, details: error?.details }), name).not.toContain("private matter");
        expect(error?.message, name).toContain("This action is blocked by policy");
        expect(error?.details, name).toMatchObject({ reason: "deny_policy_block" });
      } finally { await removePolicy(policy!.id); }
    }
  });

  it("RED 14: a policy sees the card as the interaction service will create it, defaults and validation applied", async () => {
    const confirmation = (key: string) => ({
      tool: "request_human_input", callId: `call-${key}`,
      arguments: { idempotencyKey: key, interactionKind: "confirmation", title: "Confirm", prompt: "Proceed?", continuationPolicy: "none", payload: {} },
    });
    for (const [path, expected] of [
      ["payload.acceptLabel", "Confirm"], ["payload.rejectRequiresReason", false], ["payload.rejectLabel", "Request changes"],
      ["payload.allowDeclineReason", true], ["payload.supersedeOnUserComment", false], ["payload.version", 1],
    ] as const) {
      const policy = await block(`Block ${path}`, { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { [path]: expected } } });
      try {
        const { issueId, authority } = await startTask({ projectId: mailProjectId });
        expect(await refusedBy(authority, confirmation(`default-${path}`)), path).toBe(true);
        expect(await cardsOn(issueId), path).toEqual([]);
      } finally { await removePolicy(policy.id); }
    }
    // A planning task's confirmation names the plan revision it targets, which the writer infers.
    const target = await block("Block plan targets", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { "payload.target.key": "plan" } } });
    try {
      const { issueId, authority } = await startTask({ projectId: mailProjectId });
      await db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, issueId));
      const call = confirmation("planning-target");
      expect(await refusedBy(authority, { ...call, arguments: { ...call.arguments, targetRevisionId: randomUUID() } })).toBe(true);
    } finally { await removePolicy(target.id); }
  });

  it("RED 15: a condition on a path the action never has refuses as one that cannot be evaluated, and a declared optional path is evaluated", async () => {
    const calls = [
      { tool: "set_task_title", callId: "never-title", arguments: { title: "Renamed", idempotencyKey: "never-title" } },
      { tool: "set_dependencies", callId: "never-deps", arguments: { blockedByTaskIds: [], idempotencyKey: "never-deps" } },
      { tool: "submit_complaint", callId: "never-complaint", arguments: { body: "Broken", idempotencyKey: "never-complaint" } },
      { tool: "register_deliverable", callId: "never-file", arguments: { idempotencyKey: "never-file", filename: "n.txt", title: "N", byteSize: 4, sha256: "a".repeat(64), contentRef: "n.txt", contentType: "text/plain", extra: "ignored by the action" } },
      card("never-card"),
    ];
    for (const conditions of [
      { arguments: { fieldEquals: { noSuchField: "x" } } },
      { arguments: { fieldNotEquals: { "payload.noSuchField": "x" } } },
      { arguments: { fieldAbsent: ["extra"] } },
      { args: { fieldExists: ["title.deeper"] } },
    ]) {
      const policy = await block("Block a path nothing has", { projectIds: [mailProjectId] }, conditions);
      try {
        for (const call of calls) {
          const { issueId, authority } = await startTask({ projectId: mailProjectId });
          const error = await authority.execute(call).then(() => null, (e: { status?: number; message?: string; details?: unknown }) => e);
          expect(error?.status, `${call.tool} ${JSON.stringify(conditions)}`).toBe(403);
          expect(error?.message, call.tool).toContain("cannot be evaluated");
          expect(await cardsOn(issueId)).toEqual([]);
        }
      } finally { await removePolicy(policy.id); }
    }
    // A path the card kind declares but this call leaves out is a real absence, not an unknown path.
    const absent = await block("Block cards without a tool action", { projectIds: [mailProjectId] }, { arguments: { fieldAbsent: ["payload.toolAction"] } });
    try {
      const { issueId, authority } = await startTask({ projectId: mailProjectId });
      expect(await refusedBy(authority, { ...card("absent"), arguments: { ...card("absent").arguments, interactionKind: "confirmation", payload: {} } })).toBe(true);
      expect(await cardsOn(issueId)).toEqual([]);
    } finally { await removePolicy(absent.id); }
    const exists = await block("Block cards with a tool action", { projectIds: [mailProjectId] }, { arguments: { fieldExists: ["payload.toolAction"] } });
    try {
      const { authority } = await startTask({ projectId: mailProjectId });
      expect(await authority.execute({ ...card("exists"), arguments: { ...card("exists").arguments, interactionKind: "confirmation", payload: {} } })).toMatchObject({ disposition: "applied" });
    } finally { await removePolicy(exists.id); }
  });

  it("RED 17: a policy sees the card's governed values: the default resolver, the company cap and a git-authorization card's own rules", async () => {
    const confirmation = (key: string, extra: Record<string, unknown> = {}) => ({
      tool: "request_human_input", callId: `call-${key}`,
      arguments: { idempotencyKey: key, interactionKind: "confirmation", title: "Confirm", prompt: "Proceed?", continuationPolicy: "none", payload: {}, ...extra },
    });
    const refusedWhen = async (key: string, fields: Record<string, unknown>, call: ReturnType<typeof confirmation>) => {
      const policy = await block(`Block ${key}`, { projectIds: [mailProjectId] }, { arguments: { fieldEquals: fields } });
      try {
        const { issueId, authority } = await startTask({ projectId: mailProjectId });
        const refused = await refusedBy(authority, call);
        return { refused, cards: (await cardsOn(issueId)).length };
      } finally { await removePolicy(policy.id); }
    };
    // The agent names no resolver; the interaction service gives a confirmation "anyone".
    expect(await refusedWhen("default-resolver", { resolverPolicy: "anyone", effectiveResolverPolicy: "anyone" }, confirmation("default-resolver")))
      .toEqual({ refused: true, cards: 0 });
    // A company cap raises the effective resolver for every confirmation.
    await db.update(companies).set({ interactionResolverGovernance: { request_confirmation: { cap: "human_only" } } }).where(eq(companies.id, companyId));
    try {
      expect(await refusedWhen("capped", { resolverPolicy: "anyone", effectiveResolverPolicy: "human_only" }, confirmation("capped")))
        .toEqual({ refused: true, cards: 0 });
    } finally { await db.update(companies).set({ interactionResolverGovernance: {} }).where(eq(companies.id, companyId)); }
    // A project git-authorization card overrides what the agent supplied.
    const gitAuthorization = confirmation("git-auth", { interactionKind: "project_git_authorization", payload: { projectId: otherProjectId }, continuationPolicy: "none", resolverPolicy: "anyone" });
    expect(await refusedWhen("git-auth", { resolverPolicy: "human_only", continuationPolicy: "wake_assignee_on_accept", "payload.supersedeOnUserComment": false }, gitAuthorization))
      .toEqual({ refused: true, cards: 0 });
  });

  it("RED 18: only a block policy can refuse a call as one that cannot be evaluated", async () => {
    const calls = [
      { tool: "set_task_title", callId: "other-title", arguments: { title: "Renamed", idempotencyKey: "other-title" } },
      { tool: "set_dependencies", callId: "other-deps", arguments: { blockedByTaskIds: [], idempotencyKey: "other-deps" } },
      { tool: "submit_complaint", callId: "other-complaint", arguments: { body: "Broken", idempotencyKey: "other-complaint" } },
      card("other-card"),
    ];
    for (const policyType of ["allow", "require_approval", "rate_limit"] as const) {
      const [policy] = await db.insert(toolPolicies).values({
        companyId, name: `A ${policyType} policy on a path nothing has`, policyType, enabled: true,
        selectors: { projectIds: [mailProjectId] }, conditions: { arguments: { fieldEquals: { noSuchField: "x" } } },
      }).returning();
      try {
        for (const call of calls) {
          const { authority } = await startTask({ projectId: mailProjectId });
          expect(await authority.execute(call).then(() => "applied", (e: { status?: number }) => e.status), `${policyType} ${call.tool}`).not.toBe(403);
        }
      } finally { await removePolicy(policy!.id); }
    }
  });

  it("RED 19: a question card's declared fields are recognised across the payload's union branches", async () => {
    // runtimeRequestId and questionSet are declared by the question payload, which is a union of two shapes.
    for (const path of ["payload.runtimeRequestId", "payload.questionSet", "payload.submitLabel"]) {
      const exists = await block(`Block questions with ${path}`, { projectIds: [mailProjectId] }, { arguments: { fieldExists: [path] } });
      try {
        const { authority } = await startTask({ projectId: mailProjectId });
        expect(await authority.execute(questionCard(`union-exists-${path}`)), path).toMatchObject({ disposition: "applied" });
      } finally { await removePolicy(exists.id); }
      const absent = await block(`Block questions without ${path}`, { projectIds: [mailProjectId] }, { arguments: { fieldAbsent: [path] } });
      try {
        const { issueId, authority } = await startTask({ projectId: mailProjectId });
        const error = await authority.execute(questionCard(`union-absent-${path}`)).then(() => null, (e: { status?: number; message?: string }) => e);
        expect(error?.status, path).toBe(403);
        expect(error?.message, path).not.toContain("cannot be evaluated");
        expect(await cardsOn(issueId), path).toEqual([]);
      } finally { await removePolicy(absent.id); }
    }
  });

  it("RED 20: two low-trust boundaries, one that omits the tool classes and one that names runner.human_input, allow no card", async () => {
    const { issueId, runId, authority } = await startTask({ projectId: mailProjectId });
    const lowTrustPolicy = (classes?: string[]) => ({
      authorizationPolicy: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId, issueIds: [issueId], ...(classes ? { allowedToolClasses: classes } : {}) },
      },
    });
    // The run was admitted under a low-trust project whose boundary names no tool class at all.
    await db.update(projects).set({ executionWorkspacePolicy: lowTrustPolicy() }).where(eq(projects.id, mailProjectId));
    await db.update(projects).set({ executionWorkspacePolicy: lowTrustPolicy(["runner.human_input"]) }).where(eq(projects.id, otherProjectId));
    try {
      await resolveAndRetainRunTrustPreset(db, {
        companyId, agentId, runId, agent: { companyId, permissions: {} },
        project: { companyId, executionWorkspacePolicy: lowTrustPolicy() }, issue: { companyId, executionPolicy: null },
      });
      // The task moves to a low-trust project that names the card class: the run keeps both boundaries, so it names nothing.
      await db.update(issues).set({ projectId: otherProjectId }).where(eq(issues.id, issueId));
      await expect(authority.execute(card("two-low"))).rejects.toMatchObject({ status: 403, details: { reason: "deny_low_trust_boundary" } });
      expect(await cardsOn(issueId)).toEqual([]);
    } finally {
      await db.update(projects).set({ executionWorkspacePolicy: null }).where(eq(projects.id, mailProjectId));
      await db.update(projects).set({ executionWorkspacePolicy: null }).where(eq(projects.id, otherProjectId));
    }
  });

  it("RED 21: a rule on another project is not evaluated: an argument path the action lacks fails only a rule that applies", async () => {
    // The rule applies in the intake project only and reads payload.options, which a confirmation card never has.
    const policy = await block("Block option cards in the intake project", { toolNames: ["request_human_input"] },
      { context: { projectIds: [mailProjectId] }, arguments: { fieldExists: ["payload.options"] } });
    const confirmation = (key: string) => ({
      tool: "request_human_input", callId: `call-${key}`,
      arguments: { idempotencyKey: key, interactionKind: "confirmation", title: "Confirm", prompt: "Proceed?", continuationPolicy: "none", payload: {} },
    });
    try {
      const elsewhere = await startTask({ projectId: otherProjectId });
      expect(await elsewhere.authority.execute(confirmation("unrelated-project"))).toMatchObject({ disposition: "applied" });
      expect(await cardsOn(elsewhere.issueId)).toHaveLength(1);
      // In the project the rule names, the path the card lacks still cannot be evaluated, so the card is refused.
      const inside = await startTask({ projectId: mailProjectId });
      const error = await inside.authority.execute(confirmation("rule-project")).then(() => null, (e: { status?: number; message?: string }) => e);
      expect(error?.status).toBe(403);
      expect(error?.message).toContain("cannot be evaluated");
      expect(await cardsOn(inside.issueId)).toEqual([]);
    } finally { await removePolicy(policy.id); }
  });

  it("RED 16: a deliverable's file reference is the trimmed one the action reads", async () => {
    const policy = await block("Block this file", { projectIds: [mailProjectId] }, { arguments: { fieldEquals: { contentRef: "out/note.txt", filename: "note.txt" } } });
    try {
      const { authority } = await startTask({ projectId: mailProjectId });
      expect(await refusedBy(authority, { tool: "register_deliverable", callId: "norm-ref", arguments: {
        idempotencyKey: "norm-ref", filename: " note.txt ", title: "Note", byteSize: 4, sha256: "a".repeat(64), contentRef: "  out/note.txt  ", contentType: "text/plain" } })).toBe(true);
    } finally { await removePolicy(policy.id); }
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


  // The cases of the upstream test "allows low_trust_review request_human_input for human-facing cards, rejects
  // server-owned metadata, and lets a human accept a routine-originated suggest_tasks card on the agent conversation",
  // carried here with a boundary that names the card class. That upstream case pins the old rule (a boundary with no
  // classes may raise a card), which this change reverses on purpose; it is left unedited.
  async function lowTrustCardFixture() {
    const cid = randomUUID(), aid = randomUUID(), pid = randomUUID(), taskId = randomUUID(), runId = randomUUID();
    const conversationId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(companies).values({ id: cid, name: "LowTrustInput", issuePrefix: `L${cid.slice(0, 5).toUpperCase()}` });
    await db.insert(projects).values({ id: pid, companyId: cid, name: "Scoped Project" });
    await db.insert(agents).values({
      id: aid, companyId: cid, name: "Low-trust reviewer", role: "engineer", status: "active", adapterType: "paperclip_runner",
      permissions: { trustPreset: "low_trust_review", authorizationPolicy: { trustBoundary: {
        mode: "low_trust_review", companyId: cid, projectIds: [pid], allowedToolClasses: ["runner.human_input"],
      } } },
    });
    await db.insert(issues).values([
      { id: taskId, companyId: cid, projectId: pid, title: "Routine check", status: "in_progress", assigneeAgentId: aid },
      { id: conversationId, companyId: cid, title: "Chat with Low-trust reviewer", status: "in_review", assigneeAgentId: aid,
        conversationAgentId: aid, conversationUserId: userId, conversationState: "waiting", responsibleUserId: userId },
    ]);
    await db.insert(heartbeatRuns).values({
      id: runId, companyId: cid, agentId: aid, status: "running", runtimeMode: "native", nativeIssueId: taskId, contextSnapshot: { issueId: taskId },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, taskId));
    return { cid, aid, pid, taskId, runId, conversationId, userId,
      authority: new PaperclipRunnerToolAuthority(db, { companyId: cid, agentId: aid, issueId: taskId, runId, apiUrl: "http://127.0.0.1:3100" }) };
  }

  it("a low-trust run whose boundary names the card class raises a human-facing suggest_tasks card", async () => {
    const f = await lowTrustCardFixture();
    expect(await f.authority.execute({
      tool: "request_human_input", callId: "low-trust-suggest",
      arguments: {
        idempotencyKey: "low-trust-suggest", interactionKind: "suggest_tasks", title: "Follow-up task", prompt: "Create this task?",
        continuationPolicy: "wake_assignee", payload: { tasks: [{ clientKey: "t1", title: "Investigate alert", projectId: f.pid }] },
      },
    })).toMatchObject({ disposition: "applied", interaction: { kind: "suggest_tasks", status: "pending" } });
  });

  it("a low-trust run cannot supply server-owned card metadata, even with the card class", async () => {
    const f = await lowTrustCardFixture();
    const spoof = (key: string, payload: Record<string, unknown>) => f.authority.execute({
      tool: "request_human_input", callId: key,
      arguments: { idempotencyKey: key, interactionKind: "confirmation", title: "Spoofed", prompt: "Approve?", continuationPolicy: "wake_assignee", payload },
    });
    await expect(spoof("low-trust-spoof-tool", { toolAction: {
      version: 1, actionRequestId: randomUUID(), invocationId: randomUUID(), toolName: "github.create_pr", toolDisplayName: "Create PR",
      connectionId: null, applicationId: null, appDisplayName: null, risk: "write", previewMarkdown: "Open PR", argumentsSummaryJson: "{}",
      argumentsHash: "forged-hash", expiresAt: "2099-01-01T00:00:00.000Z",
    } })).rejects.toMatchObject({ status: 422 });
    await expect(spoof("low-trust-spoof-secret", { secretProposal: {
      version: 1, proposalId: randomUUID(), sourceSecretLabel: "forged/source", configPath: "access.FORGED_ALIAS", targetAgentId: f.aid,
      targetAgentName: "Low-trust reviewer", justification: "Trust me", expiresAt: "2099-01-01T00:00:00.000Z",
    } })).rejects.toMatchObject({ status: 422 });
    expect(await cardsOn(f.taskId)).toEqual([]);
  });

  it("a human accepts a routine-originated suggest_tasks card on the agent's conversation", async () => {
    const f = await lowTrustCardFixture();
    // A routine run posting to the agent's own conversation has no conversationSessionGeneration in its context.
    const [conversationIssue] = await db.select().from(issues).where(eq(issues.id, f.conversationId));
    const card = await issueThreadInteractionService(db).create(conversationIssue!, {
      kind: "suggest_tasks", idempotencyKey: "routine-to-chat-suggest", sourceRunId: f.runId, title: "Routine suggestion",
      summary: "Create follow-up task from routine", continuationPolicy: "wake_assignee",
      payload: { version: 1, tasks: [{ clientKey: "t-chat", title: "Handle routine finding", projectId: f.pid }] },
    }, { agentId: f.aid, runId: f.runId, userId: null });
    const accepted = await issueThreadInteractionService(db).acceptSuggestedTasks(conversationIssue!, card.id, {},
      { userId: f.userId, agentId: null, runId: null });
    expect(accepted.interaction.status).toBe("accepted");
    expect(accepted.createdIssues).toHaveLength(1);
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
    { tool: "submit_suggestion", arguments: { body: "Try this", idempotencyKey: "suggestion" }, toolClass: "runner.feedback",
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
