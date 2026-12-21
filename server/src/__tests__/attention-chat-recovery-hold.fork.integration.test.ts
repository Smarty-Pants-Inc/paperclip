import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import {
  companies,
  completionContracts,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { attentionService } from "../services/attention.js";
import { accessService } from "../services/access.js";
import { currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { releaseAbandonedNativeOwners, resetAbandonedNativeOwnerReleaseForTests } from "../services/native-runtime/native-failed-run-owner-release.js";
import { resumeNativeWorkspaceAfterOwnerStop } from "../services/native-runtime/native-workspace-owner-recovery.js";
import {
  createAttentionServiceHarness,
  describeAttentionEmbeddedPostgres,
} from "./helpers/attention-service-harness.js";

const CHAT_PERSON = "chat-person";
const OPERATOR = "operator-user";
const BYSTANDER = "bystander-user";

type AttentionFeed = Awaited<ReturnType<ReturnType<typeof attentionService>["list"]>>;
type AttentionTaskIndex = Awaited<ReturnType<ReturnType<typeof attentionService>["taskIndex"]>>;

describeAttentionEmbeddedPostgres("attention: a hold on a chat task stays board-owned and reaches the right person", () => {
  const h = createAttentionServiceHarness();
  let db!: ReturnType<typeof createDb>;
  beforeAll(() => { db = h.db; });
  const { seedCompany, insertIssue } = h;

  async function seedMembership(companyId: string, userId: string, status = "active", role = "operator") {
    const [membership] = await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status,
      membershipRole: role,
    }).returning();
    return membership;
  }

  async function insertChatIssue(input: {
    companyId: string;
    identifier: string;
    assigneeAgentId: string;
    conversationUserId?: string;
    status?: string;
    title?: string;
    visibility?: "open" | "private";
    responsibleUserId?: string | null;
  }) {
    const id = await insertIssue({
      companyId: input.companyId,
      identifier: input.identifier,
      title: input.title ?? `Chat with ${input.conversationUserId ?? CHAT_PERSON}`,
      status: input.status ?? "blocked",
      assigneeAgentId: input.assigneeAgentId,
      visibility: input.visibility,
      responsibleUserId: input.responsibleUserId ?? null,
    });
    await db.update(issues).set({
      conversationAgentId: input.assigneeAgentId,
      conversationUserId: input.conversationUserId ?? CHAT_PERSON,
      conversationState: "active",
    }).where(eq(issues.id, id));
    return id;
  }

  async function insertBoardHold(input: {
    companyId: string;
    sourceIssueId: string;
    cause: string;
    evidence?: Record<string, unknown>;
    ownerAgentId?: string | null;
  }) {
    return issueRecoveryActionService(db).upsertSourceScoped({
      companyId: input.companyId,
      sourceIssueId: input.sourceIssueId,
      kind: "active_run_watchdog",
      ownerType: "board",
      ownerAgentId: null,
      returnOwnerAgentId: input.ownerAgentId ?? null,
      cause: input.cause,
      fingerprint: `${input.cause}:${randomUUID()}`,
      evidence: input.evidence ?? { runId: randomUUID() },
      nextAction: "A person must inspect the run before work can continue.",
      wakePolicy: null,
      maxAttempts: 3,
      supersedeOnIdentityChange: true,
    });
  }

  function recoveryCards(feed: AttentionFeed): string[] {
    return feed.items
      .filter((item) => item.sourceKind === "recovery_action")
      .map((item) => item.subject.id);
  }

  const actorFor = (companyId: string, userId: string) => ({
    type: "board" as const,
    source: "session" as const,
    userId,
    companyIds: [companyId],
    isInstanceAdmin: false,
  });

  function attentionApp(actor: Record<string, unknown>) {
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

  async function feed(
    companyId: string,
    userId: string,
    view: "mine" | "company" | "all" = "mine",
  ): Promise<AttentionFeed> {
    const res = await request(attentionApp(actorFor(companyId, userId)))
      .get(`/api/companies/${companyId}/attention?view=${view}`)
      .expect(200);
    return res.body as AttentionFeed;
  }

  async function taskIndexFor(companyId: string, userId: string): Promise<AttentionTaskIndex> {
    const res = await request(attentionApp(actorFor(companyId, userId)))
      .get(`/api/companies/${companyId}/attention/tasks`)
      .expect(200);
    return res.body as AttentionTaskIndex;
  }

  async function storedOwner(actionId: string) {
    const [stored] = await db.select({
      ownerType: issueRecoveryActions.ownerType,
      ownerUserId: issueRecoveryActions.ownerUserId,
    }).from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId));
    return stored;
  }

  async function seedAbandonedChatCopyback() {
    const { companyId, workerId } = await seedCompany("OPR");
    const chatIssueId = await insertChatIssue({ companyId, identifier: "OPR-1", assigneeAgentId: workerId });
    const contractId = randomUUID();
    const runId = randomUUID();
    const resultId = randomUUID();
    const executionWorkspaceId = randomUUID();
    await db.insert(completionContracts).values({
      id: contractId,
      companyId,
      issueId: chatIssueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "chat-recovery-hold-test-v1",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { objective: "Chat task" },
      canonicalSha256: `contract-${contractId}`,
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: workerId,
      status: "running",
      runtimeMode: "native",
      nativePhase: "workspace_finalizing",
      nativeIssueId: chatIssueId,
      completionContractId: contractId,
    });
    await db.insert(nativeRunResults).values({
      id: resultId,
      companyId,
      issueId: chatIssueId,
      runId,
      completionContractId: contractId,
      serverFingerprint: `result-${resultId}`,
      schemaStatus: "accepted",
      resultJson: {},
      canonicalSha256: `result-${resultId}`,
    });
    await db.insert(nativeRunFinalizations).values({
      companyId,
      issueId: chatIssueId,
      runId,
      phase: "workspace_finalizing",
      resultId,
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, chatIssueId));
    const owner = {
      token: randomUUID(),
      hostname: "replaced-controller",
      pid: 2,
      processStartedAt: "2026-10-10T00:02:55.560Z",
      controllerBootId: randomUUID(),
    };
    await db.update(heartbeatRuns).set({
      runnerProfileJson: { nativeWorkspaceFinalizationOwner: owner, preserved: "workspace descriptor" },
    }).where(eq(heartbeatRuns.id, runId));
    return { companyId, workerId, chatIssueId, runId, resultId, owner, executionWorkspaceId };
  }

  async function loadRecoveryAction(actionId: string) {
    return db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)).then(rows => rows[0]!);
  }

  it("keeps a board hold on a chat board-owned and shows it to the chat's active person, not the company", async () => {
    const { companyId, workerId } = await seedCompany("CHH");
    await seedMembership(companyId, CHAT_PERSON, "active");
    await seedMembership(companyId, BYSTANDER, "active");
    const chatIssueId = await insertChatIssue({ companyId, identifier: "CHH-1", assigneeAgentId: workerId });

    const action = await insertBoardHold({
      companyId,
      sourceIssueId: chatIssueId,
      cause: "native_continuation_requires_reconciliation",
      ownerAgentId: workerId,
    });

    expect(action).toMatchObject({ ownerType: "board", ownerUserId: null });
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });

    const personMine = await feed(companyId, CHAT_PERSON, "mine");
    const card = personMine.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toBeTruthy();
    expect(card).toMatchObject({
      audience: { kind: "user", userId: CHAT_PERSON, reason: "conversation" },
      relatedIssue: { id: chatIssueId, identifier: "CHH-1" },
      subject: { kind: "recovery_action", metadata: { ownerType: "board", ownerUserId: null } },
    });

    const personCompany = await feed(companyId, CHAT_PERSON, "company");
    expect(recoveryCards(personCompany)).not.toContain(action.id);
    const bystanderMine = await feed(companyId, BYSTANDER, "mine");
    expect(recoveryCards(bystanderMine)).not.toContain(action.id);
  });

  it("keeps an operator_required workspace hold board-owned on a chat, shows it as a Company card, and queues the saved result after an operator confirms", async () => {
    const seeded = await seedAbandonedChatCopyback();
    const { companyId, chatIssueId, runId, resultId, owner } = seeded;
    await seedMembership(companyId, CHAT_PERSON, "active");
    const action = await insertBoardHold({
      companyId,
      sourceIssueId: chatIssueId,
      cause: "native_workspace_finalization_owner_unverified",
      ownerAgentId: seeded.workerId,
      evidence: { runId, owner, workspaceOwnerRecovery: { state: "operator_required" } },
    });
    expect(action).toMatchObject({ ownerType: "board", ownerUserId: null });
    expect(action.evidence?.workspaceOwnerRecovery).toEqual({ state: "operator_required" });
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });

    const personMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(personMine)).not.toContain(action.id);
    const operatorCompany = await feed(companyId, OPERATOR, "company");
    const card = operatorCompany.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toMatchObject({
      audience: { kind: "company" },
      subject: { metadata: { ownerType: "board", ownerUserId: null } },
    });

    const receipt = await resumeNativeWorkspaceAfterOwnerStop({
      db,
      companyId,
      issueId: chatIssueId,
      actionId: action.id,
      runId,
      ownerToken: owner.token,
      controllerAndCopybackStopped: true,
      stopEvidence: "Deployment platform confirms the exact old container and all its processes exited.",
      actorId: OPERATOR,
    });
    expect(receipt).toEqual({ runId, resultId, status: "queued" });
    const after = await loadRecoveryAction(action.id);
    expect(after.evidence?.workspaceOwnerStop).toMatchObject({ actorId: OPERATOR, resultId });
    expect(after.ownerType).toBe("board");
  });

  it("routes a chat board hold to the operator fallback after its person is archived, and never to the dead inbox", async () => {
    const { companyId, workerId } = await seedCompany("ARC");
    const chatMembership = await seedMembership(companyId, CHAT_PERSON, "active");
    await seedMembership(companyId, OPERATOR, "active");
    await seedMembership(companyId, BYSTANDER, "active");
    await db.update(companies).set({ defaultDecisionOwnerUserId: OPERATOR }).where(eq(companies.id, companyId));
    const chatIssueId = await insertChatIssue({ companyId, identifier: "ARC-1", assigneeAgentId: workerId });

    const action = await insertBoardHold({
      companyId,
      sourceIssueId: chatIssueId,
      cause: "native_continuation_requires_reconciliation",
      ownerAgentId: workerId,
    });

    const before = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(before)).toContain(action.id);

    const archived = await accessService(db).archiveMember(companyId, chatMembership.id);
    expect(archived?.member.status).toBe("archived");

    const archivedMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(archivedMine)).not.toContain(action.id);
    const operatorMine = await feed(companyId, OPERATOR, "mine");
    const routed = operatorMine.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(routed).toMatchObject({
      audience: { kind: "user", userId: OPERATOR, reason: "escalation_owner" },
      subject: { metadata: { ownerType: "board", ownerUserId: null } },
    });
    const bystanderMine = await feed(companyId, BYSTANDER, "mine");
    expect(recoveryCards(bystanderMine)).not.toContain(action.id);
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });
  });

  it("routes a chat board hold to the Company view when the person is archived and no escalation owner is active", async () => {
    const { companyId, workerId } = await seedCompany("ARZ");
    const chatMembership = await seedMembership(companyId, CHAT_PERSON, "active");
    await seedMembership(companyId, OPERATOR, "archived");
    await db.update(companies).set({ defaultDecisionOwnerUserId: OPERATOR }).where(eq(companies.id, companyId));
    const chatIssueId = await insertChatIssue({ companyId, identifier: "ARZ-1", assigneeAgentId: workerId });

    const action = await insertBoardHold({
      companyId,
      sourceIssueId: chatIssueId,
      cause: "native_continuation_requires_reconciliation",
      ownerAgentId: workerId,
    });
    await accessService(db).archiveMember(companyId, chatMembership.id);

    const archivedMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(archivedMine)).not.toContain(action.id);
    const inactiveOperatorMine = await feed(companyId, OPERATOR, "mine");
    expect(recoveryCards(inactiveOperatorMine)).not.toContain(action.id);
    const company = await feed(companyId, BYSTANDER, "company");
    const card = company.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toMatchObject({
      audience: { kind: "company" },
      subject: { metadata: { ownerType: "board", ownerUserId: null } },
    });
  });

  it("keeps a legacy board hold on a chat board-owned and in the Company view", async () => {
    const { companyId, workerId } = await seedCompany("LEG");
    const chatIssueId = await insertChatIssue({
      companyId,
      identifier: "LEG-1",
      assigneeAgentId: workerId,
      conversationUserId: "local-board",
    });

    const action = await insertBoardHold({
      companyId,
      sourceIssueId: chatIssueId,
      cause: "legacy_execution_requires_reconciliation",
      ownerAgentId: workerId,
    });
    expect(action).toMatchObject({ ownerType: "board", ownerUserId: null });
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });

    const chatPersonMine = await feed(companyId, "local-board", "mine");
    expect(recoveryCards(chatPersonMine)).not.toContain(action.id);
    const company = await feed(companyId, BYSTANDER, "company");
    const card = company.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toMatchObject({
      audience: { kind: "company" },
      subject: { metadata: { ownerType: "board", ownerUserId: null } },
    });
  });

  it("keeps a board hold on an ordinary task as a Company card (control: non-chat unchanged)", async () => {
    const { companyId, workerId } = await seedCompany("ORD");
    await seedMembership(companyId, CHAT_PERSON, "active");
    const issueId = await insertIssue({
      companyId,
      identifier: "ORD-1",
      title: "Ordinary task",
      status: "blocked",
      assigneeAgentId: workerId,
    });

    const action = await insertBoardHold({
      companyId,
      sourceIssueId: issueId,
      cause: "native_continuation_requires_reconciliation",
      ownerAgentId: workerId,
    });

    expect(action).toMatchObject({ ownerType: "board", ownerUserId: null });
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });
    const company = await feed(companyId, BYSTANDER, "company");
    const card = company.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toMatchObject({
      audience: { kind: "company" },
      relatedIssue: { id: issueId, identifier: "ORD-1" },
      subject: { metadata: { ownerType: "board", ownerUserId: null } },
    });
    const personMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(personMine)).not.toContain(action.id);
  });

  it("does not write a dead user inbox for an explicit person-owned hold on a chat whose person is already archived", async () => {
    const { companyId, workerId } = await seedCompany("WRT");
    await seedMembership(companyId, CHAT_PERSON, "archived");
    await seedMembership(companyId, OPERATOR, "active");
    await db.update(companies).set({ defaultDecisionOwnerUserId: OPERATOR }).where(eq(companies.id, companyId));
    const chatIssueId = await insertChatIssue({ companyId, identifier: "WRT-1", assigneeAgentId: workerId });

    const action = await issueRecoveryActionService(db).upsertSourceScoped({
      companyId,
      sourceIssueId: chatIssueId,
      kind: "missing_disposition",
      ownerType: "user",
      ownerUserId: CHAT_PERSON,
      ownerAgentId: null,
      returnOwnerAgentId: workerId,
      cause: "missing_disposition",
      fingerprint: `archived-person-refusal:${randomUUID()}`,
      evidence: { runId: randomUUID() },
      nextAction: "Choose what happens to this chat.",
      wakePolicy: null,
    });

    expect(action).toMatchObject({ ownerType: "board", ownerUserId: null });
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });
    const archivedMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(archivedMine)).not.toContain(action.id);
    const operatorMine = await feed(companyId, OPERATOR, "mine");
    expect(operatorMine.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id)).toMatchObject({
      audience: { kind: "user", userId: OPERATOR, reason: "escalation_owner" },
      subject: { metadata: { ownerType: "board", ownerUserId: null } },
    });
  });

  it("keeps an explicit person-owned hold on a chat visible to that active person", async () => {
    const { companyId, workerId } = await seedCompany("PER");
    await seedMembership(companyId, CHAT_PERSON, "active");
    const chatIssueId = await insertChatIssue({ companyId, identifier: "PER-1", assigneeAgentId: workerId });

    const action = await issueRecoveryActionService(db).upsertSourceScoped({
      companyId,
      sourceIssueId: chatIssueId,
      kind: "missing_disposition",
      ownerType: "user",
      ownerUserId: CHAT_PERSON,
      ownerAgentId: null,
      returnOwnerAgentId: workerId,
      cause: "missing_disposition",
      fingerprint: `person-refusal:${randomUUID()}`,
      evidence: { runId: randomUUID() },
      nextAction: "Choose what happens to this chat.",
      wakePolicy: null,
    });

    expect(action).toMatchObject({ ownerType: "user", ownerUserId: CHAT_PERSON });
    const personMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(personMine)).toContain(action.id);
  });

  it.each([
    ["ownership_owner_unprovable", "OWN", { kind: "environment_run_lease_active", recordId: randomUUID(), proof: "no_owner_stamp" }],
    ["native_controller_host_unverified", "NCH", { controller: { bootId: randomUUID(), pid: 4321, hostHash: null, processStartedAt: "2026-10-10T00:02:55.560Z" } }],
  ])("keeps the admin-only %s recovery on a chat in the Company view, not the chat person's Mine", async (cause, prefix, extraEvidence) => {
    const { companyId, workerId } = await seedCompany(prefix);
    await seedMembership(companyId, CHAT_PERSON, "active", "operator");
    await seedMembership(companyId, BYSTANDER, "active", "operator");
    const chatIssueId = await insertChatIssue({ companyId, identifier: `${prefix}-1`, assigneeAgentId: workerId });

    const action = await insertBoardHold({
      companyId,
      sourceIssueId: chatIssueId,
      cause,
      ownerAgentId: workerId,
      evidence: { runId: randomUUID(), ...extraEvidence },
    });
    expect(action).toMatchObject({ ownerType: "board", ownerUserId: null });
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });

    const personMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(personMine)).not.toContain(action.id);
    const bystanderMine = await feed(companyId, BYSTANDER, "mine");
    expect(recoveryCards(bystanderMine)).not.toContain(action.id);

    const company = await feed(companyId, BYSTANDER, "company");
    const card = company.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toMatchObject({
      audience: { kind: "company" },
      relatedIssue: { id: chatIssueId, identifier: `${prefix}-1` },
      subject: { metadata: { cause, ownerType: "board", ownerUserId: null } },
    });
  });

  it("keeps a failed native chat run's expired foreign controller hold in the Company view, not the chat person's Mine", async () => {
    const { companyId, workerId } = await seedCompany("FRN");
    await seedMembership(companyId, CHAT_PERSON, "active", "operator");
    await seedMembership(companyId, BYSTANDER, "active", "operator");
    const chatIssueId = await insertChatIssue({ companyId, identifier: "FRN-1", assigneeAgentId: workerId });
    const runId = randomUUID();
    const leaseExpiresAt = new Date(Date.now() - 60_000);
    const failedAt = new Date(leaseExpiresAt.getTime() - 60_000);
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: workerId,
      status: "failed",
      runtimeMode: "native",
      nativeIssueId: chatIssueId,
      contextSnapshot: { issueId: chatIssueId },
      createdAt: new Date(failedAt.getTime() - 180_000),
      startedAt: new Date(failedAt.getTime() - 120_000),
      finishedAt: failedAt,
      errorCode: "native_session_interrupted",
      error: "native_session_interrupted: native_finalization_missing: session returned no semantic result",
    });
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, chatIssueId));
    await db.insert(nativeRunFinalizations).values({
      runId,
      companyId,
      issueId: chatIssueId,
      phase: "observed",
      leaseOwner: `foreign:${randomUUID()}`,
      leaseExpiresAt,
      attempt: 1,
      controllerGeneration: 1,
      controllerBootId: randomUUID(),
      controllerPid: 2_000_000_051,
      controllerProcessStartedAt: new Date(failedAt.getTime() - 600_000),
      controllerHostHash: `foreign:${currentProcessSpaceHash()}`,
    });
    resetAbandonedNativeOwnerReleaseForTests();
    await releaseAbandonedNativeOwners(db, new Date());
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, chatIssueId));
    expect(actions).toHaveLength(1);
    const action = actions[0]!;
    expect(action).toMatchObject({
      ownerType: "board",
      ownerUserId: null,
      cause: "native_restart_recovery_blocked",
      evidence: expect.objectContaining({ runId, reason: "controller_process_space_unverified" }),
    });

    const personMine = await feed(companyId, CHAT_PERSON, "mine");
    expect(recoveryCards(personMine)).not.toContain(action.id);
    const bystanderMine = await feed(companyId, BYSTANDER, "mine");
    expect(recoveryCards(bystanderMine)).not.toContain(action.id);

    const company = await feed(companyId, BYSTANDER, "company");
    const card = company.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toMatchObject({
      audience: { kind: "company" },
      relatedIssue: { id: chatIssueId, identifier: "FRN-1" },
      subject: {
        metadata: {
          cause: "native_restart_recovery_blocked",
          ownerType: "board",
          ownerUserId: null,
        },
      },
    });
    expect(await storedOwner(action.id)).toEqual({ ownerType: "board", ownerUserId: null });

    // Summary reads keep the reason so they do not route the hold to the chat person.
    const tasks = await taskIndexFor(companyId, CHAT_PERSON);
    expect(tasks.viewCounts.mine).toBe(0);
    expect(tasks.viewCounts.company).toBeGreaterThanOrEqual(1);
  });

  it("authenticated route proof: a permitted reader sees a private chat's title and recovery text; an excluded reader sees neither", async () => {
    const { companyId, workerId } = await seedCompany("PVT");
    await seedMembership(companyId, CHAT_PERSON, "active", "operator");
    await seedMembership(companyId, BYSTANDER, "active", "operator");
    const chatTitle = "Private chat about launch keys";
    const nextAction = "Choose what happens to this private chat before work can continue.";
    const chatIssueId = await insertChatIssue({
      companyId,
      identifier: "PVT-1",
      assigneeAgentId: workerId,
      conversationUserId: CHAT_PERSON,
      visibility: "private",
      responsibleUserId: CHAT_PERSON,
      title: chatTitle,
    });
    const action = await issueRecoveryActionService(db).upsertSourceScoped({
      companyId,
      sourceIssueId: chatIssueId,
      kind: "active_run_watchdog",
      ownerType: "board",
      ownerAgentId: null,
      returnOwnerAgentId: workerId,
      cause: "native_continuation_requires_reconciliation",
      fingerprint: `private-chat-hold:${randomUUID()}`,
      evidence: { runId: randomUUID() },
      nextAction,
      wakePolicy: null,
      maxAttempts: 3,
      supersedeOnIdentityChange: true,
    });

    const permitted = await feed(companyId, CHAT_PERSON, "mine");
    const permittedCard = permitted.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(permittedCard).toMatchObject({
      audience: { kind: "user", userId: CHAT_PERSON, reason: "conversation" },
      relatedIssue: { id: chatIssueId, identifier: "PVT-1", title: chatTitle },
      subject: { title: nextAction, metadata: { cause: "native_continuation_requires_reconciliation", ownerType: "board", ownerUserId: null } },
      detail: { kind: "generic", summaryExcerpt: nextAction },
    });

    for (const view of ["mine", "company", "all"] as const) {
      const excluded = await feed(companyId, BYSTANDER, view);
      expect(recoveryCards(excluded)).not.toContain(action.id);
      const serialized = JSON.stringify(excluded);
      expect(serialized).not.toContain(chatTitle);
      expect(serialized).not.toContain(nextAction);
    }
  });

  it("authenticated route proof: the archived chat person's fallback keeps the same title and recovery-text privacy", async () => {
    const { companyId, workerId } = await seedCompany("PVA");
    const chatMembership = await seedMembership(companyId, CHAT_PERSON, "active", "operator");
    await seedMembership(companyId, OPERATOR, "active", "operator");
    await seedMembership(companyId, BYSTANDER, "active", "operator");
    await db.update(companies).set({ defaultDecisionOwnerUserId: OPERATOR }).where(eq(companies.id, companyId));
    const chatTitle = "Private archived chat about renewal";
    const nextAction = "Choose what happens to this archived private chat before work can continue.";
    const chatIssueId = await insertChatIssue({
      companyId,
      identifier: "PVA-1",
      assigneeAgentId: workerId,
      conversationUserId: CHAT_PERSON,
      visibility: "private",
      responsibleUserId: OPERATOR,
      title: chatTitle,
    });
    const action = await issueRecoveryActionService(db).upsertSourceScoped({
      companyId,
      sourceIssueId: chatIssueId,
      kind: "active_run_watchdog",
      ownerType: "board",
      ownerAgentId: null,
      returnOwnerAgentId: workerId,
      cause: "native_continuation_requires_reconciliation",
      fingerprint: `archived-private-chat-hold:${randomUUID()}`,
      evidence: { runId: randomUUID() },
      nextAction,
      wakePolicy: null,
      maxAttempts: 3,
      supersedeOnIdentityChange: true,
    });
    const archived = await accessService(db).archiveMember(companyId, chatMembership.id);
    expect(archived?.member.status).toBe("archived");

    const permitted = await feed(companyId, OPERATOR, "mine");
    const permittedCard = permitted.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(permittedCard).toMatchObject({
      audience: { kind: "user", userId: OPERATOR, reason: "escalation_owner" },
      relatedIssue: { id: chatIssueId, identifier: "PVA-1", title: chatTitle },
      subject: { title: nextAction, metadata: { ownerType: "board", ownerUserId: null } },
      detail: { kind: "generic", summaryExcerpt: nextAction },
    });

    for (const view of ["mine", "company", "all"] as const) {
      const excluded = await feed(companyId, BYSTANDER, view);
      expect(recoveryCards(excluded)).not.toContain(action.id);
      const serialized = JSON.stringify(excluded);
      expect(serialized).not.toContain(chatTitle);
      expect(serialized).not.toContain(nextAction);
    }
  });
});
