import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { createDb, issueRecoveryActions, issues } from "@paperclipai/db";
import { attentionService } from "../services/attention.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import {
  createAttentionServiceHarness,
  describeAttentionEmbeddedPostgres,
} from "./helpers/attention-service-harness.js";

const CHAT_PERSON = "chat-person";
const BOARD_USER = "board-user";

describeAttentionEmbeddedPostgres("attention: a hold on a chat task reaches the chat's person", () => {
  const h = createAttentionServiceHarness();
  let db!: ReturnType<typeof createDb>;
  beforeAll(() => { db = h.db; });
  const { seedCompany, insertIssue } = h;

  async function insertChatIssue(input: {
    companyId: string;
    identifier: string;
    assigneeAgentId: string;
    conversationUserId?: string;
    status?: string;
  }) {
    const id = randomUUID();
    await db.insert(issues).values({
      id,
      companyId: input.companyId,
      identifier: input.identifier,
      title: `Chat with ${input.conversationUserId ?? CHAT_PERSON}`,
      status: input.status ?? "blocked",
      priority: "medium",
      assigneeAgentId: input.assigneeAgentId,
      conversationAgentId: input.assigneeAgentId,
      conversationUserId: input.conversationUserId ?? CHAT_PERSON,
      conversationState: "active",
      originKind: "manual",
      originFingerprint: `chat:${input.identifier}`,
    });
    return id;
  }

  function recoveryCards(feed: Awaited<ReturnType<ReturnType<typeof attentionService>["list"]>>): string[] {
    return feed.items
      .filter((item) => item.sourceKind === "recovery_action")
      .map((item) => item.subject.id);
  }

  it("writes a failed native chat run's hold to the chat's person and shows it in their For you, not the company", async () => {
    const { companyId, workerId } = await seedCompany("CHH");
    const chatIssueId = await insertChatIssue({ companyId, identifier: "CHH-1", assigneeAgentId: workerId });

    const action = await issueRecoveryActionService(db).upsertSourceScoped({
      companyId,
      sourceIssueId: chatIssueId,
      kind: "active_run_watchdog",
      ownerType: "board",
      ownerAgentId: null,
      returnOwnerAgentId: workerId,
      cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${randomUUID()}`,
      evidence: { runId: randomUUID() },
      nextAction: "The run stopped before it finished.",
      wakePolicy: null,
      maxAttempts: 3,
      supersedeOnIdentityChange: true,
    });

    expect(action).toMatchObject({ ownerType: "user", ownerUserId: CHAT_PERSON });
    const [stored] = await db.select({ ownerType: issueRecoveryActions.ownerType, ownerUserId: issueRecoveryActions.ownerUserId })
      .from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id));
    expect(stored).toEqual({ ownerType: "user", ownerUserId: CHAT_PERSON });

    const personMine = await attentionService(db).list(companyId, { userId: CHAT_PERSON, view: "mine" });
    const card = personMine.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toBeTruthy();
    expect(card).toMatchObject({
      audience: { kind: "user", userId: CHAT_PERSON },
      relatedIssue: { id: chatIssueId, identifier: "CHH-1" },
      subject: { kind: "recovery_action", metadata: { ownerType: "user", ownerUserId: CHAT_PERSON } },
    });

    const personCompany = await attentionService(db).list(companyId, { userId: CHAT_PERSON, view: "company" });
    expect(recoveryCards(personCompany)).not.toContain(action.id);
    const boardMine = await attentionService(db).list(companyId, { userId: BOARD_USER, view: "mine" });
    expect(recoveryCards(boardMine)).not.toContain(action.id);
  });

  it("keeps a board hold on an ordinary task as a Company card", async () => {
    const { companyId, workerId } = await seedCompany("ORD");
    const issueId = await insertIssue({
      companyId,
      identifier: "ORD-1",
      title: "Ordinary task",
      status: "blocked",
      assigneeAgentId: workerId,
    });

    const action = await issueRecoveryActionService(db).upsertSourceScoped({
      companyId,
      sourceIssueId: issueId,
      kind: "active_run_watchdog",
      ownerType: "board",
      ownerAgentId: null,
      returnOwnerAgentId: workerId,
      cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${randomUUID()}`,
      evidence: { runId: randomUUID() },
      nextAction: "The run stopped before it finished.",
      wakePolicy: null,
      maxAttempts: 3,
      supersedeOnIdentityChange: true,
    });

    expect(action).toMatchObject({ ownerType: "board", ownerUserId: null });
    const company = await attentionService(db).list(companyId, { userId: BOARD_USER, view: "company" });
    const card = company.items.find((item) => item.sourceKind === "recovery_action" && item.subject.id === action.id);
    expect(card).toMatchObject({
      audience: { kind: "company" },
      relatedIssue: { id: issueId, identifier: "ORD-1" },
    });
  });

  it("keeps a person-owned hold on a chat visible in that person's For you", async () => {
    const { companyId, workerId } = await seedCompany("PER");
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
    const personMine = await attentionService(db).list(companyId, { userId: CHAT_PERSON, view: "mine" });
    expect(recoveryCards(personMine)).toContain(action.id);
  });

  it("routes an existing board-owned hold on a chat to the chat's person instead of the company", async () => {
    const { companyId, workerId } = await seedCompany("LEG");
    const chatIssueId = await insertChatIssue({ companyId, identifier: "LEG-1", assigneeAgentId: workerId });
    const id = randomUUID();
    await db.insert(issueRecoveryActions).values({
      id,
      companyId,
      sourceIssueId: chatIssueId,
      kind: "active_run_watchdog",
      status: "active",
      ownerType: "board",
      ownerAgentId: null,
      ownerUserId: null,
      cause: "native_continuation_requires_reconciliation",
      fingerprint: `legacy-chat:${randomUUID()}`,
      evidence: { runId: randomUUID() },
      nextAction: "The run stopped before it finished.",
    });

    const personMine = await attentionService(db).list(companyId, { userId: CHAT_PERSON, view: "mine" });
    expect(recoveryCards(personMine)).toContain(id);
    const company = await attentionService(db).list(companyId, { userId: BOARD_USER, view: "company" });
    expect(recoveryCards(company)).not.toContain(id);
  });
});
