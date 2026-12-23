import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { agents, authUsers, companies, companyMemberships, createDb, issueRecoveryActions, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { recoveryActionAttentionCondition } from "../services/attention-source-eligibility.js";
import { wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";

/** Fork: when a task stops on a person, the person gets a card and the agent waiting for the task is woken. The agent was
 * then told to escalate to users in a comment, so the person heard of one stop twice. */
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the agent waiting for a stopped task knows whether a person has its card", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stall-told-once-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterEach(async () => {
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  async function stalledChild(action: { status: string; ownerType: string; outcome?: string }, readable = true) {
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), parentId = randomUUID(), childId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Told once", issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Waiter", status: "idle", role: "engineer", adapterType: "process",
      adapterConfig: { command: "true" }, ...(readable ? {} : { permissions: { trustPreset: "low_trust_review" } }) });
    await db.insert(issues).values({ id: parentId, companyId, title: "Coordinate", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(issues).values({ id: childId, companyId, parentId, title: "Ship the migration", status: "blocked", responsibleUserId: userId });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: childId, kind: "run_recovery", status: action.status,
      outcome: action.outcome ?? null, ownerType: action.ownerType, ...(action.ownerType === "user" ? { ownerUserId: userId } : {}),
      cause: "native_session_retry_exhausted", fingerprint: "stall", nextAction: "Retry the run",
      ...(action.status === "resolved" ? { resolvedAt: new Date() } : {}) });
    const contexts: Record<string, unknown>[] = [];
    await wakeWaitersOfStalledIssues(db, async (_agentId, input) => { contexts.push(input.contextSnapshot); return { id: randomUUID() }; }, { companyId });
    const cards = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.companyId, companyId), recoveryActionAttentionCondition()));
    const stall = contexts[0]?.blockerStall;
    return { woken: contexts.length, card: cards.length > 0, stall,
      prompt: stall ? renderPaperclipWakePrompt({ reason: "issue_blocker_stalled",
        issue: { id: parentId, identifier: "T-1", title: "Coordinate", status: "in_progress" }, blockerStall: stall }) : "" };
  }
  const ASKS_AGAIN = /so users see it here|Ask a user to act/;
  const KNOWS = /already has a card/;

  it.each([
    { status: "active", ownerType: "board" }, { status: "escalated", ownerType: "board" }, { status: "escalated", ownerType: "user" },
  ])("does not ask the person again when the card is up: $status, $ownerType", async action => {
    const { woken, card, prompt } = await stalledChild(action);
    expect({ woken, card }).toEqual({ woken: 1, card: true });
    expect(prompt).toContain("Ship the migration");
    expect(prompt).toContain("Retry the run");
    expect(prompt).toMatch(KNOWS);
    expect(prompt).not.toMatch(ASKS_AGAIN);
  });

  it.each([
    { status: "resolved", ownerType: "board", outcome: "blocked" }, { status: "escalated", ownerType: "system" },
  ])("still escalates when no card is up: $status, $ownerType", async action => {
    const { woken, card, prompt } = await stalledChild(action);
    expect({ woken, card }).toEqual({ woken: 1, card: false });
    expect(prompt).toMatch(ASKS_AGAIN);
    expect(prompt).not.toMatch(KNOWS);
  });

  it.each([
    { action: { status: "active", ownerType: "board" }, card: true },
    { action: { status: "resolved", ownerType: "board", outcome: "blocked" }, card: false },
  ])("keeps to that for a task the agent may not read: card up $card", async ({ action, card }) => {
    const { prompt, ...told } = await stalledChild(action, false);
    expect(told).toMatchObject({ woken: 1, card, stall: { stalledIssueTitle: "A task you cannot read" } });
    expect(prompt).not.toContain("Ship the migration");
    expect(KNOWS.test(prompt)).toBe(card);
    expect(ASKS_AGAIN.test(prompt)).toBe(!card);
  });
});
