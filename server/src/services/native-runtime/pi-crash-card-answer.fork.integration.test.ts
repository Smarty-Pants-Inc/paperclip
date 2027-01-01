// Fork: the provider ended before it opened the task's saved conversation, while the task waited for a person's answer to a card. The
// answer goes on in that conversation, once. The system holds such a task for a while and then blocks it for a person: the answer was
// accepted then, but its start was cancelled, and it reached nobody.
import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns, issueRelations, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { HELD_RECOVERY_BOUND_MS } from "../held-recovery-stop-at.js";
import { issueService } from "../issues.js";

describeEmbeddedPostgres("a person's answer to a card on a task whose provider ended at the opening", () => {
  const open = piConversationFixture();
  // The provider counts these words in what each turn gets.
  const words = "Check the violet ledger";

  /** The task is in review and waits for the answer. `handedOver`: the system's time for it is over, and the task is blocked. */
  async function waitingTask(handedOver: boolean) {
    let person = "";
    const t = await open("workspace");
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    await t.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, t.issueId));
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions",
      sourceRunId: t.first.id, createdByAgentId: t.agentId, status: "pending", title: "Which ledger?", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "ledger", prompt: "Which ledger is next?", selectionMode: "single",
        options: [{ id: "violet", label: words }, { id: "none", label: "None" }] }] } }).returning();
    await writeFile(t.mode, "timeout");
    expect((await t.wake()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    await writeFile(t.mode, "ok");
    const api = express();
    api.use(express.json());
    api.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person || t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    api.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), t.companyId)))));
    api.use(errorHandler);
    /** The server behind the route knows no provider: the agent's only place is taken until the one here starts the turn. */
    async function press(path: string, body: object) {
      const busy = randomUUID();
      await t.db.insert(heartbeatRuns).values({ id: busy, companyId: t.companyId, agentId: t.agentId, status: "running", startedAt: new Date(), responsibleUserId: t.owner });
      const known = (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).length;
      const response = await request(api).post(`/api/issues/${t.issueId}/${path}`).send(body);
      expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
      await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).length,
        { timeout: 60_000 }).toBeGreaterThan(known);
      await t.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, busy));
      return response;
    }
    const pass = async (at = new Date()) => {
      await settleUnrecoverableExecutions(t.db, at);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts();
      return t.drain();
    };
    const status = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
    if (handedOver) await pass(new Date(Date.now() + HELD_RECOVERY_BOUND_MS + 60_000));
    expect(await status()).toBe(handedOver ? "blocked" : "in_review");
    expect((await t.holds()).find(hold => hold.cause === "native_provider_process_crashed")).toMatchObject({ status: "active", ownerType: handedOver ? "board" : "system" });
    return { ...t, press, pass, status, as: (userId: string) => { person = userId; }, answer: () => press(`interactions/${card!.id}/respond`, { answers: [{ questionId: "ledger", optionIds: ["violet"] }] }),
      heard: async () => (await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").map(Number).reduce((sum, n) => sum + n, 0) };
  }

  realProcessIt.each([["while the system still holds it", false], ["after the system blocked it", true]] as const)("is heard once in the same conversation, %s", async (_when, handedOver) => {
    const t = await waitingTask(handedOver);
    await t.answer();
    await t.pass();
    const runs = await t.pass();
    expect.soft(runs.slice(2).map(run => [run.status, run.errorCode])).toEqual([["succeeded", null]]);
    expect.soft(await t.heard()).toBe(1);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 180_000);

  // The system's hold names the block that the answer lifted. While it stays open, the person is asked for something they have done,
  // and what the system starts next on the task is turned away.
  realProcessIt("lets the system's own next start through once the answer has lifted the block", async () => {
    const t = await waitingTask(true);
    await t.answer();
    for (let n = 0; n < 2; n++) await t.pass();
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_children_completed", requestedByActorType: "system",
      requestedByActorId: "issue_dependencies", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_children_completed", source: "issue.children_completed" } });
    expect((await t.drain()).slice(3).map(run => run.status)).toEqual(["succeeded"]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume]);
  }, 180_000);

  realProcessIt("is heard once after a second start ended at the opening as well", async () => {
    const t = await waitingTask(false);
    await writeFile(t.mode, "timeout");
    await t.press("comments", { body: "Please go on." });
    // On this line that run doesn't fail: nobody would come after it, so it goes on in a new conversation itself.
    expect((await t.pass()).at(-1)).toMatchObject({ status: "succeeded" });
    // The stand-in reports the task as done. The card still waits, so the task does, too.
    await t.db.update(issues).set({ status: "in_review", completedAt: null }).where(eq(issues.id, t.issueId));
    await writeFile(t.mode, "ok");
    await t.answer();
    for (let n = 0; n < 2; n++) await t.pass();
    expect(await t.heard()).toBe(1);
  }, 180_000);

  realProcessIt("begins a new conversation when another person answers", async () => {
    const t = await waitingTask(false), another = randomUUID();
    await t.db.insert(authUsers).values({ id: another, name: "Colleague", email: `${another}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: another, principalType: "user", status: "active", membershipRole: "owner" });
    t.as(another);
    await t.answer();
    for (let n = 0; n < 2; n++) await t.pass();
    expect.soft(await t.heard()).toBe(1);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
  }, 180_000);

  realProcessIt("is heard once when the person presses Retry as well", async () => {
    const t = await waitingTask(true);
    t.edits.holdClaim = true;
    await t.answer();
    const last = (await t.runs()).at(-1)!;
    const retry = await t.press("retry", { idempotencyKey: randomUUID(), observedRunId: last.id }).catch(error => error as Error);
    t.edits.holdClaim = false;
    for (let n = 0; n < 3; n++) await t.pass();
    expect(await t.heard(), String(retry)).toBe(1);
  }, 180_000);

  realProcessIt("goes on when the person answers after they blocked the task again: their later word counts", async () => {
    const t = await waitingTask(true);
    for (const status of ["todo", "blocked"]) await issueService(t.db).update(t.issueId, { status, actorUserId: t.owner } as never);
    await t.answer();
    for (let n = 0; n < 2; n++) await t.pass();
    expect.soft((await t.runs()).slice(2).filter(run => run.startedAt).map(run => run.status)).toEqual(["succeeded"]);
    expect(await t.heard()).toBe(1);
  }, 180_000);

  // Such an answer has a road of its own: it is told to the agent, and the task goes on waiting.
  realProcessIt("leaves the task blocked when it waits for another one", async () => {
    const t = await waitingTask(true);
    const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Get the March file", status: "todo" }).returning();
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: other!.id, relatedIssueId: t.issueId, type: "blocks" });
    await t.answer();
    for (let n = 0; n < 2; n++) await t.pass();
    expect.soft(await t.heard()).toBe(1);
    expect(await t.status()).toBe("blocked");
  }, 180_000);

  realProcessIt.each([["while the system still holds the task", false], ["after the system blocked it", true]] as const)("does not start again after a person stopped the turn it had started, %s", async (_when, handedOver) => {
    const t = await waitingTask(handedOver);
    t.edits.holdClaim = true;
    await t.answer();
    const started = (await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "queued"))))[0]!;
    await t.heartbeat.cancelRun(started.id, "Stopped from the board", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    t.edits.holdClaim = false;
    for (let n = 0; n < 2; n++) await t.pass();
    expect(await t.heard()).toBe(0);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 180_000);
});
