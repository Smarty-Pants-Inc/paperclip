// Ours (fork-only): a steer Pi acknowledged is not heard until its userMessage entry is
// in the conversation. Until then its wake stays queued, so a lost turn cannot drop it:
// ordinary delivery sends it (complete, with its own settings) after the run. Other
// providers keep consuming the wake at the acknowledgement.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments } from "@paperclipai/db";
import { deliveredQueuedCommentIds, steerAcknowledgedByEarlierRunCommentIds } from "../services/queued-comment-delivery.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness, type QueuedCommentsDb } from "./helpers/issue-queued-comments-harness.js";

const steerNativeSessionMock = vi.hoisted(() => vi.fn());
vi.mock("../services/native-runtime/native-session-executor.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>();
  steerNativeSessionMock.mockImplementation(actual.steerNativeSession);
  return { ...actual, steerNativeSession: steerNativeSessionMock };
});

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;
void express;

describeEmbeddedPostgres("a Pi steer keeps its wake until Pi has heard it", () => {
  const h = createIssueQueuedCommentsHarness("paperclip-pi-keeps-wake-");
  let db!: QueuedCommentsDb;
  beforeAll(() => { db = h.db; });
  const { app, seedQueue, seedDispatchIdentity } = h;

  const runnerProfile = (kind: string) => ({ nativeExecutionInput: { provider: { kind } } });
  async function steerFirst(kind: string) {
    const seeded = await seedQueue();
    await db.update(heartbeatRuns).set({ runnerProfileJson: runnerProfile(kind) }).where(eq(heartbeatRuns.id, seeded.runId));
    await seedDispatchIdentity(seeded);
    steerNativeSessionMock.mockResolvedValueOnce({ turnId: "turn-1" });
    const initial = await request(app(seeded.companyId)).get(`/api/issues/${seeded.issueId}/queued-comments`);
    const steered = await request(app(seeded.companyId))
      .post(`/api/issues/${seeded.issueId}/queued-comments/${seeded.commentIds[0]}/steer`)
      .send({ queueId: seeded.wakeId, targetRunId: seeded.runId, revision: initial.body.revision });
    expect(steered.status, JSON.stringify(steered.body)).toBe(200);
    return { seeded, steered };
  }
  const readWake = async (wakeId: string) => db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.id, wakeId)).then(rows => rows[0]!);

  it("keeps the acknowledged steer in its deferred wake, hidden from the queue, and never sends it twice", async () => {
    const { seeded, steered } = await steerFirst("pi_rpc");
    const wake = await readWake(seeded.wakeId);
    expect(wake.status).toBe("deferred_issue_execution");
    expect((wake.payload as any)._paperclipWakeContext.wakeCommentIds).toEqual(seeded.commentIds);
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    expect((run!.result as any).queuedSteeringAcknowledgements[seeded.commentIds[0]!]).toMatchObject({ status: "acknowledged", turnId: "turn-1" });
    // The queue the person sees no longer lists the steer Pi already has.
    expect(steered.body.entries.map((entry: any) => entry.comment.id)).toEqual([seeded.commentIds[1]]);
    const reloaded = await request(app(seeded.companyId)).get(`/api/issues/${seeded.issueId}/queued-comments`);
    expect(reloaded.body.entries.map((entry: any) => entry.comment.id)).toEqual([seeded.commentIds[1]]);
    // The same steer again is a replay of the stored acknowledgement, not another send.
    const again = await request(app(seeded.companyId))
      .post(`/api/issues/${seeded.issueId}/queued-comments/${seeded.commentIds[0]}/steer`)
      .send({ queueId: seeded.wakeId, targetRunId: seeded.runId, revision: reloaded.body.revision });
    expect(again.status, JSON.stringify(again.body)).toBe(200);
    expect(steerNativeSessionMock).toHaveBeenCalledTimes(1);
  });

  it("still consumes the wake at the acknowledgement for another provider", async () => {
    const { seeded } = await steerFirst("codex");
    const wake = await readWake(seeded.wakeId);
    expect((wake.payload as any)._paperclipWakeContext.wakeCommentIds).toEqual([seeded.commentIds[1]]);
  });

  // The pack's Pi driver emits Heard with itemId `<turn>:input:<commentId>`; the wake backstop
  // counts exactly that item as delivered once the run succeeded, and nothing else.
  it("counts a steer delivered only after a succeeded run has its Pi userMessage entry", async () => {
    const { seeded } = await steerFirst("pi_rpc");
    const [steer] = seeded.commentIds;
    const scope = { companyId: seeded.companyId, issueId: seeded.issueId, agentId: seeded.agentId, commentIds: [steer!] };
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date("2026-08-22T15:05:00.000Z"), nativeIssueId: seeded.issueId })
      .where(eq(heartbeatRuns.id, seeded.runId));
    await db.update(issueComments).set({ updatedAt: new Date("2026-08-22T15:01:00.000Z") }).where(eq(issueComments.id, steer!));
    // Acknowledged by Pi, never heard: the comment is still owed.
    expect([...await deliveredQueuedCommentIds(db, scope)]).toEqual([]);
    const sourceEventId = randomUUID();
    await db.insert(heartbeatRunEvents).values({
      companyId: seeded.companyId, runId: seeded.runId, agentId: seeded.agentId, seq: 1,
      eventType: "item.started", stream: "system", level: "info", sourceEventId,
      payload: { prpEvent: { eventType: "item.started", turnId: "turn-1", itemId: `turn-1:input:${steer}`, sourceEventId,
        payload: { kind: "userMessage", content: [] } } },
      createdAt: new Date("2026-08-22T15:03:00.000Z"),
    } as any);
    expect([...await deliveredQueuedCommentIds(db, scope)]).toEqual([steer]);
  });

  // A steer Pi acknowledged but whose entry is not heard is delivered again, and flagged like any
  // message an earlier turn may have applied (Pi can have appended it before the driver reported it).
  it.each([["pi_rpc", true], ["codex", false]] as const)("flags a redelivered steer a %s run had acknowledged: %s", async (kind, flagged) => {
    const { seeded } = await steerFirst(kind);
    const [steer, other] = seeded.commentIds;
    const scope = { companyId: seeded.companyId, issueId: seeded.issueId, agentId: seeded.agentId, commentIds: [steer!, other!] };
    expect([...await steerAcknowledgedByEarlierRunCommentIds(db, { ...scope, currentRunId: randomUUID() })]).toEqual(flagged ? [steer] : []);
    // The run that holds the acknowledgement is not "earlier" for itself.
    expect([...await steerAcknowledgedByEarlierRunCommentIds(db, { ...scope, currentRunId: seeded.runId })]).toEqual([]);
  });
});
