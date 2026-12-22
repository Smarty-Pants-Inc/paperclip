// A queued run can hold an agent's assignment and another agent's comment at once. When the receiver's settings change before
// the run starts, only what is refused by then may fall away. Real database, wake writer and check; no run is started.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createWakeAdmissionWriter } from "../modules/wake-queue/adapters/postgres.js";
import { recheckQueuedRunInteractions, withInteractionDeliveryOrigin } from "./agent-interaction-delivery.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("an assignment that waits together with a comment", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("interaction-mixed-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function garden() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Delivery", issuePrefix: `D${randomUUID().slice(0, 5)}` });
    const [lead, peer, worker] = await db.insert(agents).values(["Lead", "Peer", "Worker"].map((name) => ({ companyId, name, adapterType: "process" }))).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Work", status: "todo", assigneeAgentId: worker!.id }).returning();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, body: "By the way", authorType: "agent", authorAgentId: peer!.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker!.id, status: "queued", invocationSource: "assignment",
      contextSnapshot: { issueId: issue!.id }, nativeIssueId: issue!.id }).returning();
    const parts = {
      assignment: { by: lead!.id, reason: "issue_assigned", ids: [] as string[], operation: undefined },
      comment: { by: peer!.id, reason: "issue_commented", ids: [comment!.id], operation: undefined },
    };
    const contextOf = (part: keyof typeof parts, ids = parts[part].ids) => ({ issueId: issue!.id, wakeReason: parts[part].reason,
      ...(ids.length ? { wakeCommentId: ids.at(-1), wakeCommentIds: ids } : {}) });
    const payloadOf = (part: keyof typeof parts) => withInteractionDeliveryOrigin({ issueId: issue!.id, _paperclipWakeContext: contextOf(part) }, "agent", parts[part].by);
    /** The first request makes the run's own receipt; the second one joins it through the real writer. */
    async function queue(first: keyof typeof parts, second: keyof typeof parts) {
      const [receipt] = await db.insert(agentWakeupRequests).values({ companyId, agentId: worker!.id, source: "assignment", reason: parts[first].reason,
        runId: run!.id, requestedByActorType: "agent", requestedByActorId: parts[first].by, payload: payloadOf(first) }).returning();
      await db.update(heartbeatRuns).set({ wakeupRequestId: receipt!.id, contextSnapshot: contextOf(first) }).where(eq(heartbeatRuns.id, run!.id));
      await db.transaction((tx) => createWakeAdmissionWriter(tx, companyId).coalesceIntoActiveExecutionRun({ companyId, agentId: worker!.id,
        activeExecutionRunId: run!.id, activeExecutionRunStatus: "queued", mergedContextSnapshot: contextOf(second, [comment!.id]), source: "assignment",
        triggerDetail: "system", payload: payloadOf(second), requestedByActorType: "agent", requestedByActorId: parts[second].by, idempotencyKey: null }));
    }
    const read = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0]!;
    /** What the queue asks right before it starts a run, and what it leaves in the database. */
    async function check() {
      const { denied } = await recheckQueuedRunInteractions(db, await read());
      const receipts = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
      return { denied, run: await read(), assignment: receipts.find((one) => one.requestedByActorId === lead!.id)! };
    }
    return { lead: lead!.id, peer: peer!.id, worker: worker!.id, comment: comment!.id, queue, check, read,
      accept: (settings: Record<string, unknown>) => db.update(agents).set({ permissions: { interactions: settings } } as never).where(eq(agents.id, worker!.id)) };
  }

  describe.each([["the assignment first", "assignment", "comment"], ["the comment first", "comment", "assignment"]] as const)("%s", (_words, first, second) => {
    it.each([["named senders", (lead: string) => ({ canReceiveAssignmentsFromAgents: { only: [lead] }, canReceiveCommentsFromAgents: { only: [lead] } })],
      ["comments off", () => ({ canReceiveCommentsFromAgents: false })]])("%s: the refused comment falls away, the assignment starts", async (_name, settings) => {
      const g = await garden();
      await g.queue(first, second);
      await g.accept(settings(g.lead));
      const { denied, run, assignment } = await g.check();
      expect(denied).toBe(false);
      expect((run.resultJson as any).interactionDeliveryDenied).toBeUndefined();
      expect(run.contextSnapshot).toMatchObject({ wakeReason: "issue_assigned" });
      expect(JSON.stringify(run.contextSnapshot)).not.toContain(g.comment);
      expect(Object.keys((run.resultJson as any).interactionPermissionDenials)).toEqual([g.comment]);
      expect(assignment.status).not.toBe("skipped");
      expect(assignment.error).toBeNull();
    });

    it("a refused assignment still ends the run, whatever comment waits with it", async () => {
      const g = await garden();
      await g.queue(first, second);
      await g.accept({ canReceiveAssignmentsFromAgents: { only: [g.peer] } });
      expect(await recheckQueuedRunInteractions(db, await g.read())).toMatchObject({ denied: true });
    });

    it("both refused: the run doesn't start", async () => {
      const g = await garden();
      await g.queue(first, second);
      await g.accept({ canReceiveAssignmentsFromAgents: false, canReceiveCommentsFromAgents: false });
      const { denied, run, assignment } = await g.check();
      expect(denied).toBe(true);
      expect((run.resultJson as any).interactionDeliveryDenied).toBe(true);
      expect(assignment.status).toBe("skipped");
    });
  });
});
