import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, runIdentityContexts,
} from "@paperclipai/db";

// Fork: a steered message is refused as "not now" while its sandbox has not confirmed that it forgot a held GitHub sign-in. Every message stays
// in line then, and each is sent once, in its writer's name and in the order in which they were written. Real database and queue; only the
// door into the live session is a stand-in. Its own refusal is in native-session-executor.test.ts.
const door = vi.hoisted(() => ({ refuse: 0, sent: [] as { id: string; pendingFor: unknown }[], during: undefined as undefined | (() => Promise<void>) }));
vi.mock("../services/native-runtime/native-session-executor.js", async original => {
  const real = await original<typeof import("../services/native-runtime/native-session-executor.js")>();
  return { ...real,
    getNativeSessionSteeringState: async () => ({ disposition: "available", activeTurnId: "turn-1" }),
    steerNativeSession: async (input: { correlationId: string }) => {
      await door.during?.();
      if (door.refuse > 0) { door.refuse--; throw Object.assign(new real.NativeSessionSteeringError("steering_temporarily_unavailable", "not confirmed"), { endsSteeringPass: true }); }
      door.sent.push({ id: input.correlationId, pendingFor: null });
      return { turnId: "turn-1" };
    } };
});
const { steerCommittedQueuedComment, } = await import("../modules/wake-queue/index.js");
const { currentControllerBootId } = await import("../services/controller-process-identity.js");
const { queuedCommentIdsFromWakePayload } = await import("../lib/queued-comment-context.js");
const { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } = await import("./helpers/embedded-postgres.js");
const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("messages refused by a sandbox that does not answer", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("steering-order-"); db = createDb(temporary.connectionString); }, 120_000);
  afterEach(() => { vi.unstubAllEnvs(); door.refuse = 0; door.sent = []; door.during = undefined; });
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), contextId = randomUUID();
    const start = new Date(Date.now() - 300_000), at = (ms: number) => new Date(start.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Steering", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "A", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "sam", conversationState: "active" }).returning();
    const opening = randomUUID(), pat = randomUUID(), kim = randomUUID();
    await db.insert(issueComments).values({ id: opening, companyId, issueId: issue!.id, authorType: "user", authorUserId: "sam", body: "OPENING", createdAt: at(-200) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id, responsibleUserId: "sam",
      invocationSource: "on_demand", createdAt: start, startedAt: start, runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: opening, wakeCommentIds: [opening] } });
    await db.insert(runIdentityContexts).values({ id: contextId, companyId, runId, revision: 1, responsibleUserId: "sam", messageId: opening, cause: "instruction",
      correlationId: `message:${opening}`, status: "accepted", acceptedAt: start });
    await db.update(heartbeatRuns).set({ activeIdentityContextId: contextId }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing", controllerBootId: currentControllerBootId(),
      controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
    for (const [id, user, ms] of [[pat, "pat", 30_000], [kim, "kim", 40_000]] as const) {
      await db.insert(issueComments).values({ id, companyId, issueId: issue!.id, authorType: "user", authorUserId: user, body: `FROM ${user}`, createdAt: at(ms), updatedAt: at(ms) });
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: user, requestedAt: at(ms), idempotencyKey: `conversation-comment:${id}`,
        payload: { issueId: issue!.id, commentId: id, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment", wakeReason: "issue_commented",
          commentId: id, wakeCommentId: id, wakeCommentIds: [id] } } });
    }
    return { scope: { companyId, issueId: issue!.id, agentId }, runId, pat, kim };
  }
  type Seed = Awaited<ReturnType<typeof seed>>;
  const pass = async (f: Seed) => {
    const refused = new Set<string>(), out: string[] = [];
    for (let i = 0; i < 6; i++) {
      const o = await steerCommittedQueuedComment(db, { ...f.scope, refused }).then(v => v === undefined ? "none" : v === "refused" ? "refused" : "sent",
        (e: any) => `threw:${e.code ?? e}`);
      out.push(o); if (o === "none" || o.startsWith("threw")) break;
    }
    return out;
  };
  const look = async (f: Seed) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const contexts = await db.select().from(runIdentityContexts).where(eq(runIdentityContexts.runId, f.runId)).orderBy(runIdentityContexts.revision);
    const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.scope.companyId))).orderBy(agentWakeupRequests.requestedAt);
    const name = (id: unknown) => id === f.pat ? "pat" : id === f.kim ? "kim" : "sam";
    return { worksFor: run!.responsibleUserId, activeContext: contexts.find(c => c.id === run!.activeIdentityContextId)?.responsibleUserId,
      contexts: contexts.map(c => `${c.responsibleUserId}:${c.status}`), wakes: wakes.map(w => `${w.requestedByActorId}:${w.status}:${queuedCommentIdsFromWakePayload(w.payload).map(name)}`),
      sent: door.sent.map(s => name(s.id)) };
  };

  describe.each([["split", "true"], ["one process", "false"]])("%s", (_n, flag) => {
    it("all refused, then the sandbox answers: each comes once, in its writer's name", async () => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", flag);
      const f = await seed();
      door.refuse = 99;
      await pass(f);
      const afterRefusal = await look(f);
      await pass(f);
      door.refuse = 0;
      await pass(f);
      await pass(f);
      const { worksFor, activeContext, sent } = await look(f);
      expect(afterRefusal.worksFor).toBe("sam"); expect(afterRefusal.sent).toEqual([]);
      expect(afterRefusal.contexts.filter(c => c.endsWith("pending"))).toEqual([]);
      expect(afterRefusal.wakes.every(w => w.includes("deferred_issue_execution"))).toBe(true);
      expect(sent).toEqual(["pat", "kim"]);
      expect([worksFor, activeContext]).toEqual(["kim", "kim"]);
    }, 90_000);

    it("only the first is refused: the second does not overtake it", async () => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", flag);
      const f = await seed();
      door.refuse = 1;
      await pass(f);
      expect((await look(f)).sent, "nothing is sent past the refused one").toEqual([]);
      await pass(f);
      const two = await look(f);
      expect(two.sent, "order in which they were written").toEqual(["pat", "kim"]);
    }, 90_000);
  });
});
