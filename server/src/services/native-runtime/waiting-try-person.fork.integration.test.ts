// Fork: a message starts a run of its own when its author isn't the person the waiting try works for. Her start falls in its
// preparation, the server plans the next one, and he writes before that. Real queue, worker, PostgreSQL, executor and Runner.
// Only the sandbox provider (at its plug-in's RPC edge) and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, inArray, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, heartbeatRuns, issueComments, issues, runIdentityContexts } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { aiConnectionService } from "../ai-connections.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";

type Call = (plugin: string, method: string, params: { args?: string[] }, ...rest: unknown[]) => Promise<unknown>;
type Run = typeof heartbeatRuns.$inferSelect;
const HERS = "Check April too.", MORE = "And the totals, please.", HIS = "Only May, please.";
/** An AI account that an agent on Pi can use. */
const ROUTED = { provider: "openrouter" as const, method: "api_key" as const, agentIds: [], allAgents: true,
  routing: { kind: "openrouter" as const, protocol: "chat" as const, auth: "bearer" as const, models: [] } };

describeEmbeddedPostgres("a message for a waiting try that works for another person", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;

  async function onTask(body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    try { await body(); } finally { resetProcessRunAdmissionForTests(); await t.close(); }
  }

  /** The agent works on an AI key the whole company shares. */
  async function onSharedKey() {
    const key = await aiConnectionService(t.db).save(t.companyId, t.owner, { ...ROUTED, ownership: "shared", name: "Shared key",
      apiKey: "fixture-shared-key" }, "fixture-shared-key");
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"model":"openrouter/example/first"}'::jsonb`,
      runtimeConfig: { aiConnection: { provider: "openrouter", method: "api_key", mode: "shared", ...key } } }).where(eq(agents.id, t.agentId));
  }

  async function colleague(ownAccount: boolean) {
    const id = randomUUID();
    await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    if (ownAccount) await aiConnectionService(t.db).save(t.companyId, id, { ...ROUTED, ownership: "personal", name: "Own key",
      apiKey: "fixture-own-key" }, "fixture-own-key");
    return id;
  }

  async function writes(person: string, body: string) {
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return comment!.id;
  }

  /** From the first command on the agent's files the provider is down, until the returned function is called. */
  function outage() {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let down = false;
    manager.call = async (plugin, method, params, ...rest) => {
      const first = !down && method === "environmentExecute" && (params.args ?? []).join(" ").includes("const cwd=fs.realpathSync(");
      if (!down && !first) return call(plugin, method, params, ...rest);
      down = true;
      if (first) await call(plugin, method, params, ...rest);
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: method === "environmentExecute"
        ? "Boat command result_unconfirmed, evidence=unknown (possibly ran)." : "Boat request failed: 502 Bad Gateway" });
    };
    return () => { manager.call = call; };
  }

  /** The box falls asleep, so the next start prepares the folder again. */
  async function boxAsleep() {
    const lease = eq(environmentLeases.issueId, t.issueId);
    await expect.poll(async () => {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return (await t.db.select().from(environmentLeases).where(lease)).some(row =>
        (row.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state === "stopped");
    }, { timeout: 60_000 }).toBe(true);
  }

  const ids = (run: Run) => (run.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds ?? [];
  /** All proposed identities, even a steer that was refused. */
  const actedFor = async (run: Run) => (await t.db.select().from(runIdentityContexts).where(eq(runIdentityContexts.runId, run.id))
    .orderBy(runIdentityContexts.revision)).map(row => row.responsibleUserId);
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} for=${run.responsibleUserId} retry=${run.scheduledRetryReason}/${Boolean(run.retryOfRunId)} session=${run.nativeSessionId} messages=${ids(run).length} ${run.error ?? ""}`).join("\n");

  boxIt.each([["on the shared key", false], ["with an account of his own", true]] as const)(
    "his message runs for him after her try, as on a healthy task (%s)", async (_what, ownAccount) => {
      const texts: { same: boolean; before: number }[] = [];
      for (const healthy of [true, false]) await onTask(async () => {
        await onSharedKey();
        const him = await colleague(ownAccount);
        await writes(t.owner, "Check March.");
        const saved = (await t.drain())[0]!;
        expect(saved.status, saved.error ?? "first turn").toBe("succeeded");
        await boxAsleep();
        let his: string, hers: string[];
        if (healthy) {
          hers = [await writes(t.owner, HERS)];
          await t.drain();
          his = await writes(him, HIS);
        } else {
          const back = outage();
          try {
            hers = [await writes(t.owner, HERS)];
            await t.drain();
            await expect.poll(async () => (await t.runs()).map(run => run.status), { timeout: 30_000 }).toEqual(["succeeded", "failed", expect.stringMatching(/^(scheduled_retry|queued)$/)]);
            // Nothing starts while the messages come in.
            closeProcessRunAdmission();
          } finally { back(); }
          const [, fallen, plan] = await t.runs();
          expect(fallen).toMatchObject({ status: "failed", responsibleUserId: t.owner });
          expect(plan).toMatchObject({ startedAt: null, retryOfRunId: fallen!.id, responsibleUserId: t.owner });
          his = await writes(him, HIS);
          // Her own second message still joins her try.
          hers.push(await writes(t.owner, MORE));
          expect.soft(ids((await t.runs()).find(run => run.id === plan!.id)!), "her try takes in her message, not his").toEqual([hers[1]]);
          resetProcessRunAdmissionForTests();
          await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 10 * 60_000));
        }
        await expect.poll(async () => {
          await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
          await t.drain();
          return await t.heard(HIS) > 0 && (await t.runs()).every(run => ["succeeded", "failed", "cancelled"].includes(run.status));
        }, { timeout: 90_000, interval: 250 }).toBe(true);
        const runs = await t.runs(), report = await seen(), last = runs.at(-1)!, turns = await t.turns();
        expect.soft(last, report).toMatchObject({ status: "succeeded", responsibleUserId: him });
        expect.soft(ids(last), "his run has his message only").toEqual([his]);
        expect.soft((await actedFor(last)).at(-1), "he is the person of his run").toBe(him);
        const hersRun = runs.filter(run => run.status === "succeeded").at(-2)!;
        expect.soft(hersRun, report).toMatchObject({ responsibleUserId: t.owner });
        expect.soft(ids(hersRun), "her try brings all that she wrote, also what its fallen start had taken").toEqual(hers);
        expect.soft(new Set(await actedFor(hersRun)), "her run worked for her alone").toEqual(new Set([t.owner]));
        // Each message reached the model once, hers before his.
        expect.soft(turns, report).toHaveLength(3);
        expect.soft(turns.map(turn => [turn.text!.includes(HERS), turn.text!.includes(HIS)]).slice(1)).toEqual([[true, false], [expect.any(Boolean), true]]);
        if (!healthy) {
          const identities = await t.db.select().from(runIdentityContexts).where(eq(runIdentityContexts.runId, last.id));
          expect.soft(identities.find(row => row.id === last.activeIdentityContextId)).toMatchObject({ status: "accepted", responsibleUserId: him });
          const [parked] = await t.db.select().from(agentWakeupRequests)
            .where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${hersRun.retryOfRunId}`));
          expect.soft(parked, "her opening settled her own input").toMatchObject({ status: "coalesced", runId: hersRun.id });
        }
        const waiting = await t.db.select().from(agentWakeupRequests).where(inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]));
        expect.soft(waiting.filter(wake => wake.payload?.issueId === t.issueId), "nothing waits").toEqual([]);
        texts.push({ same: last.nativeSessionId === saved.nativeSessionId, before: turns.at(-1)!.before! });
      });
      expect(texts[1], "the conversation is chosen as on a healthy task").toEqual(texts[0]);
      expect(texts[0]!.same).toBe(!ownAccount);
    }, 240_000);
});
