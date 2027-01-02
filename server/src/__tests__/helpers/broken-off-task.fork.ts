// A turn and the server's own second try break off, then somebody reads the page and presses Retry. Through the real routes, queue,
// Runner and store. Only the model and the sandboxes are stand-ins.
import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, authUsers, companyMemberships, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues, personalCredentialHolders, runIdentityContexts } from "@paperclipai/db";
import { aiConnectionService } from "../../services/ai-connections.js";
import { nativeRestartFixture, realProcessIt } from "./native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "./sandbox-conversation.fork.js";

export const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

/** Call it inside a describe. Its cases share a company and a store. */
export function useBrokenOffTask() {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  const role = { PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true" };
  // The conversation is saved after every turn, as on a server in use.
  const saves = { PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT: "true" };
  const before = Object.fromEntries(Object.keys({ ...role, ...saves }).map(name => [name, process.env[name]]));
  afterEach(async () => {
    for (const [name, value] of Object.entries(before)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    // The cases share a company. The next one's server would go on with what a failed case left open.
    if (t) {
      await t.db.update(issues).set({ status: "cancelled", conversationAgentId: null, conversationUserId: null, conversationState: null })
        .where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
      await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId),
        inArray(heartbeatRuns.status, ["queued", "scheduled_retry", "running"])));
    }
    await t?.close();
    t = undefined;
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);

  /** One answered turn, then a message whose turn and the server's own second try end in these ways. */
  async function brokenOff(where: "task" | "chat" | "blocked" | "unsaved" | "shared account" | "steered", ...ends: Parameters<Awaited<ReturnType<typeof sandboxConversation>>["failNext"]>) {
    Object.assign(process.env, where === "unsaved" ? {} : saves, process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" ? role : {});
    const talk = t = await sandboxConversation(fixture), { db, issueId, companyId } = talk;
    if (where === "chat") await db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (where === "shared account" || where === "steered") await sharedAccount(talk);
    const server = await t.startController();
    await server.work();
    const address = `${await server.serve()}/api`;
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, talk.agentId))).orderBy(asc(heartbeatRuns.createdAt));
    const report = async () => JSON.stringify({ heard: (await talk.heard()).map(turn => [turn.thread, turn.before]),
      runs: (await runs()).map(run => [run.status, run.errorCode, run.error, run.contextSnapshot?.wakeReason, run.contextSnapshot?.forceFreshSession]) });
    const call = async (method: string, path: string, body?: unknown, by = talk.owner) => {
      const answer = await fetch(`${address}${path}`, { method, headers: { "content-type": "application/json", "x-test-user": by }, ...(body ? { body: JSON.stringify(body) } : {}) });
      expect(answer.ok, `${path} ${answer.status} ${await answer.clone().text()}`).toBe(true);
      return answer.json() as Promise<Record<string, any>>;
    };
    /** Nothing runs, and several of the server's own rounds start nothing. */
    const quiet = async (starts: number) => {
      const live = async () => (await runs()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status));
      for (const end = Date.now() + 120_000; (await runs()).length < starts || await live(); await server.pass()) if (Date.now() > end) throw new Error(`${starts} starts: ${await report()}`);
      for (let round = 0; round < 5; round++) await server.pass();
      expect(await runs(), await report()).toHaveLength(starts);
    };
    const say = (body: string) => call("POST", `/issues/${issueId}/comments`, { body, ...(where === "chat" ? { clientRequestId: randomUUID() } : {}) });
    const retry = async () => call("POST", `/issues/${issueId}/retry`, { observedRunId: (await runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    /** What the task's own page gets. */
    const page = async () => (await call("GET", `/issues/${issueId}`)).interruption;
    const lines = async () => (await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId))))
      .filter(line => line.body.startsWith("New session"))
      .map(line => line.metadata?.sections.find(section => section.title === "Conversation")?.rows.flatMap(row => row.type === "key_value" && row.label === "Reason" ? [row.value] : []).join());
    await say("The word is VIOLET. Check March.");
    await quiet(1);
    if (where === "blocked") {
      talk.askForHelp(true);
      await say("Check May.");
      await quiet(2);
      talk.askForHelp(false);
      expect((await runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    } else if (where === "steered") {
      // A colleague writes while the agent works. The server passes it into that turn by itself. Then both tries break off.
      const other = await colleague(talk, true);
      await talk.holdBreak();
      await say("Check May.");
      await expect.poll(async () => { await server.pass(); return (await talk.heard()).length; }, { timeout: 120_000 }).toBe(2);
      await call("POST", `/issues/${issueId}/comments`, { body: "Please look at June as well." }, other);
      await expect.poll(async () => (await db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, companyId),
        eq(runIdentityContexts.responsibleUserId, other), eq(runIdentityContexts.cause, "steering")))).map(row => row.status), { timeout: 30_000 }).toEqual(["accepted"]);
      await t.failNext(...ends);
      await talk.breakNow();
      await quiet(3);
      expect((await runs()).map(run => run.status), await report()).toEqual(["succeeded", "failed", "failed"]);
    } else {
      await t.failNext(...ends);
      // The server asks the Runner to put the conversation to sleep as soon as it hears of the failure. Here the Runner is gone before that.
      if (where === "unsaved") talk.sight.deafen();
      await say("Check May.");
      if (where === "unsaved") {
        // Let the first failure save normally. Only the second one loses its sandbox.
        const lost = expect.poll(async () => {
          const [third] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
            .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, talk.agentId)))
            .orderBy(asc(heartbeatRuns.createdAt)).offset(2).limit(1);
          if (!third) return false;
          talk.saves.refuse(true);
          const [end] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
            .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, third.id),
              eq(heartbeatRunEvents.eventType, "turn.failed"))).limit(1);
          if (!end) return false;
          talk.stopRunner();
          talk.sight.hear();
          return true;
        }, { timeout: 120_000, interval: 20 }).toBe(true);
        await Promise.all([lost, quiet(3)]);
        // Terminal status alone doesn't mean the sandbox has stopped. Keep the
        // save unavailable until the provider's receipt is durable.
        const last = (await runs()).at(-1)!;
        await expect.poll(async () => {
          await server.pass();
          const [lease] = await db.select({ stopped: sql<string>`${environmentLeases.metadata} #>> '{remoteExecutionTermination,state}'` })
            .from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, last.id)));
          return lease?.stopped;
        }, { timeout: 120_000 }).toBe("stopped");
        talk.saves.refuse(false);
      } else if (where === "task" && ends[0] === "refused") {
        // The server doesn't try again by itself there. It waits for the person after one start.
        await quiet(2);
        expect((await runs()).map(run => run.status), await report()).toEqual(["succeeded", "failed"]);
        return { talk, server, address, call, runs, report, quiet, retry, page, lines, first: (await t.heard())[0]!.thread };
      } else await quiet(3);
      expect((await runs()).map(run => run.status), await report()).toEqual(["succeeded", "failed", "failed"]);
    }
    return { talk, server, address, call, runs, report, quiet, retry, page, lines, first: (await t.heard())[0]!.thread };
  }

  /** The company's own AI account, as most of our agents use it. */
  async function sharedAccount({ db, companyId, agentId, owner }: Awaited<ReturnType<typeof sandboxConversation>>) {
    const { connectionId, grantId } = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key",
      ownership: "shared", name: "Company account", apiKey: "test-only", agentIds: [], allAgents: true,
      routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "http://127.0.0.1:9/v1", models: [{ id: "model-a" }] } } as never, "test-only");
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "paperclip/model-a", lifecycleMode: "warm", idleTimeoutMs: 600_000 },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId, grantId } } } as never).where(eq(agents.id, agentId));
  }
  async function colleague({ db, companyId }: Awaited<ReturnType<typeof sandboxConversation>>, withOwnConnection: boolean) {
    const id = randomUUID();
    await db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    if (withOwnConnection) await db.insert(personalCredentialHolders).values({ companyId, userId: id });
    return id;
  }

  const warning = (reason: string | null) => ({
    message: `Retry may start a new conversation${reason ? ": " + reason : ""}. Your messages stay here. In a new conversation the agent gets the first and latest messages again, but not everything it did before.`,
  });

  async function compare(s: Awaited<ReturnType<typeof brokenOff>>, reason: string | null) {
    const shown = await s.page();
    console.info("preview", shown?.observedRunId, shown?.retryConversation?.message ?? "silent");
    expect(shown).toMatchObject({ state: "failed", canRetry: true });
    expect.soft(shown.retryConversation).toEqual(reason ? warning(reason) : undefined);
    await s.retry();
    await s.quiet(4);
    const last = (await s.talk.heard()).at(-1)!;
    console.info("press", (await s.runs()).at(-1)!.id, last.thread === s.first ? "same" : "new", await s.lines());
    if (reason) {
      expect(last.before, await s.report()).toBe(0);
      expect(last.thread).not.toBe(s.first);
      expect(await s.lines()).toEqual([reason]);
      expect(last.text).toContain("VIOLET");
      expect(last.text).toContain("Check May.");
      expect(last.text).toContain(`Why this conversation is new: ${reason}`);
    } else {
      expect(last.thread, await s.report()).toBe(s.first);
      expect(await s.lines()).toEqual([]);
    }
    expect((await s.page())?.retryConversation).toBeUndefined();
  }

  return { fixture, brokenOff, warning, compare };
}
