// Fork integration test (real PostgreSQL, the real queue, heartbeat, executor and finalizer, real AI connections with made-up keys;
// a scripted provider): after a refusal the server takes a task's conversation to another connection that the company shares.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, connectionGrants, heartbeatRuns, issueComments, issues, toolConnections } from "@paperclipai/db";
import { patchInstanceGeneralSettingsSchema } from "@paperclipai/shared";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { errorHandler } from "../middleware/error-handler.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const SOL = "paperclip/gpt-6.1-sol", OPUS = "paperclip/claude-opus-5-5", SONNET = "paperclip/claude-sonnet-5-5";
const KEY = "PAPERCLIP_AI_PROVIDER_KEY";

describe.skipIf(!support.supported)("a refused turn goes on over another connection of the company (fork)", () => {
  const { seed, expectStarted } = settingsChangeFixture();
  const model = (launch: { provider: unknown }) => (launch.provider as { model: string }).model;
  const models = (t: Seeded) => t.turns.map(turn => model(turn.program.launch));
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const connect = async (t: Seeded, provider: "openai" | "anthropic", ownership: "shared" | "personal", companyId = t.companyId) => {
    const key = `made-up-${provider}-${randomUUID().slice(0, 8)}`;
    const saved = await aiConnectionService(t.db).save(companyId, t.owner, { provider, method: "api_key", ownership, name: `The ${provider} one`, agentIds: [], allAgents: true,
      routing: { kind: "gateway", protocol: provider === "openai" ? "responses" : "messages", auth: "bearer", baseUrl: `http://127.0.0.1:9/${provider}`, models: [] } }, key);
    return { key, id: saved.connectionId, binding: { provider, method: "api_key", mode: ownership === "shared" ? "shared" as const : "delegated" as const, ...saved } };
  };
  /** An agent on the company's OpenAI connection, with the company's Anthropic one in the list, after one turn that worked. */
  const begin = async (options: { from?: "shared" | "personal"; window?: number; used?: number | null; /** The other way round. */ claudeFirst?: boolean } = {}) => {
    const first = options.claudeFirst ? OPUS : SOL, t = await seed({ bindAgent: false, model: first, envKey: KEY });
    const openai = await connect(t, "openai", options.from ?? "shared"), claude = await connect(t, "anthropic", "shared"), own = options.claudeFirst ? claude : openai;
    await t.db.update(agents).set({ runtimeConfig: { aiConnection: own.binding } }).where(eq(agents.id, t.agentId));
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: options.claudeFirst ? [{ from: OPUS, to: SOL, effort: "high", connectionId: openai.id, contextWindow: 200_000 }] : [
      { from: SOL, to: OPUS, effort: "high", connectionId: claude.id, contextWindow: options.window ?? 200_000 }, { from: OPUS, to: SONNET }] } });
    t.gate.context = options.used === undefined ? 90_000 : options.used;
    expectStarted(await t.run(), own.key);
    t.gate.refuses = launch => model(launch) === first ? options.claudeFirst ? "Provider declined this request." : FLAGGED : null;
    t.gate.speaksFirst = "I looked at the files."; // The list has an entry: it goes on there at the first flag, also after some work.
    return { t, openai, claude };
  };
  const conversation = async (t: Seeded) => [...new Set((await t.runs()).map(run => run.nativeSessionId))];
  const expectHeld = async (t: Seeded, why: RegExp) => {
    expect(models(t)).toEqual([SOL, SOL]);
    expect(await task(t)).toMatchObject({ status: "blocked", assigneeAdapterOverrides: null, unblockDescriptor: { action: expect.stringMatching(why) } });
  };

  it("the same conversation goes on with the next model and its key, and stays there; other tasks and the agent's settings do not change", async () => {
    const { t, openai, claude } = await begin();
    await t.run();
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    expect(t.turns.at(-1)).toMatchObject({ how: "recovered", value: claude.key });
    expect(await conversation(t)).toHaveLength(1);
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body))
      .toContain('gpt-6.1-sol refused this turn. The work goes on with Claude Opus 5.5 over the connection "The anthropic one". The whole conversation goes along.');
    // The run after it: no other account in its eyes.
    const next = await t.run();
    expect(next.row.status, String(next.row.error)).toBe("succeeded");
    expect(next.turn).toMatchObject({ how: "recovered", value: claude.key });
    expect(next.session?.resetReasons).toEqual([]);
    await t.message("Please go on.");
    expect(models(t).slice(2)).toEqual([OPUS, OPUS, OPUS]);
    expect(await conversation(t)).toHaveLength(1);
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    expect(agent).toMatchObject({ adapterConfig: { model: SOL }, runtimeConfig: { aiConnection: openai.binding } });
    // Another task of the same agent.
    const other = randomUUID();
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, projectId: t.projectId, title: "Another", status: "in_progress", priority: "medium",
      assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
    t.gate.refuses = undefined;
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: other }, contextSnapshot: { issueId: other, taskId: other } });
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(t.turns.at(-1)).toMatchObject({ value: openai.key });
    expect(models(t).at(-1)).toBe(SOL);
  }, 120_000);

  it("the other way round: a Claude model refuses after some work, and an OpenAI model goes on over its connection", async () => {
    const t = await seed({ bindAgent: false, model: OPUS, envKey: KEY });
    const openai = await connect(t, "openai", "shared"), claude = await connect(t, "anthropic", "shared");
    await t.db.update(agents).set({ runtimeConfig: { aiConnection: claude.binding } }).where(eq(agents.id, t.agentId));
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [{ from: OPUS, to: SOL, effort: "high", connectionId: openai.id, contextWindow: 200_000 }] } });
    t.gate.context = 90_000;
    expectStarted(await t.run(), claude.key);
    t.gate.refuses = launch => model(launch) === OPUS ? "Cyber safeguards flagged this message. If this is legitimate security work, you can apply for the Cyber Verification Program: https://support.claude.com/en/articles/14604842-cyber-verification-program." : null;
    t.gate.calls = ["read_the_commit"];
    t.gate.speaksFirst = "I read the commit.";
    await t.run();
    expect(models(t)).toEqual([OPUS, OPUS, SOL]);
    expect(t.turns.at(-1)).toMatchObject({ how: "recovered", value: openai.key });
    expect(t.turns.at(-1)!.message).toContain("read_the_commit (completed)");
    expect(t.gate.made).toEqual(["read_the_commit"]);
    expect(await conversation(t)).toHaveLength(1);
  }, 120_000);

  it.each([["after the first model's refusal a person's fresh session returns to the agent's own", false], ["after a Claude model's refusal a person's fresh session returns to the agent's own", true]] as const)(
    "a later refusal of the second model holds the task; %s", async (_name, claudeFirst) => {
      const { t, claude, openai } = await begin({ claudeFirst }), [first, second] = claudeFirst ? [OPUS, SOL] : [SOL, OPUS];
      await t.run();
      t.gate.refuses = launch => model(launch) === second ? claudeFirst ? FLAGGED : "Provider declined this request." : null;
      await t.run();
      expect(models(t)).toEqual([first, first, second, second]);
      expect((await task(t)).status).toBe("blocked");
      expect(await conversation(t)).toHaveLength(1);
      t.gate.refuses = undefined;
      await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      const fresh = await t.run();
      expect(fresh.turn).toMatchObject({ how: "opened", value: (claudeFirst ? claude : openai).key });
      expect(models(t).at(-1)).toBe(first);
      expect(await conversation(t)).toHaveLength(2);
    }, 120_000);

  it("a person's change keeps the rule of before: another account ends the conversation", async () => {
    const { t, openai } = await begin();
    await t.run();
    t.gate.refuses = undefined;
    await issueService(t.db).update(t.issueId, { assigneeAdapterOverrides: { adapterConfig: { model: SOL, piRpcThinkingLevel: "low" } }, actorUserId: t.owner });
    const next = await t.message("Please continue with my choice.");
    expect(next?.turn).toMatchObject({ how: "opened", value: openai.key });
    expect(models(t).at(-1)).toBe(SOL);
    expect(await conversation(t)).toHaveLength(2);
  }, 120_000);

  it("another OpenAI connection in the agent's settings does not take the task back to OpenAI", async () => {
    const { t, claude } = await begin();
    await t.run();
    expect(models(t).at(-1)).toBe(OPUS);
    t.gate.refuses = undefined;
    const second = await connect(t, "openai", "shared");
    await t.db.update(agents).set({ runtimeConfig: { aiConnection: second.binding } }).where(eq(agents.id, t.agentId));
    for (let turn = 0; turn < 2; turn++) expect((await t.run()).turn).toMatchObject({ value: claude.key });
    expect(models(t).slice(2)).toEqual([OPUS, OPUS, OPUS]);
    expect((await task(t)).assigneeAdapterOverrides).toMatchObject({ adapterConfig: { model: OPUS } });
  }, 120_000);

  it("a person moves the agent to another connection while the server decides: the decision is made again on what stands then", async () => {
    const { t } = await begin();
    const mine = await connect(t, "openai", "personal"), name = `moves_${randomUUID().replaceAll("-", "")}`;
    t.gate.duringTurn = async () => {
      if (t.turns.length !== 2) return;
      await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin
        update agents set runtime_config = '${JSON.stringify({ aiConnection: mine.binding })}' where id = '${t.agentId}'; return NEW; end $$`));
      await t.db.execute(sql.raw(`create trigger ${name} after update of phase on native_run_finalizations for each row
        when (NEW.run_id = '${t.turns.at(-1)!.runId}' and NEW.phase = 'arbitrating') execute function ${name}()`));
    };
    try { await t.run(); } finally { await t.db.execute(sql.raw(`drop function if exists ${name}() cascade`)); }
    expect(models(t)).not.toContain(OPUS);
    expect((await task(t)).assigneeAdapterOverrides).toBeNull();
  }, 120_000);

  it("a person who puts the agent on the other connection by hand ends the conversation, as before", async () => {
    const { t, claude } = await begin();
    t.gate.refuses = undefined;
    await t.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: OPUS, lifecycleMode: "per_turn" }, runtimeConfig: { aiConnection: claude.binding } }).where(eq(agents.id, t.agentId));
    const next = await t.run();
    expect(next.turn).toMatchObject({ how: "opened", value: claude.key });
    expect(await conversation(t)).toHaveLength(2);
  }, 120_000);

  it.each([[183_616, 200_000, true], [183_617, 200_000, false], [null, 200_000, false]] as const)("a conversation of %s tokens and a model that holds %s: %s", async (used, window, goes) => {
    const { t } = await begin({ used, window });
    await t.run();
    if (goes) return expect(models(t)).toEqual([SOL, SOL, OPUS]);
    await expectHeld(t, used === null ? /it was not used: the size of the conversation is not known\./
      : /it was not used: the conversation has 183617 tokens and does not fit it with room for one shortening \(it holds 200000\)\./);
  }, 120_000);

  it("never from a person's own login", async () => {
    const { t } = await begin({ from: "personal" });
    await t.run();
    await expectHeld(t, /it was not used: it is on another AI connection, and this agent does not run on one that the company shares\./);
  }, 120_000);

  it.each(["a person's own login", "another company's connection", "a connection that was switched off"])("never to %s", async kind => {
    const { t, claude } = await begin();
    const elsewhere = randomUUID();
    if (kind === "a connection that was switched off") await t.db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.id, claude.id));
    // Written past the route, which refuses such a list.
    const list = (connectionId: string) => instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [{ from: SOL, to: OPUS, connectionId, contextWindow: 200_000 }] } });
    if (kind === "a person's own login") await list((await connect(t, "anthropic", "personal")).id);
    if (kind === "another company's connection") {
      await t.db.insert(companies).values({ id: elsewhere, name: "Elsewhere", issuePrefix: `E${elsewhere.slice(0, 5).toUpperCase()}` });
      await t.db.insert(companyMemberships).values({ companyId: elsewhere, principalId: t.owner, principalType: "user", status: "active", membershipRole: "owner" });
      await list((await connect(t, "anthropic", "shared", elsewhere)).id);
    }
    await t.run();
    await expectHeld(t, kind === "a connection that was switched off" ? /it was not used: the agent's AI connection can't be used right now\./
      : /it was not used: its AI connection is not one that this company shares\./);
  }, 120_000);

  it("the connection is withdrawn after the conversation went on over it: no further turn runs, on this account or on the other", async () => {
    const { t, claude } = await begin();
    await t.run();
    expect(models(t).at(-1)).toBe(OPUS);
    t.gate.refuses = undefined;
    await t.db.update(connectionGrants).set({ status: "revoked", revokedAt: new Date() }).where(eq(connectionGrants.connectionId, claude.id));
    const next = await t.run();
    expect(next.turn).toBeNull();
    expect(next.row.status).toBe("failed");
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
  }, 120_000);

  it.each([["the first person has no account of their own", false], ["the first person has one", true]] as const)(
    "another person writes before the next model has begun: nor does their turn go to OpenAI. It goes on with the listed model and its connection, in a conversation of their own (%s)", async (_name, own) => {
    // The server moves a conversation to another account only for the person it belongs to (movedByServer).
    const { t, claude } = await begin(), other = randomUUID(), name = `ends_${randomUUID().replaceAll("-", "")}`;
    await t.db.insert(authUsers).values({ id: other, name: "Other", email: `other-${other.slice(0, 8)}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
    if (own) await connect(t, "openai", "personal");
    // The server ends after its decision, before the turn on the other connection has started.
    await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin raise exception 'the server ended'; end $$`));
    t.gate.duringTurn = async () => {
      if (t.turns.length !== 2) return;
      await t.db.execute(sql.raw(`create trigger ${name} before insert on agent_wakeup_requests for each row when (NEW.requested_by_actor_id like 'native-status-wake-dispatch:%') execute function ${name}()`));
    };
    try { await t.run(); } finally { await t.db.execute(sql.raw(`drop function if exists ${name}() cascade`)); }
    expect(models(t)).toEqual([SOL, SOL]);
    expect((await task(t)).assigneeAdapterOverrides).toMatchObject({ adapterConfig: { model: OPUS } });
    t.gate.refuses = undefined;
    const theirs = (await t.message("Please go on.", other))!;
    expect(theirs.row.responsibleUserId).toBe(other);
    expect(theirs.turn).toMatchObject({ how: "opened", value: claude.key });
    expect(await conversation(t)).toHaveLength(2);
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
  }, 120_000);

  it("the saved list takes only a connection that the company shares, and the size of its model", async () => {
    const t = await seed({ bindAgent: false, model: SOL });
    const own = await connect(t, "anthropic", "personal"), shared = await connect(t, "anthropic", "shared");
    const app = express().use(express.json(), (req, _res, next) => { req.actor = { type: "board", userId: t.owner, source: "session", isInstanceAdmin: true,
      companyIds: [t.companyId], memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }; next(); })
      .use("/api", instanceSettingsRoutes(t.db)).use(errorHandler);
    const save = (connectionId: string, companyId = t.companyId) => request(app).patch("/api/instance/settings/general")
      .send({ modelAfterRefusal: { [companyId]: [{ from: SOL, to: OPUS, connectionId, contextWindow: 200_000 }] } });
    expect((await save(own.id)).status).toBe(422);
    expect((await save(randomUUID())).status).toBe(422);
    expect((await save(shared.id)).status).toBe(200);
    expect(patchInstanceGeneralSettingsSchema.safeParse({ modelAfterRefusal: { [t.companyId]: [{ from: SOL, to: OPUS, connectionId: shared.id }] } }).success).toBe(false);
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [] } });
  }, 60_000);

  /** Another agent with the same settings, and the task given from one to the other. */
  const colleague = async (t: Seeded) => {
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)), id = randomUUID();
    await t.db.insert(agents).values({ ...agent!, id, name: "Second worker" });
    const give = (assigneeAgentId: string) => issueService(t.db).update(t.issueId, { assigneeAgentId, status: "todo", actorUserId: t.owner });
    const works = async (agentId: string) => {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
    };
    return { id, give, works };
  };

  it.each(["task", "agent"])("a model-change pin on the %s prevents reapplying the listed model on handoff", async where => {
    const { t } = await begin();
    await t.run();
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    const other = await colleague(t);
    await other.give(other.id);
    const pin = { "model-change": "never" };
    if (where === "task") await t.db.update(issues).set({ kvLabels: pin }).where(eq(issues.id, t.issueId));
    else await t.db.update(agents).set({ metadata: pin }).where(eq(agents.id, other.id));
    await other.works(other.id);
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: {
      owner: "board", action: expect.stringContaining("marked to stay on its model"),
    } });
  }, 120_000);

  it("the task goes to another agent, whose turn is refused, and back: the first agent, whom nobody refused, does not take it back to OpenAI either", async () => {
    const { t, claude } = await begin(), other = await colleague(t);
    await other.give(other.id);
    await other.works(other.id);
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    expect(t.turns.at(-1)).toMatchObject({ value: claude.key });
    t.gate.refuses = undefined;
    await other.give(t.agentId);
    await t.message("Please go on.");
    expect(models(t)).toEqual([SOL, SOL, OPUS, OPUS]);
    expect(t.turns.at(-1)).toMatchObject({ value: claude.key });
  }, 120_000);

  it("both models refused the other agent, and the task goes back: a person's message starts no turn, and the task asks for a model", async () => {
    const { t } = await begin(), other = await colleague(t);
    t.gate.refuses = launch => model(launch) === SOL ? FLAGGED : model(launch) === OPUS ? "Provider declined this request." : null;
    await other.give(other.id);
    await other.works(other.id);
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    expect((await task(t)).status).toBe("blocked");
    await other.give(t.agentId);
    await t.message("Please go on.");
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { action: expect.stringMatching(/^gpt-6.1-sol and Claude Opus 5\.5 both refused this task's text, so .* doesn't start\. Choose another model for this task, then write again to go on\.$/) } });
  }, 120_000);

  const usedUp = async (t: Seeded, turn: "first" | "last" | "own", provider: string) => {
    // "own": the last turn of the agent's own account, here the one that was refused.
    const runs = await t.runs(), source = turn === "own" ? runs.findLast(run => run.status === "failed")! : runs.at(turn === "first" ? 0 : -1)!;
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "native_provider_usage_limit", runtimeMode: "native", driverKind: "pi_rpc",
      runnerProfileJson: source.runnerProfileJson, contextSnapshot: source.contextSnapshot, startedAt: new Date(), finishedAt: new Date(),
      resultJson: { providerFailure: { schema: "paperclip.provider-failure.v1", provider, phase: "turn", category: "quota_exhausted", message: "Used up.", retryability: "transient",
        retryAt: new Date(Date.now() + 3_600_000).toISOString() } } });
  };
  it.each([["a fresh session", "other"], ["another model in the agent's settings", "other"], ["a fresh session", "own"], ["another model in the agent's settings", "own"]] as const)(
    "after %s the limit of the %s account counts as that of the account that the turn runs on", async (how, limited) => {
      const { t, openai } = await begin();
      await t.run();
      expect(models(t).at(-1)).toBe(OPUS);
      t.gate.refuses = undefined;
      await usedUp(t, limited === "other" ? "last" : "first", limited === "other" ? "anthropic" : "openai");
      if (how === "a fresh session") await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      else await t.saveSettings({ model: "paperclip/gpt-6.2-sol" });
      const before = t.turns.length;
      await t.message("Please go on.");
      // A person's reset or a known different model returns to the agent's connection.
      expect(t.turns).toHaveLength(before + (limited === "other" ? 1 : 0));
      if (limited === "other") expect(t.turns.at(-1)).toMatchObject({ value: openai.key });
    }, 120_000);

  it.each([["a fresh session", "other"], ["a Retry", "other"], ["a fresh session", "own"], ["a Retry", "own"]] as const)(
    "%s between the decision and the next turn: that turn opens a new conversation, and for the one after it the limit of the %s account counts as that of the account it runs on", async (how, limited) => {
      // A Claude model goes to the next one at its first refusal: the person who presses Retry there takes the server's step along.
      const claudeFirst = how === "a Retry", { t, openai, claude } = await begin(), name = `ends_${randomUUID().replaceAll("-", "")}`;
      if (claudeFirst) {
        await t.db.update(agents).set({ adapterConfig: { ...(await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.adapterConfig, model: OPUS }, runtimeConfig: { aiConnection: claude.binding } }).where(eq(agents.id, t.agentId));
        await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [{ from: OPUS, to: SOL, effort: "high", connectionId: openai.id, contextWindow: 200_000 }] } });
        t.gate.refuses = undefined;
        await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
        await t.run();
        t.gate.refuses = launch => model(launch) === OPUS ? "Provider declined this request." : null;
        t.gate.speaksFirst = undefined;
      }
      const start = claudeFirst ? [SOL, OPUS, OPUS] : [SOL, SOL], [next, account] = claudeFirst ? [SOL, openai] : [OPUS, claude], sessions = (await conversation(t)).length;
      // The server ends after its decision, before the turn on the other connection has started.
      await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin raise exception 'the server ended'; end $$`));
      t.gate.duringTurn = async () => { if (t.turns.length === start.length)
        await t.db.execute(sql.raw(`create trigger ${name} before insert on agent_wakeup_requests for each row when (NEW.requested_by_actor_id like 'native-status-wake-dispatch:%') execute function ${name}()`)); };
      try { await t.run(); } finally { await t.db.execute(sql.raw(`drop function if exists ${name}() cascade`)); }
      expect(models(t)).toEqual(start);
      t.gate.duringTurn = undefined;
      if (how === "a fresh session") await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      else {
        const click = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session", observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
        expect(click.accepted).toBe(true);
        await t.heartbeat.resumeTaskRetry(t.companyId, click.requestId!);
      }
      await t.heartbeat.dispatchPendingNativeStatusWakeups();
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      expect(models(t)).toEqual([...start, next]);
      expect(t.turns.at(-1)).toMatchObject({ how: "opened", value: account.key });
      expect(await conversation(t)).toHaveLength(sessions + 1);
      await usedUp(t, limited === "other" ? "last" : "own", (limited === "other") === claudeFirst ? "openai" : "anthropic");
      await t.message("Please go on.");
      const waits = (await t.runs()).map(run => run.errorCode).includes("provider_limit_wait");
      expect({ turns: t.turns.length, waits }).toEqual(limited === "other" ? { turns: start.length + 1, waits: true } : { turns: start.length + 2, waits: false });
      if (limited === "own") expect(t.turns.at(-1)).toMatchObject({ how: "recovered", value: account.key });
    }, 120_000);

  it.each(["other", "own"] as const)("another person, for whom a new conversation opens on the listed model's connection, waits only for that one (limited: the %s account)", async limited => {
    const { t, claude } = await begin(), person = randomUUID();
    await t.run();
    expect(models(t).at(-1)).toBe(OPUS);
    t.gate.refuses = undefined;
    await t.db.insert(authUsers).values({ id: person, name: "Other", email: `other-${person.slice(0, 8)}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
    await connect(t, "openai", "personal"); // The first person has an account of their own too.
    await usedUp(t, limited === "other" ? "last" : "first", limited === "other" ? "anthropic" : "openai");
    const before = t.turns.length;
    await t.message("Please go on.", person);
    const waits = (await t.runs()).map(run => run.errorCode).includes("provider_limit_wait");
    expect({ turns: t.turns.length - before, waits }).toEqual(limited === "own" ? { turns: 1, waits: false } : { turns: 0, waits: true });
    if (limited === "own") expect(t.turns.at(-1)).toMatchObject({ how: "opened", value: claude.key });
  }, 120_000);

  it("a used-up allowance of the agent's own connection does not hold the task that left it", async () => {
    const { t, claude } = await begin();
    await t.run();
    expect(models(t).at(-1)).toBe(OPUS);
    // The agent's OpenAI account reports its limit on some other run.
    const [first] = await t.runs();
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "native_provider_usage_limit", runtimeMode: "native", driverKind: "pi_rpc",
      runnerProfileJson: first!.runnerProfileJson, contextSnapshot: first!.contextSnapshot, startedAt: new Date(), finishedAt: new Date(),
      resultJson: { providerFailure: { schema: "paperclip.provider-failure.v1", provider: "openai", phase: "turn", category: "quota_exhausted", message: "Used up.", retryability: "transient",
        retryAt: new Date(Date.now() + 3_600_000).toISOString() } } });
    const before = t.turns.length;
    await t.message("Please go on.");
    expect(t.turns).toHaveLength(before + 1);
    expect(t.turns.at(-1)).toMatchObject({ how: "recovered", value: claude.key });
  }, 120_000);
});
