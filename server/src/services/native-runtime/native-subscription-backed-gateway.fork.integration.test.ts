import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { beforeAll, describe, expect, vi } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, costEvents, createDb, heartbeatRuns, issues, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { aiConnectionRoutes } from "../../routes/ai-connections.js";
import { costRoutes } from "../../routes/costs.js";
import { instanceSettingsRoutes } from "../../routes/instance-settings.js";
import { aiConnectionService } from "../ai-connections.js";
import { companySkillService } from "../company-skills.js";
import { heartbeatService } from "../heartbeat.js";
import { prepareHeartbeatExecutionConfiguration } from "../heartbeat/execution-configuration.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { instanceSettingsService } from "../instance-settings.js";
import { secretService } from "../secrets.js";
import { toolAccessService } from "../tool-access.js";
import { accountRunCost } from "../run-cost-accounting.js";
import { createNativeUsageDelivery } from "./native-usage-delivery.js";
import { flushBudgetEvaluationWorkPage } from "../budgets.js";
import { prepareManagedAiRuntime } from "../ai-connection-runtime.js";

type Provider = "openai" | "anthropic";
type Account = "gateway" | "plain key" | "subscription login";

// Real heartbeat, runnerd, PRP, accounting, budgets and HTTP routes on the embedded database. The provider command is the
// process boundary: a proxy around the fake app server, which reports 12 input and 3 output tokens and no price.
// Every case runs twice: with the instance's work costing switch untouched, where a saved mark changes nothing, and with it on.
describeEmbeddedPostgres("runs through a gateway that flat-fee subscriptions stand behind", () => {
  const fixture = nativeRestartFixture();

  /** The instance settings route, as an instance admin unless the actor says otherwise. */
  const switchRequest = (db: ReturnType<typeof createDb>, body: Record<string, unknown> | null, actor: Record<string, unknown> = {}) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: "instance-admin", companyIds: [], isInstanceAdmin: true, ...actor } as typeof req.actor;
      next();
    });
    app.use("/api", instanceSettingsRoutes(db));
    app.use(errorHandler);
    const url = "/api/instance/settings/experimental";
    return body ? request(app).patch(url).send(body) : request(app).get(url);
  };

  async function setup(on: boolean, provider: Provider, account: Account = "gateway", claudeHarness = account !== "gateway", gatewayModel?: string) {
    const { runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), member = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "provider-proxy"), report = join(root, "reply.json");
    // Pi takes only a routed Anthropic account; a plain key and a sign-in run through Claude's own harness.
    const pi = provider === "anthropic" && !claudeHarness;
    const claude = provider === "anthropic" && !pi;
    await mkdir(root);
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
// A managed AI home registers the word "provider" for masking, and an id must not hold a registered value.
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line.split('provider-').join('prv1-'));
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (${pi} && frame.result && request) {
    const {method, params} = request;
    if (method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (method === 'thread/start' || method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: params.cwd }, model: params.model };
    }
    if (method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined && method) requests.set(id, {method, params});
  child.stdin.write(line.split('prv1-').join('provider-')+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    await db.insert(companies).values({ id: companyId, name: "Gateway billing", issuePrefix: `G${companyId.replaceAll("-", "").slice(0, 10).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    for (const [id, name] of [[owner, "Owner"], [member, "Member"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active",
        membershipRole: id === owner ? "owner" : "member" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));

    const method = account === "subscription login" ? "subscription" as const : "api_key" as const;
    const secret = method === "api_key" ? `fixture-key-${randomUUID()}`
      : claude ? "fixture-claude-token" : JSON.stringify({ auth_mode: "chatgpt", tokens: { access_token: "fixture-access", refresh_token: "fixture-refresh", account_id: "fixture-account" } });
    const saved = await aiConnectionService(db).save(companyId, owner, { provider, method, ownership: "shared", name: "Company account",
      agentIds: [], allAgents: true, ...(method === "api_key" ? { apiKey: secret } : { loginSessionId: "fixture-login" }),
      ...(account === "gateway" ? { routing: { kind: "gateway" as const, baseUrl: "https://gateway.example/v1", auth: "bearer" as const, models: [],
        protocol: provider === "anthropic" ? "messages" as const : "responses" as const } } : {}) }, secret);
    const model = gatewayModel ?? (pi ? "paperclip/fixture-model" : claude ? "claude-opus-4-8" : "fixture-model");
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { ...(claude ? { provider: "acpx", acpxAgent: "claude" } : { provider: pi ? "pi_rpc" : "codex" }), model, lifecycleMode: "per_turn" },
      runtimeConfig: { aiConnection: { provider, method, mode: "shared", ...saved } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });

    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    let live: (() => Promise<unknown>) | undefined;
    const whileLive = async () => { const action = live; live = undefined; await action?.(); };
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      // The fake provider speaks only the app-server protocol, so it also stands in for Claude's process.
      const launched: NativeExecutionInput = claude ? { ...execution, provider: { kind: "codex", model },
        session: { ...execution.session, driverKind: "codex_app_server" } } as NativeExecutionInput : execution;
      return createNativeSessionBackend(launched, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
          ...(pi ? { provider: "pi_rpc" as const, piProxyPath: proxy, piRpcModel: model, codexCommand: fakeCodexAppServer } : { codexCommand: proxy }),
          stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return {
        descriptor: async () => (await backend).descriptor(),
        // The run is live here: its account was read and the provider has not started its turn.
        openSession: async input => { await whileLive(); return (await backend).openSession(input); },
        recoverSession: async (session, options) => { await whileLive(); return (await backend).recoverSession!(session, options); },
      };
    } });

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      const userId = req.header("x-test-user") ?? owner;
      const membershipRole = req.header("x-test-role") ?? (userId === owner ? "owner" : "member");
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole, status: "active" }] };
      next();
    });
    app.use("/api", aiConnectionRoutes(db), costRoutes(db));
    app.use(errorHandler);
    const settings = `/api/companies/${companyId}/ai-connections/${saved.connectionId}/settings`;
    const config = async () => (await db.select().from(toolConnections).where(eq(toolConnections.id, saved.connectionId)))[0]!.config;
    const patchMark = (subscriptionBacked: boolean, headers: Record<string, string> = {}) =>
      request(app).patch(settings).set(headers).send({ subscriptionBacked });
    /** Through the route while the switch is on. With it off the route refuses, so write what an earlier "on" would have left. */
    async function mark(subscriptionBacked: boolean) {
      if (on) return expect.soft((await patchMark(subscriptionBacked)).status, "mark").toBe(200);
      await db.update(toolConnections).set({ config: { ...await config(), aiSubscriptionBacked: subscriptionBacked }, updatedAt: new Date() })
        .where(eq(toolConnections.id, saved.connectionId));
    }
    const turn = async (enableWorkCosting: boolean) => expect((await switchRequest(db, { enableWorkCosting })).status).toBe(200);

    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    /** Wake the agent for its task and let the run finish. Returns the new run, or the refusal. */
    async function run() {
      const before = (await runs()).length;
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      const refused = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } }).then(() => null, (error: Error) => error.message);
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      const created = (await runs()).slice(before);
      // The command-line adapters leave a follow-up run waiting, because their scripted run writes no comment.
      return { refused, run: created.filter(row => row.status !== "scheduled_retry").at(-1) };
    }
    /** The one ledger row of a finished run. */
    async function charge(runId: string) {
      const rows = () => db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, runId));
      await waitForCondition("the run's charge", async () => {
        await accountRunCost(db, runId);
        return (await rows()).length > 0;
      });
      const all = await rows();
      expect(all).toHaveLength(1);
      return all[0]!;
    }
    async function finished(duringRun?: () => Promise<unknown>) {
      live = duringRun;
      const { refused, run: done } = await run();
      expect(live, "the action during the run").toBeUndefined();
      expect(refused).toBeNull();
      expect(done?.status, done?.error ?? "run").toBe("succeeded");
      return { run: done!, charge: await charge(done!.id) };
    }
    /** Prepare this run again, as a server does that resumes it after a restart: is it still subscription usage? */
    async function resumed(row: typeof heartbeatRuns.$inferSelect) {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      let runtime: Awaited<ReturnType<typeof prepareManagedAiRuntime>> | undefined;
      try {
        await prepareHeartbeatExecutionConfiguration(db, { run: row, agent: agent!,
          task: { issueId, context: { issueId }, responsibleUserId: owner, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
            taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null }, pinnedSkillTest: null,
            issueLaunchConfiguration: (await db.select().from(issues).where(eq(issues.id, issueId)))[0]! },
          config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: { provider, method, mode: "shared", ...saved } },
          policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false,
            explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "agent_default" },
          environment: { selectedEnvironmentId: null, selectedEnvironmentForConfig: null, existingExecutionWorkspace: null,
            resolvedInstanceSettings: await instanceSettingsService(db).get(),
            persistedNativeExecutionInput: row.runnerProfileJson!.nativeExecutionInput as NativeExecutionInput },
          services: { secretsSvc: secretService(db), companySkills: companySkillService(db),
            appendRunEvent: async (r, event) => { await appendHeartbeatRunEvent(db, { companyId, runId: r.id, agentId, ...event }); },
            finalizeAiConnectionBusyDeferral: async () => { throw new Error("Unexpected contention"); } },
          onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: acquired => { runtime = acquired; }, onIdentityRedactorPrepared: () => {},
        });
        return runtime!.subscriptionBacked === true;
      } finally { await runtime?.cleanup(); }
    }
    /** A run whose account was prepared ahead, and `change` happens before the run takes it over: until then the run reads its
     * task's documents. */
    async function finishedAfter(change: () => Promise<unknown>) {
      let release!: () => void, holding!: Promise<unknown>;
      const released = new Promise<void>(resolve => { release = resolve; });
      await new Promise<void>((resolve, reject) => {
        holding = db.transaction(async tx => {
          await tx.execute(sql`lock table issue_documents in access exclusive mode`);
          resolve();
          await released;
        });
        holding.catch(reject);
      });
      const running = finished();
      running.catch(() => undefined);
      try {
        // Everything else that is prepared beside it is done once the database has had nothing more to do for a while.
        let quiet = 0;
        await waitForCondition("the run to wait for nothing else", async () => {
          const [now] = await db.execute<{ waiting: number; busy: number }>(sql`select count(*) filter (where wait_event_type = 'Lock')::int as waiting,
            count(*) filter (where state <> 'idle' and wait_event_type is distinct from 'Lock' and state <> 'idle in transaction')::int as busy
            from pg_stat_activity where backend_type = 'client backend' and pid <> pg_backend_pid()`);
          quiet = now!.waiting > 0 && now!.busy === 0 ? quiet + 1 : 0;
          return quiet >= 10;
        });
        await change();
      } finally { release(); await holding; }
      return running;
    }
    /** The same agent on the older command-line adapter, which reports its own billing. Its command prints a scripted run. */
    async function useCommandLineAdapter() {
      const command = join(root, "scripted-cli");
      const lines = provider === "openai" ? [{ type: "thread.started", thread_id: "cli-1" }, { type: "item.completed", item: { type: "agent_message", text: "March checked." } },
        { type: "turn.completed", usage: { input_tokens: 12, cached_input_tokens: 0, output_tokens: 3 } }]
        : [{ type: "system", subtype: "init", session_id: "11111111-1111-4111-8111-111111111111", model: "claude-opus-4-8" },
          { type: "result", subtype: "success", session_id: "11111111-1111-4111-8111-111111111111", result: "March checked.", total_cost_usd: 0.02,
            usage: { input_tokens: 12, cache_read_input_tokens: 0, output_tokens: 3 } }];
      await writeFile(command, `#!${process.execPath}
if (process.argv.includes("--version")) { console.log("2.1.286 (Claude Code)"); process.exit(0); }
require("node:fs").readFileSync(0);
for (const line of ${JSON.stringify(lines)}) console.log(JSON.stringify(line));
`, { mode: 0o700 });
      await db.update(agents).set({ adapterType: provider === "openai" ? "codex_local" : "claude_local",
        adapterConfig: { engine: "cli", command, cwd: root, model: provider === "openai" ? "gpt-6-luna" : "claude-opus-4-8" } }).where(eq(agents.id, agentId));
    }
    const createBudget = () => request(app).post(`/api/companies/${companyId}/budgets/policies`)
      .send({ scopeType: "company", scopeId: companyId, amount: 10_000, windowKind: "calendar_month_utc" });
    const budget = async () => (await request(app).get(`/api/companies/${companyId}/budgets/overview`)).body.policies[0];
    const listed = async () => (await request(app).get(`/api/companies/${companyId}/ai-connections`)).body.connections
      .find((row: { id: string }) => row.id === saved.connectionId);
    return { db, companyId, agentId, owner, member, model, connectionId: saved.connectionId, app, settings, mark, patchMark, turn, resumed, finishedAfter, useCommandLineAdapter, run, finished, charge,
      createBudget, budget, listed, config };
  }

  const tokens = { inputTokens: 12, cachedInputTokens: 0, outputTokens: 3 };
  const metered = (provider: Provider, model: string) => ({ provider, model, billingType: "metered_api", costStatus: "unpriced", costCents: 0, ...tokens });

  describe.each([["off", false], ["on", true]] as const)("with work costing %s", (_label, on) => {
    beforeAll(async () => {
      // Off is the state of an instance that never heard of the switch: nothing is written for it.
      if (on) await switchRequest(createDb(fixture.current.temporary.connectionString), { enableWorkCosting: true });
    });
    const dark = (provider: Provider, model: string) => on
      ? { provider, model, billingType: "subscription_included", costStatus: "reported", costCents: 0, ...tokens } : metered(provider, model);

    realProcessIt.each(["openai", "anthropic"] as const)("records a finished %s run through a marked gateway", async provider => {
      const t = await setup(on, provider);
      const before = await t.finished();
      expect(before.charge).toMatchObject(metered(provider, t.model));
      await t.mark(true);
      const after = await t.finished();
      expect.soft(after.charge).toMatchObject(dark(provider, t.model));
      expect.soft(after.run.usageJson).toMatchObject({ billingType: on ? "subscription_included" : "metered_api" });
      // Only the billing type and its price state may move: who served the tokens, and how many, stay.
      for (const key of ["provider", "biller", "model", "inputTokens", "cachedInputTokens", "outputTokens"] as const)
        expect(after.charge[key], key).toBe(before.charge[key]);
      // The mark rewrites nothing that was already recorded.
      expect(await t.charge(before.run.id)).toEqual(before.charge);
      expect((await t.createBudget()).status).toBe(200);
      // With the switch on, only the run from before the mark has no price.
      expect(await t.budget()).toMatchObject({ unpricedEventCount: on ? 1 : 2 });
    }, 180_000);

    // By hand from the makers' prices: 12 tokens at $0.10 and 3 at $0.50 per million; 12 at $4 and 3 at $20.
    realProcessIt.each([["openai", "paperclip/gpt-6-luna", "0.0002700"], ["anthropic", "paperclip/claude-opus-5-5", "0.0108000"]] as const)(
      "a marked %s gateway run of %s has its list price beside a known $0, and never in the spend", async (provider, model, listPriceCentsExact) => {
        const t = await setup(on, provider, "gateway", false, model);
        await t.mark(true);
        expect.soft((await t.finished()).charge).toMatchObject(dark(provider, model));
        const costs = (path: string) => request(t.app).get(`/api/companies/${t.companyId}/costs/${path}`);
        const listed = await costs("list-price");
        expect.soft(listed.status).toBe(on ? 200 : 404);
        if (on) expect.soft(listed.body).toMatchObject([{ provider, model, agentId: t.agentId, eventCount: 1, costCentsExact: "0.0000000",
          listPriceCentsExact, withoutListPriceEventCount: 0, noPaidCallEventCount: 0 }]);
        else expect.soft(listed.text).not.toContain("listPrice");
        expect((await costs("summary")).body).toMatchObject({ spendCents: 0, unpricedEventCount: on ? 0 : 1 });
        expect((await t.createBudget()).status).toBe(200);
        expect(await t.budget()).toMatchObject({ observedAmount: 0, unpricedEventCount: on ? 0 : 1 });
      }, 180_000);

    realProcessIt("a Claude harness run that the rate card can estimate", async () => {
      const t = await setup(on, "anthropic", "gateway", true);
      const before = await t.finished();
      // 12 input tokens at $5 and 3 output tokens at $25 per million.
      const estimated = { billingType: "metered_api", costStatus: "estimated", costCents: 0.0135, model: t.model, ...tokens };
      expect(before.charge).toMatchObject(estimated);
      await t.mark(true);
      const after = await t.finished();
      expect.soft(after.charge).toMatchObject(on ? { ...estimated, billingType: "subscription_included", costStatus: "reported", costCents: 0 } : estimated);
      expect((await t.createBudget()).status).toBe(200);
      expect(await t.budget()).toMatchObject({ unpricedEventCount: 0, observedAmountExact: on ? "0.0135000" : "0.0270000" });
    }, 180_000);

    realProcessIt.each(["openai", "anthropic"] as const)("a default budget and %s work on a marked gateway", async provider => {
      const t = await setup(on, provider);
      await t.mark(true);
      await t.finished();
      expect((await t.createBudget()).body).toMatchObject({ hardStopEnabled: true, unpricedUsagePolicy: "block" });
      expect.soft(await t.budget()).toMatchObject({ unpricedEventCount: on ? 0 : 1, unpricedUsageBlocked: !on });
      if (on) {
        await t.finished();
        await t.mark(false);
        // The first run after the mark went off still starts: nothing unpriced is recorded yet. Its own charge then closes the budget.
        await t.finished();
      }
      expect(await t.budget()).toMatchObject({ unpricedEventCount: 1, unpricedUsageBlocked: true });
      const next = await t.run();
      expect(next.run).toBeUndefined();
      const [company] = await t.db.select().from(companies).where(eq(companies.id, t.companyId));
      // A new budget pauses the company at once; one that a charge closes refuses the start itself.
      expect(company!.pauseReason ?? next.refused).toMatch(/^budget$|no reliable price/);
    }, 240_000);

    realProcessIt.each([["openai", 0, "unpriced"], ["anthropic", 2, "reported"]] as const)(
      "a run of the older %s command-line adapter through a marked gateway", async (provider, cents, status) => {
        // A company of its own for each run: a scripted run writes no comment, so the task keeps a follow-up run waiting.
        const plain = await setup(on, provider, "gateway", true), t = await setup(on, provider, "gateway", true);
        await plain.useCommandLineAdapter();
        await t.useCommandLineAdapter();
        const before = (await plain.finished()).charge;
        expect(before).toMatchObject({ billingType: "metered_api", costStatus: status, costCents: cents, inputTokens: 12, outputTokens: 3 });
        await t.mark(true);
        const { charge, run } = await t.finished();
        expect(charge).toMatchObject(on ? { billingType: "subscription_included", costStatus: "reported", costCents: 0, inputTokens: 12, outputTokens: 3 }
          : { billingType: "metered_api", costStatus: status, costCents: cents });
        expect(run.usageJson).toMatchObject({ billingType: on ? "subscription_included" : "metered_api" });
        for (const key of ["provider", "biller", "model"] as const) expect(charge[key], key).toBe(before[key]);
      }, 180_000);

    realProcessIt("a hard budget that is there before the first Claude run on a marked gateway", async () => {
      const t = await setup(on, "anthropic", "gateway", false, "paperclip/claude-fable-5-2");
      await t.mark(true);
      expect((await t.createBudget()).body).toMatchObject({ hardStopEnabled: true, unpricedUsagePolicy: "block" });
      expect.soft((await t.finished()).charge).toMatchObject(dark("anthropic", t.model));
      await flushBudgetEvaluationWorkPage(t.db, { companyId: t.companyId });
      const [company] = await t.db.select().from(companies).where(eq(companies.id, t.companyId));
      // Without the mark the company is paused at $0 by its first answer.
      expect(company).toMatchObject(on ? { status: "active", pauseReason: null } : { status: "paused", pauseReason: "budget" });
      expect(await t.budget()).toMatchObject({ observedAmount: 0, unpricedEventCount: on ? 0 : 1, unpricedUsageBlocked: !on });
      const next = await t.run();
      if (on) expect(next).toMatchObject({ refused: null, run: { status: "succeeded" } });
      else expect(next.run).toBeUndefined();
    }, 180_000);

    realProcessIt.each([
      ["an unmarked gateway", "openai", "gateway", "metered_api", "unpriced", 0],
      ["an unmarked gateway", "anthropic", "gateway", "metered_api", "unpriced", 0],
      ["a plain API key", "openai", "plain key", "metered_api", "unpriced", 0],
      ["a plain API key", "anthropic", "plain key", "metered_api", "estimated", 0.0135],
      ["a subscription login", "openai", "subscription login", "subscription_included", "reported", 0],
      ["a subscription login", "anthropic", "subscription login", "subscription_included", "reported", 0],
    ] as const)("control: %s (%s) keeps its recording", async (_name, provider, account, billingType, costStatus, costCents) => {
      const t = await setup(on, provider, account);
      const { charge } = await t.finished();
      expect(charge).toMatchObject({ provider, model: t.model, billingType, ...tokens, costStatus, costCents });
      expect((await t.createBudget()).status).toBe(200);
      expect(await t.budget()).toMatchObject({ unpricedEventCount: costStatus === "unpriced" ? 1 : 0 });
    }, 180_000);

    realProcessIt("a run keeps the value it started with when the mark changes while it is live", async () => {
      const t = await setup(on, "openai");
      expect((await t.finished(() => t.mark(true))).charge).toMatchObject(metered("openai", t.model));
      expect.soft((await t.finished(() => t.mark(false))).charge).toMatchObject(dark("openai", t.model));
      expect((await t.finished()).charge).toMatchObject(metered("openai", t.model));
    }, 180_000);

    realProcessIt("the setting: who may change it, on which connection, and what is stored", async () => {
      const t = await setup(on, "openai");
      const saved = await t.config();
      if (!on) {
        // The answer of a server that never heard of the mark, word for word.
        const refused = await t.patchMark(true);
        expect(refused.status).toBe(400);
        expect(refused.body).toEqual({ error: "Validation error", details: [
          { expected: "boolean", code: "invalid_type", path: ["usePaidCredits"], message: "Invalid input: expected boolean, received undefined" },
          { code: "unrecognized_keys", keys: ["subscriptionBacked"], path: [], message: 'Unrecognized key: "subscriptionBacked"' },
        ] });
        expect(await t.config()).toEqual(saved);
        await t.mark(true);
        expect(await t.listed()).not.toHaveProperty("subscriptionBacked");
        return;
      }
      expect(await t.listed()).toMatchObject({ subscriptionBacked: false });
      expect((await t.patchMark(true, { "x-test-user": t.member })).status).toBe(403);
      expect((await t.patchMark(true, { "x-test-role": "viewer" })).status).toBe(403);
      expect(await t.config()).toEqual(saved);
      const marked = await t.patchMark(true);
      expect(marked.status, JSON.stringify(marked.body)).toBe(200);
      expect(marked.body).toEqual({ ok: true, subscriptionBacked: true });
      expect(await t.listed()).toMatchObject({ subscriptionBacked: true });
      // An older server parses `ai` strictly, so the mark must leave it as it was.
      expect(await t.config()).toEqual({ ...saved, aiSubscriptionBacked: true });
      const [logged] = await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId),
        eq(activityLog.action, "ai_connection.settings_updated")));
      expect(logged).toMatchObject({ actorId: t.owner, entityId: t.connectionId, details: { subscriptionBacked: true } });
      // One setting per request, and paid credits stay a Google sign-in setting.
      expect((await request(t.app).patch(t.settings).send({ subscriptionBacked: true, usePaidCredits: true })).status).toBe(400);
      expect((await request(t.app).patch(t.settings).send({})).status).toBe(400);
      expect((await request(t.app).patch(t.settings).send({ usePaidCredits: true })).status).toBe(422);
      const renew = () => aiConnectionService(t.db).save(t.companyId, t.owner, { provider: "openai", method: "api_key", ownership: "shared", name: "Company account",
        apiKey: "fixture-renewed", agentIds: [], allAgents: true, connectionId: t.connectionId,
        routing: { kind: "gateway", baseUrl: "https://gateway.example/v1", auth: "bearer", models: [], protocol: "responses" } }, "fixture-renewed");
      const rename = () => toolAccessService(t.db).updateConnection(t.connectionId, { name: "Renamed account" });
      // A renewed key or a new name is the same gateway: the mark stays.
      for (const save of [renew, rename]) {
        await save();
        expect(await t.listed()).toMatchObject({ subscriptionBacked: true });
      }
      // Both write the whole configuration. If the owner changes the mark while such a save waits, the owner's word counts.
      const waiting = () => vi.waitFor(async () => { expect(await t.db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock'`)).not.toHaveLength(0); }, { timeout: 20_000 });
      for (const subscriptionBacked of [false, true]) {
        let saving!: Promise<unknown>;
        await t.db.transaction(async tx => {
          await tx.execute(sql`select 1 from connection_grants where connection_id = ${t.connectionId} for update`);
          saving = renew();
          await waiting();
          expect((await t.patchMark(subscriptionBacked)).status).toBe(200);
        });
        await saving;
        expect(await t.listed(), "renewed").toMatchObject({ subscriptionBacked });
        await t.db.transaction(async tx => {
          await tx.execute(sql`update tool_connections set config = config || ${JSON.stringify({ aiSubscriptionBacked: !subscriptionBacked })}::jsonb where id = ${t.connectionId}`);
          saving = rename();
          await waiting();
        });
        await saving;
        expect(await t.listed(), "renamed").toMatchObject({ subscriptionBacked: !subscriptionBacked });
      }
      // The same for a removal, because a removed connection can be connected again. Its first write waits for the grant.
      let removing!: Promise<unknown>;
      await t.mark(true);
      await t.db.transaction(async tx => {
        await tx.execute(sql`select 1 from connection_grants where connection_id = ${t.connectionId} for update`);
        removing = toolAccessService(t.db).archiveConnection(t.connectionId, t.companyId);
        await waiting();
        expect((await t.patchMark(false)).status).toBe(200);
      });
      await removing;
      expect(await t.config(), "removed").toMatchObject({ aiSubscriptionBacked: false });
      const [removed] = await t.db.select().from(toolConnections).where(eq(toolConnections.id, t.connectionId));
      expect(removed!.transportConfig).toMatchObject({ aiSubscriptionBacked: false });

      for (const account of ["plain key", "subscription login"] as const) {
        const other = await setup(on, "openai", account);
        expect((await other.patchMark(true)).status, account).toBe(422);
        expect(await other.config()).not.toHaveProperty("aiSubscriptionBacked");
        expect(await other.listed()).not.toHaveProperty("subscriptionBacked");
      }
    }, 120_000);
  });

  // These cases move the switch themselves, so they come last and leave it off.
  describe("the switch", () => {
    realProcessIt("takes effect for the next run, in both directions, and hides the saved mark again", async () => {
      const t = await setup(true, "openai");
      await t.turn(true);
      await t.mark(true);
      await t.turn(false);
      expect(await t.listed()).not.toHaveProperty("subscriptionBacked");
      expect((await t.finished(() => t.turn(true))).charge).toMatchObject(metered("openai", t.model));
      expect((await t.finished(() => t.turn(false))).charge).toMatchObject({ billingType: "subscription_included", costCents: 0 });
      expect((await t.finished()).charge).toMatchObject(metered("openai", t.model));
      expect(await t.config()).toMatchObject({ aiSubscriptionBacked: true });
    }, 180_000);

    realProcessIt("a run that is resumed takes subscription usage only if it also started with it", async () => {
      const t = await setup(true, "openai");
      await t.turn(true);
      const unmarked = (await t.finished()).run;
      await t.mark(true);
      const marked = (await t.finished()).run;
      expect(await t.resumed(unmarked)).toBe(false);
      expect(await t.resumed(marked)).toBe(true);
      await t.turn(false);
      expect(await t.resumed(marked)).toBe(false);
      // Turned on again after this run started, so it covers the next run and not this one.
      await t.turn(true);
      expect(await t.resumed(marked)).toBe(false);
    }, 180_000);

    realProcessIt("late usage stays open when its owner is a guess and a marked run of the session was prepared again without the mark", async () => {
      const t = await setup(true, "openai");
      await t.turn(true);
      await t.mark(true);
      const marked = (await t.finished()).run;
      await t.turn(false);
      // A restart prepares the run again. Its account carries no mark any more, but its usage was billed under one.
      expect(await t.resumed(marked)).toBe(false);
      const guessed = (await t.finished()).run;
      expect(guessed.nativeSessionId).toBe(marked.nativeSessionId);
      const runId = randomUUID(), runnerInstanceId = randomUUID();
      await t.db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId: t.agentId, runnerInstanceId, invocationSource: "on_demand",
        status: "running", startedAt: new Date(), runtimeMode: "native", costAccountingPending: true, nativeSessionId: guessed.nativeSessionId, contextSnapshot: {} });
      const { provider, biller, billingType } = guessed.usageJson as { provider: string; biller: string; billingType: "metered_api" };
      expect(billingType).toBe("metered_api");
      const delivery = await createNativeUsageDelivery(t.db, { companyId: t.companyId, runId, runnerInstanceId, billing: { provider, biller, billingType },
        provider: { kind: "codex", model: t.model } as NativeExecutionInput["provider"] });
      await delivery.capture({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId, sourceEventId: "late-1",
        sourceSeq: 1, priority: 0, runId, normalizedSessionId: guessed.nativeSessionId, turnId: "turn-1", emittedAt: new Date().toISOString(), eventType: "usage.reported",
        payload: { runDeltaAvailable: false, runDeltaBasis: "run", runDelta: { inputTokens: 5, outputTokens: 2, cacheReadTokens: 0, cacheWriteTokens: 0 },
          reconciliation: { reason: "accounting_reconciliation_required", priorOrigin: null } } } as unknown as PrpEvent);
      await accountRunCost(t.db, guessed.id);
      const [run] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, guessed.id));
      expect(run).toMatchObject({ costAccountingPending: true, accountingLastError: "late_usage_requires_reconciliation" });
      expect(await t.db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, guessed.id))).toHaveLength(1);
    }, 180_000);

    realProcessIt("an account prepared ahead of a run is prepared again after the switch or the mark moved", async () => {
      const t = await setup(true, "openai");
      await t.turn(true);
      await t.mark(true);
      const included = { billingType: "subscription_included", costStatus: "reported" };
      // The first run fills what the server keeps ready between runs.
      expect((await t.finished()).charge).toMatchObject(included);
      expect((await t.finishedAfter(async () => {})).charge).toMatchObject(included);
      expect((await t.finishedAfter(() => t.turn(false))).charge).toMatchObject(metered("openai", t.model));
      // Turned on after the run started, so it covers the next run and not this one.
      expect((await t.finishedAfter(() => t.turn(true))).charge).toMatchObject(metered("openai", t.model));
      expect((await t.finishedAfter(() => t.mark(false))).charge).toMatchObject(metered("openai", t.model));
      await t.turn(false);
    }, 240_000);

    realProcessIt("only an instance admin may set it, and it is off by default", async () => {
      const db = createDb(fixture.current.temporary.connectionString);
      expect((await switchRequest(db, { enableWorkCosting: false })).body).toMatchObject({ enableWorkCosting: false });
      expect((await switchRequest(db, { enableWorkCosting: true }, { isInstanceAdmin: false })).status).toBe(403);
      // A Cloud stack admin may change other experimental settings, not this one, and may send it back unchanged.
      const stackAdmin = { source: "cloud_tenant", isInstanceAdmin: false, canManageExperimentalSettings: true };
      expect((await switchRequest(db, { enableWorkCosting: true }, stackAdmin)).status).toBe(403);
      expect((await switchRequest(db, { enableWorkCosting: false, enableSmokeLab: false }, stackAdmin)).status).toBe(200);
      expect((await switchRequest(db, null)).body).toMatchObject({ enableWorkCosting: false });
      const on = await switchRequest(db, { enableWorkCosting: true });
      expect(on.body).toMatchObject({ enableWorkCosting: true });
      expect((await switchRequest(db, { enableWorkCosting: false })).body).toMatchObject({ enableWorkCosting: false });
    });
  });
});
