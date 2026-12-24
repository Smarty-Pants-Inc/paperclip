// Fork integration test (real PostgreSQL, the real queue, heartbeat, executor and finalizer; a scripted provider that refuses as
// the Pi driver reports it): after two refusals of the text in a row the task goes on by itself on another model.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type ModelAfterRefusalReviewers, patchInstanceGeneralSettingsSchema } from "@paperclipai/shared";
import { activityLog, agents, agentWakeupRequests, companies, heartbeatRuns, instanceSettings, issueComments, issues } from "@paperclipai/db";
import express from "express";
import request from "supertest";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/error-handler.js";
import { logActivity } from "../services/activity-log.js";
import { announceInstanceSettingsChange } from "../services/instance-settings-cache.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { modelPolicyDigest } from "../services/model-policy.js";
import { changesOfEntry } from "../services/native-runtime/model-after-refusal.fork.js";
import { postgresErrorCode } from "../services/transient-lock-contention.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { settingsChangeFixture, support, toldAbout, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const DECLINED = "Provider declined this request.";
const FIRST = "gateway/gpt-6.1-sol", SECOND = "gateway/claude-opus-5-5", THIRD = "gateway/gpt-6.3-astra", SONNET = "gateway/claude-sonnet-5-5";
const LINE = "OpenAI refused this text. The work goes on with Claude Opus 5.5. The whole conversation goes along.";

describe.skipIf(!support.supported)("after a refusal of the text the task goes on on another model (fork)", () => {
  const { seed, expectStarted, expectSameConversation, expectNewConversation } = settingsChangeFixture();
  const folders: string[] = [];
  afterEach(async () => { vi.unstubAllEnvs(); for (const folder of folders.splice(0)) await rm(folder, { recursive: true, force: true }); });
  /** The database is shared by all cases: a trigger of this one may not stay in it, also when the case fails. */
  const withoutTraces = async (t: Seeded, name: string, body: () => Promise<unknown>) => {
    try { await body(); } finally { await t.db.execute(sql.raw(`drop function if exists ${name}() cascade`)); }
  };

  const listed = (t: Seeded, entries: { from: string; to: string; effort: "high" | "xhigh"; review?: true; perDay?: number; sameModelFirst?: true }[] = [{ from: FIRST, to: SECOND, effort: "high" }], reviewers?: ModelAfterRefusalReviewers) =>
    instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: reviewers ? { models: entries, reviewers } : entries } });
  const model = (launch: { provider: unknown }) => (launch.provider as { model: string }).model;
  const models = (t: Seeded) => t.turns.map(turn => model(turn.program.launch));
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const choice = async (t: Seeded) => (await task(t)).assigneeAdapterOverrides;
  const lines = async (t: Seeded) => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
    .map(comment => comment.body).filter(body => body.includes("refused this text"));
  const refusing = (t: Seeded, words = FLAGGED, ...which: string[]) => { t.gate.refuses = launch => (which.length ? which : [FIRST]).includes(model(launch)) ? words : null; };
  /** One turn that works, with the list set, then the provider refuses the first model. */
  const begin = async (options: Parameters<typeof seed>[0] = {}, entries?: Parameters<typeof listed>[1]) => {
    const t = await seed({ bindAgent: false, model: FIRST, ...options });
    await listed(t, entries);
    const first = await t.run();
    expectStarted(first, null);
    refusing(t);
    t.gate.speaksFirst = "I looked at the files."; // Without an entry a first flag after some work goes on once on the same model.
    return { t, first };
  };
  const expectStopped = async (t: Seeded, turns: string[], reason: RegExp) => {
    expect(models(t)).toEqual(turns);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringMatching(reason) } });
    expect(await lines(t)).toEqual([]);
  };
  const TODAY = /^The provider refused the task's text\. Change the text or the model/;
  const STEP = "Change the text and start a fresh session, or give the work to another agent.";
  const PERSONS = /^gpt-6\.1-sol refused the task's text \(.*A person chose the task's model, so it was not changed\. Change the text and start a fresh session/;

  it.each([false, true])("the refusal comes late in a kept conversation: it goes on at once on the other model, in the same conversation (warm: %s)", async warm => {
    const { t, first } = await begin({ warm });
    t.gate.refuses = undefined;
    await t.run();
    refusing(t);
    await t.run();
    const runs = await t.runs();
    expect(runs.map(run => run.status)).toEqual(["succeeded", "succeeded", "failed", "succeeded"]);
    expect(new Set(runs.map(run => run.nativeSessionId))).toEqual(new Set([first.row.nativeSessionId]));
    expect(models(t)).toEqual([FIRST, FIRST, FIRST, SECOND]);
    expect(t.turns.at(-1)).toMatchObject({ how: "recovered", program: { launch: { provider: { piRpcThinkingLevel: "high" } } } });
    // Written where a person sees and changes it. The agent's own settings stay.
    expect(await choice(t)).toEqual({ adapterConfig: { model: SECOND, piRpcThinkingLevel: "high" } });
    expect((await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.adapterConfig).toMatchObject({ model: FIRST });
    expect(await lines(t)).toEqual([LINE]);
    // The task's history says that the server chose it, and what stood there before.
    expect(await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.updated"), eq(activityLog.actorId, "model-after-refusal"))))
      .toMatchObject([{ actorType: "system", details: { assigneeAdapterOverrides: { adapterConfig: { model: SECOND } }, _previous: { assigneeAdapterOverrides: null } } }]);
    const told = () => t.turns.filter(turn => turn.message.includes(`your model is now`));
    expect(told().map(turn => turn.runId)).toEqual([runs.at(-1)!.id]);
    // It stays there, also when the first model would answer again, and nobody is told twice.
    t.gate.refuses = undefined;
    const next = await t.run();
    expect(next.row.nativeSessionId).toBe(first.row.nativeSessionId);
    expect(models(t).at(-1)).toBe(SECOND);
    expect(toldAbout(next)).toBeNull();
    expect(await lines(t)).toHaveLength(1);
    // A decision that is made again writes nothing again.
    await Promise.all([1, 2].map(() => finalizeNativeRun({ db: t.db, runId: runs[2]!.id, workspaceFinalizeStatus: "succeeded", projectRunStatus: true })));
    expect(await lines(t)).toHaveLength(1);
    expect(await t.runs()).toHaveLength(5);
  }, 120_000);

  it("an empty list: the task stops as before", async () => {
    const { t } = await begin({}, []);
    await t.run();
    await expectStopped(t, [FIRST, FIRST, FIRST], TODAY);
    expect(await choice(t)).toBeNull();
  }, 120_000);

  it("the second model refuses too: the task stops, with both reasons in plain words, and goes to no third model", async () => {
    const { t } = await begin({}, [{ from: FIRST, to: SECOND, effort: "high" }, { from: SECOND, to: THIRD, effort: "high" }]);
    t.gate.refuses = launch => model(launch) === FIRST ? FLAGGED : DECLINED;
    await t.run();
    expect(models(t)).toEqual([FIRST, FIRST, SECOND]);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board",
      action: `gpt-6.1-sol refused the task's text ("${FLAGGED}"), and Claude Opus 5.5 refused it too ("${DECLINED}"). It went on once on a Claude model. ${STEP}` } });
    expect((await t.runs()).at(-1)!.resultJson?.finalizationReasonCode).toBe("provider_policy_refusal");
    expect(await lines(t)).toEqual([LINE]);
  }, 120_000);

  describe("the task's own model choice and a kept conversation", () => {
    const choose = (t: Seeded, adapterConfig: Record<string, unknown>) => t.db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig } }).where(eq(issues.id, t.issueId));
    it("the model and its effort alone reach the launch and keep the conversation", async () => {
      const t = await seed({ bindAgent: false, model: FIRST });
      const first = await t.run();
      await choose(t, { model: SECOND, piRpcThinkingLevel: "high" });
      const second = await t.run();
      expectSameConversation(first, second, null);
      expect(second.session?.changedCategories).toEqual([]);
      expect(second.turn!.program.launch.provider).toMatchObject({ kind: "pi_rpc", model: SECOND, piRpcThinkingLevel: "high" });
      expect(toldAbout(second)).toBe(`your model is now "${SECOND}"; your reasoning level is now "high"`);
    }, 120_000);
    it.each([["a model on another route", { model: "elsewhere/claude-opus-5-5" }], ["any other setting beside the model", { model: SECOND, timeoutSec: 77 }]])("%s ends it", async (_name, config) => {
      const t = await seed({ bindAgent: false, model: FIRST });
      const first = await t.run();
      await choose(t, config);
      expectNewConversation(first, await t.run(), null);
    }, 120_000);
  });

  describe("whose choice the task's model is", () => {
    const chosen = { useProjectWorkspace: null, adapterConfig: { model: FIRST, piRpcThinkingLevel: "low", timeoutSec: 900 } };
    const byAgent = async (t: Seeded) => t.db.update(issues).set({ createdByAgentId: t.agentId, createdByUserId: null }).where(eq(issues.id, t.issueId));
    const edited = (t: Seeded, actorType: "user" | "agent") => logActivity(t.db, { companyId: t.companyId, actorType, actorId: actorType === "user" ? t.owner : t.agentId,
      action: "issue.updated", entityType: "issue", entityId: t.issueId, details: { assigneeAdapterOverrides: chosen } });
    it.each<[string, boolean, (t: Seeded) => Promise<unknown>]>([
      ["a person who made the task", false, async () => undefined],
      ["a person who changed it on an agent's task", false, async t => { await byAgent(t); await edited(t, "agent"); await edited(t, "user"); }],
      ["an agent that made the task", true, byAgent],
      ["an agent that changed it on a person's task", true, async t => { await edited(t, "user"); await edited(t, "agent"); }],
    ])("%s (replaced: %s)", async (_name, replaced, history) => {
      const t = await seed({ bindAgent: false, model: THIRD });
      await listed(t);
      await t.db.update(issues).set({ assigneeAdapterOverrides: chosen }).where(eq(issues.id, t.issueId));
      await history(t);
      refusing(t);
      t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      if (!replaced) {
        await expectStopped(t, [FIRST], PERSONS);
        expect(await choice(t)).toEqual(chosen);
        return;
      }
      expect(models(t)).toEqual([FIRST, SECOND]);
      // The task's other settings stay.
      expect(await choice(t)).toEqual({ useProjectWorkspace: null, adapterConfig: { timeoutSec: 900, model: SECOND, piRpcThinkingLevel: "high" } });
      const runs = await t.runs();
      expect(new Set(runs.map(run => run.nativeSessionId)).size).toBe(1);
    }, 120_000);

    it("a person chooses a model while the decision is made: that choice stands", async () => {
      const { t } = await begin();
      const mine = { adapterConfig: { model: THIRD, piRpcThinkingLevel: "low" } };
      const name = `chooses_${randomUUID().replaceAll("-", "")}`;
      t.gate.duringTurn = async () => {
        if (t.turns.length !== 2) return;
        const runId = t.turns.at(-1)!.runId;
        await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin
          update issues set assignee_adapter_overrides = '${JSON.stringify(mine)}' where id = '${t.issueId}' and assignee_adapter_overrides is null; return NEW; end $$`));
        await t.db.execute(sql.raw(`create trigger ${name} after update of phase on native_run_finalizations for each row
          when (NEW.run_id = '${runId}' and NEW.phase = 'arbitrating') execute function ${name}()`));
      };
      await withoutTraces(t, name, () => t.run());
      await expectStopped(t, [FIRST, FIRST], PERSONS);
      expect(await choice(t)).toEqual(mine);
    }, 120_000);
  });

  describe("a listed model that may not be used is as good as none, and the task says why", () => {
    const policy = async (t: Seeded, reviewer: boolean, allowed: [string, string][]) => {
      const pick = ([name, provider_family]: [string, string]) => ({ model: name, thinking: "high", provider_family });
      const table = { version: 1, exceptions: [], floors: { "none/*": "low" }, rows: [{ class: "worker", v1_roles: [], v2_roles: [], v2_agents: [t.agentId],
        v2_points: ["hire"], allowed: allowed.map(pick), reviewer_provider_differs_from_writer: reviewer, workload: { id: "work", text: "Work" } }] };
      const digest = modelPolicyDigest(table), folder = await mkdtemp(join(tmpdir(), "policy-"));
      folders.push(folder);
      await writeFile(join(folder, "policy.json"), JSON.stringify({ ...table, sha256: digest }));
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_FILE", join(folder, "policy.json"));
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_SHA256", digest);
    };
    const both: [string, string][] = [[FIRST, "openai"], [SECOND, "anthropic"], [THIRD, "openai"]];
    const why = (text: string) => new RegExp(`^gpt-6\\.1-sol refused the task's text \\(.*The company's list names Claude Opus 5\\.5 for this, but it was not used: ${text}\\. Change the text and start a fresh session`);

    it("on another route", async () => {
      const { t } = await begin({}, [{ from: FIRST, to: "elsewhere/claude-opus-5-5", effort: "high" }]);
      await t.run();
      await expectStopped(t, [FIRST, FIRST], why("it is on another route, where the conversation could not go on"));
    }, 120_000);

    it("not among the models this agent may use", async () => {
      const { t } = await begin();
      await policy(t, false, [[FIRST, "openai"]]);
      await t.run();
      await expectStopped(t, [FIRST, FIRST], why("the model policy does not allow it at high for this agent"));
    }, 120_000);

    it.each([["at the first flag", undefined, [FIRST, FIRST]], ["after one more try on the same model", true, [FIRST, FIRST, FIRST]]] as const)(
      "a company that is allowed only one provider, with an entry to the other one: held %s, no change of model, and nothing goes to the other provider", async (_name, sameModelFirst, turns) => {
        const { t } = await begin({}, [{ from: FIRST, to: SECOND, effort: "high", ...(sameModelFirst ? { sameModelFirst } : {}) }]);
        await policy(t, false, [[FIRST, "openai"], [THIRD, "openai"]]);
        await t.run();
        // Every turn that reached a provider is in t.turns, with the program that it was started with.
        await expectStopped(t, [...turns], /The company's list names Claude Opus 5\.5 for this, but it was not used: the model policy does not allow it/);
        expect(JSON.stringify(t.turns.map(turn => (turn.program.launch as { provider: unknown }).provider))).not.toContain("claude");
        expect(await choice(t)).toBeNull();
        expect(await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), sql`${activityLog.details}::text like '%claude-opus%'`))).toEqual([]);
      }, 240_000);

    it("allowed for the agent, but not on the provider of its AI connection", async () => {
      const { t } = await begin();
      await policy(t, false, both);
      // Only the decision reads the connection here: it is bound while the refused turn runs.
      t.gate.duringTurn = async () => { if (t.turns.length === 2) await t.db.update(agents).set({ runtimeConfig: { aiConnection: {
        provider: "openai", method: "api_key", mode: "shared", connectionId: randomUUID(), grantId: randomUUID() } } }).where(eq(agents.id, t.agentId)); };
      await t.run();
      await expectStopped(t, [FIRST, FIRST], why("the model policy does not allow it at high for this agent on its openai connection"));
    }, 120_000);

    /** The refused turns and, for a review, the entry marked for it: the second one of these two. */
    const BOTH = [{ from: FIRST, to: SONNET, effort: "high" as const }, { from: FIRST, to: SECOND, effort: "high" as const, review: true as const }];
    const labelled = (t: Seeded, kvLabels: Record<string, string>) => t.db.update(issues).set({ kvLabels }).where(eq(issues.id, t.issueId));

    it.each<[string, (t: Seeded) => ModelAfterRefusalReviewers | undefined, Record<string, string>, string]>([
      ["an agent that the list names", t => ({ agents: [t.agentId] }), {}, SECOND],
      ["another agent than the ones it names", () => ({ agents: [randomUUID()] }), {}, SONNET],
      ["a task with the label that it names", () => ({ taskLabel: { key: "work", value: "review" } }), { work: "review", team: "core" }, SECOND],
      ["the same label with another value", () => ({ taskLabel: { key: "work", value: "review" } }), { work: "write" }, SONNET],
      ["that label where the list names none", () => ({ agents: [] }), { work: "review" }, SONNET],
      ["that label in a list of models alone", () => undefined, { work: "review" }, SONNET],
    ])("what counts as a review: %s", async (_name, reviewers, kvLabels, next) => {
      const { t } = await begin();
      await listed(t, BOTH, reviewers(t));
      await labelled(t, kvLabels);
      await t.run();
      expect(models(t)).toEqual([FIRST, FIRST, next]);
    }, 120_000);

    it("a review never goes by the list of other work, also where the model policy asks for another provider than the writer's", async () => {
      const { t } = await begin();
      await policy(t, true, both);
      await listed(t, [{ from: FIRST, to: SECOND, effort: "high" }], { agents: [t.agentId] });
      await t.run();
      await expectStopped(t, [FIRST, FIRST, FIRST], /^The model refused this review\. .*The company's list names no model after it for a review\. Change the text/);
      await listed(t, [{ from: FIRST, to: SECOND, effort: "high", review: true }], { agents: [t.agentId] });
      await t.message("Please go on.");
      expect(models(t).slice(3)).toEqual([FIRST, SECOND]);
    }, 120_000);

    it("a policy that allows it: the task goes on", async () => {
      const { t } = await begin();
      await policy(t, false, both);
      await t.run();
      expect(models(t)).toEqual([FIRST, FIRST, SECOND]);
    }, 120_000);
  });

  describe("the count", () => {
    it("a person's message and a run that ended without output between two refusals do not set it back", async () => {
      const { t } = await begin({}, []);
      refusing(t, DECLINED);
      await t.run();
      await expectStopped(t, [FIRST, FIRST, FIRST], TODAY);
      const [refused] = (await t.runs()).slice(-1);
      // As a restart leaves a run that was ended before its turn.
      await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "process_lost", runtimeMode: "native", driverKind: "pi_rpc",
        nativeIssueId: t.issueId, issueId: t.issueId, scopeKind: "issue", contextSnapshot: { issueId: t.issueId }, startedAt: new Date(), finishedAt: new Date(),
        createdAt: new Date(refused!.createdAt.getTime() + 1) });
      await listed(t);
      await t.message("Please go on.");
      expect(models(t)).toEqual([FIRST, FIRST, FIRST, FIRST, SECOND]);
      expect(await lines(t)).toEqual([LINE.replace("text.", "text twice.")]);
    }, 120_000);

    it("a turn with output between two refusals sets it back", async () => {
      const { t } = await begin({}, [{ from: SECOND, to: FIRST, effort: "high" }]); // No entry for the model that runs.
      let refused = 0;
      t.gate.refuses = () => refused++ % 2 === 0 ? FLAGGED : null;
      await t.run(); // refused, then answered
      await t.run(); // refused, then answered
      expect(models(t)).toEqual([FIRST, FIRST, FIRST, FIRST, FIRST]);
      expect(await choice(t)).toBeNull();
      expect(await lines(t)).toEqual([]);
    }, 120_000);
  });

  it.each([1, 2])("the server ends between the decision and the continuation: exactly one continuation follows (servers after it: %s)", async count => {
    const { t } = await begin();
    const name = `ends_${randomUUID().replaceAll("-", "")}`;
    t.gate.duringTurn = async () => {
      if (t.turns.length !== 2) return;
      await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin raise exception 'the server ended'; end $$`));
      await t.db.execute(sql.raw(`create trigger ${name} before insert on agent_wakeup_requests for each row
        when (NEW.requested_by_actor_id like 'native-status-wake-dispatch:%') execute function ${name}()`));
    };
    await withoutTraces(t, name, async () => {
      await t.run();
      expect(models(t)).toEqual([FIRST, FIRST]);
      // The choice, its line and the owed continuation are saved together.
      expect(await choice(t)).toMatchObject({ adapterConfig: { model: SECOND } });
      expect(await lines(t)).toEqual([LINE]);
    });
    const servers = Array.from({ length: count }, () => t.startServer());
    await Promise.all(servers.map(server => server.dispatchPendingNativeStatusWakeups()));
    await Promise.all(servers.map(server => server.resumeQueuedRuns()));
    await Promise.all(servers.map(server => server.drainActiveRunExecutions()));
    expect(models(t)).toEqual([FIRST, FIRST, SECOND]);
    expect(await lines(t)).toEqual([LINE]);
    const owed = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "queued")));
    expect(owed).toEqual([]);
  }, 120_000);

  describe("an entry says how many tasks it may move in a day", () => {
    const HOUR = 60 * 60_000;
    /** A task of this company that this entry moved so long ago, as its history has it. */
    const moved = (t: Seeded, ago: number, entry: Record<string, unknown> = { from: FIRST, to: SECOND }, companyId = t.companyId) => t.db.insert(activityLog).values({ companyId, actorType: "system", actorId: "model-after-refusal",
      entityType: "issue", entityId: randomUUID(), action: "issue.updated", createdAt: new Date(Date.now() - ago), details: { source: "model_after_refusal", entry, assigneeAdapterOverrides: {} } });
    const LIMITED = [{ from: FIRST, to: SECOND, effort: "high" as const, perDay: 2 }];
    /** The cases share a company, and other cases moved tasks in it. */
    const fresh = async () => {
      const { t } = await begin({}, LIMITED);
      await t.db.delete(activityLog).where(eq(activityLog.actorId, "model-after-refusal"));
      return { t };
    };
    const REACHED = /^gpt-6\.1-sol refused the task's text \(.*The company's list names Claude Opus 5\.5 for this, but it was not used: today's limit of 2 changes is reached\. Change the text/;

    it("at the number the task is held, and says so", async () => {
      const { t } = await fresh();
      await moved(t, HOUR);
      await moved(t, 23 * HOUR);
      await t.run();
      await expectStopped(t, [FIRST, FIRST], REACHED);
      expect(await choice(t)).toBeNull();
    }, 120_000);

    it("what is older than a day, of another entry, of a review's entry or of another company does not count", async () => {
      const { t } = await fresh(), other = randomUUID();
      await t.db.insert(companies).values({ id: other, name: "Other", issuePrefix: `O${other.slice(0, 6).toUpperCase()}` });
      await moved(t, HOUR);
      await moved(t, 25 * HOUR);
      await moved(t, HOUR, { from: FIRST, to: THIRD });
      await moved(t, HOUR, { from: FIRST, to: SECOND, review: true });
      await moved(t, HOUR, undefined, other);
      await t.run();
      expect(models(t)).toEqual([FIRST, FIRST, SECOND]);
      // This one is the second of the day.
      expect(await changesOfEntry(t.db, t.companyId, LIMITED[0]!)).toBe(2);
    }, 120_000);

    it("another task takes the last change while the decision is made: this one is held", async () => {
      const { t } = await fresh();
      await moved(t, HOUR);
      const name = `takes_${randomUUID().replaceAll("-", "")}`;
      t.gate.duringTurn = async () => {
        if (t.turns.length !== 2) return;
        const runId = t.turns.at(-1)!.runId;
        // The other task's change is saved after this one's decision and before its transaction.
        await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin
          insert into activity_log (company_id, actor_type, actor_id, entity_type, entity_id, action, details) values ('${t.companyId}', 'system', 'model-after-refusal', 'issue', '${randomUUID()}', 'issue.updated',
            '${JSON.stringify({ source: "model_after_refusal", entry: { from: FIRST, to: SECOND } })}'); return NEW; end $$`));
        await t.db.execute(sql.raw(`create trigger ${name} after update of phase on native_run_finalizations for each row
          when (NEW.run_id = '${runId}' and NEW.phase = 'arbitrating' and OLD.phase is distinct from 'arbitrating') execute function ${name}()`));
      };
      await withoutTraces(t, name, () => t.run());
      await expectStopped(t, [FIRST, FIRST], REACHED);
      expect(await choice(t)).toBeNull();
    }, 120_000);
  });

  it("the setting names the route, the model and the effort in one entry, for each company", async () => {
    const t = await seed({ bindAgent: false, model: FIRST });
    const settings = instanceSettingsService(t.db), other = randomUUID();
    const entry = { from: FIRST, to: SECOND, effort: "high" as const };
    await listed(t);
    await settings.updateGeneral({ censorUsernameInLogs: true });
    // A save changes only the companies it names.
    await settings.updateGeneral({ modelAfterRefusal: { [other]: [entry] } });
    expect(await settings.getGeneral()).toMatchObject({ censorUsernameInLogs: true, modelAfterRefusal: { [t.companyId]: [entry], [other]: [entry] } });
    await listed(t, []);
    expect((await settings.getGeneral()).modelAfterRefusal).toEqual({ [other]: [entry] });
    await settings.updateGeneral({ modelAfterRefusal: { [other]: [] } });
    expect(await settings.getGeneral()).not.toHaveProperty("modelAfterRefusal");
    const valid = (value: unknown) => patchInstanceGeneralSettingsSchema.safeParse({ modelAfterRefusal: value }).success;
    const withReviewers = { models: [entry], reviewers: { agents: [t.agentId], taskLabel: { key: "work", value: "review" } } };
    await settings.updateGeneral({ modelAfterRefusal: { [other]: withReviewers } });
    expect((await settings.getGeneral()).modelAfterRefusal).toEqual({ [other]: withReviewers });
    await settings.updateGeneral({ modelAfterRefusal: { [other]: [] } });
    expect(await settings.getGeneral()).not.toHaveProperty("modelAfterRefusal");
    expect(valid({ [other]: { models: [], reviewers: { taskLabel: { key: "work" } } } })).toBe(false);
    expect(valid({ [other]: { reviewers: { agents: [t.agentId] } } })).toBe(false);
    expect(valid({ [other]: [entry] })).toBe(true);
    expect(valid({ [other]: [{ ...entry, perDay: 10 }] })).toBe(true);
    for (const wrong of [{ from: "gpt-6.1-sol", to: SECOND }, { from: FIRST }, { from: FIRST, to: SECOND, effort: "auto" }, { ...entry, perDay: 0 }, { ...entry, perDay: 1.5 }]) expect(valid({ [other]: [wrong] })).toBe(false);
    expect(valid([entry])).toBe(false);
  });

  it("two people save general settings at the same moment: neither save is lost", async () => {
    const t = await seed({ bindAgent: false, model: FIRST }), settings = instanceSettingsService(t.db), entry = { from: FIRST, to: SECOND };
    for (const round of [1, 2, 3, 4]) {
      await listed(t, []);
      await settings.updateGeneral({ censorUsernameInLogs: false });
      await Promise.all([settings.updateGeneral({ modelAfterRefusal: { [t.companyId]: [entry] } }), settings.updateGeneral({ censorUsernameInLogs: true })]);
      expect(await settings.getGeneral(), `round ${round}`).toMatchObject({ censorUsernameInLogs: true, modelAfterRefusal: { [t.companyId]: [entry] } });
    }
    await listed(t, []);
    await settings.updateGeneral({ censorUsernameInLogs: false });
  }, 60_000);

  it.each<[string, (settings: ReturnType<typeof instanceSettingsService>) => Promise<unknown>]>([
    ["the default environment", settings => settings.update({ defaultEnvironmentId: null })],
    ["who may use only managed sandboxes", settings => settings.updateExperimental({ enableManagedSandboxOnly: false })],
  ])("a save of the execution mode and one of %s meet while a turn runs: neither waits for the other in a circle", async (_name, other) => {
    const t = await seed({ bindAgent: false, model: FIRST }), failed: unknown[] = [];
    const settings = instanceSettingsService(new Proxy(t.db, { get: (db, key) => key !== "transaction" ? Reflect.get(db, key)
      : (body: Parameters<typeof db.transaction>[0]) => db.transaction(body).catch(error => { failed.push(postgresErrorCode(error)); throw error; }) }));
    const waiting = async () => Number((await t.db.execute<{ count: string }>(sql`select count(*) as count from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`))[0]!.count);
    t.gate.duringTurn = async () => {
      t.gate.duringTurn = undefined;
      const saves: Promise<unknown>[] = [];
      try {
        // Somebody holds the task of the running turn for a moment, so that both saves wait, one behind the other.
        await t.db.transaction(async tx => {
          await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, t.issueId)).for("update");
          saves.push(other(settings));
          await expect.poll(waiting).toBe(1);
          saves.push(settings.updateGeneral({ executionMode: "any", censorUsernameInLogs: true }));
          await expect.poll(waiting).toBe(2);
        });
      } finally { await Promise.allSettled(saves); }
      await Promise.all(saves);
    };
    expectStarted(await t.run(), null);
    expect(failed).toEqual([]);
    expect(await instanceSettingsService(t.db).getGeneral()).toMatchObject({ censorUsernameInLogs: true });
    await instanceSettingsService(t.db).updateGeneral({ censorUsernameInLogs: false });
  }, 120_000);

  it("a damaged entry that is saved costs neither another entry, nor another company or setting, and the next save keeps them all", async () => {
    const t = await seed({ bindAgent: false, model: FIRST }), settings = instanceSettingsService(t.db), other = randomUUID(), third = randomUUID(), good = { from: FIRST, to: SECOND };
    const original = await settings.getGeneral(), agent = randomUUID();
    const store = async (general: Record<string, unknown>) => { await t.db.update(instanceSettings).set({ general: general as never }); await announceInstanceSettingsChange(t.db); };
    const kept = { censorUsernameInLogs: true, executionMode: "kubernetes",
      modelAfterRefusal: { [t.companyId]: [good], [other]: { models: [good], reviewers: { agents: [agent] } } } };
    try {
      await store({ ...original, ...kept, modelAfterRefusal: { [t.companyId]: [{ from: FIRST, to: "no-route" }, good, { ...good, review: "yes" }, null], [other]: { models: [{ from: 1 }, good], reviewers: { agents: [agent] } },
        // Nobody can say what a review is there: no list is safer than a review that takes the entries of other work.
        [third]: { models: [good], reviewers: { agents: "all" } }, "not a company": [good] } });
      expect(await settings.getGeneral()).toMatchObject(kept);
      expect((await settings.getGeneral()).modelAfterRefusal).toEqual(kept.modelAfterRefusal);
      await settings.updateGeneral({ feedbackDataSharingPreference: "not_allowed" });
      const [saved] = await t.db.select().from(instanceSettings);
      expect(saved!.general).toMatchObject({ ...kept, feedbackDataSharingPreference: "not_allowed" });
      await store({ ...original, ...kept, modelAfterRefusal: "none" });
      expect(await settings.getGeneral()).toMatchObject({ censorUsernameInLogs: true, executionMode: "kubernetes" });
      expect(await settings.getGeneral()).not.toHaveProperty("modelAfterRefusal");
    } finally { await store(original as unknown as Record<string, unknown>); }
  }, 60_000);

  it("only who manages the server reads the list, and a company's history shows only its own", async () => {
    const t = await seed({ bindAgent: false, model: FIRST }), other = randomUUID();
    await t.db.insert(companies).values({ id: other, name: "Other", issuePrefix: `O${other.slice(0, 5).toUpperCase()}` });
    const app = (admin: boolean) => express().use(express.json(), (req, _res, next) => { req.actor = { type: "board", userId: t.owner, source: "session", isInstanceAdmin: admin,
      companyIds: [t.companyId], memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }; next(); }).use("/api", instanceSettingsRoutes(t.db), issueRoutes(t.db, {} as never, {})).use(errorHandler);
    const url = "/api/instance/settings/general", entry = { from: FIRST, to: SECOND };
    await request(app(false)).patch(url).send({ modelAfterRefusal: { [t.companyId]: [entry] } }).expect(403);
    // An agent of another company, or a wrong id, is refused when it is saved.
    await request(app(true)).patch(url).send({ modelAfterRefusal: { [other]: { models: [entry], reviewers: { agents: [t.agentId] } } } }).expect(422);
    const saved = await request(app(true)).patch(url).send({ modelAfterRefusal: { [other]: [entry] } }).expect(200);
    expect(saved.body.modelAfterRefusal).toEqual({ [other]: [entry] });
    expect((await request(app(true)).get(url).expect(200)).body).toHaveProperty("modelAfterRefusal");
    expect((await request(app(false)).get(url).expect(200)).body).not.toHaveProperty("modelAfterRefusal");
    // The settings as a whole, as the page of an agent reads them.
    const whole = async (admin: boolean) => (await request(app(admin)).get("/api/instance/settings").expect(200)).body as { general: Record<string, unknown> };
    expect((await whole(true)).general.modelAfterRefusal).toEqual({ [other]: [entry] });
    const { modelAfterRefusal: _list, ...rest } = (await whole(true)).general;
    expect((await whole(false)).general).toEqual(rest);
    const history = async (companyId: string) => JSON.stringify((await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.action, "instance.settings.general_updated")))).map(row => row.details));
    // Members and agents read their company's history: it says that the setting changed, and names no model.
    for (const companyId of [t.companyId, other]) {
      expect(await history(companyId)).toContain('"changedKeys":["modelAfterRefusal"]');
      expect(await history(companyId)).not.toMatch(/claude-opus-5-5|gpt-6\.1-sol/);
    }
    expect(await history(t.companyId)).not.toContain(other);
    // A vote that saves the choice to share feedback writes into every company's history: that choice alone.
    const [answer] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, body: "Done." }).returning();
    await request(app(false)).post(`/api/issues/${t.issueId}/feedback-votes`).send({ targetType: "issue_comment", targetId: answer!.id, vote: "up", allowSharing: false }).expect(201);
    for (const companyId of [t.companyId, other]) {
      const [saved] = await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, "instance.settings.general_updated"),
        sql`${activityLog.details}->>'source' = 'issue_feedback_vote'`));
      expect(saved?.details).toEqual({ general: { feedbackDataSharingPreference: "not_allowed" }, changedKeys: ["feedbackDataSharingPreference"], source: "issue_feedback_vote" });
    }
    expect((await instanceSettingsService(t.db).getGeneral()).modelAfterRefusal).toEqual({ [other]: [entry] });
    await instanceSettingsService(t.db).updateGeneral({ feedbackDataSharingPreference: "prompt" });
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [other]: [] } });
    await request(app(true)).patch(url).send({ modelAfterRefusal: { [t.companyId]: { models: [entry], reviewers: { agents: [t.agentId] } } } }).expect(200);
  }, 60_000);
});
