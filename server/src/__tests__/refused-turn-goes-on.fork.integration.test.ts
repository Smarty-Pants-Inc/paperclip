// Fork integration test (real PostgreSQL, the real queue, heartbeat, executor and finalizer; a scripted provider that refuses as
// the Pi driver reports it): which rule a refused turn follows, what the next model is told, and when a task goes back to its agent's model.
import { createHash, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it as vitestIt, vi } from "vitest";
import { inParts } from "./helpers/test-parts.fork.js";
import { activityLog, agentApiKeys, agents, agentTaskSessions, agentWakeupRequests, authUsers, budgetPolicies, budgetRunAttempts, chatConversations, chatEndpoints, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, statusDecisions, toolApplications, toolConnections } from "@paperclipai/db";
import { patchInstanceGeneralSettingsSchema } from "@paperclipai/shared";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { logger } from "../middleware/logger.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { attentionService } from "../services/attention.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../services/fresh-continuation-fallback.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { policyRefusalBlocksAgentComment } from "../services/issue-comment-wakeup.js";
import { issueService } from "../services/issues.js";
import { recordPersonScopedRead } from "../services/managed-ai-session-personal-use.js";
import { hasUnstartedChildReport } from "../services/native-runtime/native-child-completion-delivery.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { forgetRunSessions } from "../services/tool-access/connections/run-session-reset.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const DECLINED = "Provider declined this request.";
/** A Claude model's refusal as our driver passes it on: its own words, no category, no answering model. */
const SAFEGUARDS = "Cyber safeguards flagged this message. If this is legitimate security work, you can apply for the Cyber Verification Program: https://support.claude.com/en/articles/14604842-cyber-verification-program.";
const SOL = "gateway/gpt-6.1-sol", FIRST_CLAUDE = "gateway/claude-sonnet-5-6", OPUS = "gateway/claude-opus-5-5", SECOND_GPT = "gateway/gpt-6.2-sol", SONNET = "gateway/claude-sonnet-5-5";
const LIST = [{ from: SOL, to: OPUS, effort: "high" }, { from: FIRST_CLAUDE, to: SOL, effort: "high" }, { from: OPUS, to: SECOND_GPT, effort: "high" }] as const;
type Entries = NonNullable<Awaited<ReturnType<ReturnType<typeof instanceSettingsService>["getGeneral"]>>["modelAfterRefusal"]>[string];

const it = inParts(vitestIt, 2);

describe.skipIf(!support.supported)("a refused turn goes on on another model (fork)", () => {
  const { seed, expectStarted, cleanups } = settingsChangeFixture();
  const listed = (t: Seeded, entries: readonly Record<string, unknown>[] = LIST) =>
    instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: entries as unknown as Entries } });
  const model = (launch: { provider: unknown }) => (launch.provider as { model: string }).model;
  const models = (t: Seeded) => t.turns.map(turn => model(turn.program.launch));
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const choice = async (t: Seeded) => (await task(t)).assigneeAdapterOverrides;
  const lines = async (t: Seeded) => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
    .map(comment => comment.body).filter(body => body.includes("The work goes on with"));
  const refusing = (t: Seeded, which: string[], words: string | { words: string; category?: string; answeredBy?: string } = DECLINED) => {
    t.gate.refuses = launch => which.includes(model(launch)) ? typeof words === "string" && model(launch) === SOL ? FLAGGED : words : null;
  };
  /** One turn that works, then the provider refuses these models. */
  const begin = async (first: string, refused: string[], entries: readonly Record<string, unknown>[] = LIST) => {
    const t = await seed({ bindAgent: false, model: first });
    await listed(t, entries);
    expectStarted(await t.run(), null);
    refusing(t, refused);
    return t;
  };
  /** What the responsible person finds in the own feed about this task. */
  const cards = async (t: Seeded) => (await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "mine" })).items.filter(item => item.subject.id === t.issueId).map(item => item.whyNow);
  const expectOneConversation = async (t: Seeded) => {
    expect(new Set((await t.runs()).filter(run => run.nativeIssueId === t.issueId).map(run => run.nativeSessionId)).size).toBe(1);
    expect(t.turns.slice(1).every(turn => turn.how === "recovered")).toBe(true);
  };
  /** One hold, in words that name what happened, without a Retry that would start the same refusal again. */
  const expectHeld = async (t: Seeded, turns: string[], reason: RegExp) => {
    expect(models(t)).toEqual(turns);
    const held = await task(t);
    expect(held).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringMatching(reason) } });
    expect(held.unblockDescriptor!.action).not.toMatch(/retry/i);
    const [decision] = await t.db.select().from(statusDecisions).where(eq(statusDecisions.id, held.lastStatusDecisionId!));
    expect(decision!.reasonCode).toBe("provider_policy_refusal");
    expect(await taskInterruptionPresentation(t.db, held)).toMatchObject({ canRetry: false });
  };
  it("masks sensitive refusal text on the run, task, card and page", async () => {
    const t = await begin(OPUS, [], []);
    const marker = randomUUID();
    refusing(t, [OPUS], `Authorization: Bearer ${marker}`);
    const { row } = await t.run();
    const held = await task(t), page = await taskInterruptionPresentation(t.db, held);
    const notices = await cards(t);
    expect(notices).toContain(held.unblockDescriptor?.action);
    expect(notices.some(text => text.includes(marker))).toBe(false);
    for (const text of [row.resultJson?.afterRefusal, held.unblockDescriptor?.action, page?.providerFailure?.message]) {
      expect(text).toContain("Claude Opus 5.5 refused");
      expect(String(text).includes(marker)).toBe(false);
    }
  }, 120_000);

  const CALLS = ["send_the_letter", "publish_the_branch"];

  describe("OpenAI's flag: at once on the next model, and without an entry held at once", () => {
    it("also after finished tool calls: neither call is made again, and the next model is told what was done", async () => {
      const t = await begin(SOL, [SOL]);
      t.gate.calls = CALLS;
      t.gate.speaksFirst = "Both are out.";
      await t.run();
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
      await expectOneConversation(t);
      expect(t.gate.made).toEqual(CALLS);
      const told = t.turns.at(-1)!.message;
      expect(told).toContain("send_the_letter (completed), publish_the_branch (completed)");
      expect(told.split("send_the_letter")).toHaveLength(2);
      expect(await lines(t)).toEqual(["gpt-6.1-sol refused this turn. The work goes on with Claude Opus 5.5. The whole conversation goes along."]);
      expect((await task(t)).status).not.toBe("blocked");
    }, 120_000);

    it("without an entry, after some work: held at once, and the same model is not asked again", async () => {
      const t = await begin(SOL, [SOL], [{ from: OPUS, to: SECOND_GPT }]);
      t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      await expectHeld(t, [SOL, SOL], /refused the task's text/);
      await expectOneConversation(t);
    }, 120_000);

    it.each([["with a list, before any work", LIST, false], ["with a list, after some work", LIST, true], ["without a list", [], false]] as const)(
      "an older driver passes the flag on without its type, %s: the same as with a newer one", async (_name, entries, worked) => {
      const t = await begin(SOL, [SOL], entries);
      t.gate.olderDriver = true;
      if (worked) t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      expect((await t.runs()).find(run => run.status === "failed")!.resultJson?.providerFailure).toMatchObject({ message: FLAGGED, category: "invalid_request",
        providerCode: "provider_policy_refusal", retryability: "requires_action" });
      if (!entries.length) return expectHeld(t, [SOL, SOL], /flagged for possible cybersecurity risk|refused the task's text/);
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
      await expectOneConversation(t);
      expect(await lines(t)).toEqual(["gpt-6.1-sol refused this turn. The work goes on with Claude Opus 5.5. The whole conversation goes along."]);
    }, 120_000);

    it.each([["another error of the provider", "500 The server had an error while processing your request."],
      ["another error that quotes the sentence", `400 Bad request: ${FLAGGED}`],
      ["an error that only begins like it", "This content was flagged for review."]])("%s from an older driver is no refusal", async (_name, words) => {
      const t = await begin(SOL, [SOL]);
      t.gate.olderDriver = true;
      t.gate.refuses = () => words;
      await t.run();
      const failed = (await t.runs()).filter(run => run.status === "failed");
      expect(failed.length).toBeGreaterThan(0);
      for (const run of failed) expect(run.resultJson).toMatchObject({ providerFailure: { category: "unknown", retryability: "unknown", message: words } });
      expect(failed.some(run => (run.resultJson?.providerFailure as { providerCode?: string }).providerCode)).toBe(false);
      expect(new Set(models(t))).toEqual(new Set([SOL]));
      expect(await lines(t)).toEqual([]);
      const [decision] = await t.db.select().from(statusDecisions).where(eq(statusDecisions.id, (await task(t)).lastStatusDecisionId!));
      expect(decision!.reasonCode).not.toBe("provider_policy_refusal");
    }, 120_000);

    it("the first flag before any work goes to the next model at once", async () => {
      const t = await begin(SOL, [SOL]);
      await t.run();
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
      await expectOneConversation(t);
      expect(await lines(t)).toEqual(["gpt-6.1-sol refused this turn. The work goes on with Claude Opus 5.5. The whole conversation goes along."]);
    }, 120_000);

    it.each([["nothing is listed for it", [{ from: OPUS, to: SECOND_GPT }]], ["the listed model may not be used", [{ from: SOL, to: "elsewhere/claude-opus-5-5" }]]] as const)(
      "the first flag before any work, and %s: held at once, and not asked again", async (_name, entries) => {
        const t = await begin(SOL, [SOL], entries);
        await t.run();
        await expectHeld(t, [SOL, SOL], /^gpt-6\.1-sol refused the task's text \("This content was flagged .*The company's list names .*Choose another model for this task/);
        expect(await lines(t)).toEqual([]);
      }, 120_000);

    it.each([["an empty list", []], ["a list that names only who reviews", { models: [], reviewers: { taskLabel: { key: "work", value: "review" } } }]] as const)("the first flag before any work, and %s: held at once", async (_name, entries) => {
      const t = await begin(SOL, [SOL], entries as unknown as []);
      await t.run();
      await expectHeld(t, [SOL, SOL], /^gpt-6\.1-sol refused the task's text \("This content was flagged .*"\)\. Choose another model for this task/);
    }, 120_000);
  });

  describe("Claude's refusal: at the first one on the next model", () => {
    it.each([[OPUS, SECOND_GPT, "Claude Opus 5.5 refused this turn. The work goes on with gpt-6.2-sol. The whole conversation goes along.", false],
      [OPUS, SECOND_GPT, "Claude Opus 5.5 refused this turn. The work goes on with gpt-6.2-sol. The whole conversation goes along.", true],
      [FIRST_CLAUDE, SOL, /^Claude Sonnet 5\.6 refused this turn\. The work goes on with gpt-6\.1-sol\. The whole conversation goes along\.$/, true]] as const)("%s goes to %s (%s; after work: %s)", async (from, to, line, worked) => {
      const t = await begin(from, [from]);
      if (worked) { t.gate.calls = CALLS; t.gate.speaksFirst = "Both are out."; }
      await t.run();
      expect(models(t)).toEqual([from, from, to]);
      await expectOneConversation(t);
      expect(t.gate.made).toEqual(worked ? CALLS : []);
      if (worked) expect(t.turns.at(-1)!.message).toContain("send_the_letter (completed), publish_the_branch (completed)");
      const said = await lines(t);
      expect(said).toHaveLength(1);
      if (typeof line === "string") expect(said[0]).toBe(line); else expect(said[0]).toMatch(line);
    }, 120_000);

    it("in the first turn of a new conversation, after output", async () => {
      const t = await seed({ bindAgent: false, model: OPUS });
      await listed(t);
      t.gate.speaksFirst = "I begin.";
      refusing(t, [OPUS]);
      await t.run();
      expect(models(t)).toEqual([OPUS, SECOND_GPT]);
      await expectOneConversation(t);
    }, 120_000);

    it("nothing follows Sonnet: the hold at once, and the page says so", async () => {
      const t = await begin(SONNET, [SONNET]);
      t.gate.speaksFirst = "I begin.";
      await t.run();
      await expectHeld(t, [SONNET, SONNET], /^Claude Sonnet 5\.5 refused the task's text .*names no model after it.*Choose another model for this task, or an agent on another model, then write again to go on/);
    }, 120_000);

    it("a next model that the agent's AI connection does not list: the hold at once, with that reason", async () => {
      const t = await begin(OPUS, [OPUS]);
      const gateway = createServer((_req, res) => { res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ data: [{ id: OPUS }, { id: FIRST_CLAUDE }] })); });
      await new Promise<void>(resolve => gateway.listen(0, "127.0.0.1", resolve));
      cleanups.push(async () => { gateway.closeAllConnections(); await new Promise(resolve => gateway.close(resolve)); });
      const connection = await aiConnectionService(t.db).save(t.companyId, t.owner, { provider: "anthropic", method: "api_key", ownership: "personal",
        name: "Gateway", agentIds: [t.agentId], allAgents: false, routing: { kind: "gateway", protocol: "messages", auth: "bearer",
          baseUrl: `http://127.0.0.1:${(gateway.address() as { port: number }).port}/v1/`, models: [] } }, "fixture-gateway-key");
      // Only the decision reads the connection here: it is bound while the refused turn runs.
      t.gate.duringTurn = async () => { await t.db.update(agents).set({ runtimeConfig: { aiConnection: { provider: "anthropic", method: "api_key", mode: "delegated",
        ...connection } } }).where(eq(agents.id, t.agentId)); };
      const warn = vi.spyOn(logger, "warn");
      cleanups.push(async () => { warn.mockRestore(); });
      await t.run();
      await expectHeld(t, [OPUS, OPUS], /gpt-6\.2-sol.*was not used: the agent's AI connection doesn't offer that model/);
      // The log names the error by its class and code. Its message can hold a provider's own words.
      const [fields] = warn.mock.calls.find(([, words]) => String(words).startsWith("The listed model after a refusal is not used"))! as unknown as [Record<string, unknown>];
      // It names the entry by its place in the list: the names in the list are the company's own.
      expect(Object.keys(fields).sort()).toEqual(["agentId", "effort", "entry", "errorClass", "errorCode", "errorStatus", "issueId", "runId", "why"]);
      expect(fields).toMatchObject({ entry: LIST.findIndex(entry => entry.from === OPUS) + 1, why: "the agent's AI connection doesn't offer that model", errorClass: "HttpError" });
      expect(JSON.stringify(warn.mock.calls.filter(([, words]) => String(words).startsWith("The listed model")))).not.toMatch(/gpt-6|claude-/);
    }, 120_000);

    it("a refusal that another model does not help (reasoning_extraction) never changes the model", async () => {
      const t = await begin(OPUS, []);
      refusing(t, [OPUS], { words: DECLINED, category: "reasoning_extraction" });
      t.gate.speaksFirst = "I begin.";
      await t.run();
      await expectHeld(t, [OPUS, OPUS], /^Claude Opus 5\.5 refused the task's text .*other words, not another model\. Make a new task and write it differently\.$/);
      expect(await choice(t)).toBeNull();
    }, 120_000);

    it.each([["before any work", undefined], ["after some work", "I begin."]])("nor does it ask an OpenAI model once more (reasoning_extraction, %s)", async (_name, speaksFirst) => {
      const t = await begin(SOL, []);
      t.gate.refuses = launch => model(launch) === SOL ? { words: DECLINED, category: "reasoning_extraction" } : null;
      t.gate.speaksFirst = speaksFirst;
      await t.run();
      await expectHeld(t, [SOL, SOL], /^gpt-6\.1-sol refused the task's text .*other words, not another model\. Make a new task and write it differently\.$/);
      expect(await choice(t)).toBeNull();
    }, 120_000);

    it("any other category is an ordinary refusal", async () => {
      const t = await begin(OPUS, []);
      refusing(t, [OPUS], { words: DECLINED, category: "cyber" });
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
    }, 120_000);

    it("with an empty list no model changes, and the hold says who declined", async () => {
      const t = await begin(OPUS, [OPUS], []);
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS]);
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { action: expect.stringMatching(/^Claude Opus 5\.5 refused the task's text \("Provider declined this request\."\)\. Choose another model/) } });
    }, 120_000);
  });

  it.each([[SOL, OPUS, [SOL, SOL, OPUS]], [FIRST_CLAUDE, SOL, [FIRST_CLAUDE, FIRST_CLAUDE, SOL]]] as const)(
    "the second model refuses too, after work (%s, then %s): one hold that names both, no third model and no Retry", async (from, to, turns) => {
      const t = await begin(from, [from, to]);
      t.gate.speaksFirst = "I begin.";
      await t.run();
      expect((await t.db.select().from(statusDecisions).where(eq(statusDecisions.issueId, t.issueId))).filter(row => row.toStatus === "blocked")).toHaveLength(1);
      await expectHeld(t, [...turns], /(?:Claude Opus 5\.5|gpt-6\.1-sol) refused it too.*Choose another model for this task, then write again to go on/);
      expect((await task(t)).unblockDescriptor!.action).toMatch(from === SOL ? /gpt-6\.1-sol/ : /Claude Sonnet 5\.6/);
      expect(await lines(t)).toHaveLength(1);
    }, 120_000);

  describe("two names that one model answers count as one model", () => {
    const [NEWER, HAIKU] = ["claude-opus-5-6", "gateway/claude-haiku-5-5"], NEWER_NAME = "Claude Opus 5.6"; // as a person reads it
    const ONE = [{ from: FIRST_CLAUDE, to: OPUS }, { from: OPUS, to: SECOND_GPT }];
    /** The first turn works. Then every name that `by` answers is refused, and so is each name in `also`. */
    const answered = async (entries: readonly Record<string, unknown>[], options: { first?: string; by?: Record<string, string>; also?: string[] } = {}) => {
      const by: Record<string, string> = options.by ?? { [FIRST_CLAUDE]: NEWER, [OPUS]: NEWER }, first = options.first ?? FIRST_CLAUDE;
      // A gateway's last answer to a model name is remembered across the
      // whole company. Keep each alias history local to its own case.
      const t = await seed({ separateCompany: true, bindAgent: false, model: first });
      await listed(t, entries);
      t.gate.answers = launch => by[model(launch)] ?? null;
      expectStarted(await t.run(), null);
      refusing(t, [...Object.keys(by).filter(name => by[name] === by[first]), ...(options.also ?? [])]);
      return t;
    };
    /** Another task of the company, whose last run asked for this name. */
    const askedBefore = async (t: Seeded, name: string, answer: string) => {
      const [run] = await t.runs(), profile = structuredClone(run!.runnerProfileJson) as { nativeExecutionInput: { provider: { model: string } }; providerResponseModel?: unknown };
      profile.nativeExecutionInput.provider.model = name;
      await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "succeeded", runtimeMode: "native", driverKind: "pi_rpc", startedAt: new Date(), finishedAt: new Date(),
        contextSnapshot: {}, runnerProfileJson: { ...profile, providerResponseModel: { name: answer } } });
    };

    it("a next name that the refusing model answered last is passed over", async () => {
      const t = await answered(ONE);
      await askedBefore(t, OPUS, NEWER);
      await t.run();
      expect(models(t)).toEqual([FIRST_CLAUDE, FIRST_CLAUDE, SECOND_GPT]);
      await expectOneConversation(t);
      expect(await lines(t)).toEqual([`${NEWER_NAME} refused this turn. The work goes on with gpt-6.2-sol. The whole conversation goes along.`]);
    }, 120_000);

    /** A name that no run of the company asked for before. */
    const unknown = () => `gateway/next-${randomUUID().slice(0, 8)}`;

    it("where nothing is known of the next name, it is asked once: that was the one change, also when the refusing model answers it", async () => {
      const next = unknown(), t = await answered([{ from: FIRST_CLAUDE, to: next }, { from: next, to: SECOND_GPT }], { by: { [FIRST_CLAUDE]: NEWER, [next]: NEWER } });
      await t.run();
      await expectHeld(t, [FIRST_CLAUDE, FIRST_CLAUDE, next], new RegExp(`^${NEWER_NAME} refused the task's text \\(.*\\)\\. It went on once under another name, and the same model answered\\.`));
      await expectOneConversation(t);
      expect(await lines(t)).toHaveLength(1);
    }, 120_000);

    it("the list goes by the model that answered, before the name that was asked for", async () => {
      const t = await answered([{ from: OPUS, to: HAIKU }, { from: `gateway/${NEWER}`, to: SECOND_GPT }], { first: OPUS });
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
    }, 120_000);

    it.each([["the first of two names of one provider, answered by another model", FIRST_CLAUDE, NEWER, SECOND_GPT], ["the second of them", OPUS, "claude-opus-5-5", SECOND_GPT],
      ["a name that has no entry", HAIKU, "claude-haiku-5-5", null]] as const)("a list with an entry for each of two names: %s", async (_name, first, answer, next) => {
      const t = await answered([{ from: FIRST_CLAUDE, to: SECOND_GPT }, { from: OPUS, to: SECOND_GPT }], { first, by: { [first]: answer } });
      await t.run();
      if (next) expect(models(t)).toEqual([first, first, next]);
      else await expectHeld(t, [first, first], /names no model after it/);
    }, 120_000);

    it("a list that names only the refusing model again: one hold that names one model", async () => {
      const next = unknown(), t = await answered([{ from: FIRST_CLAUDE, to: next }, { from: next, to: FIRST_CLAUDE }], { by: { [FIRST_CLAUDE]: NEWER, [next]: NEWER } });
      await t.run();
      await expectHeld(t, [FIRST_CLAUDE, FIRST_CLAUDE, next], /^Claude Opus 5\.6 refused the task's text .*It went on once under another name, and the same model answered\./);
      expect((await task(t)).unblockDescriptor!.action).not.toMatch(/refused it too/);
    }, 120_000);

    it.each(["without its counts the last answer to that name on this task", "its own word on the refused turn"])("who refused before any output is known from: %s", async from => {
      const own = from.startsWith("its own"), t = await answered([{ from: `gateway/${own ? "claude-opus-5-7" : NEWER}`, to: SECOND_GPT }], { first: OPUS });
      t.gate.refusesUncounted = true;
      if (own) refusing(t, [OPUS], { words: DECLINED, answeredBy: "claude-opus-5-7" });
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
    }, 120_000);

    it("a dated name of the asked model is that model", async () => {
      const t = await answered(ONE, { first: OPUS, by: { [OPUS]: "claude-opus-5-5-20260901" } });
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
      expect(await lines(t)).toEqual(["Claude Opus 5.5 refused this turn. The work goes on with gpt-6.2-sol. The whole conversation goes along."]);
    }, 120_000);

    it("two names that two models answer: both have refused, one hold", async () => {
      const next = unknown(), t = await answered([{ from: FIRST_CLAUDE, to: next }, { from: next, to: SECOND_GPT }], { by: { [FIRST_CLAUDE]: NEWER, [next]: "claude-opus-5-5" }, also: [next] });
      await t.run();
      await expectHeld(t, [FIRST_CLAUDE, FIRST_CLAUDE, next], /^Claude Opus 5\.6 refused the task's text .*Claude Opus 5\.5 refused it too/);
    }, 120_000);
  });

  it.each([["before any work", false], ["after finished calls", true]] as const)("a Claude model refuses %s: an OpenAI model goes on in the same conversation", async (_name, worked) => {
    const t = await begin(OPUS, [OPUS], [{ from: OPUS, to: SOL, effort: "high" }]);
    refusing(t, [OPUS], SAFEGUARDS);
    if (worked) { t.gate.calls = CALLS; t.gate.speaksFirst = "Both are out."; }
    await t.run();
    expect(models(t)).toEqual([OPUS, OPUS, SOL]);
    await expectOneConversation(t);
    expect(t.gate.made).toEqual(worked ? CALLS : []);
    if (worked) expect(t.turns.at(-1)!.message).toContain("send_the_letter (completed), publish_the_branch (completed)");
    expect((await lines(t))[0]).toMatch(/^Claude Opus 5\.5 refused this turn\. The work goes on with GPT-6\.1.Sol\. The whole conversation goes along\.$/i);
  }, 120_000);

  it("a Claude model refuses, and the OpenAI model after it flags the text at once: one hold that names both", async () => {
    const t = await begin(OPUS, [OPUS, SOL], [{ from: OPUS, to: SOL, effort: "high" }, { from: SOL, to: OPUS, effort: "high" }]);
    refusing(t, [OPUS, SOL], SAFEGUARDS);
    await t.run();
    await expectHeld(t, [OPUS, OPUS, SOL], /^Claude Opus 5\.5 refused .*Cyber safeguards flagged this message.*, and .*6\.1.* refused it too/i);
  }, 120_000);

  describe("a review of a pull request has a list of its own", () => {
    const GEMINI = "gateway/gemini-neon";
    const WITH_REVIEWS = [...LIST, { from: SOL, to: FIRST_CLAUDE, review: true }];
    /** The task that GitHub's own pull request thread opened. */
    const asReview = async (t: Seeded, thread = "github:example/repository:418") => {
      const applicationId = randomUUID(), connectionId = randomUUID(), endpointId = randomUUID();
      await t.db.insert(toolApplications).values({ id: applicationId, companyId: t.companyId, name: `GitHub ${applicationId}`, type: "chat" });
      await t.db.insert(toolConnections).values({ id: connectionId, companyId: t.companyId, applicationId, name: `GitHub ${applicationId}`, uid: randomUUID(), transport: "chat_sdk", connectionPurpose: "channel", status: "active", enabled: true });
      await t.db.insert(chatEndpoints).values({ id: endpointId, companyId: t.companyId, connectionId, provider: "github", publicId: randomUUID(), assignedAgentId: t.agentId, status: "active" });
      await t.db.insert(chatConversations).values({ companyId: t.companyId, endpointId, issueId: t.issueId, externalConversationId: randomUUID(), externalThreadId: thread, externalLabel: "Pull request" });
    };
    /** A review by an agent that runs from its first turn on a gateway connection, which lists these models. */
    const NAMES = { sol: "paperclip/gpt-6.1-sol", opus: "paperclip/claude-opus-5-5", sonnet: "paperclip/claude-sonnet-5-6" };
    const beginOnGateway = async (names: string[]) => {
      const gateway = createServer((_req, res) => { res.writeHead(200, { "Content-Type": "application/json" }); res.end(JSON.stringify({ data: names.map(id => ({ id })) })); });
      await new Promise<void>(resolve => gateway.listen(0, "127.0.0.1", resolve));
      cleanups.push(async () => { gateway.closeAllConnections(); await new Promise(resolve => gateway.close(resolve)); });
      const t = await seed({ bindAgent: false, model: NAMES.sol, envKey: "PAPERCLIP_AI_PROVIDER_KEY" });
      const connection = await aiConnectionService(t.db).save(t.companyId, t.owner, { provider: "openai", method: "api_key", ownership: "personal", name: "Gateway",
        agentIds: [t.agentId], allAgents: false, routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: `http://127.0.0.1:${(gateway.address() as { port: number }).port}/v1/`, models: [] } }, "fixture-gateway-key");
      await t.db.update(agents).set({ runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", ...connection } } }).where(eq(agents.id, t.agentId));
      await listed(t, [{ from: NAMES.sol, to: NAMES.opus }, { from: NAMES.sol, to: NAMES.sonnet, review: true }]);
      await asReview(t);
      expectStarted(await t.run(), "fixture-gateway-key");
      t.gate.refuses = launch => model(launch) === NAMES.sol ? FLAGGED : null;
      t.gate.speaksFirst = "I read the first file.";
      return t;
    };

    it("flagged after some work, it goes to the model for reviews where the connection offers it, in the same conversation", async () => {
      const t = await beginOnGateway(["gpt-6.1-sol", "claude-opus-5-5", "claude-sonnet-5-6"]);
      await t.run();
      expect(models(t)).toEqual([NAMES.sol, NAMES.sol, NAMES.sonnet]);
      await expectOneConversation(t);
    }, 120_000);

    it("flagged after some work, it stops where the connection does not offer that model, although it offers the next one of other work", async () => {
      const t = await beginOnGateway(["gpt-6.1-sol", "claude-opus-5-5"]);
      await t.run();
      await expectHeld(t, [NAMES.sol, NAMES.sol], /names Claude Sonnet 5\.6 for this, but it was not used: the agent's AI connection doesn't offer that model/);
      expect(await choice(t)).toBeNull();
    }, 120_000);

    it.each([["a Claude model at its first refusal", OPUS, [OPUS, OPUS]], ["an OpenAI model at its first flag", SOL, [SOL, SOL]]] as const)("without a model for reviews it stops, never by the list of other work: %s", async (_name, from, turns) => {
      const t = await begin(from, [from]);
      await asReview(t);
      t.gate.speaksFirst = "I read the first file.";
      await t.run();
      await expectHeld(t, [...turns], /names no model after it for a review/);
    }, 120_000);

    it("the model for reviews refuses too: one hold that names both", async () => {
      const t = await begin(SOL, [SOL, FIRST_CLAUDE], WITH_REVIEWS);
      await asReview(t);
      t.gate.speaksFirst = "I read the first file.";
      await t.run();
      await expectHeld(t, [SOL, SOL, FIRST_CLAUDE], /^The model refused this review\. gpt-6\.1-sol refused .*Claude Sonnet 5\.6 refused it too/);
    }, 120_000);

    it("other work never takes an entry for reviews, also not where it is the only one", async () => {
      const t = await begin(SOL, [SOL], WITH_REVIEWS);
      t.gate.speaksFirst = "I begin.";
      await t.run();
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
      const only = await begin(OPUS, [OPUS], [{ from: OPUS, to: GEMINI, review: true }]);
      await asReview(only, "github:example/repository:issue:419"); // GitHub's thread of an issue is no review.
      await only.run();
      expect(models(only)).toEqual([OPUS, OPUS]);
      expect(await task(only)).toMatchObject({ status: "blocked", unblockDescriptor: { action: expect.stringMatching(/^Claude Opus 5\.5 refused the task's text \(.*\)\. Choose another model/) } });
    }, 120_000);
  });

  describe("the turn after", () => {
    it("the conversation stays on the second model; a new one that a person begins starts on the agent's own", async () => {
      const t = await begin(OPUS, [OPUS]);
      await t.run();
      t.gate.refuses = undefined;
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT, SECOND_GPT]);
      await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      const next = await t.run();
      expect(next.turn!.how).toBe("opened");
      expect(models(t).at(-1)).toBe(OPUS);
      expect(await choice(t)).toBeNull();
    }, 120_000);

    it("a later turn that the second model refuses holds the task; a new conversation that a person begins still starts on the agent's own model", async () => {
      const t = await begin(FIRST_CLAUDE, [FIRST_CLAUDE]);
      await t.run();
      refusing(t, [SOL]);
      await t.run();
      await expectHeld(t, [FIRST_CLAUDE, FIRST_CLAUDE, SOL, SOL], /It went on once on gpt-6.1-sol\./);
      t.gate.refuses = undefined;
      await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      await t.run();
      expect(models(t).at(-1)).toBe(FIRST_CLAUDE);
      expect(await choice(t)).toBeNull();
    }, 120_000);

    it("a conversation that ends for another reason goes on in a new one on the second model, not on the one that refused", async () => {
      const t = await begin(OPUS, [OPUS]);
      await t.run();
      t.gate.refuses = undefined;
      // Another setting of the task beside its model: the closed list of the keep rule ends the conversation.
      const chosen = await choice(t) as { adapterConfig: Record<string, unknown> };
      await t.db.update(issues).set({ assigneeAdapterOverrides: { ...chosen, adapterConfig: { ...chosen.adapterConfig, timeoutSec: 77 } } }).where(eq(issues.id, t.issueId));
      const next = await t.run();
      expect(next.turn!.how).toBe("opened");
      expect(models(t).at(-1)).toBe(SECOND_GPT);
      expect(await choice(t)).toMatchObject({ adapterConfig: { timeoutSec: 77, model: SECOND_GPT } });
    }, 120_000);

    it("a model chosen in the agent's settings afterwards counts at once, in the same conversation", async () => {
      const t = await begin(OPUS, [OPUS]);
      await t.run();
      expect(models(t).at(-1)).toBe(SECOND_GPT);
      t.gate.refuses = undefined;
      await t.saveSettings({ model: SOL });
      await t.run();
      expect(models(t).at(-1)).toBe(SOL);
      await expectOneConversation(t);
    }, 120_000);

    it("a person who chooses the first model again gets it, and it is not taken away", async () => {
      const t = await begin(OPUS, [OPUS]);
      await t.run();
      const mine = { adapterConfig: { model: OPUS, piRpcThinkingLevel: "low" } };
      await issueService(t.db).update(t.issueId, { assigneeAdapterOverrides: mine, actorUserId: t.owner });
      await t.message("Please continue with my choice.");
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT, OPUS]);
      expect(await choice(t)).toEqual(mine);
      expect((await task(t)).status).toBe("blocked");
    }, 120_000);
  });

  it.each(["POST", "PATCH", "late", "POST, a hold made by an earlier build", "POST, after an agent took the hold over", "PATCH, after an agent took the hold over with a blocker and cleared it", "POST, after an agent took the hold over with a blocker and words of its own", "late, after an agent took the hold over"])("an agent's comment does not start a conversation again that was refused in mid-turn; a person's does (%s)", async how => {
    // Nothing is listed: the flag, after some work, holds the task.
    const t = await begin(SOL, [SOL], []);
    t.gate.speaksFirst = "I looked at the files.";
    await t.run();
    expect(models(t)).toEqual([SOL, SOL]);
    expect((await task(t)).status).toBe("blocked");
    if (how.includes("earlier build")) {
      // That one ended such a turn in the general reason of a used-up continuation.
      const reason = "native_run_failed_continuation_exhausted", held = await task(t), last = (await t.runs()).at(-1)!;
      await t.db.update(statusDecisions).set({ reasonCode: reason }).where(eq(statusDecisions.id, held.lastStatusDecisionId!));
      await t.db.update(heartbeatRuns).set({ resultJson: { ...last.resultJson, finalizationReasonCode: reason } }).where(eq(heartbeatRuns.id, last.id));
    }
    const peer = randomUUID(), other = randomUUID(), actorRun = randomUUID(), key = randomUUID();
    await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", adapterType: "process", status: "idle" });
    await t.db.insert(agentApiKeys).values({ agentId: peer, companyId: t.companyId, responsibleUserId: t.owner, keyHash: createHash("sha256").update(key).digest("hex"), name: "Sender" });
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Report", status: "in_progress", assigneeAgentId: peer, responsibleUserId: t.owner });
    await t.db.insert(heartbeatRuns).values({ id: actorRun, companyId: t.companyId, agentId: peer, issueId: other, invocationSource: "assignment", status: "running",
      startedAt: new Date(), responsibleUserId: t.owner, contextSnapshot: { issueId: other } });
    // The hold is another one now, and the refused text stands in the conversation as before.
    if (how.includes("took the hold over")) await issueService(t.db).update(t.issueId, { status: "blocked", actorAgentId: peer,
      ...(how.includes("blocker") ? { blockedByIssueIds: [other] } : {}),
      ...(how.includes("cleared") ? { unblockDescriptor: null } : { unblockDescriptor: { owner: { agentId: peer }, action: "Wait for my part." } }) });
    if (how.startsWith("late")) {
      const comment = await issueService(t.db).addComment(t.issueId, "My part is ready.", { agentId: peer }, { clientRequestId: randomUUID(), authorType: "agent" });
      await t.heartbeat.wakeup(t.agentId, { reason: "issue_commented", source: "automation", triggerDetail: "system", requestedByActorType: "agent", requestedByActorId: peer,
        payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_commented", wakeCommentId: comment.id } });
    } else {
      const app = express();
      app.use(express.json(), actorMiddleware(t.db, { deploymentMode: "authenticated" }));
      app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      const url = `/api/issues/${t.issueId}`;
      const call = (how.startsWith("PATCH") ? request(app).patch(url) : request(app).post(`${url}/comments`)).set("Authorization", `Bearer ${key}`).set("X-Paperclip-Run-Id", actorRun);
      await call.send({ [how.startsWith("PATCH") ? "comment" : "body"]: "My part is ready." }).expect(how.startsWith("PATCH") ? 200 : 201);
    }
    await t.heartbeat.drainActiveRunExecutions();
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(models(t)).toEqual([SOL, SOL]);
    expect((await task(t)).status).toBe("blocked");
    if (how.includes("blocker")) {
      // What it waited for ends: that does not start it either, and a person sees it.
      await issueService(t.db).update(other, { status: "done", actorAgentId: peer });
      await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId, blockerIssueId: other, source: "workspace.finalize" });
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      expect(models(t)).toEqual([SOL, SOL]);
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: how.includes("words") ? { owner: { agentId: peer }, action: "Wait for my part." }
        : { owner: "board", action: expect.stringMatching(/^What this task waited for is done, but gpt-6.1-sol refused its text/) } });
      expect(await cards(t)).toContainEqual(how.includes("words") ? "Needs human attention." : expect.stringMatching(/^What this task waited for is done/));
    }
    t.gate.refuses = undefined;
    await t.message("Please go on.");
    expect(models(t)).toEqual([SOL, SOL, SOL]);
  }, 120_000);

  it("a task that an agent has set to be done, and whose blocker then goes, is held for a person again, with a new card", async () => {
    const t = await begin(SOL, [SOL], []);
    t.gate.speaksFirst = "I looked at the files.";
    await t.run();
    const first = (await task(t)).blockedTransitionAt!;
    // Its hold is lifted, and only the wake that follows is left.
    await t.db.update(issues).set({ status: "todo", unblockDescriptor: null, blockedTransitionAt: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", payload: { issueId: t.issueId }, requestedByActorType: "agent", requestedByActorId: randomUUID(),
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_blockers_resolved" } });
    await t.heartbeat.drainActiveRunExecutions();
    expect(models(t)).toEqual([SOL, SOL]);
    expect((await task(t)).blockedTransitionAt!.getTime()).toBeGreaterThan(first.getTime());
    expect(await cards(t)).toContainEqual(expect.stringMatching(/^What this task waited for is done/));
  }, 120_000);

  it("after a turn that worked, an agent's comment starts a blocked task as before", async () => {
    const t = await begin(SOL, [SOL], []);
    t.gate.speaksFirst = "I looked at the files.";
    await t.run();
    t.gate.refuses = undefined;
    await t.message("Please go on.");
    const turns = models(t).length, peer = randomUUID();
    await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", adapterType: "process", status: "idle" });
    await issueService(t.db).update(t.issueId, { status: "blocked", actorAgentId: peer, unblockDescriptor: { owner: { agentId: peer }, action: "Wait for my part." } });
    expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(false);
    expect(models(t)).toHaveLength(turns);
  }, 120_000);

  it("without a list a Claude model that refuses after some work is held at once, too: no second turn on the same model", async () => {
    const t = await begin(OPUS, [], []);
    refusing(t, [OPUS], SAFEGUARDS);
    t.gate.speaksFirst = "I read the first file.";
    await t.run();
    await expectHeld(t, [OPUS, OPUS], /^Claude Opus 5\.5 refused the task's text .*Cyber safeguards flagged this message.*Choose another model for this task/);
    expect(await choice(t)).toBeNull();
  }, 120_000);

  it("the last model of the list refuses: held at once, by the name asked for alone, with no second turn on it", async () => {
    // Nothing on record says which model answered: no answering model at the refusal, and no token counts.
    const t = await begin(OPUS, [], [{ from: SOL, to: OPUS, effort: "high" }]);
    refusing(t, [OPUS], SAFEGUARDS);
    t.gate.calls = CALLS;
    t.gate.speaksFirst = "Both are out.";
    await t.run();
    await expectHeld(t, [OPUS, OPUS], /^Claude Opus 5\.5 refused .*Cyber safeguards flagged this message.*names no model after it/);
    expect(await choice(t)).toBeNull();
  }, 120_000);

  describe("what the refused turns had finished goes with whichever turn comes next", () => {
    const TOLD = "These calls had already finished: send_the_letter (completed), publish_the_branch (completed). Do not make them again.";
    /** What the app sends for a person's message while a turn runs: the message waits for that turn's end. */
    const writes = async (t: Seeded, text: string) => {
      const comment = await issueService(t.db).addComment(t.issueId, text, { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" },
        requestedByActorType: "user", requestedByActorId: t.owner, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, commentId: comment.id, wakeCommentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };
    /** A server that starts, takes up what is owed and runs it to the end. */
    const drain = async (t: Seeded) => {
      const server = t.startServer();
      await server.dispatchPendingNativeStatusWakeups();
      await server.resumeQueuedRuns();
      await server.drainActiveRunExecutions();
    };
    /** The server ends after the decision, before the turn that follows it has started. */
    const cutOff = async (t: Seeded, turns = [OPUS, OPUS], still?: () => Promise<void>) => {
      const name = `ends_${randomUUID().replaceAll("-", "")}`;
      await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin raise exception 'the server ended'; end $$`));
      await t.db.execute(sql.raw(`create trigger ${name} before insert on agent_wakeup_requests for each row when (NEW.requested_by_actor_id like 'native-status-wake-dispatch:%') execute function ${name}()`));
      try { await t.run(); await still?.(); } finally { await t.db.execute(sql.raw(`drop function if exists ${name}() cascade`)); }
      expect(models(t)).toEqual(turns);
    };
    const refusedAfterCalls = async (entries?: readonly Record<string, unknown>[]) => {
      const t = await begin(OPUS, [OPUS], entries);
      t.gate.calls = CALLS;
      return t;
    };
    const expectToldOnce = async (t: Seeded, turns: string[], ...messages: string[]) => {
      expect(models(t)).toEqual(turns);
      const { message } = t.turns.at(-1)!;
      expect(message.split(TOLD)).toHaveLength(2);
      for (const text of messages) expect(message).toContain(text);
      expect(t.gate.made).toEqual(CALLS);
    };

    it("a model that makes the calls again although it was told: the server does not stop it, and both are in the runs' record", async () => {
      const t = await refusedAfterCalls();
      t.gate.callsAgain = true;
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
      expect(t.turns.at(-1)!.message.split(TOLD)).toHaveLength(2);
      expect(t.gate.made).toEqual([...CALLS, ...CALLS]);
      const runs = (await t.runs()).slice(1);
      expect(runs.map(run => run.status)).toEqual(["failed", "succeeded"]);
      for (const run of runs) expect(await t.db.select({ name: sql<string>`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,name}'` }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "tool.execution.completed"))).orderBy(heartbeatRunEvents.seq)).toEqual(CALLS.map(name => ({ name })));
    }, 120_000);

    it.each([["one message", ["Please count the mangoes."]], ["two messages", ["Please count the mangoes.", "And the oranges."]]] as const)("a person wrote during the refused turn: %s", async (_name, texts) => {
      const t = await refusedAfterCalls();
      t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; for (const text of texts) await writes(t, text); };
      await t.run();
      await drain(t);
      await expectToldOnce(t, [OPUS, OPUS, SECOND_GPT], ...texts);
      await expectOneConversation(t);
    }, 120_000);

    /** The company's list names an agent whose work may never be handed on, as with tests that try to break in to its own
     * protection, among those who review. It has entries for other work only. */
    const onlyOwnModel = (t: Seeded, agentId: string) => instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: {
      models: LIST as unknown as Extract<Entries, readonly unknown[]>, reviewers: { agents: [agentId] } } } });
    it.each([["a Claude model at its first refusal, before any work", OPUS, undefined, [OPUS, OPUS]], ["a Claude model at its first refusal, after some work", OPUS, "I begin.", [OPUS, OPUS]],
      ["an OpenAI model at its first flag, before any work", SOL, undefined, [SOL, SOL]], ["an OpenAI model at its first flag, after some work", SOL, "I begin.", [SOL, SOL]]] as const)(
      "the work of an agent that the list names, without an entry for a review, never goes on on another model, and a message that waited does not start it: %s", async (_name, from, speaksFirst, turns) => {
        const t = await begin(from, [from]);
        await onlyOwnModel(t, t.agentId);
        t.gate.speaksFirst = speaksFirst;
        t.gate.duringTurn = async () => { if (t.turns.length === turns.length) { t.gate.duringTurn = undefined; await writes(t, "Please count the mangoes."); } };
        await t.run();
        await drain(t);
        await t.heartbeat.reconcileStrandedAssignedIssues();
        await drain(t);
        await expectHeld(t, [...turns], /names no model after it for a review\. .* Messages that were written meanwhile were not put to the model\. They stay in the task until a person starts it again\.$/);
        expect(await choice(t)).toBeNull();
        expect(await lines(t)).toEqual([]);
        // What the person writes now starts it, on the same model, with the message that waited.
        t.gate.refuses = undefined;
        await t.message("Here is another text.");
        expect(models(t)).toEqual([...turns, from]);
        expect(t.turns.at(-1)!.message).toContain("Please count the mangoes.");
      }, 120_000);

    it.each((["alone", "then a message", "after a message"] as const).flatMap(how => (["blocked", "in_review", "backlog"] as const).map(status => [how, status] as const)))(
      "the report of a child that is done waits with the held review, and the turn that a person starts has it (%s, the task is held in %s)", async (how, status) => {
        const t = await begin(OPUS, [OPUS]), child = randomUUID(), report = "A violet pond has 789 frogs.";
        await onlyOwnModel(t, t.agentId);
        await t.db.insert(issues).values({ id: child, parentId: t.issueId, companyId: t.companyId, title: "Count the frogs", status: "done", assigneeAgentId: t.agentId, responsibleUserId: t.owner });
        await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
        const parent = (await issueService(t.db).getWakeableParentAfterChildCompletion(t.issueId, { issueId: child, summary: report }))!;
        const payload = { completedChildIssueId: child, nativeChildCompletionDecisionId: randomUUID(), childIssueIds: parent.childIssueIds, childIssueSummaries: parent.childIssueSummaries, childIssueSummaryTruncated: false, onboardingCompletion: false };
        // The decision of the child's last run saves it while the parent's turn runs.
        t.gate.duringTurn = async () => {
          t.gate.duringTurn = undefined;
          if (status !== "blocked") await t.db.update(issues).set({ status }).where(eq(issues.id, t.issueId));
          if (how === "after a message") await writes(t, "Please count the mangoes.");
          await t.db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof t.db, companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, reason: "issue_children_completed",
            idempotencyKey: `issue_children_completed:${t.issueId}:${child}`, payload, contextSnapshot: payload }));
          await t.heartbeat.dispatchPendingNativeStatusWakeups();
          if (how === "then a message") await writes(t, "Please count the mangoes.");
        };
        await t.run();
        await drain(t);
        await drain(t);
        expect(models(t)).toEqual([OPUS, OPUS]);
        expect((await task(t)).status).toBe(status);
        const waits = () => hasUnstartedChildReport(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId });
        expect(await waits()).toBe(true);
        t.gate.refuses = undefined;
        await t.message("Here is another text.");
        await drain(t);
        const told = t.turns.at(-1)!.message;
        expect(told).toContain("Here is another text.");
        expect(told.split(report), "the report, once").toHaveLength(2);
        if (how !== "alone") expect(told, "the message").toContain("Please count the mangoes.");
        expect(await waits()).toBe(false);
        expect(models(t), "one turn for all of it").toEqual([OPUS, OPUS, OPUS]);
      }, 120_000);

    it("the same while the task is in review and nobody has the review: neither the message that waited nor the server's own repair starts it, and it is held", async () => {
      const t = await begin(OPUS, [OPUS]);
      // Only capped agents record attempts. The setup turn has already finished.
      await t.db.insert(budgetPolicies).values({ companyId: t.companyId, scopeType: "agent", scopeId: t.agentId,
        metric: "attempted_runs", windowKind: "rolling_24h", amount: 20 });
      const attempts = async () => (await t.db.select({ runId: budgetRunAttempts.heartbeatRunId }).from(budgetRunAttempts)
        .where(and(eq(budgetRunAttempts.companyId, t.companyId), eq(budgetRunAttempts.agentId, t.agentId)))).map(row => row.runId);
      await onlyOwnModel(t, t.agentId);
      await t.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, t.issueId));
      t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await writes(t, "Please count the mangoes."); };
      await t.message("Look at it once more.");
      await drain(t);
      await drain(t);
      expect(models(t)).toEqual([OPUS, OPUS]);
      expect(await attempts()).toEqual([t.turns[1]!.runId]);
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringMatching(/^Nobody is reviewing this task, and Claude Opus 5\.5 refused its text, so nothing goes on by itself\./) } });
      t.gate.refuses = undefined;
      await t.message("Here is another text.");
      expect(t.turns.at(-1)!.message).toContain("Please count the mangoes.");
      expect(models(t)).toEqual([OPUS, OPUS, OPUS]);
      expect((await attempts()).sort()).toEqual(t.turns.slice(1).map(turn => turn.runId).sort());
    }, 120_000);

    it.each([["a Claude model", OPUS, undefined, [OPUS, OPUS, SECOND_GPT]], ["an OpenAI model", SOL, "I begin.", [SOL, SOL, OPUS]]] as const)(
      "the same list, and another agent is the named one: the work goes on, with the message that waited (%s)", async (_name, from, speaksFirst, turns) => {
        const t = await begin(from, [from]);
        const [named] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Tester", role: "engineer", adapterType: "paperclip_runner", adapterConfig: {} }).returning();
        await onlyOwnModel(t, named!.id);
        t.gate.speaksFirst = speaksFirst;
        t.gate.duringTurn = async () => { if (t.turns.length === turns.length - 1) { t.gate.duringTurn = undefined; await writes(t, "Please count the mangoes."); } };
        await t.run();
        await drain(t);
        expect(models(t)).toEqual(turns);
        expect(t.turns.at(-1)!.message).toContain("Please count the mangoes.");
        expect((await task(t)).status).not.toBe("blocked");
      }, 120_000);

    it("a person writes first after the server ended between the decision and the next turn", async () => {
      const t = await refusedAfterCalls();
      await cutOff(t);
      await t.message("Please count the mangoes.");
      await drain(t);
      await expectToldOnce(t, [OPUS, OPUS, SECOND_GPT], "Please count the mangoes.");
      await expectOneConversation(t);
    }, 120_000);

    it.each([["the next model refuses too: held for both", [{ from: SOL, to: OPUS }], [SOL, SOL, OPUS]]] as const)(
      "a server had claimed the turn that was owed after the first flag, and ended before it sent it: two servers later do not send it (%s)", async (_name, entries, turns) => {
        const t = await begin(SOL, [SOL, OPUS], entries);
        t.gate.speaksFirst = "I looked at the files.";
        const owed = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"))).orderBy(agentWakeupRequests.requestedAt))[0]!;
        await cutOff(t, [SOL, SOL], async () => {
          await expect(t.startServer().dispatchPendingNativeStatusWakeups({ onError: () => { throw new Error("the server ended"); } })).rejects.toThrow("the server ended");
        });
        expect(await owed()).toMatchObject({ status: "claimed", runId: null });
        await t.message("Please count the mangoes.");
        expect(models(t)).toEqual(turns);
        expect((await task(t)).status).toBe("blocked");
        // The claim of the server that ended runs out.
        await expect.poll(() => Date.now()).toBeGreaterThan((await owed()).claimedAt!.getTime() + 100);
        const servers = [t.startServer(), t.startServer()];
        await Promise.all(servers.map(server => server.dispatchPendingNativeStatusWakeups({ staleClaimMs: 100 })));
        for (const server of servers) { await server.resumeQueuedRuns(); await server.drainActiveRunExecutions(); }
        expect(models(t)).toEqual(turns);
        expect(await owed()).toMatchObject({ status: "cancelled", runId: null });
        expect((await task(t)).status).toBe("blocked");
      }, 120_000);

    it("a person's message takes the turn after a flag after some work, and the next model is listed: it goes on there, in one turn", async () => {
      const t = await begin(SOL, [SOL]);
      t.gate.speaksFirst = "I looked at the files.";
      await cutOff(t, [SOL, SOL]);
      await t.message("Please count the mangoes.");
      await drain(t);
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
      expect(await lines(t)).toEqual(["gpt-6.1-sol refused this turn. The work goes on with Claude Opus 5.5. The whole conversation goes along."]);
      await expectOneConversation(t);
    }, 120_000);

    /** A refused turn whose continuation fails before its own turn, as at a hand-over that did not come in time. The server's own
     * recovery makes the next run. */
    const failsAtItsStart = async (t: Seeded) => {
      const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
      await t.db.update(agents).set({ runtimeConfig: { ...agent!.runtimeConfig, heartbeat: { ...agent!.runtimeConfig.heartbeat as object, maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
      const [other] = await t.db.insert(issues).values({ companyId: t.companyId, projectId: t.projectId, title: "Other work", status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: t.owner }).returning();
      const busy = randomUUID(), ofRun = (id: string) => eq(heartbeatRuns.id, id);
      // Other work takes the agent's place, so that the continuation is still waiting when it fails.
      t.gate.duringTurn = async () => { t.gate.duringTurn = undefined;
        await t.db.insert(heartbeatRuns).values({ id: busy, companyId: t.companyId, agentId: t.agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } }); };
      await t.run();
      await t.heartbeat.dispatchPendingNativeStatusWakeups();
      const lost = (await t.runs()).at(-1)!, code = "native_warm_owner_handover_timeout", stamp = new Date();
      expect(lost).toMatchObject({ status: "queued", contextSnapshot: { issueId: t.issueId, nativeStatusWakeIntentId: expect.any(String) } });
      await t.db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: t.issueId, nativePhase: "terminal_failure", startedAt: stamp, finishedAt: stamp, errorCode: code, error: code }).where(ofRun(lost.id));
      await t.db.update(agentWakeupRequests).set({ status: "failed", finishedAt: stamp }).where(eq(agentWakeupRequests.id, lost.wakeupRequestId!));
      await t.db.insert(nativeRunFinalizations).values({ runId: lost.id, companyId: t.companyId, issueId: t.issueId, phase: "terminal_failure", failureCode: code, recoveryState: "blocked" });
      await t.db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, t.issueId));
      const recovery = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: lost.id, trigger: "recovery_refused" });
      expect(recovery, JSON.stringify(recovery)).toMatchObject({ kind: "continued" });
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(ofRun(busy));
      for (let round = 0; round < 3; round++) { await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions(); await deliverReconciledExecutions(t.db, t.heartbeat.wakeup); }
      const recovered = (await t.runs()).find(run => run.retryOfRunId === lost.id)!;
      expect(recovered.contextSnapshot?.nativeStatusWakeIntentId).toBeUndefined();
      return recovered;
    };

    it.each([["the change of model was written before it", OPUS, undefined, [OPUS, OPUS], [SECOND_GPT], "Claude Opus 5.5 refused this turn. The work goes on with gpt-6.2-sol. The whole conversation goes along."],
      ["the same after OpenAI's flag in the middle of work", SOL, "I looked at the files.", [SOL, SOL], [OPUS], "gpt-6.1-sol refused this turn. The work goes on with Claude Opus 5.5. The whole conversation goes along."]] as const)(
      "the continuation fails at its start and the server's own recovery makes the next run, %s: at most one change of model, and no model is asked again that the rule does not ask", async (_name, first, speaksFirst, before, after, line) => {
        const t = await begin(first, [first]);
        t.gate.speaksFirst = speaksFirst;
        const recovered = await failsAtItsStart(t);
        expect(models(t)).toEqual([...before, ...after]);
        expect(t.turns[before.length]!.runId).toBe(recovered.id);
        expect((await t.runs()).at(-1)!.status).toBe("succeeded");
        expect(await lines(t)).toEqual([line]);
        expect((await task(t)).status).not.toBe("blocked");
        // One conversation: every turn went on in the first one's. The run that failed never had one.
        expect(t.turns.slice(1).every(turn => turn.how === "recovered")).toBe(true);
        expect(new Set((await t.runs()).filter(run => t.turns.some(turn => turn.runId === run.id)).map(run => run.nativeSessionId)).size).toBe(1);
      }, 120_000);

    it("a person presses Retry after the server ended there: also in the new conversation that this Retry begins", async () => {
      const t = await refusedAfterCalls();
      await cutOff(t);
      const source = (await t.runs()).at(-1)!;
      const click = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session", observedRunId: source.id, idempotencyKey: randomUUID() });
      expect(click.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, click.requestId!);
      await drain(t);
      await expectToldOnce(t, [OPUS, OPUS, SECOND_GPT]);
    }, 120_000);

    it("the task was held, and a person starts it again: told in that turn, and never again after it worked", async () => {
      const t = await refusedAfterCalls([]);
      t.gate.speaksFirst = "Both are out.";
      await t.run();
      expect((await task(t)).status).toBe("blocked");
      t.gate.refuses = undefined;
      await t.message("Please go on.");
      await expectToldOnce(t, [OPUS, OPUS, OPUS], "Please go on.");
      await expectOneConversation(t);
      t.gate.calls = undefined;
      await t.message("Thank you.");
      expect(models(t)).toHaveLength(4);
      expect(t.turns.at(-1)!.message).not.toContain("had already finished");
    }, 120_000);

    it("a next turn that ends well without a word: the one after it is not told again", async () => {
      const t = await refusedAfterCalls([]);
      t.gate.speaksFirst = "Both are out.";
      await t.run();
      t.gate.refuses = undefined;
      t.gate.speaksFirst = undefined;
      t.gate.says = null;
      await t.message("Please go on.");
      await expectToldOnce(t, [OPUS, OPUS, OPUS], "Please go on.");
      expect((await t.runs()).at(-1)!.status).toBe("succeeded");
      t.gate.calls = undefined;
      await t.message("Thank you.");
      expect(models(t)).toHaveLength(4);
      expect(t.turns.at(-1)!.message).not.toContain("had already finished");
    }, 120_000);

    it.each([["the same conversation", "another person", false, true], ["a fresh session", "another person", true, false], ["a fresh session", "the same person", true, false],
      ["a new conversation, because the first person's turn had read something of their own", "another person", "read", false]] as const)(
      "the names of the finished calls stay with the conversation of the refused turn: %s, %s", async (_name, who, fresh, told) => {
        const t = await seed({ bindAgent: false, model: "paperclip/claude-opus-5-5", envKey: "PAPERCLIP_AI_PROVIDER_KEY" }), other = randomUUID();
        // On a connection that the company shares, only what a turn read as one person ends the conversation for the others.
        const connection = await aiConnectionService(t.db).save(t.companyId, t.owner, { provider: "anthropic", method: "api_key", ownership: "shared", name: `Bay ${other}`, agentIds: [], allAgents: true,
          routing: { kind: "gateway", protocol: "messages", auth: "bearer", baseUrl: "http://127.0.0.1:9/bay", models: [] } }, `key-${other}`);
        await t.db.update(agents).set({ runtimeConfig: { aiConnection: { provider: "anthropic", method: "api_key", mode: "shared", ...connection } } }).where(eq(agents.id, t.agentId));
        await listed(t, []);
        await t.run();
        t.gate.refuses = () => DECLINED;
        await t.db.insert(authUsers).values({ id: other, name: "Pearl", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
        t.gate.calls = CALLS;
        t.gate.speaksFirst = "Both are out.";
        t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; if (fresh === "read") await recordPersonScopedRead(t.db, { companyId: t.companyId, runId: t.turns.at(-1)!.runId, source: CALLS[0]! }); };
        await t.run();
        expect(t.gate.made).toEqual(CALLS);
        expect(models(t)).toHaveLength(2);
        if (fresh === true) await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
        t.gate.refuses = undefined;
        t.gate.calls = undefined;
        await t.message("Please go on.", who === "another person" ? other : t.owner);
        const { how, message } = t.turns.at(-1)!;
        expect(models(t)).toHaveLength(3);
        expect(how).toBe(fresh ? "opened" : "recovered");
        for (const name of CALLS) expect(message.includes(name), name).toBe(told);
      }, 120_000);

    it("refused again in a new conversation: the next turn there is told of that one's calls, not of the first conversation's", async () => {
      const t = await begin(OPUS, [OPUS], []);
      t.gate.calls = ["send_the_letter"];
      t.gate.speaksFirst = "It is out.";
      await t.run();
      await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      t.gate.calls = ["publish_the_branch"];
      await t.message("Please go on.");
      expect(t.gate.made).toEqual(["send_the_letter", "publish_the_branch"]);
      t.gate.refuses = undefined;
      t.gate.calls = undefined;
      await t.message("And now?");
      expect(t.turns.at(-1)).toMatchObject({ how: "recovered", message: expect.stringContaining("These calls had already finished: publish_the_branch (completed). Do not make them again.") });
      expect(t.turns.at(-1)!.message).not.toContain("send_the_letter");
    }, 120_000);

    it("more names than the line holds: it says where the others stand", async () => {
      const t = await begin(OPUS, [OPUS]);
      t.gate.calls = Array.from({ length: 31 }, (_, index) => `count_mango_${String(index + 1).padStart(2, "0")}`);
      await t.run();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
      expect(t.turns.at(-1)!.message).toContain("count_mango_30 (completed), and 1 more: look them up in the conversation before you make any other call. Do not make them again.");
    }, 120_000);
  });

  describe("a fresh session that a person begins", () => {
    const heldWithBlocker = async () => {
      const t = await begin(SOL, [SOL], []), peer = randomUUID(), other = randomUUID();
      t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { action: expect.stringContaining("Choose another model for this task") } });
      await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", adapterType: "process", status: "idle" });
      await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Report", status: "in_progress", assigneeAgentId: peer, responsibleUserId: t.owner });
      await issueService(t.db).update(t.issueId, { status: "blocked", actorAgentId: peer, blockedByIssueIds: [other], unblockDescriptor: null });
      const reset = async () => expect(await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId })).toMatchObject({ clearedTaskSessions: 1 });
      return { t, peer, other, reset };
    };
    const settle = async (t: Seeded) => { await t.heartbeat.drainActiveRunExecutions(); await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions(); };
    const expectStartedAgain = async (t: Seeded) => {
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect(t.turns.at(-1)!.how).toBe("opened");
      expect((await task(t)).status).not.toBe("blocked");
      expect(await cards(t)).not.toContainEqual(expect.stringMatching(/^What this task waited for is done/));
    };
    const endOfBlocker = async (t: Seeded, other: string, peer: string, shared = "") => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      try {
        await issueService(t.db).update(other, { status: "done", actorAgentId: peer });
        await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId, blockerIssueId: other, source: "workspace.finalize" });
      } finally { vi.unstubAllEnvs(); }
      await settle(t);
    };

    it("the end of a blocker starts the task", async () => {
      const { t, peer, other, reset } = await heldWithBlocker();
      await reset();
      t.gate.refuses = undefined;
      await endOfBlocker(t, other, peer);
      await expectStartedAgain(t);
    }, 120_000);

    it("the new conversation is refused too: from then on the end of a blocker does not start it", async () => {
      const { t, peer, other, reset } = await heldWithBlocker();
      await reset();
      await t.message("Please go on.");
      const turns = models(t).length;
      expect(turns).toBeGreaterThan(2);
      await issueService(t.db).update(t.issueId, { status: "blocked", actorAgentId: peer, blockedByIssueIds: [other], unblockDescriptor: null });
      await endOfBlocker(t, other, peer);
      expect(models(t)).toHaveLength(turns);
      expect(await cards(t)).toContainEqual(expect.stringMatching(/^What this task waited for is done/));
    }, 120_000);

    it("the end of a blocker as the server's own saved wake: it ends with the hold, and does not start the task after a person has begun a fresh session", async () => {
      const { t, peer, other, reset } = await heldWithBlocker();
      await issueService(t.db).update(other, { status: "done", actorAgentId: peer });
      // As the decision of the blocker's own last run saves it.
      const wake = await t.db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof t.db, companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, reason: "issue_blockers_resolved", idempotencyKey: `issue_blockers_resolved:${t.issueId}:${other}`,
        payload: { resolvedBlockerIssueId: other }, contextSnapshot: { resolvedBlockerIssueId: other } }));
      const saved = async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake)))[0]!;
      await t.heartbeat.dispatchPendingNativeStatusWakeups();
      await settle(t);
      expect(await saved()).toMatchObject({ status: "skipped", runId: null, finishedAt: expect.any(Date) });
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringMatching(/^What this task waited for is done/) } });
      const held = await cards(t);
      await reset();
      t.gate.refuses = undefined;
      expect(await t.heartbeat.dispatchPendingNativeStatusWakeups()).toMatchObject({ scanned: 0 });
      await settle(t);
      expect(models(t)).toEqual([SOL, SOL]);
      expect(await cards(t)).toEqual(held);
    }, 120_000);

    it.each(["in one batch", "one after the other"])("the end of a blocker and the report of a child that is done wait together, %s: neither starts the refused task, and the turn that a person starts has the report", async together => {
      const { t, peer, other } = await heldWithBlocker(), child = randomUUID(), report = "A violet pond has 789 frogs.";
      t.gate.refuses = undefined;
      await issueService(t.db).update(other, { status: "done", actorAgentId: peer });
      await t.db.insert(issues).values({ id: child, parentId: t.issueId, companyId: t.companyId, title: "Count the frogs", status: "done", assigneeAgentId: peer, responsibleUserId: t.owner });
      const parent = (await issueService(t.db).getWakeableParentAfterChildCompletion(t.issueId, { issueId: child, summary: report }))!;
      // As the decisions of the last runs of the blocker and of the child save them.
      const saves = (reason: string, key: string, payload: Record<string, unknown>) => t.db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof t.db, companyId: t.companyId, issueId: t.issueId,
        agentId: t.agentId, reason, idempotencyKey: `${reason}:${t.issueId}:${key}`, payload, contextSnapshot: payload }));
      const dispatch = async () => { await t.heartbeat.dispatchPendingNativeStatusWakeups(); await settle(t); };
      const ended = await saves("issue_blockers_resolved", other, { resolvedBlockerIssueId: other });
      if (together !== "in one batch") await dispatch();
      const decision = randomUUID(), done = await saves("issue_children_completed", `${child}:${decision}`, { completedChildIssueId: child, nativeChildCompletionDecisionId: decision,
        childIssueIds: parent.childIssueIds, childIssueSummaries: parent.childIssueSummaries, childIssueSummaryTruncated: false, onboardingCompletion: false });
      await dispatch();
      expect(models(t), "no turn with the refused text").toEqual([SOL, SOL]);
      const saved = async (id: string) => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
      expect(await saved(ended)).toMatchObject({ status: "skipped", runId: null });
      expect(await saved(done)).toMatchObject({ status: "coalesced", runId: null });
      const waits = () => hasUnstartedChildReport(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId });
      expect(await waits(), "the report is kept").toBe(true);
      await t.message("Please go on.");
      expect(models(t), "one turn").toEqual([SOL, SOL, SOL]);
      expect(t.turns.at(-1)!.message.split(report), "the report, once").toHaveLength(2);
      expect(await waits()).toBe(false);
      await dispatch();
      expect(models(t)).toHaveLength(3);
    }, 120_000);

    it("the server looks for ended blockers again and again: the end of these is settled once, and that of another one is asked anew", async () => {
      const { t, peer, other, reset } = await heldWithBlocker();
      const looks = async () => { await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId }); await settle(t); };
      const skipped = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.reason, "issue_refused_text_stands")))).length;
      await issueService(t.db).update(other, { status: "done", actorAgentId: peer });
      for (let pass = 0; pass < 4; pass++) await looks();
      expect(await skipped()).toBe(1);
      expect(models(t)).toEqual([SOL, SOL]);
      expect(await cards(t)).toContainEqual(expect.stringMatching(/^What this task waited for is done/));
      // A person began a fresh session. The end that is settled starts nothing, and the next blocker's end does.
      await reset();
      t.gate.refuses = undefined;
      await looks();
      expect(models(t)).toEqual([SOL, SOL]);
      const next = randomUUID();
      await t.db.insert(issues).values({ id: next, companyId: t.companyId, title: "Second report", status: "in_progress", assigneeAgentId: peer, responsibleUserId: t.owner });
      await issueService(t.db).update(t.issueId, { status: "blocked", actorAgentId: peer, blockedByIssueIds: [next], unblockDescriptor: null });
      await issueService(t.db).update(next, { status: "done", actorAgentId: peer });
      await looks();
      await expectStartedAgain(t);
    }, 120_000);

    it("an agent's comment starts the task", async () => {
      const { t, peer, reset } = await heldWithBlocker();
      const comments = async () => {
        const held = await task(t);
        if (await policyRefusalBlocksAgentComment(t.db, held)) return;
        const comment = await issueService(t.db).addComment(t.issueId, "My part is ready.", { agentId: peer }, { clientRequestId: randomUUID(), authorType: "agent" });
        await t.heartbeat.wakeup(t.agentId, { reason: "issue_commented", source: "automation", triggerDetail: "system", requestedByActorType: "agent", requestedByActorId: peer,
          payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_commented", wakeCommentId: comment.id } });
        await settle(t);
      };
      await issueService(t.db).update(t.issueId, { status: "blocked", actorAgentId: peer, blockedByIssueIds: [], unblockDescriptor: { owner: { agentId: peer }, action: "Wait for my part." } });
      await comments();
      expect(models(t)).toEqual([SOL, SOL]);
      await reset();
      t.gate.refuses = undefined;
      await comments();
      await expectStartedAgain(t);
    }, 120_000);

    describe.each([["one server", ""], ["several servers share the work", "true"]])("the saved conversation goes without a person: the refusal stands, %s", (_servers, shared) => {
      const lastRun = async (t: Seeded) => (await t.runs()).at(-1)!;
      it.each<[string, (t: Seeded) => Promise<unknown>]>([
        ["it expired", t => t.db.delete(agentTaskSessions).where(eq(agentTaskSessions.agentId, t.agentId))],
        ["the agent's settings went to another provider and back", async t => { await t.saveSettings({ provider: "codex_app_server", model: "gpt-6.1-sol" }); await t.saveSettings({ provider: "pi_rpc", model: SOL }); }],
        ["a tool connection that its run had used changed", async t => { const run = await lastRun(t); await forgetRunSessions(t.db, t.companyId, run.id, run); }],
        ["a run was interrupted", async t => createHeartbeatRunState(t.db).clearTaskSessions(t.companyId, t.agentId, { taskKey: t.issueId, adapterType: "paperclip_runner", expectedRunId: (await lastRun(t)).id })],
      ])("%s", async (_name, goes) => {
        const { t, peer, other } = await heldWithBlocker();
        expect(await t.pointer()).toBeDefined();
        await goes(t);
        expect(await t.pointer(), "the saved conversation").toBeUndefined();
        expect.soft(await policyRefusalBlocksAgentComment(t.db, await task(t)), "an agent's comment is held back").toBe(true);
        await endOfBlocker(t, other, peer, shared);
        expect(models(t), "no turn with the refused text").toEqual([SOL, SOL]);
        expect(await cards(t)).toContainEqual(expect.stringMatching(/^What this task waited for is done/));
        // A person's fresh session has nothing left to clear, and counts all the same.
        expect(await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId })).toMatchObject({ clearedTaskSessions: 0 });
        expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(false);
      }, 120_000);
    });

    it.each<[string, (number: string) => string | null, boolean]>([["all of the agent's tasks", () => null, true], ["the task by its number", number => number, true], ["the task by its number in small letters", number => number.toLowerCase(), true],
      ["another task", number => `${number}0`, false], ["a name that is no task", () => "__heartbeat__", false]])(
      "a fresh session for %s", async (_name, taskKey, lifts) => {
        const { t, peer, other } = await heldWithBlocker(), number = `R${t.issueId.slice(0, 8).toUpperCase()}-7`;
        await t.db.update(issues).set({ identifier: number }).where(eq(issues.id, t.issueId));
        await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: taskKey(number) });
        await t.heartbeat.resetRuntimeSession(peer, { taskKey: t.issueId });
        t.gate.refuses = undefined;
        await endOfBlocker(t, other, peer);
        expect(models(t)).toHaveLength(lifts ? 3 : 2);
      }, 120_000);

    it.each([["before the refusal", "duringTurn", true], ["after it, while the run still saves its files", "duringSave", false]] as const)("a fresh session begun %s", async (_name, at, stands) => {
      const t = await begin(OPUS, [OPUS], []);
      t.gate[at] = async () => { t.gate[at] = undefined; await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }); };
      await t.run();
      expect(t.gate[at], "a person pressed").toBeUndefined();
      expect(models(t)).toEqual([OPUS, OPUS]);
      expect((await task(t)).status).toBe("blocked");
      expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(stands);
    }, 120_000);

    it("the page's own button: one entry in the activity, with the person's name, and it lifts the refusal", async () => {
      const { t } = await heldWithBlocker(), app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }; next(); });
      app.use("/api", agentRoutes(t.db));
      app.use(errorHandler);
      await request(app).post(`/api/agents/${t.agentId}/runtime-state/reset-session`).send({ taskKey: t.issueId }).expect(200);
      expect(await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.agentId), eq(activityLog.action, "agent.runtime_session_reset"))))
        .toMatchObject([{ actorType: "user", actorId: t.owner, entityType: "agent", entityId: t.agentId, details: { taskKey: t.issueId } }]);
      expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(false);
    }, 120_000);

    it.each([["under the other name that the adapter reads", (id: string) => ({ session_id: id })], ["with spaces around it", (id: string) => ({ sessionId: ` ${id} ` })]] as const)("none was started, and the saved session's id stands %s: an agent's comment does not start the task", async (_name, written) => {
      const t = await begin(OPUS, [OPUS], []);
      t.gate.speaksFirst = "I begin.";
      await t.run();
      const { id, sessionParamsJson } = await t.pointer(), { sessionId, ...others } = sessionParamsJson!;
      await t.db.update(agentTaskSessions).set({ sessionParamsJson: { ...others, ...written(String(sessionId)) } }).where(eq(agentTaskSessions.id, id));
      expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(true);
      t.gate.refuses = undefined;
      await t.message("Please go on.");
      expect(models(t)).toEqual([OPUS, OPUS, OPUS]);
      await expectOneConversation(t);
    }, 120_000);

    it.each([false, true])("without a fresh session: the task's very first turn was refused, and an agent's comment does not start it (after some work: %s)", async worked => {
      const t = await seed({ bindAgent: false, model: OPUS });
      refusing(t, [OPUS]);
      if (worked) t.gate.speaksFirst = "I begin.";
      await t.run();
      expect(models(t)).toEqual([OPUS]);
      expect((await task(t)).status).toBe("blocked");
      expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(true);
    }, 120_000);
  });

  it("more starts that failed without output than one read holds: the refused text still stands, and the next turn is told", async () => {
    const t = await begin(OPUS, [OPUS], []);
    t.gate.calls = CALLS;
    t.gate.speaksFirst = "Both are out.";
    await t.run();
    const refused = (await t.runs()).at(-1)!;
    await t.db.insert(heartbeatRuns).values(Array.from({ length: 21 }, (_, index) => ({ companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "process_lost", runtimeMode: "native" as const, driverKind: "pi_rpc",
      nativeIssueId: t.issueId, issueId: t.issueId, scopeKind: "issue" as const, contextSnapshot: { issueId: t.issueId }, startedAt: new Date(), finishedAt: new Date(), createdAt: new Date(refused.createdAt.getTime() + index + 1) })));
    expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(true);
    t.gate.refuses = undefined;
    await t.message("Please go on.");
    expect(models(t)).toEqual([OPUS, OPUS, OPUS]);
    expect(t.turns.at(-1)!.message).toContain("send_the_letter (completed), publish_the_branch (completed)");
    expect(t.gate.made).toEqual(CALLS);
  }, 120_000);

  it("the agent's own model changes between the decision and the turn that follows: that turn runs on the listed model, the next one on the agent's", async () => {
    const t = await begin(OPUS, [OPUS]);
    t.gate.calls = CALLS;
    // The settings change as the turn that the refusal owes is about to be claimed.
    const name = `edits_${randomUUID().replaceAll("-", "")}`;
    await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin raise exception 'the server ended'; end $$`));
    await t.db.execute(sql.raw(`create trigger ${name} before insert on agent_wakeup_requests for each row when (NEW.requested_by_actor_id like 'native-status-wake-dispatch:%') execute function ${name}()`));
    try { await t.run(); } finally { await t.db.execute(sql.raw(`drop function if exists ${name}() cascade`)); }
    await t.saveSettings({ model: SOL });
    const server = t.startServer();
    await server.dispatchPendingNativeStatusWakeups();
    await server.resumeQueuedRuns();
    await server.drainActiveRunExecutions();
    expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
    await t.run();
    expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT, SOL]);
    await expectOneConversation(t);
    expect(await choice(t)).toBeNull();
  }, 120_000);

  it("the list of one company says nothing about another's", async () => {
    const t = await begin(OPUS, [OPUS], []);
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [randomUUID()]: [...LIST] } });
    await t.run();
    expect(models(t)).toEqual([OPUS, OPUS]);
    expect(await choice(t)).toBeNull();
  }, 120_000);

  it("an entry without an effort keeps the level of the refused run", async () => {
    const t = await begin(OPUS, [OPUS], [{ from: OPUS, to: SECOND_GPT }]);
    await t.saveSettings({ piRpcThinkingLevel: "medium" });
    await t.run();
    expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
    expect(t.turns.at(-1)!.program.launch.provider).toMatchObject({ piRpcThinkingLevel: "medium" });
    expect(patchInstanceGeneralSettingsSchema.safeParse({ modelAfterRefusal: { [t.companyId]: [{ from: OPUS, to: SECOND_GPT }] } }).success).toBe(true);
  }, 120_000);

  it("a chat is left as it is", async () => {
    const t = await seed({ bindAgent: false, model: OPUS });
    await listed(t);
    await t.db.update(issues).set({ projectId: null, conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    refusing(t, [OPUS]);
    t.gate.calls = CALLS;
    const comment = await issueService(t.db).addComment(t.issueId, "What is on today?", { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
    await t.run({ wakeCommentId: comment.id, commentId: comment.id, wakeReason: "issue_commented" });
    expect(new Set(models(t))).toEqual(new Set([OPUS]));
    expect(await choice(t)).toBeNull();
    expect(await lines(t)).toEqual([]);
    t.gate.refuses = undefined;
    const before = t.turns.length;
    await t.message("And tomorrow?");
    expect(t.turns.length).toBeGreaterThan(before);
    expect(t.turns.map(turn => turn.message).join()).not.toContain("had already finished");
  }, 120_000);
});
