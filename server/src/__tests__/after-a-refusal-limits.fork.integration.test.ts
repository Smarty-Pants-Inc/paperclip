// Fork integration test (real PostgreSQL, the real queue, heartbeat, monitor tick, executor and finalizer; a scripted provider that
// refuses as the Pi driver reports it): what the server does not do of its own accord after a refusal. It changes a task's model once,
// from one Claude model to another too, gives the text to no model that has refused it there, starts no refused text by a due check, leaves marked
// work on its model, and asks no model a second time.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { activityLog, agents, companies, heartbeatRunEvents, issueComments, issues, projectAccessMembers, projects } from "@paperclipai/db";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME } from "@paperclipai/shared";
import { instanceSettingsService } from "../services/instance-settings.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const DECLINED = "Provider declined this request.";
const SOL = "gateway/gpt-6.1-sol", SECOND_GPT = "gateway/gpt-6.2-sol", FIRST_CLAUDE = "gateway/claude-sonnet-5-6", OPUS = "gateway/claude-opus-5-5", SONNET = "gateway/claude-sonnet-5-5";
/** Of a third provider. */
const GEMINI = "gateway/gemini-4-pro";
type Entries = NonNullable<Awaited<ReturnType<ReturnType<typeof instanceSettingsService>["getGeneral"]>>["modelAfterRefusal"]>[string];

describe.skipIf(!support.supported)("what the server does not do of its own accord after a refusal (fork)", () => {
  const { seed, expectStarted } = settingsChangeFixture();
  afterEach(() => vi.unstubAllEnvs());
  const listed = (t: Seeded, entries: readonly { from: string; to: string }[]) =>
    instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: entries as unknown as Entries } });
  const model = (launch: { provider: unknown }) => (launch.provider as { model: string }).model;
  const models = (t: Seeded) => t.turns.map(turn => model(turn.program.launch));
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const refusing = (t: Seeded, ...which: string[]) => { t.gate.refuses = launch => which.includes(model(launch)) ? model(launch).includes("gpt-") ? FLAGGED : DECLINED : null; };
  const changes = async (t: Seeded) => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
    .filter(comment => comment.body.includes("The work goes on with")).length;
  /** One turn that works, then the provider refuses these models before any output. */
  const begin = async (first: string, refused: string[], entries: readonly { from: string; to: string }[], answers?: Seeded["gate"]["answers"]) => {
    const t = await seed({ bindAgent: false, model: first });
    t.gate.answers = answers;
    await listed(t, entries);
    expectStarted(await t.run(), null);
    refusing(t, ...refused);
    return t;
  };
  const expectHeld = async (t: Seeded, turns: string[], reason: RegExp) => {
    expect(models(t)).toEqual(turns);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringMatching(reason) } });
  };

  describe("one change of model for one task", () => {
    const cases = [["to another provider", FIRST_CLAUDE, SOL, "gpt-6.1-sol"], ["from one Claude model to another", FIRST_CLAUDE, OPUS, "Claude Opus 5.5"],
      ["from an OpenAI model to a Claude one", SOL, OPUS, "Claude Opus 5.5"], ["to a third provider", FIRST_CLAUDE, GEMINI, "gemini-4-pro"]] as const;
    /** There is always an entry that would lead on. */
    const list = (from: string, to: string) => [{ from, to }, { from: to, to: SONNET }];
    const once = (on: string) => new RegExp(` It went on once on ${on}\\. Choose another model for this task`);

    it.each(cases.slice(0, 3))("%s: the second model refuses the same text too, and the card names both and says that it went on once", async (_name, from, to, on) => {
      const t = await begin(from, [from, to], list(from, to));
      await t.run();
      await expectHeld(t, [from, from, to], new RegExp(` refused it too \\(.*\\)\\.${once(on).source}`));
      expect(await changes(t)).toBe(1);
    }, 120_000);

    it.each(cases.slice(0, 3))("%s: the second model works, and refuses a later turn: the task is held", async (_name, from, to, on) => {
      const t = await begin(from, [from], list(from, to));
      await t.run();
      expect(models(t)).toEqual([from, from, to]);
      expect((await task(t)).status).not.toBe("blocked");
      t.gate.refuses = undefined;
      await t.run();
      refusing(t, to);
      await t.run();
      await expectHeld(t, [from, from, to, to, to], once(on));
      expect(await changes(t)).toBe(1);
    }, 120_000);

    it.each([cases[0], cases[1], cases[3]])("%s: a person begins a fresh session on the agent's own model, which refuses again: no second change", async (_name, from, to, on) => {
      const t = await begin(from, [from], list(from, to));
      await t.run();
      await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      await t.run();
      await expectHeld(t, [from, from, to, from], once(on));
      expect(await changes(t)).toBe(1);
    }, 120_000);

    it("the second OpenAI model has no entry of its own and is flagged in the middle of a later turn's work: held at once, not asked again", async () => {
      const t = await begin(FIRST_CLAUDE, [FIRST_CLAUDE], [{ from: FIRST_CLAUDE, to: SECOND_GPT }]);
      await t.run();
      t.gate.refuses = undefined;
      await t.run();
      refusing(t, SECOND_GPT);
      t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      await expectHeld(t, [FIRST_CLAUDE, FIRST_CLAUDE, SECOND_GPT, SECOND_GPT, SECOND_GPT], once("gpt-6.2-sol"));
    }, 120_000);

    it("a person's change of the model is not called the server's", async () => {
      const t = await begin(SONNET, [SONNET], []);
      await t.run();
      await t.saveSettings({ model: OPUS });
      await listed(t, [{ from: OPUS, to: SONNET }]);
      refusing(t, OPUS);
      await t.run();
      await expectHeld(t, [SONNET, SONNET, OPUS], /refused it too/);
      expect((await task(t)).unblockDescriptor!.action).not.toMatch(/It went on once/);
    }, 120_000);
  });

  describe("to no model that has refused on this task, whoever its provider is", () => {
    /** The first model refuses. A person gives the agent a model of the other provider, which works, and refuses a later turn. */
    const refusedByBoth = async (entries: readonly { from: string; to: string }[], answers?: Seeded["gate"]["answers"]) => {
      const t = await begin(SONNET, [SONNET], entries, answers);
      await t.run();
      expect((await task(t)).status).toBe("blocked");
      await t.saveSettings({ model: SOL });
      t.gate.refuses = undefined;
      await t.run();
      refusing(t, SOL, SONNET);
      await t.run();
      return t;
    };
    const bySameName = (launch: { provider: unknown }) => model(launch).slice("gateway/".length);

    /** The gateway answers two names with one model. It says so with its counts of a turn that worked, in the refusal itself, or not yet. */
    it.each([["the refusal itself names the model that answered", true], ["nobody has said yet which model answered", false]] as const)(
      "nor to another name of its provider that the same model can answer, also when a turn has worked in between: %s", async (_name, named) => {
        const next = `gateway/claude-next-${randomUUID().slice(0, 8)}`, ONE = "claude-opus-5-6";
        const t = await begin(SONNET, [], [{ from: SOL, to: next }]);
        t.gate.answers = launch => model(launch) === SOL ? null : ONE;
        t.gate.refusesUncounted = true;
        const both: Seeded["gate"]["refuses"] = launch => model(launch) === SOL ? FLAGGED : named ? { words: DECLINED, answeredBy: ONE } : DECLINED;
        t.gate.refuses = both;
        await t.run();
        expect((await task(t)).status).toBe("blocked");
        await t.saveSettings({ model: SOL });
        t.gate.refuses = undefined;
        await t.run();
        t.gate.refuses = both;
        await t.run();
        await expectHeld(t, [SONNET, SONNET, SOL, SOL], /names no model after it that is known to be another one than those that refused this task\./);
        expect(await changes(t)).toBe(0);
      }, 120_000);

    it("a different company's event cannot replace the recorded answer to a model name", async () => {
      const alias = `gateway/claude-next-${randomUUID().slice(0, 8)}`;
      const answer = `claude-one-${randomUUID().slice(0, 8)}`;
      const previous = await begin(alias, [], []);
      previous.gate.refusesUncounted = true;
      previous.gate.refuses = () => ({ words: DECLINED, answeredBy: answer });
      const { row } = await previous.run();
      const [foreign] = await previous.db.insert(companies).values({ name: "Other store", issuePrefix: randomUUID().slice(0, 8) }).returning();
      await previous.db.insert(heartbeatRunEvents).values({
        companyId: foreign!.id, agentId: previous.agentId, runId: row.id, seq: 1_000_000, eventType: "turn.failed",
        payload: { prpEvent: { sourceKind: "runner", payload: { error: { responseModel: "different" } } } },
      });
      const t = await begin(OPUS, [], [{ from: OPUS, to: alias }]);
      t.gate.refusesUncounted = true;
      t.gate.refuses = () => ({ words: DECLINED, answeredBy: answer });
      await t.run();
      await expectHeld(t, [OPUS, OPUS], /names no model after it that has not refused this task/);
    }, 120_000);

    it("a name that a refusal of another task has carried counts too", async () => {
      const next = `gateway/claude-next-${randomUUID().slice(0, 8)}`, ONE = `claude-one-${randomUUID().slice(0, 8)}`;
      const refusesAs = (t: Seeded) => { t.gate.refusesUncounted = true; t.gate.refuses = () => ({ words: DECLINED, answeredBy: ONE }); };
      const other = await begin(next, [], []);
      refusesAs(other);
      await other.run();
      const t = await begin(OPUS, [], [{ from: OPUS, to: next }]);
      refusesAs(t);
      await t.run();
      await expectHeld(t, [OPUS, OPUS], /names no model after it that has not refused this task\./);
    }, 120_000);

    it("an entry to a model that refused before a turn that worked does not act, and the task is held", async () => {
      const t = await refusedByBoth([{ from: SOL, to: SONNET }]);
      await expectHeld(t, [SONNET, SONNET, SOL, SOL], /names no model after it that has not refused this task\./);
      expect(await changes(t)).toBe(0);
    }, 120_000);

    it.each([["another model of the provider that refused before", [{ from: SOL, to: OPUS }]], ["the entry after the one to the model that refused", [{ from: SOL, to: SONNET }, { from: SOL, to: OPUS }]]] as const)(
      "%s: the entry acts, where the provider has named both models that answer", async (_name, entries) => {
        // Another task of the company, whose turn OPUS answered.
        const other = await seed({ bindAgent: false, model: OPUS });
        other.gate.answers = bySameName;
        expectStarted(await other.run(), null);
        const t = await refusedByBoth(entries, bySameName);
        expect(models(t)).toEqual([SONNET, SONNET, SOL, SOL, OPUS]);
        expect((await task(t)).status).not.toBe("blocked");
        expect(await changes(t)).toBe(1);
      }, 120_000);

    it.each([["alone", [{ from: OPUS, to: SONNET }]], ["before an entry to the other provider: the first one counts", [{ from: OPUS, to: SONNET }, { from: OPUS, to: SOL }]]] as const)(
      "an entry to another model of the refusing provider acts, %s", async (_name, entries) => {
        const t = await begin(OPUS, [OPUS], entries);
        await t.run();
        expect(models(t)).toEqual([OPUS, OPUS, SONNET]);
        expect(await changes(t)).toBe(1);
      }, 120_000);

    it.each([["another OpenAI model", SECOND_GPT], ["a model of a third maker", GEMINI], ["a model that nobody can place", "gateway/house-model"]])(
      "after a refusal the first entry to %s acts regardless of provider", async (_name, other) => {
        const t = await begin(SOL, [SOL], [{ from: SOL, to: other }, { from: SOL, to: OPUS }]);
        await t.run();
        expect(models(t)).toEqual([SOL, SOL, other]);
        expect(await changes(t)).toBe(1);
      }, 120_000);

    it("an entry from a model to itself does not act", async () => {
      const t = await begin(OPUS, [OPUS], [{ from: OPUS, to: OPUS }]);
      await t.run();
      await expectHeld(t, [OPUS, OPUS], /names no model after it that has not refused this task\./);
    }, 120_000);
  });

  describe("a due check", () => {
    const monitor = async (t: Seeded, more: Record<string, unknown> = {}) => {
      // The cases share one company: only this task's check is due.
      await t.db.update(issues).set({ monitorNextCheckAt: null }).where(eq(issues.companyId, t.companyId));
      const nextCheckAt = new Date(Date.now() - 1_000);
      await t.db.update(issues).set({ monitorNextCheckAt: nextCheckAt, monitorWakeRequestedAt: null, monitorScheduledBy: "assignee",
        executionPolicy: { mode: "normal", commentRequired: true, stages: [], monitor: { nextCheckAt: nextCheckAt.toISOString(), scheduledBy: "assignee", kind: null, notes: null, ...more } } as never }).where(eq(issues.id, t.issueId));
    };
    const checks = async (t: Seeded, now = new Date()) => {
      await t.heartbeat.tickIssueMonitors(now);
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
    };
    it.each([["after a second model refused too", [{ from: OPUS, to: SOL }], [OPUS, OPUS, SOL]], ["without a list", [], [OPUS, OPUS]]] as const)(
      "starts no task that is held %s, wherever the task stands; a person's message does", async (_name, entries, turns) => {
        const t = await begin(OPUS, [OPUS, SOL], entries);
        await t.run();
        expect((await task(t)).status).toBe("blocked");
        for (const status of ["blocked", "in_review", "in_progress"] as const) {
          await t.db.update(issues).set({ status }).where(eq(issues.id, t.issueId));
          await monitor(t);
          await checks(t);
          expect(models(t), status).toEqual(turns);
        }
        // It is not lost: the check stays due, and the history says why it waits.
        expect((await task(t)).monitorNextCheckAt).not.toBeNull();
        expect((await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.monitor_deferred")))).map(entry => entry.details?.reason))
          .toContain("issue_refused_text_stands");
        t.gate.refuses = undefined;
        await t.message("Here is another text.");
        expect(models(t)).toHaveLength(turns.length + 1);
        // A turn has worked: from now on the check starts the task as before.
        await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
        await checks(t, new Date(Date.now() + 2 * 60 * 60_000));
        expect(models(t)).toHaveLength(turns.length + 2);
      }, 120_000);

    const history = async (t: Seeded) => (await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), sql`${activityLog.action} like 'issue.monitor%'`)).orderBy(activityLog.createdAt))
      .map(entry => `${entry.action.slice("issue.monitor_".length)}: ${entry.details?.reason ?? entry.details?.clearReason}`);
    /** Refused, held, and set to work again by somebody: only then the server looks at the task's check. */
    const refusedAtWork = async (more: Record<string, unknown>) => {
      const t = await begin(OPUS, [OPUS], []);
      await t.run();
      await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
      await monitor(t, more);
      return t;
    };

    it.each(["escalate_to_board", "create_recovery_issue"] as const)("that waits keeps its deadline: %s comes at that minute, and the refused text is not asked", async recoveryPolicy => {
      const start = Date.now(), at = (seconds: number) => new Date(start + seconds * 1_000), deadline = at(500);
      const t = await refusedAtWork({ timeoutAt: deadline.toISOString(), recoveryPolicy });
      // Each look waits twice as long as the one before it: half a minute, then one, two and four, and the next would be eight.
      for (const seconds of [0, 31, 93, 215, 458]) await checks(t, at(seconds));
      expect(await history(t)).toEqual(["deferred: issue_refused_text_stands"]);
      expect(await t.heartbeat.nextIssueMonitorAt(), "the server's own clock is set to the deadline").toBe(deadline.getTime());
      await checks(t, new Date(deadline.getTime() - 1_000));
      expect((await task(t)).monitorNextCheckAt).not.toBeNull();
      await checks(t, deadline);
      expect((await task(t)).monitorNextCheckAt).toBeNull();
      const said = await history(t);
      if (recoveryPolicy === "escalate_to_board") {
        expect(said).toEqual(expect.arrayContaining(["escalated_to_board: timeout_exceeded", "exhausted: timeout_exceeded"]));
        expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.body.includes("its timeout was reached"))).toHaveLength(1);
      } else {
        expect(said).toEqual(expect.arrayContaining(["exhausted: timeout_exceeded", "recovery_issue_created: timeout_exceeded"]));
        expect(await t.db.select({ parent: issues.parentId }).from(issues).where(eq(issues.originId, t.issueId))).toEqual([{ parent: t.issueId }]);
      }
      expect((await t.runs()).filter(run => run.nativeIssueId === t.issueId), "no turn of the refused task").toHaveLength(2);
    }, 120_000);

    it("whose deadline would wake the owner does not put the refused text to the model then either, also where a closed project takes no recovery task", async () => {
      const t = await refusedAtWork({ timeoutAt: new Date(Date.now() + 60_000).toISOString(), recoveryPolicy: "wake_owner" });
      await checks(t, new Date(Date.now() + 61_000));
      expect(models(t)).toEqual([OPUS, OPUS]);
      vi.stubEnv("PAPERCLIP_HIDDEN_SETTINGS", "tasks.privacy");
      await t.db.update(projects).set({ visibility: "private", archivedAt: new Date() }).where(eq(projects.id, t.projectId));
      await t.db.insert(projectAccessMembers).values([["user", t.owner], ["agent", t.agentId]].map(([subjectType, subjectId]) => ({ companyId: t.companyId, projectId: t.projectId, subjectType: subjectType!, subjectId: subjectId! })));
      await monitor(t, { timeoutAt: new Date(Date.now() + 60_000).toISOString(), recoveryPolicy: "create_recovery_issue" });
      await checks(t, new Date(Date.now() + 62_000));
      expect(models(t)).toEqual([OPUS, OPUS]);
      expect((await task(t)).monitorNextCheckAt).not.toBeNull();
    }, 120_000);

    it("of a used-up allowance looks at its source first: one that is no longer valid ends, and does not wait behind the refused text", async () => {
      const t = await refusedAtWork({ kind: "external_service", serviceName: PROVIDER_QUOTA_MONITOR_SERVICE_NAME, externalRef: randomUUID() });
      await checks(t);
      expect(await history(t)).toEqual(["skipped: The quota recovery source changed; inspect the current task execution."]);
      expect((await task(t)).monitorNextCheckAt).toBeNull();
      expect(models(t)).toEqual([OPUS, OPUS]);
    }, 120_000);

    it("a person who presses for the check starts it", async () => {
      const t = await begin(OPUS, [OPUS], []);
      await t.run();
      await monitor(t);
      t.gate.refuses = undefined;
      await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
      await t.heartbeat.triggerIssueMonitor(t.issueId, { actorType: "user", actorId: t.owner });
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      expect(models(t)).toHaveLength(3);
    }, 120_000);
  });

  describe("an OpenAI flag in the middle of work", () => {
    const flagged = async (entries: readonly { from: string; to: string }[], before?: (t: Seeded) => Promise<unknown>) => {
      const t = await begin(SOL, [SOL], entries);
      await before?.(t);
      t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      return t;
    };
    it.each([["a Claude model", OPUS, "Claude Opus 5.5"]] as const)("goes on with %s at once where the list has an entry for the model", async (_name, to, name) => {
      const t = await flagged([{ from: SOL, to }]);
      expect(models(t)).toEqual([SOL, SOL, to]);
      const notices = (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))).map(comment => comment.body);
      expect(notices).toContain(`gpt-6.1-sol refused this turn. The work goes on with ${name}. The whole conversation goes along.`);
    }, 120_000);

    it.each([["the entry's model cannot be used", [{ from: SOL, to: "elsewhere/claude-opus-5-5" }], undefined, /but it was not used/],
      ["a person chose the task's model", [{ from: SOL, to: OPUS }], async (t: Seeded) => t.db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig: { model: SOL } } }).where(eq(issues.id, t.issueId)), /A person chose the task's model/],
    ] as const)("is held at once, with no second turn on the same model, where the list has an entry and %s", async (_name, entries, before, reason) => {
      await expectHeld(await flagged(entries, before), [SOL, SOL], reason);
    }, 120_000);

    it.each([["an empty list", []], ["a list without an entry for the model", [{ from: OPUS, to: SOL }]], ["an entry that leads to the same model", [{ from: SOL, to: SOL }]]] as const)(
      "gets no second turn on the same model, with %s", async (_name, entries) => {
        await expectHeld(await flagged(entries), [SOL, SOL], /^gpt-6\.1-sol refused the task's text/);
      }, 120_000);
  });

  describe("work that is marked to stay on its model", () => {
    const marks = { "model-change": "never" };
    it.each<[string, (t: Seeded) => Promise<unknown>]>([
      ["the task", async t => t.db.update(issues).set({ kvLabels: marks }).where(eq(issues.id, t.issueId))],
      ["the agent", async t => t.db.update(agents).set({ metadata: marks }).where(eq(agents.id, t.agentId))],
    ])("%s has the mark: held, and no other model gets the text", async (_name, mark) => {
      for (const first of [OPUS, SOL]) {
        const t = await begin(first, [first], [{ from: SOL, to: OPUS }, { from: OPUS, to: SOL }]);
        await mark(t);
        await t.run();
        await expectHeld(t, [first, first], /This work is marked to stay on its model\./);
        expect(await changes(t)).toBe(0);
        expect((await task(t)).assigneeAdapterOverrides).toBeNull();
      }
    }, 120_000);

    it("an OpenAI flag after some work is held at once, too", async () => {
      const t = await begin(SOL, [SOL], [{ from: SOL, to: OPUS }]);
      await t.db.update(issues).set({ kvLabels: marks }).where(eq(issues.id, t.issueId));
      t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      await expectHeld(t, [SOL, SOL], /This work is marked to stay on its model\./);
    }, 120_000);

    it("the mark comes while the change is decided: no change", async () => {
      const t = await begin(OPUS, [OPUS], [{ from: OPUS, to: SOL }]);
      await t.db.execute(sql.raw(`create function marks_it() returns trigger language plpgsql as $$ begin
        update issues set kv_labels = '{"model-change":"never"}'::jsonb where id = '${t.issueId}'; return new; end $$`));
      await t.db.execute(sql.raw(`create trigger marks_it after update of phase on native_run_finalizations for each row when (new.phase = 'arbitrating') execute function marks_it()`));
      try { await t.run(); } finally { await t.db.execute(sql.raw("drop function marks_it() cascade")); }
      await expectHeld(t, [OPUS, OPUS], /This work is marked to stay on its model\./);
    }, 120_000);
  });
});
