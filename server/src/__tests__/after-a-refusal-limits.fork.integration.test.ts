// Fork integration test (real PostgreSQL, the real queue, heartbeat, monitor tick, executor and finalizer; a scripted provider that
// refuses as the Pi driver reports it): what the server does not do of its own accord after a refusal. It changes a task's model once,
// gives the text to no provider that has refused it there, starts no refused text by a due check, leaves marked work on its model, and
// asks no OpenAI model a second time where the company's list names another provider's after it.
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { activityLog, agents, issueComments, issues } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const DECLINED = "Provider declined this request.";
const SOL = "gateway/gpt-6.1-sol", FABLE = "gateway/claude-fable-5-2", OPUS = "gateway/claude-opus-5-5", SONNET = "gateway/claude-sonnet-5-5";
/** Of a third provider. */
const GEMINI = "gateway/gemini-4-pro";
type Entries = NonNullable<Awaited<ReturnType<ReturnType<typeof instanceSettingsService>["getGeneral"]>>["modelAfterRefusal"]>[string];

describe.skipIf(!support.supported)("what the server does not do of its own accord after a refusal (fork)", () => {
  const { seed, expectStarted } = settingsChangeFixture();
  const listed = (t: Seeded, entries: readonly { from: string; to: string }[]) =>
    instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: entries as unknown as Entries } });
  const model = (launch: { provider: unknown }) => (launch.provider as { model: string }).model;
  const models = (t: Seeded) => t.turns.map(turn => model(turn.program.launch));
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const refusing = (t: Seeded, ...which: string[]) => { t.gate.refuses = launch => which.includes(model(launch)) ? model(launch).includes("gpt-") ? FLAGGED : DECLINED : null; };
  const changes = async (t: Seeded) => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
    .filter(comment => comment.body.includes("The work goes on with")).length;
  /** One turn that works, then the provider refuses these models before any output. */
  const begin = async (first: string, refused: string[], entries: readonly { from: string; to: string }[]) => {
    const t = await seed({ bindAgent: false, model: first });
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
    const LIST = [{ from: FABLE, to: SOL }, { from: SOL, to: GEMINI }] as const;
    it("the second model works, and refuses a later turn: the task is held", async () => {
      const t = await begin(FABLE, [FABLE], LIST);
      await t.run();
      expect(models(t)).toEqual([FABLE, FABLE, SOL]);
      t.gate.refuses = undefined;
      await t.run();
      refusing(t, SOL);
      await t.run();
      await expectHeld(t, [FABLE, FABLE, SOL, SOL, SOL], /The task had already gone on on another model once\./);
      expect(await changes(t)).toBe(1);
    }, 120_000);

    it("a fresh session begins on the agent's own model, which refuses again: no second change", async () => {
      const t = await begin(FABLE, [FABLE], LIST);
      await t.run();
      await t.run({ forceFreshSession: true });
      await expectHeld(t, [FABLE, FABLE, SOL, FABLE], /The task had already gone on on another model once\./);
      expect(await changes(t)).toBe(1);
    }, 120_000);
  });

  describe("to no provider that has refused on this task", () => {
    const chooses = (t: Seeded, model: string) => t.saveSettings({ model });
    it("the other provider refused before a turn that worked: its entry does not act, and the task is held", async () => {
      const t = await begin(SONNET, [SONNET], [{ from: SOL, to: OPUS }]);
      await t.run();
      expect((await task(t)).status).toBe("blocked");
      // A person gives the agent a model of the other provider. That one works, and refuses a later turn.
      await chooses(t, SOL);
      t.gate.refuses = undefined;
      await t.run();
      refusing(t, SOL);
      await t.run();
      await expectHeld(t, [SONNET, SONNET, SOL, SOL], /names no model of another provider after it that has not refused this task\./);
      expect(await changes(t)).toBe(0);
    }, 120_000);

    it.each([["alone: held", [{ from: OPUS, to: SONNET }], [OPUS, OPUS]], ["before an entry to the other provider: that one acts", [{ from: OPUS, to: SONNET }, { from: OPUS, to: SOL }], [OPUS, OPUS, SOL]]] as const)(
      "an entry that stays with the refusing provider does not act, %s", async (_name, entries, turns) => {
        const t = await begin(OPUS, [OPUS], entries);
        await t.run();
        if (turns.length === 2) await expectHeld(t, [...turns], /names no model of another provider after it that has not refused this task\./);
        else expect(models(t)).toEqual(turns);
      }, 120_000);
  });

  describe("a due check", () => {
    const monitor = (t: Seeded) => t.db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() - 1_000), monitorWakeRequestedAt: null, monitorScheduledBy: "assignee",
      executionPolicy: { mode: "normal", commentRequired: true, stages: [], monitor: { nextCheckAt: new Date(Date.now() - 1_000).toISOString(), scheduledBy: "assignee", kind: null, notes: null } } as never }).where(eq(issues.id, t.issueId));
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
    it("goes on with the other provider at once where the list has an entry for the model", async () => {
      const t = await flagged([{ from: SOL, to: OPUS }]);
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
      const notices = (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))).map(comment => comment.body);
      expect(notices).toContain("OpenAI refused this text. The work goes on with Claude Opus 5.5. The whole conversation goes along.");
    }, 120_000);

    it.each([["the entry's model cannot be used", [{ from: SOL, to: "elsewhere/claude-opus-5-5" }], undefined, /but it was not used/],
      ["a person chose the task's model", [{ from: SOL, to: OPUS }], async (t: Seeded) => t.db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig: { model: SOL } } }).where(eq(issues.id, t.issueId)), /A person chose the task's model/],
    ] as const)("is held at once, with no second turn on the same model, where the list has an entry and %s", async (_name, entries, before, reason) => {
      await expectHeld(await flagged(entries, before), [SOL, SOL], reason);
    }, 120_000);

    it.each([["an empty list", []], ["a list without an entry for the model", [{ from: OPUS, to: SOL }]], ["an entry that stays with the same provider", [{ from: SOL, to: "gateway/gpt-6.3-astra" }]]] as const)(
      "gets one more turn on the same model and never a third, with %s", async (_name, entries) => {
        await expectHeld(await flagged(entries), [SOL, SOL, SOL], /refused the task's text/);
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

    it("an OpenAI flag after some work goes on once on the same model, and is then held", async () => {
      const t = await begin(SOL, [SOL], [{ from: SOL, to: OPUS }]);
      await t.db.update(issues).set({ kvLabels: marks }).where(eq(issues.id, t.issueId));
      t.gate.speaksFirst = "I looked at the files.";
      await t.run();
      await expectHeld(t, [SOL, SOL, SOL], /This work is marked to stay on its model\./);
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
