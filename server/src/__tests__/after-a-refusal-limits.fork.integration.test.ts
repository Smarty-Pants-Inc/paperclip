// Fork integration test (real PostgreSQL, the real queue, heartbeat, monitor tick, executor and finalizer; a scripted provider that
// refuses as the Pi driver reports it): what the server does not do of its own accord after a refusal. It changes a task's model once, and
// gives the text to no provider that has refused it there.
import { and, eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { issueComments, issues } from "@paperclipai/db";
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
});
