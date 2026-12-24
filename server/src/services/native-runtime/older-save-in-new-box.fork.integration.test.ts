// Fork: a turn was answered, its conversation could not be saved, and then its sandbox was lost or replaced. The person's next
// message goes on in the same conversation, from the last turn that is saved. The agent is told what it does not remember, and
// the person as well. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are
// stand-ins.
import { and, eq, sql } from "drizzle-orm";
import { afterAll, expect } from "vitest";
import { agents, environments, heartbeatRunEvents, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

const FORGOTTEN = "You don't remember";

describeEmbeddedPostgres("a message after an answered turn that was never saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // The next message waits for the refused save before it starts. Here two repeats are enough.
  const { delaysMs } = warmRetirementSaveWait;
  warmRetirementSaveWait.delaysMs = [100, 100];
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; });

  /** Turn 1 is saved, turn 2 was answered and its save refused. */
  const twoTurns = async (settings: Record<string, unknown> = {}, { chat = false }: { chat?: boolean } = {}) => {
    const t = await refusingSandboxTask(fixture);
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    await t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify(settings)}::jsonb` }).where(eq(environments.name, `Box ${t.issueId}`));
    const saves = async () => {
      const runs = (await t.runs()).map(run => run.id);
      return (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
        .filter(row => row.status === "current").map(row => `turn ${runs.indexOf(row.runId) + 1}`);
    };
    const turn = async (words: string) => {
      await t.say(words);
      const last = (await t.drain()).at(-1)!;
      expect(last.status, last.error ?? words).toBe("succeeded");
      return last;
    };
    const events = async (runId: string) => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
      .filter(event => event.eventType === "native.last_saved_turn.selected").map(event => event.payload);
    try {
      const first = await turn("Check March.");
      await expect.poll(saves, { timeout: 15_000 }).toEqual(["turn 1"]);
      const [box] = [...t.boxes.keys()];
      let refused = 0;
      // Only out of this box. What is refused can be lifted by the case.
      t.provider.refuse = ({ providerLeaseId, direction, to }) =>
        providerLeaseId === box && direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
      const second = await turn("Check April too.");
      await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      /** What the person reads in the task about it. */
      const told = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
        .filter(row => row.clientRequestId?.startsWith("last-saved-turn:")).map(row => row.body);
      /** The answer that is lost, by its time: the person has written since. */
      const forgotten = async () => {
        const [answer] = await t.db.select().from(issueComments).where(eq(issueComments.createdByRunId, second.id));
        return [`The agent’s computer stopped responding. Your agent is continuing, but it no longer remembers its answer from ${answer!.createdAt.toISOString()}. If something in it still matters, remind it.`];
      };
      return { t, box: box!, saves, turn, events, told, forgotten, refusals: () => refused, first, second, loseBox: async () => { for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); } } };
    } catch (error) { await t.close(); throw error; }
  };

  boxIt("goes on in the same conversation from the last saved turn when its sandbox is destroyed", async () => {
    const { t, saves, turn, events, told, forgotten, first, second, loseBox } = await twoTurns();
    try {
      await loseBox();
      t.provider.refuse = () => false;
      const last = await turn("Please go on."), model = await t.model(), said = model.at(-1)!;
      expect(model.filter(event => event.event === "start"), "one conversation").toHaveLength(1);
      expect(last.nativeSessionId).toBe(first.nativeSessionId);
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect(said.text, "the message it was never shown in this conversation").toContain("Check April too.");
      expect(said.text).toContain(`${FORGOTTEN} your last turn`);
      expect(await events(last.id)).toEqual([{ savedRunId: first.id, missingRunIds: [second.id], answers: 1, from: "store", sandbox: "destroyed" }]);
      expect(await told()).toEqual(await forgotten());
      // It is saved again by itself, and the next turn looks for itself.
      await expect.poll(saves, { timeout: 30_000 }).toEqual(["turn 3"]);
      const next = await turn("And May?");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect((await t.model()).at(-1)!.text).not.toContain(FORGOTTEN);
      expect(await events(next.id)).toEqual([]);
      expect(await told()).toHaveLength(1);
    } finally { await t.close(); }
  }, 240_000);

  // The task's own text leaves a chat's history out, and a conversation that goes on gets no hand-over. Then the agent would answer
  // "make it shorter" without a word of what was said.
  boxIt.each(["task", "chat"])("reads what was said in the turn that it does not remember in a %s", async where => {
    const { t, turn, second, loseBox } = await twoTurns({}, { chat: where === "chat" });
    try {
      const [answer] = await t.db.update(issueComments).set({ body: "April is 4,711 euros." }).where(eq(issueComments.createdByRunId, second.id)).returning();
      expect(answer, "the answer is a message of its own").toBeDefined();
      await loseBox();
      t.provider.refuse = () => false;
      const last = await turn("Please go on."), said = (await t.model()).at(-1)!;
      expect(last.runnerProfileJson?.nativeExecutionInput).toMatchObject({ provider: where === "chat" ? { conversationMode: true } : {} });
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect.soft(said.text, "the person's message").toContain("Check April too.");
      expect.soft(said.text, "the agent's answer").toContain("April is 4,711 euros.");
      // Only once: the next turn has it in the conversation.
      await turn("And May?");
      expect.soft((await t.model()).at(-1)!.text).not.toContain("April is 4,711 euros.");
    } finally { await t.close(); }
  }, 240_000);

  // A message that was written after the one that is answered now has a turn of its own coming.
  boxIt.each(["task", "chat"])("doesn't take a message that still waits for history in a %s, and still has an answer that came later than the message", async where => {
    const { t, second, loseBox } = await twoTurns({}, { chat: where === "chat" });
    try {
      await loseBox();
      t.provider.refuse = () => false;
      await t.say("Please go on.", {}, async (...wake) => {
        await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: "This one waits." });
        await t.db.update(issueComments).set({ body: "April is 4,711 euros.", createdAt: new Date() }).where(eq(issueComments.createdByRunId, second.id));
        await new Promise(resolve => setTimeout(resolve, 50));
        return t.heartbeat.wakeup(...wake);
      });
      expect((await t.drain()).at(-1)!.status).toBe("succeeded");
      const said = (await t.model()).at(-1)!, text = said.text!;
      // Only the hand-over itself: in a task the waiting message comes with this very turn, as one of its requirements.
      const history = text.slice(text.indexOf("## The turns that you don't remember")).split(/(?:\\+n){2}|\]\}\\*",/)[0]!;
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect(history).toContain("Check April too.");
      expect(history).toContain("April is 4,711 euros.");
      expect(history).not.toContain("This one waits.");
    } finally { await t.close(); }
  }, 240_000);

  boxIt("says nothing of a turn it doesn't remember when another conversation was opened after all", async () => {
    const { t, turn, told, loseBox } = await twoTurns();
    try {
      await loseBox();
      t.provider.refuse = () => false;
      const [agent] = await t.db.select({ config: agents.adapterConfig }).from(agents).where(eq(agents.id, t.agentId));
      await t.db.update(agents).set({ adapterConfig: { ...agent!.config, model: "example/other" } }).where(eq(agents.id, t.agentId));
      await turn("Please go on.");
      const model = await t.model(), said = model.at(-1)!;
      expect(model.filter(event => event.event === "start"), "a new conversation").toHaveLength(2);
      expect(said).toMatchObject({ event: "turn", before: 0 });
      expect(said.text).not.toContain("don't remember");
      expect(said.text, "it has all of the history").toContain("Check April too.");
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  // Pi begins a turn only where the history store ends, and that is behind the lost turn. Gone back, the message would fail.
  boxIt("is answered in a new conversation while a history store is ahead of the last saved turn", async () => {
    const { t, turn, events, told, loseBox } = await twoTurns({ piHistoryConfig: "00000000-0000-4000-8000-000000000001" });
    try {
      await loseBox();
      t.provider.refuse = () => false;
      const last = await turn("Please go on."), model = await t.model();
      expect(model.filter(event => event.event === "start"), "a new conversation").toHaveLength(2);
      expect(model.at(-1)).toMatchObject({ event: "turn", before: 0 });
      expect(model.at(-1)!.text).toContain("Please go on.");
      expect(await events(last.id)).toEqual([]);
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("goes on from the turn itself while its sandbox is up", async () => {
    const { t, turn, events, told } = await twoTurns();
    try {
      t.provider.refuse = () => false;
      const last = await turn("Please go on.");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect((await t.model()).at(-1)!.text).not.toContain(FORGOTTEN);
      expect(await events(last.id)).toEqual([]);
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  // The sandbox can be there, with the newest turn in it, and still nobody gets into it again: the server replaced it.
  boxIt.each([
    ["answers its wake with expired and is there", "expired", "active"], ["answers its wake with expired and is stopped", "expired", "stopped"],
    ["answers its wake with expired and may be there", "expired", "unknown"], ["is not proven to be gone", "expired", "unproven"],
    ["fails its check", "mismatch", "active"], ["does not start", "refused", "stopped"],
  ] as const)("goes on in the same conversation from the last saved turn when its sandbox %s", async (_how, wake, seen) => {
    const { t, box, saves, turn, events, told, forgotten, refusals, first, second } = await twoTurns();
    try {
      const before = refusals();
      t.provider.resume = () => wake;
      t.provider.inspect = () => seen;
      const last = await turn("Please go on."), model = await t.model(), said = model.at(-1)!;
      expect(refusals(), "the old Runner was asked for its save first").toBeGreaterThan(before);
      expect(t.boxes.has(box), "the box with the turn is still there").toBe(true);
      expect(model.filter(event => event.event === "start"), "one conversation").toHaveLength(1);
      expect(last.nativeSessionId).toBe(first.nativeSessionId);
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect(said.text, "the message it was never shown in this conversation").toContain("Check April too.");
      expect(said.text).toContain(`${FORGOTTEN} your last turn in this conversation: it was not saved, and the sandbox with it can't be reached right now.`);
      expect(await events(last.id)).toEqual([{ savedRunId: first.id, missingRunIds: [second.id], answers: 1, from: "store", sandbox: "unreachable" }]);
      expect(await told()).toEqual(await forgotten());
      await expect.poll(saves, { timeout: 30_000 }).toEqual(["turn 3"]);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("goes on from the turn itself when its Runner can save it after its sandbox was replaced", async () => {
    const { t, box, turn, events, told, refusals } = await twoTurns();
    try {
      const refuse = t.provider.refuse, before = refusals();
      // The first try of the close is refused as well, the next one is not.
      t.provider.refuse = transfer => refusals() <= before && refuse(transfer);
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      const last = await turn("Please go on.");
      expect([...t.boxes.keys()].some(id => id !== box), "in a box of its own").toBe(true);
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect((await t.model()).at(-1)!.text).not.toContain(FORGOTTEN);
      expect(await events(last.id)).toEqual([]);
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);
});
