// Fork: a person decides on a card while the turn for a later message is still being prepared, and then stops that turn. The decision stands on the
// card, so the agent has to hear it, once. The messages go back to the person and start nothing.
import { and, asc, eq, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { heartbeatRuns } from "@paperclipai/db";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { chatCardTurns } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

vi.mock("../services/heartbeat.js", async load => (await import("./helpers/chat-stand-in.fork.js")).withStandIn(await load<typeof import("../services/heartbeat.js")>()));

// The provider takes its time with a sandbox: a start waits for its word.
const sandboxes = vi.hoisted(() => ({ asked: 0, word: null as null | Promise<void> }));
vi.mock("../services/environment-run-orchestrator.js", async load => {
  const real = await load<typeof import("../services/environment-run-orchestrator.js")>();
  return { ...real, environmentRunOrchestrator: (...input: Parameters<typeof real.environmentRunOrchestrator>) => {
    const orchestrator = real.environmentRunOrchestrator(...input);
    return { ...orchestrator, acquireForRun: async (...order: Parameters<typeof orchestrator.acquireForRun>) => {
      if (sandboxes.word) { sandboxes.asked++; await sandboxes.word; }
      return orchestrator.acquireForRun(...order);
    } };
  } };
});

const STATUS = { accept: "accepted", reject: "rejected", cancel: "cancelled" };
const NEXT = ["Then the leeks, please.", "And water at seven."];
const HELD = ["Where do the beans go?", "And the peas?"], LATER = "Are you there?";

describeEmbeddedPostgres("a person's decision on a card, and their Stop of the start behind it", () => {
  const t = chatCardTurns();

  /** The turn reads two messages and asks for permission (or, for the control, a question that the person can cancel), so its card holds both. A later message starts a turn that is still being prepared when
   * the person presses on the card, and then on Stop. */
  async function pressesThenStops(press: "accept" | "reject" | "cancel") {
    const f = await t.chat(), working = Promise.withResolvers<void>(), db = t.db();
    let cardId = "", before = 0;
    t.play(async turn => {
      if (turn.number > 1) { await turn.final(`Answer ${turn.number}.`); return; }
      working.resolve();
      await turn.read();
      await turn.card(press === "cancel" ? "questions" : "confirmation", "Dig the north bed?", {}, card => { cardId = card.id; });
    });
    const held = [await f.send(HELD[0]!)];
    await working.promise;
    held.push(await f.sendInto(HELD[1]!));
    await f.settled();
    await closeIdleWarmNativeSessionsForRestart();
    const word = Promise.withResolvers<void>();
    sandboxes.asked = 0; sandboxes.word = word.promise;
    let pressed: Awaited<ReturnType<ReturnType<typeof t.person>["post"]>>, stopped: typeof pressed, later: string, run: { id: string };
    try {
      later = await f.send(LATER);
      await waitForCondition("the turn for the later message to wait for its sandbox", () => sandboxes.asked === 1, 30_000);
      pressed = await t.person().post(`/api/issues/${f.issueId}/interactions/${cardId}/${press}`).send(press === "reject" ? { reason: "Not today." } : {});
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
      [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "running"))) as [{ id: string }];
      before = t.turns().length;
      stopped = await t.person().post(`/api/heartbeat-runs/${run.id}/cancel`).send({});
      expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300);
    } finally { sandboxes.word = null; word.resolve(); }
    /** Until nothing runs or is queued for two seconds; with `forWaiting`, also until nothing is saved for later, or the time is over. */
    const rests = async (forWaiting: number) => { const from = Date.now();
      for (let quiet = 0, until = from + 60_000; quiet < 10 && Date.now() < until;) {
        const open = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), sql`${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')`));
        quiet = open.length || (Date.now() - from < forWaiting && await f.waiting()) || !t.heartbeat().getTaskDrainStatus().quiescent ? 0 : quiet + 1;
        await new Promise(resolve => setTimeout(resolve, 200));
      } };
    await rests(20_000);
    // She writes on, twice. The decision starts a turn of its own, by itself or behind the first of the two, and nothing comes twice.
    for (const words of NEXT) { await f.send(words); await rests(20_000); }
    const [row] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    const runs = await db.select({ id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId)).orderBy(asc(heartbeatRuns.createdAt));
    const names = new Map([...held.map((id, at) => [id, HELD[at]!] as const), [later!, LATER]]);
    const returned = ((row!.result?.personStop as { returned?: string[] } | undefined)?.returned ?? []), stoppedAt = runs.findIndex(({ id }) => id === run!.id);
    const brings = ({ context }: { context: Record<string, unknown> | null }) => (context?.wakeCommentIds ?? []) as string[];
    const seen = {
      stopped: row!.status, card: (await f.cards()).map(card => card.status), waiting: await f.waiting(),
      /** How many turns after the Stop were given what the person decided on this card. */
      told: t.turns().slice(before).filter(turn => turn.opening.includes(`"interactionId":"${cardId}"`) && turn.opening.includes(`"status":"${STATUS[press]}"`)).length,
      /** The messages from before the Stop that a run after it was started with, and those that are neither back with the person nor were read before the Stop by a turn that ended. */
      startedAfter: runs.slice(stoppedAt + 1).flatMap(brings).filter(id => names.has(id)).map(id => names.get(id)),
      lost: [...names.keys()].filter(id => !returned.includes(id) && !runs.slice(1, stoppedAt).flatMap(brings).includes(id)).map(id => names.get(id)),
    };
    return { f, seen, dump: await f.dump() };
  }

  it.each(["accept", "reject"] as const)("%s, then Stop: the agent hears the decision, once, and no message from before starts anything or is lost", async press => {
    const { seen, dump } = await pressesThenStops(press);
    expect(seen, dump).toEqual({ stopped: "cancelled", card: [STATUS[press]], waiting: 0, told: 1, startedAfter: [], lost: [] });
  }, 180_000);

  it("control: a question that the person cancels, then Stop: its close is told once as well, and no message starts anything or is lost", async () => {
    const { seen, dump } = await pressesThenStops("cancel");
    expect(seen, dump).toEqual({ stopped: "cancelled", card: ["cancelled"], waiting: 0, told: 1, startedAfter: [], lost: [] });
  }, 180_000);
});
