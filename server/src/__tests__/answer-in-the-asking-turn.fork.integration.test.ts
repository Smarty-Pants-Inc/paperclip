// Fork: an agent puts up a question in a chat and goes on; the person answers while that turn still runs, and the agent looks at its cards once more
// before it ends. That look is no reply. The person's answer has to reach the agent as an answer, in a turn of its own, once: whether the turn's last
// words were written before the look or after it, and without another message from the person. A server may also end the turn at the question; then
// the answer comes after it, and the same holds.
import { and, eq, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { heartbeatRuns, issueThreadInteractions } from "@paperclipai/db";
import { chatCardTurns } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

vi.mock("../services/heartbeat.js", async load => (await import("./helpers/chat-stand-in.fork.js")).withStandIn(await load<typeof import("../services/heartbeat.js")>()));

const QUESTION = "Which colour?", LAST_WORDS = "The beds are on the plan. That is all for today.", LATER = "Is there anything else?";

describeEmbeddedPostgres("a question answered while the turn that asked it still runs", () => {
  const t = chatCardTurns();

  it.each(["after", "before"] as const)("the turn's last words come %s its look at the answered card, and say nothing of the answer: the agent is given the answer in one turn of its own", async when => {
    const f = await t.chat(), db = t.db(), answered = Promise.withResolvers<void>();
    let wentOn = false;
    t.play(async turn => {
      if (turn.number > 1) { await turn.final(`Answer ${turn.number}.`); return; }
      await turn.card("questions", QUESTION);
      wentOn = true;
      if (when === "before") await turn.final(LAST_WORDS);
      await answered.promise;
      await turn.look();
      if (when === "after") await turn.final(LAST_WORDS);
    });
    try {
      await f.send("Plan the garden.");
      const cards = () => db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
      const working = async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), sql`${heartbeatRuns.status} in ('queued', 'running')`))).length;
      await waitForCondition("the question to stand, and the turn to go on or to have ended", async () => (await cards()).length === 1 && (wentOn || !await working()), 40_000);
      const [card] = await cards();
      const response = await t.person().post(`/api/issues/${f.issueId}/interactions/${card!.id}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    } finally { answered.resolve(); }
    const card = (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId)))[0]!;
    const given = () => t.turns().filter(turn => turn.opening.includes(`"interactionResponses":[{"interactionId":"${card.id}"`)).length;
    await f.ended();
    // By itself: the person writes nothing. What still waits has started by then.
    for (const end = Date.now() + 15_000; Date.now() < end && !given();) await new Promise(resolve => setTimeout(resolve, 200));
    await f.ended();
    const byItself = given();
    // Their next message is answered, and the answer doesn't come again.
    await f.send(LATER);
    await waitForCondition("the later message to be read", async () => t.turns().some(turn => turn.opening.includes(LATER)), 40_000);
    await f.ended();
    expect({ card: card.status, byItself, afterTheirNextMessage: given(), waiting: await f.waiting() }, await f.dump())
      .toEqual({ card: "answered", byItself: 1, afterTheirNextMessage: 1, waiting: 0 });
  }, 180_000);
});
