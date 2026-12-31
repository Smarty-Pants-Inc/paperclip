// Fork: a program skips the agent's question over POST /api/issues/:id/reject. The run for that skip has nothing to bring and may fail. The person's
// next ordinary message is answered all the same. Control: a yes whose own start fell still comes with the next turn.
import { and, asc, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { heartbeatRuns, issueThreadInteractions } from "@paperclipai/db";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { chatCardTurns } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres } from "./helpers/native-restart.js";

vi.mock("../services/heartbeat.js", async load => (await import("./helpers/chat-stand-in.fork.js")).withStandIn(await load<typeof import("../services/heartbeat.js")>()));

describeEmbeddedPostgres("a question that a program skips", () => {
  const t = chatCardTurns();

  /** A card of the first turn, closed over a route. No run starts while the route works, so the run for the close is the server's own. */
  async function closedOverTheRoute(kind: "questions" | "confirmation", press: (issueId: string, cardId: string) => string, refused: number) {
    const f = await t.chat();
    t.play(async turn => {
      if (turn.number === 1) await turn.card(kind, "Which colour?");
      await turn.final(`Answer ${turn.number}.`);
    });
    await f.send("Where do the beans go?");
    await f.settled();
    const [card] = await t.db().select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    await closeIdleWarmNativeSessionsForRestart();
    closeProcessRunAdmission();
    const pressed = await t.person().post(press(f.issueId, card!.id)).send({});
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
    t.refuseStarts(refused);
    resetProcessRunAdmissionForTests();
    await t.heartbeat().resumeQueuedRuns();
    await f.ended();
    const runs = async () => (await t.db().select({ status: heartbeatRuns.status, code: heartbeatRuns.errorCode, error: heartbeatRuns.error }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.agentId, f.agentId))).orderBy(asc(heartbeatRuns.createdAt))).map(run => `${run.status} ${run.code ?? ""} ${(run.error ?? "").slice(0, 140)}`.trim());
    /** The person writes. Until a turn has had the words, or half a minute has gone by. The server's own passes over fallen runs go on meanwhile, as index.ts runs them;
     * what they wait for is over at once. */
    const writes = async (words: string) => {
      await f.send(words);
      for (const until = Date.now() + 30_000; Date.now() < until && !t.turns().some(turn => turn.opening.includes(words));) {
        await settleUnrecoverableExecutions(t.db(), new Date(Date.now() + 5 * 60_000));
        await deliverReconciledExecutions(t.db(), t.heartbeat().wakeup);
        await new Promise(resolve => setTimeout(resolve, 500));
      }
      await f.ended();
    };
    return { f, cardId: card!.id, runs, writes, turns: t.turns().length };
  }

  it("skipped over POST /api/issues/:id/reject: the next two messages are answered", async () => {
    const { f, runs, writes, turns } = await closedOverTheRoute("questions", issueId => `/api/issues/${issueId}/reject`, 0);
    expect(await f.cards()).toEqual([{ kind: "ask_user_questions", status: "rejected" }]);
    const words = ["And the peas?", "And the leeks?"];
    for (const each of words) await writes(each);
    const replies = await f.replies(), heardAt = words.map(each => t.turns().findIndex((turn, at) => at >= turns && turn.opening.includes(each)) + 1);
    expect(heardAt.map(at => at > 0 && replies.includes(`Answer ${at}.`)), JSON.stringify(await runs(), null, 1)).toEqual([true, true]);
    expect(await f.waiting(), await f.dump()).toBe(0);
  }, 180_000);

  it("control: a yes whose start fell before the provider began comes with a later turn, once", async () => {
    const { f, cardId, runs, writes, turns } = await closedOverTheRoute("confirmation", (issueId, card) => `/api/issues/${issueId}/interactions/${card}/accept`, 1);
    expect(t.turns(), JSON.stringify(await runs())).toHaveLength(turns);
    for (const each of ["And the peas?", "And the leeks?"]) await writes(each);
    const later = t.turns().slice(turns).map(turn => turn.opening);
    expect(later.filter(opening => opening.includes(`"interactionId":"${cardId}"`)), `${JSON.stringify(await runs(), null, 1)} ${await f.dump()}`).toHaveLength(1);
  }, 180_000);
});
