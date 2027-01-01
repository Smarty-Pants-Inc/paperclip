// A message comes onto a task that stopped at its old save, before anybody presses Retry.
import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { staleConversation, message, second, t, detail, retry, saved, tick, revived, between, stopped,
  answered } from "../../__tests__/helpers/stale-conversation.fork.js";

describeEmbeddedPostgres("a saved conversation behind the server's record", () => {
  staleConversation();

  realProcessIt.each(["revived task", "between task", "between chat"])("a message and then one Retry answer in a new conversation: %s", async scenario => {
    await saved(scenario === "between chat", scenario !== "revived task");
    if (scenario === "revived task") await revived(); else await between();
    const old = await stopped(), stop = (await t.runs()).at(-1)!.id;
    await t.say(second);
    // The message makes a start of its own, and the server repeats it several times, for about an hour. None of them gets a turn.
    const offered = async () => (await t.runs()).at(-1)!.id !== stop && (await detail()).interruption?.canRetry === true;
    for (let minute = 0; minute < 100 && !await offered(); minute++) await tick(true);
    expect(await offered(), "the person can press Retry").toBe(true);
    expect([await t.heard(message), await t.heard(second)]).toEqual([0, 0]);
    expect((await retry()).status).toBe(202);
    await answered(old);
    expect(await t.heard(second)).toBe(1);
  }, 1_200_000);
});
