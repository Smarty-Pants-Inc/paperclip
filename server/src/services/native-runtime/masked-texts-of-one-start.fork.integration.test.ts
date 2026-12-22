import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { issueComments } from "@paperclipai/db";
import { longTaskConversation } from "../../__tests__/helpers/long-task-conversation.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";

// Fork suite. A start masks its task's history for the wake, the context, every save and every prompt it builds. It works
// through each text once for one set of values. Real heartbeat, Runner and database; the provider is a proxy around the
// fake app server that writes down every turn.
describeEmbeddedPostgres("a start masks each text of its task once (fork)", () => {
  const fixture = nativeRestartFixture();

  /** How often this process searched a text that begins so for this value. */
  async function searches<T>(beginning: string, value: string, work: () => Promise<T>) {
    const search = String.prototype.indexOf;
    let count = 0;
    String.prototype.indexOf = function (this: string, ...args: Parameters<typeof search>) {
      if (args[0] === value && !args[1] && String(this).startsWith(beginning)) count += 1;
      return search.apply(this, args);
    };
    try { return { result: await work(), count }; } finally { String.prototype.indexOf = search; }
  }

  realProcessIt("works through an old message once in a start of a kept conversation", async () => {
    const t = await longTaskConversation(fixture, { history: 60, bytes: 900, runs: 3, actionsPerRun: 2 });
    const value = `pw-${randomUUID()}`;
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, t.earlierRuns[0]!, value);
    await t.send("Please check April.");
    const { result, count } = await searches("Entry 8: ", value, () => t.send("And May."));
    process.stderr.write(`[masked once] an old message was searched ${count} times in one start\n`);
    expect(result.turn.text).toContain("And May.");
    // The search finds nothing here, so one pass is one search. The second is for a set that changes in the start.
    expect(count).toBeGreaterThan(0);
    expect(count).toBeLessThanOrEqual(2);
  }, 300_000);

  // never-OK: a value first registered in the middle of a start, after its first pass, reaches a later prompt or save.
  realProcessIt("masks a value registered in the middle of a start in every later prompt and save", async () => {
    const environment = `env-${randomUUID()}`, late = `late-${randomUUID()}`;
    const t = await longTaskConversation(fixture, { history: 60, bytes: 900, runs: 3, actionsPerRun: 2, agentSecret: environment });
    const registry = createRunSecretRedactionRegistry(t.db);
    await registry.register(t.companyId, t.earlierRuns[0]!, `pw-${randomUUID()}`);
    await t.db.update(issueComments).set({ body: `Entry 9: the key is ${environment}.` }).where(eq(issueComments.id, t.old[9]!));
    await t.db.update(issueComments).set({ body: `Entry 11: the code is ${late}.` }).where(eq(issueComments.id, t.old[11]!));
    // The environment's values are registered after the task's context was prepared. The other one comes just before the
    // last save of the start: an earlier run of the task registers it.
    t.hooks.beforeSelection = async () => { await registry.register(t.companyId, t.earlierRuns[1]!, late); };
    const first = await t.send("Please check April.");
    const saved = JSON.stringify((first.run.contextSnapshot as Record<string, unknown>).executionContinuation);
    expect({ kept: saved.includes("Entry 9: the key is ") && saved.includes("Entry 11: the code is "), environment: saved.includes(environment), late: saved.includes(late) },
      "the saved continuation").toEqual({ kept: true, environment: false, late: false });
    expect([JSON.stringify(first.run.contextSnapshot), JSON.stringify(first.run.runnerProfileJson), first.turn.text].map(text => text.includes(environment)),
      "the row, the native input, the turn").toEqual([false, false, false]);
    delete t.hooks.beforeSelection;
    // An edit puts the text into the next short turn: every prompt of that start masks both.
    await t.db.update(issueComments).set({ body: `Entry 11: the code is ${late}, and the key ${environment}. Checked.`, updatedAt: new Date() })
      .where(eq(issueComments.id, t.old[11]!));
    const second = await t.send("And May.");
    expect(second.turn.text).toContain("Checked.");
    const all = JSON.stringify([second.run.contextSnapshot, second.run.runnerProfileJson, second.turn.text]);
    expect([all.includes(environment), all.includes(late)]).toEqual([false, false]);
  }, 300_000);
});
