import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { issueComments } from "@paperclipai/db";
import { longTaskConversation } from "../../__tests__/helpers/long-task-conversation.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { logger } from "../../middleware/logger.js";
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

  // The table is this process's memory. It ends with its start: when the runtime is selected, and when the start fails or
  // is stopped before that.
  realProcessIt.each(["succeeded", "failed", "cancelled"] as const)("leaves nothing in a start's table once the start is over: %s", async ending => {
    const t = await longTaskConversation(fixture, { history: 60, bytes: 900, runs: 3, actionsPerRun: 2 });
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, t.earlierRuns[0]!, `pw-${randomUUID()}`);
    const tables: Array<{ texts: Map<string, string> }> = [], held: number[] = [], started: string[] = [], set = WeakMap.prototype.set;
    t.hooks.beforeSelection = async runId => {
      held.push(tables.at(-1)?.texts.size ?? 0);
      started.push(runId);
      if (ending === "cancelled") await t.heartbeat.cancelRun(runId);
      if (ending === "failed") throw new Error("the start fails here");
    };
    const comment = await t.say("Please check April.");
    await t.wake(comment.id);
    WeakMap.prototype.set = function (this: WeakMap<object, unknown>, key: object, value: any) {
      if (value && typeof value === "object" && value.texts instanceof Map && "maxBytes" in value) tables.push(value);
      return set.call(this, key, value);
    } as typeof set;
    const info = vi.spyOn(logger, "info");
    let lines: Array<{ runId: string; entries: number }> = [];
    try {
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      lines = info.mock.calls.filter(call => call[1 as never] === "masked the texts of a run's start").map(call => call[0] as never);
    } finally { WeakMap.prototype.set = set; info.mockRestore(); }
    // One line for each start, however it ended. The server starts a failed one again by itself, as another run.
    expect(lines).toEqual(started.map(runId => ({ runId, entries: expect.any(Number), bytes: expect.any(Number), passes: expect.any(Number), values: 1,
      maskingMs: expect.any(Number) })));
    expect(new Set(started).size).toBe(started.length);
    expect(lines.every(line => line.entries > 60)).toBe(true);
    expect((await t.runs()).find(run => run.contextSnapshot?.wakeCommentId === comment.id)!.status).toBe(ending);
    expect(held.length).toBeGreaterThan(0);
    expect(held.every(size => size > 60), `texts held in the middle of the start: ${held}`).toBe(true);
    expect(tables.map(table => table.texts.size)).toEqual(tables.map(() => 0));
  }, 300_000);
});
