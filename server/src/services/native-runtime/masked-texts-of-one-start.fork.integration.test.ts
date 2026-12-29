import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import pino from "pino";
import { expect } from "vitest";
import { issueComments, issueThreadInteractions } from "@paperclipai/db";
import { longTaskConversation } from "../../__tests__/helpers/long-task-conversation.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { logger } from "../../middleware/logger.js";
import { aiConnectionService } from "../ai-connections.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../run-secret-redaction.js";

// Fork suite. A start masks its task's history for the wake, the context, every save and every prompt it builds. It works
// through each text once for one set of values. Real heartbeat, Runner and database; the provider is a proxy around the
// fake app server that writes down every turn. Each case reads only what comes out: the turn, the row, the log.
describeEmbeddedPostgres("a start masks each text of its task once (fork)", () => {
  const fixture = nativeRestartFixture();
  const task = (agentSecret?: string) => longTaskConversation(fixture, { history: 60, bytes: 900, runs: 3, actionsPerRun: 2, agentSecret });

  type Line = { runId: string; entries: number; bytes: number; passes: number; searched: number; values: number; maskingMs: number };
  /** The lines about masking that the server's own logger writes during `work`: only where its output goes is changed. */
  async function maskingLines<T>(work: () => Promise<T>) {
    const output = logger as unknown as Record<symbol, unknown>, streamSym = pino.symbols.streamSym as unknown as symbol;
    const destination = output[streamSym], lines: Line[] = [];
    output[streamSym] = { write: (text: string) => {
      const { level, time: _time, pid: _pid, hostname: _hostname, msg, ...fields } = JSON.parse(text) as Record<string, unknown>;
      if (msg === "masked the texts of a run's start") {
        expect(level).toBe(pino.levels.values.info);
        lines.push(fields as Line);
      }
    } };
    try { return { result: await work(), lines }; } finally { output[streamSym] = destination; }
  }

  realProcessIt("works through each text once in a start of a kept conversation", async () => {
    const t = await task(), value = `pw-${randomUUID()}`;
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, t.earlierRuns[0]!, value);
    await t.db.update(issueComments).set({ body: `Entry 8: the key is ${value}.` }).where(eq(issueComments.id, t.old[8]!));
    const first = await t.send("Please check April.");
    expect(first.turn.text).toContain("Entry 8: the key is ***REDACTED***.");
    const { result: { run, turn }, lines } = await maskingLines(() => t.send("And May."));
    expect(turn.text).toContain("And May.");
    // Numbers only: exactly these fields.
    expect(lines).toEqual([{ runId: run.id, entries: expect.any(Number), bytes: expect.any(Number), passes: expect.any(Number),
      searched: expect.any(Number), values: 1, maskingMs: expect.any(Number) }]);
    const [line] = lines;
    process.stderr.write(`[masked once] ${JSON.stringify({ ...line, runId: undefined })}\n`);
    expect(line!.entries, "every message of the history, at least").toBeGreaterThan(60);
    // The start masks the history many times. The values were the same throughout, so each text was searched for them once.
    expect(line!.passes).toBeGreaterThan(5);
    expect(line!.searched).toBe(line!.entries);
  }, 300_000);

  // The prompt and the saved native input are masked with the values read when the runtime selection begins, and the saved
  // continuation with those read just before it is saved. A value registered between the two is not in that continuation.
  // The start's first native input and turn can still hold it, as they could before a start kept its masked texts.
  realProcessIt("masks a value registered in a start wherever the values are read after that, and in the whole next start", async () => {
    const environment = `env-${randomUUID()}`, late = `late-${randomUUID()}`;
    const t = await task(environment);
    const registry = createRunSecretRedactionRegistry(t.db);
    await registry.register(t.companyId, t.earlierRuns[0]!, `pw-${randomUUID()}`);
    await t.db.update(issueComments).set({ body: `Entry 9: the key is ${environment}.` }).where(eq(issueComments.id, t.old[9]!));
    await t.db.update(issueComments).set({ body: `Entry 11: the code is ${late}.` }).where(eq(issueComments.id, t.old[11]!));
    // The environment's values are registered after the task's context was prepared, and before the selection. The other one
    // comes after the prompt was built, just before the continuation is saved: an earlier run of the task registers it.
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

  // An id is never rewritten, so an answer whose question is named with a value is left out. The same characters in a
  // message are text: they are masked, and kept for the rest of the start. That must not let the id through.
  realProcessIt("leaves out an answer whose id holds a value, also when a message holds the same characters", async () => {
    const t = await task(), value = `pw-${randomUUID()}`, id = `which-${value}`;
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, t.earlierRuns[0]!, value);
    await t.db.update(issueComments).set({ body: id }).where(eq(issueComments.id, t.old[9]!));
    await t.db.update(issueThreadInteractions).set({
      payload: { version: 1, questions: [{ id, prompt: "Which?", selectionMode: "single", required: true, allowOther: true, options: [{ id: "first", label: "The first" }] }] },
      result: { version: 1, answers: [{ questionId: id, optionIds: [], otherText: "The blue ledger" }] } }).where(eq(issueThreadInteractions.id, t.card.id));
    for (const { run, turn } of [await t.send("Please check April."), await t.send("And May.")]) {
      for (const text of [turn.text, JSON.stringify(run.contextSnapshot), JSON.stringify(run.runnerProfileJson)]) {
        expect([text.includes(value), text.includes("The blue ledger")], "the value, the answer").toEqual([false, false]);
      }
      const { messages } = (run.contextSnapshot as { executionContinuation: { messages: Array<{ id: string; body: string }> } }).executionContinuation;
      expect(messages.find(message => message.id === t.old[9])?.body).toBe("which-***REDACTED***");
    }
  }, 300_000);

  // A run registers the address of its AI connection beside the key. A word of the address's host name is a card author's own
  // word, so an answer named with it reaches the run. A piece of the path is refused like any other value, and the address
  // itself is masked in text.
  realProcessIt.each([["a word of the host name reaches the run", "harborlight", true], ["a word of the path is left out", "lanterndesk", false]] as const)(
    "an answer named with a piece of the AI connection's address: %s", async (_what, id, given) => {
    const t = await task(), address = "https://gateway.harborlight.example/lanterndesk/api", key = `key-${randomUUID()}`;
    await aiConnectionService(t.db).save(t.companyId, t.person, { provider: "openai", method: "api_key", name: `Gateway ${randomUUID()}`, ownership: "shared",
      allAgents: true, agentIds: [], routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: address, models: [] } }, key);
    await createRunOutputSecretStore(t.db).registerAll(t.companyId, t.earlierRuns[0]!, [address, key]);
    await t.db.update(issueComments).set({ body: `Entry 9: it hangs at ${address}.` }).where(eq(issueComments.id, t.old[9]!));
    await t.db.update(issueThreadInteractions).set({
      payload: { version: 1, questions: [{ id: "which", prompt: "Which?", selectionMode: "single", required: true, options: [{ id, label: "The first" }] }] },
      result: { version: 1, answers: [{ questionId: "which", optionIds: [id] }] } }).where(eq(issueThreadInteractions.id, t.card.id));
    const { run, turn } = await t.send("Please check April.");
    expect(turn.text).toContain("Entry 9: it hangs at ***REDACTED***.");
    for (const text of [turn.text, JSON.stringify(run.contextSnapshot), JSON.stringify(run.runnerProfileJson)]) {
      expect([text.includes(id), text.includes("An answer was withheld"), text.includes(address), text.includes(key)], "the id, the marker, the address, the key")
        .toEqual([given, !given, false, false]);
    }
  }, 300_000);

  // The line is written where the start's kept texts end: when the runtime is selected, and when the start fails or is
  // stopped before that.
  realProcessIt.each(["succeeded", "failed", "cancelled"] as const)("logs once per start how much was masked, however the start ends: %s", async ending => {
    const t = await task();
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, t.earlierRuns[0]!, `pw-${randomUUID()}`);
    const started: string[] = [];
    t.hooks.beforeSelection = async runId => {
      started.push(runId);
      if (ending === "cancelled") await t.heartbeat.cancelRun(runId);
      if (ending === "failed") throw new Error("the start fails here");
    };
    const comment = await t.say("Please check April.");
    await t.wake(comment.id);
    const { lines } = await maskingLines(async () => {
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
    });
    // The server starts a failed one again by itself, as another run.
    expect(started.length).toBeGreaterThan(0);
    expect(new Set(started).size).toBe(started.length);
    expect(lines.map(line => line.runId)).toEqual(started);
    expect(lines.every(line => line.entries > 60 && line.searched === line.entries), JSON.stringify(lines)).toBe(true);
    expect((await t.runs()).find(run => run.contextSnapshot?.wakeCommentId === comment.id)!.status).toBe(ending);
  }, 300_000);
});
