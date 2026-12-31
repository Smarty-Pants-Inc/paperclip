// Fork: after a failed turn the server tries once more by itself, in the same conversation. When that second try failed too,
// a person's Retry began a new conversation, although the old one had opened, was saved, and the agent had worked in it.
// Now Retry goes on in it. Only after two tries in a row that got nothing done does Retry begin a new one.
// Real queue, worker, PostgreSQL, executor and Runner; only the provider behind the Pi command is a stand-in.
import { randomUUID } from "node:crypto";
import { readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, inArray } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRunEvents } from "@paperclipai/db";
import { requestTaskRetry } from "../task-retry.js";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

/** How a try ends. "worked" and "nothing": what it got done before Pi's program ends in the middle of its turn, with exit code 1 and not
 * a word on stderr. "killed": as "worked", but a signal ends the program. "named" and "rejected": as "worked", but before the program
 * ends the provider says why the turn failed: it is overloaded, or can't take the request as it is. "refused": after some words the
 * provider refuses the text, and the program goes on. */
type Cut = "worked" | "nothing" | "killed" | "named" | "refused" | "rejected";

const ENDED = (how: string) => `The agent's program ended in the middle of the turn${how} and wrote no error message. The turn did not finish, so its work may be incomplete.`;

describeEmbeddedPostgres("a person's Retry after the server's own second try failed", () => {
  const open = piConversationFixture();

  async function task(chat = false) {
    const t = await open(chat ? "chat" : undefined, true);
    // Stands before the fixture's Pi command. "worked": the turn finishes a tool call, then the program ends. "nothing": it
    // ends at once. A program that opens the conversation again reports the cut turn as failed and names no cause. "refused":
    // the program goes on, and the turn fails with the provider's typed answer.
    const proxy = join(t.root, "pi-proxy"), inner = join(t.root, "pi-proxy-inner"), cut = join(t.root, "cut"), lost = join(t.root, "lost-turn");
    await rename(proxy, inner);
    await writeFile(cut, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { existsSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(inner)}, [], { stdio: ['pipe', 'pipe', 'inherit'], detached: true });
const reads = new Set();
let leaving = false, answered = false;
createInterface({ input: process.stdin }).on('line', line => {
  const frame = JSON.parse(line);
  if (frame.method === 'thread/read') reads.add(frame.id);
  if (frame.method === 'turn/start') answered = false;
  if (frame.method === 'turn/start') rmSync(${JSON.stringify(lost)}, { force: true });
  child.stdin.write(line + '\\n');
});
process.stdin.on('end', () => child.stdin.end());
createInterface({ input: child.stdout }).on('line', line => {
  if (leaving) return;
  const frame = JSON.parse(line);
  if (answered && frame.method) return;
  if (reads.delete(frame.id) && frame.result?.thread && existsSync(${JSON.stringify(lost)}))
    frame.result.thread.turns = [{ id: readFileSync(${JSON.stringify(lost)}, 'utf8'), status: 'failed', items: [] }];
  const how = frame.method === 'turn/started' ? readFileSync(${JSON.stringify(cut)}, 'utf8') : '';
  if (!how) return void process.stdout.write(JSON.stringify(frame) + '\\n');
  const { threadId, turn } = frame.params;
  if (how === 'refused') {
    answered = true;
    const send = entry => process.stdout.write(JSON.stringify(entry) + '\\n'), words = { type: 'agentMessage', id: turn.id + '-words', text: 'I looked at the first page.' };
    send(frame);
    for (const [method, text] of [['item/started', ''], ['item/completed', words.text]]) send({ method, params: { threadId, turnId: turn.id, item: { ...words, text } } });
    const code = 'provider_policy_refusal', message = 'Provider declined this request.';
    return send({ method: 'turn/completed', params: { threadId, turn: { ...turn, status: 'failed', error: { code, message, providerFailure: { schema: 'paperclip.provider-failure.v1',
      provider: 'pi_rpc', phase: 'turn', category: 'invalid_request', providerCode: code, retryability: 'requires_action', message } } } } });
  }
  leaving = true;
  const said = { named: ['overloaded', 'transient', 'The provider is overloaded.'], rejected: ['invalid_request', 'requires_action', 'This request exceeds the maximum input length.'] }[how];
  writeFileSync(${JSON.stringify(lost)}, turn.id);
  const frames = [frame, ...(how !== 'nothing' ? ['item/started', 'item/completed'].map((method, at) => ({ method, params: { threadId, turnId: turn.id,
    item: { type: 'dynamicToolCall', id: turn.id + '-call', tool: 'paperclip_get_task', status: at ? 'completed' : 'inProgress', arguments: {} } } })) : []),
    ...(said ? [{ method: 'turn/completed', params: { threadId, turn: { ...turn, status: 'failed', error: { code: 'pi_provider_error', message: said[2],
      providerFailure: { schema: 'paperclip.provider-failure.v1', provider: 'pi_rpc', phase: 'turn', category: said[0], retryability: said[1], message: said[2] } } } } }] : [])];
  try { process.kill(-child.pid, 'SIGKILL'); } catch {}
  process.stdout.write(frames.map(entry => JSON.stringify(entry) + '\\n').join(''), () => how === 'killed' ? process.kill(process.pid, 'SIGKILL') : process.exit(1));
});
child.on('exit', code => { if (!leaving) process.exit(code ?? 0); });
`, { mode: 0o700 });

    /** Runs that are cut one after the other: the first is started by \`start\`, the next by the server itself. */
    async function cutTries(start: () => Promise<unknown>, tries: Cut[]) {
      const before = (await t.runs()).length;
      await writeFile(cut, tries[0]!);
      t.edits.beforeCheckout = async () => { await writeFile(cut, tries[(await t.runs()).length - before - 1] ?? ""); };
      await start();
      await expect.poll(async () => {
        await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
        return (await t.drain()).slice(before).map(run => run.status);
      }, { timeout: 60_000 }).toEqual(tries.map(() => "failed"));
      delete t.edits.beforeCheckout;
      await writeFile(cut, "");
      return (await t.runs()).slice(before);
    }
    /** The person presses Retry on the task, as the page does. */
    async function pressRetry() {
      const last = (await t.runs()).at(-1)!;
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
        actorSource: "local_implicit", observedRunId: last.id, idempotencyKey: randomUUID() });
      expect(retry, JSON.stringify(retry)).toMatchObject({ accepted: true });
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    }
    async function retried() {
      const before = (await t.runs()).length;
      await pressRetry();
      const runs = await t.drain();
      expect(runs).toHaveLength(before + 1);
      return runs.at(-1)!;
    }
    const events = (runId: string, types: string[]) => t.db.select({ type: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, types))).orderBy(asc(heartbeatRunEvents.seq));
    return { ...t, cutTries, pressRetry, retried, events };
  }

  realProcessIt.each([["task", false], ["chat", true]] as const)("goes on in the same conversation when the agent had worked in it: %s", async (_name, chat) => {
    const t = await task(chat);
    const [first, second] = await t.cutTries(() => t.wake(), ["worked", "worked"]);
    // The case as it was recorded: the second try is the server's own, in the same conversation. Its error was empty, and now names the end.
    expect(second!.contextSnapshot).toMatchObject({ nativeStatusRetry: { cause: "native_run_failed", sourceRunId: first!.id } });
    expect(second).toMatchObject({ errorCode: "adapter_failed", error: ENDED(" with exit code 1"), nativeSessionId: t.first.nativeSessionId });
    const seen = await t.events(second!.id, ["harness.diagnostic", "turn.failed"]);
    expect(seen.map(event => (event.payload as any)?.prpEvent?.payload).filter(Boolean)).toEqual(expect.arrayContaining([
      expect.objectContaining({ code: "provider_process_exited", exitCode: 1, signal: null }),
      expect.objectContaining({ status: "failed" })]));

    const run = await t.retried();
    expect(run, run.error ?? "Retry").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(run.contextSnapshot?.forceFreshSession).toBeUndefined();
    expect((await t.opens()).at(-1)).toBe(t.resume);
    expect((await t.opens()).filter(call => call.startsWith("thread/start"))).toHaveLength(1);
  }, 240_000);

  realProcessIt("the run says that the agent's program ended, on which signal, and gives way to a cause that is known", async () => {
    const t = await task();
    const [killed, named] = await t.cutTries(() => t.wake(), ["killed", "named"]);
    expect(killed).toMatchObject({ errorCode: "adapter_failed", error: ENDED(" on signal 9"), resultJson: { agentProgramEnded: { exitCode: null, signal: 9 } } });
    expect(named).toMatchObject({ errorCode: "adapter_failed", resultJson: { providerFailure: { category: "overloaded" } } });
    expect(named!.error).not.toContain("ended in the middle of the turn");
    expect(named!.resultJson).not.toHaveProperty("agentProgramEnded");
  }, 240_000);

  realProcessIt("one try that got nothing done doesn't end the conversation, two in a row do", async () => {
    const t = await task();
    // The first try worked, the second didn't get to anything: a passing fault, not a conversation that is over.
    await t.cutTries(() => t.wake(), ["worked", "nothing"]);
    const [pressed, again] = await t.cutTries(() => t.pressRetry(), ["nothing", "nothing"]);
    expect(pressed).toMatchObject({ nativeSessionId: t.first.nativeSessionId, contextSnapshot: { wakeReason: "task_retry" } });
    expect(again).toMatchObject({ nativeSessionId: t.first.nativeSessionId });
    // Now nothing came of it several times in a row. The next Retry doesn't try it once more.
    const run = await t.retried();
    expect(run, run.error ?? "Retry").toMatchObject({ status: "succeeded", contextSnapshot: { forceFreshSession: true } });
    expect(run.nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect((await t.opens()).at(-1)).toBe("thread/start:-");
  }, 240_000);

  realProcessIt("goes on for as long as the agent gets something done, Retry after Retry", async () => {
    const t = await task();
    await t.cutTries(() => t.wake(), ["worked", "worked"]);
    const tries = await t.cutTries(() => t.pressRetry(), ["nothing", "worked"]);
    expect(tries.map(run => run.nativeSessionId)).toEqual([t.first.nativeSessionId, t.first.nativeSessionId]);
    const run = await t.retried();
    expect(run, run.error ?? "Retry").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
  }, 240_000);

  realProcessIt.each([["worked", "refused"], ["worked", "rejected"], ["rejected", "nothing"]] as const)(
    "what the provider refused or rejected isn't sent once more into the same conversation: %s, then %s", async (first, second) => {
    const t = await task();
    await t.cutTries(() => t.wake(), [first, second]);
    const run = await t.retried();
    expect(run, run.error ?? "Retry").toMatchObject({ status: "succeeded", contextSnapshot: { forceFreshSession: true } });
    expect(run.nativeSessionId).not.toBe(t.first.nativeSessionId);
  }, 240_000);

  realProcessIt("a conversation in which nothing ever came of two tries begins anew, as before", async () => {
    const t = await task();
    await t.cutTries(() => t.wake(), ["nothing", "nothing"]);
    const run = await t.retried();
    expect(run, run.error ?? "Retry").toMatchObject({ status: "succeeded", contextSnapshot: { forceFreshSession: true } });
    expect(run.nativeSessionId).not.toBe(t.first.nativeSessionId);
  }, 240_000);
});
