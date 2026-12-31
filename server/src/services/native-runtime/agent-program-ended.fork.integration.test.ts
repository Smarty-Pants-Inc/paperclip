// Fork: a turn failed because the agent's program ended by itself. The run's error said only "Native session failed", although the Runner had
// recorded the end. It now says so, with the exit code or signal. A cause that is known keeps the word.
// Real queue, worker, PostgreSQL, executor and Runner; only the provider behind the Pi command is a stand-in.
import { rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

/** How the program ends in the middle of its turn, after a tool call and with not a word on stderr. "named": the provider says first why. */
type End = "exit" | "signal" | "named";
const ENDED = (how: string) => `The agent's program ended in the middle of the turn${how} and wrote no error message. The turn did not finish, so its work may be incomplete.`;

describeEmbeddedPostgres("a turn whose agent's program ended by itself", () => {
  const open = piConversationFixture();

  /** One answered turn, then a turn that ends in the first way, and the server's own second try in the second way. */
  async function ended(...ends: [End, End]) {
    const t = await open(undefined, true);
    const proxy = join(t.root, "pi-proxy"), inner = join(t.root, "pi-proxy-inner"), end = join(t.root, "end"), lost = join(t.root, "lost-turn");
    await rename(proxy, inner);
    await writeFile(end, ends[0]);
    // Stands before the fixture's Pi command. A program that opens the conversation again reports the cut turn as failed and names no cause.
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { existsSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(inner)}, [], { stdio: ['pipe', 'pipe', 'inherit'], detached: true });
const reads = new Set();
let leaving = false;
createInterface({ input: process.stdin }).on('line', line => {
  const frame = JSON.parse(line);
  if (frame.method === 'thread/read') reads.add(frame.id);
  if (frame.method === 'turn/start') rmSync(${JSON.stringify(lost)}, { force: true });
  child.stdin.write(line + '\\n');
});
process.stdin.on('end', () => child.stdin.end());
createInterface({ input: child.stdout }).on('line', line => {
  if (leaving) return;
  const frame = JSON.parse(line);
  if (reads.delete(frame.id) && frame.result?.thread && existsSync(${JSON.stringify(lost)}))
    frame.result.thread.turns = [{ id: readFileSync(${JSON.stringify(lost)}, 'utf8'), status: 'failed', items: [] }];
  const how = frame.method === 'turn/started' ? readFileSync(${JSON.stringify(end)}, 'utf8') : '';
  if (!how) return void process.stdout.write(JSON.stringify(frame) + '\\n');
  leaving = true;
  const { threadId, turn } = frame.params, message = 'The provider is overloaded.';
  writeFileSync(${JSON.stringify(lost)}, turn.id);
  const frames = [frame, ...['item/started', 'item/completed'].map((method, at) => ({ method, params: { threadId, turnId: turn.id,
    item: { type: 'dynamicToolCall', id: turn.id + '-call', tool: 'paperclip_get_task', status: at ? 'completed' : 'inProgress', arguments: {} } } })),
    ...(how === 'named' ? [{ method: 'turn/completed', params: { threadId, turn: { ...turn, status: 'failed', error: { code: 'pi_provider_error', message,
      providerFailure: { schema: 'paperclip.provider-failure.v1', provider: 'pi_rpc', phase: 'turn', category: 'overloaded', retryability: 'transient', message } } } } }] : [])];
  try { process.kill(-child.pid, 'SIGKILL'); } catch {}
  process.stdout.write(frames.map(entry => JSON.stringify(entry) + '\\n').join(''), () => how === 'signal' ? process.kill(process.pid, 'SIGKILL') : process.exit(1));
});
child.on('exit', code => { if (!leaving) process.exit(code ?? 0); });
`, { mode: 0o700 });
    const before = (await t.runs()).length;
    t.edits.beforeCheckout = async () => { await writeFile(end, ends[(await t.runs()).length - before - 1] ?? ""); };
    await t.wake();
    await expect.poll(async () => {
      await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
      return (await t.drain()).slice(before).map(run => run.status);
    }, { timeout: 60_000 }).toEqual(["failed", "failed"]);
    return (await t.runs()).slice(before);
  }

  realProcessIt("the run's error names the end with its exit code or signal, and the server still tries once more by itself", async () => {
    const [first, second] = await ended("exit", "signal");
    expect(first).toMatchObject({ errorCode: "adapter_failed", error: ENDED(" with exit code 1"), resultJson: { agentProgramEnded: { exitCode: 1, signal: null, silent: true } } });
    expect(second).toMatchObject({ errorCode: "adapter_failed", error: ENDED(" on signal 9"), resultJson: { agentProgramEnded: { exitCode: null, signal: 9 } },
      nativeSessionId: first!.nativeSessionId, contextSnapshot: { nativeStatusRetry: { cause: "native_run_failed", sourceRunId: first!.id } } });
  }, 240_000);

  realProcessIt("a cause that the provider has named keeps the word", async () => {
    const [named] = await ended("named", "exit");
    expect(named).toMatchObject({ errorCode: "adapter_failed", resultJson: { providerFailure: { category: "overloaded" } } });
    expect(named!.error).not.toContain("ended in the middle of the turn");
    expect(named!.resultJson).not.toHaveProperty("agentProgramEnded");
  }, 240_000);
});
