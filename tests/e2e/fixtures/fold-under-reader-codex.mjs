#!/usr/bin/env node
// Deterministic Codex app-server provider for the "work rows stay under a reader" browser spec.
// The production runner and control plane run every step; only the model is scripted.
// A prompt containing FOLD-UNDER-READER streams STAGES rounds of commentary paragraphs, each followed
// by a shell command, then a final answer that arrives whole and completes FINAL_MS later.
import { randomUUID } from 'node:crypto';
import { createInterface } from 'node:readline';
if (process.argv.includes('--version')) { console.log('codex-cli 0.115.0 (fold-under-reader fixture)'); process.exit(0); }
const env = (name, fallback) => Number(process.env[name] ?? fallback);
const STAGES = env('FOLD_STAGES', 3), PARAS = env('FOLD_PARAS', 3), PARA_MS = env('FOLD_PARA_MS', 400);
const TOOL_MS = env('FOLD_TOOL_MS', 3500), FINAL_MS = env('FOLD_FINAL_MS', 4000);
let threadId = `fold-${randomUUID()}`;
let turnId;
let scripted = false;
let hello = false;
let steers = [];
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const tag = (text) => text.match(/FOLD-UNDER-READER ([A-Za-z0-9]+)/)?.[1] ?? 'x';
const paragraph = (label, stage, index) => `Working note ${label} ${stage}.${index}: checking the next part of the build and reading the output of the earlier step before deciding what to change. This sentence keeps the paragraph at about three lines on a desktop and more on a phone, so the thread is tall enough to scroll.`;
let label = 'x';
async function commentary(stage) {
  const id = `note-${turnId}-${stage}`;
  send({ method: 'item/started', params: { threadId, turnId, item: { id, type: 'agentMessage', phase: 'commentary', text: '' } } });
  let text = '';
  for (let index = 1; index <= PARAS; index += 1) {
    const delta = `${index === 1 ? '' : '\n\n'}${paragraph(label, stage, index)}`;
    text += delta;
    send({ method: 'item/agentMessage/delta', params: { threadId, turnId, itemId: id, delta } });
    await sleep(PARA_MS);
  }
  send({ method: 'item/completed', params: { threadId, turnId, item: { id, type: 'agentMessage', phase: 'commentary', text } } });
}
async function command(stage) {
  const id = `cmd-${turnId}-${stage}`;
  const item = { id, type: 'commandExecution', command: `sleep 1; seq 1 12 # stage ${stage}`, cwd: process.cwd(), status: 'inProgress' };
  send({ method: 'item/started', params: { threadId, turnId, item } });
  await sleep(TOOL_MS);
  send({ method: 'item/completed', params: { threadId, turnId, item: { ...item, status: 'completed', aggregatedOutput: '1\n2\n3\n', exitCode: 0, durationMs: TOOL_MS } } });
}
async function execute() {
  if (hello || !scripted) {
    const text = hello ? 'hello' : 'OK';
    send({ method: 'item/completed', params: { threadId, turnId, item: { id: `answer-${turnId}`, type: 'agentMessage', phase: 'final_answer', text } } });
    send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'completed' } } });
    return;
  }
  for (let stage = 1; stage <= STAGES; stage += 1) {
    await commentary(stage); await command(stage);
    // A message steered into this turn gets its own short answer at the next step, as a real agent's would.
    while (steers.length) {
      const id = `steer-${turnId}-${steers.length}-${stage}`;
      steers.shift();
      send({ method: 'item/completed', params: { threadId, turnId, item: { id, type: 'agentMessage', phase: 'commentary', text: `Steered answer ${label}: two plus two is four, and the earlier work continues.` } } });
    }
  }
  const text = [1, 2, 3].map((index) => `Final answer paragraph ${index}: the work is done and the checks passed.`).join('\n\n');
  send({ method: 'item/completed', params: { threadId, turnId, item: { id: `answer-${turnId}`, type: 'agentMessage', phase: 'final_answer', text } } });
  await sleep(FINAL_MS);
  send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'completed' } } });
}
createInterface({ input: process.stdin }).on('line', (line) => {
  const message = JSON.parse(line);
  if (!message.method) return;
  const { id, method } = message;
  if (method === 'initialize') send({ id, result: { user: { sessionId: threadId } } });
  else if (method === 'thread/start' || method === 'thread/resume') {
    if (method === 'thread/resume' && message.params?.threadId) threadId = message.params.threadId;
    send({ id, result: { model: message.params?.model ?? 'fold-fixture', modelProvider: 'fixture', thread: { id: threadId, sessionId: threadId } } });
  } else if (method === 'thread/read') send({ id, result: { thread: { id: threadId, turns: [] } } });
  else if (method === 'turn/start') {
    const input = JSON.stringify(message.params?.input ?? '');
    hello = input.includes('Respond only with hello. Do not use tools or inspect files.');
    scripted = input.includes('FOLD-UNDER-READER');
    if (scripted) label = tag(input);
    turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: 'inProgress' } } });
    send({ method: 'turn/started', params: { threadId, turn: { id: turnId, status: 'inProgress' } } });
    setTimeout(() => void execute().catch((error) => {
      process.stderr.write(`fold fixture: ${error.message}\n`);
      send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'failed', error: { message: error.message } } } });
    }), 50);
  } else if (method === 'turn/steer') { steers.push(JSON.stringify(message.params ?? '')); send({ id, result: { turnId } }); }
  else if (id != null) send({ id, result: {} });
});
