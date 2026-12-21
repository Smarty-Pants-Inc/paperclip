#!/usr/bin/env node
// Deterministic Codex app-server provider for the "messages sent in a row" browser spec. The production runner and
// control plane run every step; only the model is scripted.
// - A real turn is held live: the agent keeps working, so a person can send while it runs.
// - While the file $STEER_PLACEMENT_DIR/hold-start exists, thread/start and thread/resume are answered only once it is
//   gone: the run is live (Stop shows) but its provider session is not up yet, so steering is briefly unavailable.
// - A steer is accepted after STEER_MS (the provider-side time a real steer takes).
// - Every step it takes is appended to $STEER_PLACEMENT_DIR/provider.log, which the spec waits on.
import { randomUUID } from 'node:crypto';
import { appendFileSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
if (process.argv.includes('--version')) { console.log('codex-cli 0.115.0 (steer-placement fixture)'); process.exit(0); }
const dir = process.env.STEER_PLACEMENT_DIR ?? process.argv[process.argv.indexOf('--control-dir') + 1];
const STEER_MS = Number(process.env.STEER_MS ?? 400);
const note = (text) => appendFileSync(join(dir, 'provider.log'), `${text}\n`);
let threadId = `steer-${randomUUID()}`;
let turnId;
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
function answerStart(id, params) {
  const reply = () => send({ id, result: { model: params?.model ?? 'steer-fixture', modelProvider: 'fixture', thread: { id: threadId, sessionId: threadId } } });
  if (!existsSync(join(dir, 'hold-start'))) { note('thread/start answered'); reply(); return; }
  note('thread/start held');
  const timer = setInterval(() => {
    if (existsSync(join(dir, 'hold-start'))) return;
    clearInterval(timer);
    note('thread/start answered');
    reply();
  }, 25);
}
createInterface({ input: process.stdin }).on('line', (line) => {
  const message = JSON.parse(line);
  if (!message.method) return;
  const { id, method } = message;
  if (method === 'initialize') send({ id, result: { user: { sessionId: threadId } } });
  else if (method === 'thread/start' || method === 'thread/resume') {
    if (method === 'thread/resume' && message.params?.threadId) threadId = message.params.threadId;
    answerStart(id, message.params);
  } else if (method === 'thread/read') send({ id, result: { thread: { id: threadId, turns: [] } } });
  else if (method === 'turn/start') {
    const hello = JSON.stringify(message.params?.input ?? '').includes('Respond only with hello');
    turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: 'inProgress' } } });
    send({ method: 'turn/started', params: { threadId, turn: { id: turnId, status: 'inProgress' } } });
    setTimeout(() => {
      if (hello) {
        note('hello probe answered');
        send({ method: 'item/completed', params: { threadId, turnId, item: { id: `answer-${turnId}`, type: 'agentMessage', phase: 'final_answer', text: 'hello' } } });
        send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'completed' } } });
        return;
      }
      note('turn/start held');
      const item = `progress-${turnId}`;
      const text = 'Working through the launch checklist now.';
      send({ method: 'item/started', params: { threadId, turnId, item: { id: item, type: 'agentMessage', phase: 'commentary', text: '' } } });
      send({ method: 'item/agentMessage/delta', params: { threadId, turnId, itemId: item, delta: text } });
      send({ method: 'item/completed', params: { threadId, turnId, item: { id: item, type: 'agentMessage', phase: 'commentary', text } } });
    }, 50);
  } else if (method === 'turn/steer') {
    note('turn/steer received');
    setTimeout(() => {
      send({ id, result: { accepted: true } });
      note('turn/steer accepted');
      const item = `steered-${randomUUID()}`;
      for (const step of ['item/started', 'item/completed']) send({ method: step, params: { threadId, turnId, item: { id: item, type: 'userMessage', content: [] } } });
    }, STEER_MS);
  } else if (method === 'turn/interrupt') {
    send({ id, result: {} });
    send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'interrupted' } } });
  } else if (id != null) send({ id, result: {} });
});
