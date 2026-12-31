// Fork fixture: a provider whose commands report while they run, over the app-server protocol, without network, model or
// credentials. Usage: node tool-progress.fork.mjs <folder>. The folder's plan.json describes the first turn:
//   tools  [{ id, count, startMs, output }]: `count` reports, one every 100 ms, the first after startMs. `output` says what each
//          report carries: "grows" (all output so far, the first one empty), "same" (never changes), "window" (only the last lines,
//          so it does not begin with the report before), or "pieces" (only the next piece, as a sub-agent's command reports)
//   text   kinds of text ("reasoning", "agentMessage"): a piece of each goes out right after every report of the first tool
//   end    "completed", "failed" (the turn fails while the commands run), or "exit" (this process ends while they run).
//          Without it the commands say nothing more after their reports, and run until the turn is interrupted.
// Everything it reports is first written to reports.jsonl: { at, id, output }, or { at, text, kind }.
import { appendFileSync, existsSync, readFileSync, watch, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

const folder = process.argv[2];
const plan = JSON.parse(readFileSync(join(folder, 'plan.json'), 'utf8'));
const statePath = join(folder, 'provider.json');
const turns = existsSync(statePath) ? JSON.parse(readFileSync(statePath, 'utf8')) : {};
for (const turn of Object.keys(turns)) if (turns[turn] === 'inProgress') turns[turn] = 'interrupted';
const save = () => writeFileSync(statePath, JSON.stringify(turns));
save();

const THREAD = 'progress-thread';
const CHILD = 'progress-child';
process.stdout.on('error', () => process.exit(0));
const send = (...frames) => process.stdout.write(frames.map((frame) => `${JSON.stringify(frame)}\n`).join(''));
const report = (entry) => appendFileSync(join(folder, 'reports.jsonl'), `${JSON.stringify({ at: Date.now(), ...entry })}\n`);
const line = (n) => `line ${String(n).padStart(4, '0')} of the running command\n`;
const lines = (from, to) => Array.from({ length: Math.max(0, to - from) }, (_, i) => line(from + i)).join('');

let timers = [];
let turn;
const item = (method, tool, fields) => send({ method, params: { threadId: THREAD, turnId: turn, itemId: tool.id,
  item: tool.output === 'edit' ? { id: tool.id, type: 'fileChange', changes: [], status: fields.status }
    : { id: tool.id, type: 'commandExecution', command: 'make check', tool: 'bash', ...fields } } });

function output(tool, n) {
  if (tool.samples) return tool.samples[n];
  if (tool.output === 'grows') return lines(0, n);
  if (tool.output === 'same') return line(0);
  if (tool.output === 'window') return lines(n, n + 5);
  return n % 3 ? 'the same piece\n' : line(n);
}

function tick(tool) {
  const text = output(tool, tool.sent);
  report({ id: tool.id, output: text });
  if (tool.output === 'pieces') {
    send({ method: 'item/commandExecution/outputDelta', params: { threadId: CHILD, turnId: 'child-turn', itemId: tool.id, delta: text } });
  } else item('item/updated', tool, { status: 'inProgress', aggregatedOutput: text, ...tool.facts?.[tool.sent] });
  if (plan.text && tool === plan.tools[0]) {
    for (const kind of plan.text) {
      const method = kind === 'reasoning' ? 'item/reasoning/summaryTextDelta' : 'item/agentMessage/delta';
      const delta = `${kind} ${tool.sent} `;
      report({ kind, text: delta });
      send({ method, params: { threadId: THREAD, turnId: turn, itemId: `text-${kind}`, delta, summaryIndex: 0 } });
    }
  }
  tool.sent += 1;
}

function complete(tool) {
  const text = tool.output === 'pieces' ? 'all pieces\n' : output(tool, tool.sent - 1);
  if (tool.output === 'pieces') {
    send({ method: 'item/completed', params: { threadId: CHILD, turnId: 'child-turn', itemId: tool.id,
      item: { id: tool.id, type: 'commandExecution', command: 'make check', status: 'completed', aggregatedOutput: text, exitCode: 0 } } });
  } else item('item/completed', tool, {
    status: plan.commandStatus ?? 'completed', aggregatedOutput: text, exitCode: plan.commandStatus === 'failed' ? 2 : 0,
  });
}

function end(status) {
  for (const timer of timers) clearInterval(timer);
  timers = [];
  turns[turn] = status;
  save();
  send({ method: 'turn/completed', params: { threadId: THREAD, turn: { id: turn, status,
    ...(status === 'failed' ? { error: { message: 'The model failed while a command ran.' } } : {}) } } });
}

function run() {
  // Put one progress deadline inside a join window. These times are provider input, not test waits.
  if (plan.join) {
    const tool = plan.tools[0];
    tool.sent = 0;
    tick(tool);
    tick(tool);
    const delta = (text) => send({ method: plan.join, params: { threadId: THREAD, turnId: turn, itemId: 'text', delta: text, summaryIndex: 0 } });
    timers.push(setTimeout(() => { delta('A'); delta('B'); }, 300),
      setTimeout(() => { delta('C'); complete(tool); end('completed'); }, 720));
    return;
  }
  let open = plan.tools.length;
  if (plan.tools.some((tool) => tool.output === 'pieces')) {
    send({ method: 'item/completed', params: { threadId: THREAD, turnId: turn, item: { id: 'spawn', type: 'collabAgentToolCall',
      tool: 'spawnAgent', status: 'completed', senderThreadId: THREAD, receiverThreadIds: [CHILD] } } });
  }
  for (const tool of plan.tools) {
    tool.sent = 0;
    setTimeout(() => {
      if (tool.output !== 'pieces') item('item/started', tool, { status: 'inProgress', aggregatedOutput: '' });
      const timer = setInterval(() => {
        if (tool.sent >= tool.count) {
          clearInterval(timer);
          if (plan.wakeFence) {
            // One more provider frame, between the progress deadline and the fallback transport poll.
            timers.push(setTimeout(() => send({ method: 'item/agentMessage/delta',
              params: { threadId: THREAD, turnId: turn, itemId: 'fence', delta: 'after deadline' } }), 70));
          }
          if (plan.reportAge) {
            const last = Date.now();
            // Make the outage straddle the first publication deadline, without giving the
            // transport time to abandon the handshake and do another maintenance pass.
            for (const age of [800, 2400]) {
              timers.push(setTimeout(() => writeFileSync(join(folder, 'age.json'), JSON.stringify({ elapsed: Date.now() - last })), age));
            }
          }
          if (!plan.end) return;
          if (plan.end === 'exit') process.exit(7);
          if (plan.end === 'completed') complete(tool);
          if (--open === 0) end(plan.end);
        } else tick(tool);
      }, 100);
      timers.push(timer);
    }, tool.startMs ?? 0);
  }
}

const thread = (withTurns) => ({ id: THREAD, sessionId: 'progress-session',
  status: { type: Object.values(turns).includes('inProgress') ? 'active' : 'idle' },
  ...(withTurns ? { turns: Object.entries(turns).map(([id, status]) => ({ id, status })) } : {}) });

// The Runner owns stdin. In particular SIGKILL must not leave a fixture with live timers.
createInterface({ input: process.stdin }).on('close', () => process.exit(0)).on('line', (text) => {
  const { id, method, params = {} } = JSON.parse(text);
  if (!method || id === undefined) return;
  if (method === 'initialize') send({ id, result: { user: { sessionId: 'progress-session' } } });
  else if (['thread/start', 'thread/resume', 'thread/read'].includes(method)) {
    send({ id, result: { model: params.model ?? 'fixture', modelProvider: 'fixture', thread: thread(params.includeTurns) } });
  } else if (method === 'thread/turns/list') {
    send({ id, result: { data: Object.entries(turns).reverse().map(([turnId, status]) => ({ id: turnId, status, items: [], itemsView: 'notLoaded' })),
      nextCursor: null } });
  } else if (method === 'turn/start') {
    turn = `progress-turn-${Object.keys(turns).length + 1}`;
    turns[turn] = 'inProgress';
    save();
    send({ id, result: { turn: { id: turn, status: 'inProgress' } } },
      { method: 'turn/started', params: { threadId: THREAD, turn: { id: turn, status: 'inProgress' } } });
    if (turn === 'progress-turn-1') run();
    else end('completed');
  } else if (method === 'turn/steer' && plan.fullBatch) {
    // Buffer one whole poll *before* replying. Only the last two deltas can join.
    const delta = (itemId, text) => ({ method: 'item/agentMessage/delta', params: {
      threadId: THREAD, turnId: turn, itemId, delta: text,
    } });
    const gate = watch(folder, (_, name) => {
      if (name !== 'continue') return;
      gate.close();
      send(delta('tail', 'C'));
      complete(plan.tools[0]);
      end('completed');
    });
    send(...Array.from({ length: 126 }, (_, i) => delta('item-' + i, 'x')),
      delta('tail', 'A'), delta('tail', 'B'), { id, result: { turnId: turn } });
  } else if (method === 'thread/goal/get' && !turn && plan.goal) {
    send({ id, result: { goal: null } });
  } else if (method === 'turn/steer' || (method === 'thread/goal/get' && plan.goal)) {
    // No reply. One more report tests what even the base can read during the call.
    tick(plan.tools[0]);
    timers.push(setTimeout(() => writeFileSync(join(folder, 'blocked.json'), JSON.stringify({ method })), 1500));
  } else if (method === 'turn/interrupt') {
    send({ id, result: {} });
    end('interrupted');
  } else send({ id, error: { code: -32601, message: 'fixture: unsupported method' } });
});
