// Fork fixture: a provider that speaks the app-server protocol over stdio, without network, model or credentials.
// Usage: node late-accounting.fork.mjs <state file> [finish] [late] [hold] [compacts] [foreign] [gate] [mute]. The words describe the first turn:
//   finish   it reports its result through paperclip_finish before it ends
//   late     usage reports keep coming after its turn/completed: 300 at once, then one every 5 ms for 300 ms
//   hold     it never ends while this process lives; the next process finds it interrupted
//   compacts it compacts its context twice and tells each of them three times, once more after the next message
//   foreign  right after its turn/completed another turn starts that nobody asked for
//   gate     it ends only once the file "<state file>.go" is there
//   mute     the second process never answers thread/resume
// Every later turn reports a result and ends without late reports.
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';

const [statePath, ...words] = process.argv.slice(2);
const first = new Set(words);
let state;
try {
  state = JSON.parse(readFileSync(statePath, 'utf8'));
} catch (error) {
  if (error.code !== 'ENOENT') throw error;
  state = { processes: 0, resumed: 0, turns: {} };
}
state.processes += 1;
for (const turn of Object.keys(state.turns)) {
  if (state.turns[turn] === 'inProgress') state.turns[turn] = 'interrupted';
}
const save = () => writeFileSync(statePath, JSON.stringify(state));
save();

const THREAD = 'late-thread';
const send = (...frames) =>
  process.stdout.write(frames.map((frame) => `${JSON.stringify(frame)}\n`).join(''));
process.stdout.on('error', () => process.exit(0));
const inFirst = (turn, word) => turn === 'late-turn-1' && first.has(word);
let outputTokens = 10;
const usage = (turnId) => ({
  method: 'thread/tokenUsage/updated',
  params: {
    threadId: THREAD,
    turnId,
    tokenUsage: { total: { inputTokens: 100, outputTokens: (outputTokens += 1) } },
  },
});

const compacted = (turnId, compactionId) => ({
  method: 'thread/compacted',
  params: { threadId: THREAD, turnId, trigger: 'automatic', compactionId, preTokens: 100 },
});

function end(turn) {
  // Anthropic names a compaction by a message, OpenAI by an id of its own.
  const compactions = inFirst(turn, 'compacts') ? [compacted(turn, 'msg_earlier'), compacted(turn, 'cmp_own')] : [];
  send(...compactions, ...compactions);
  send(
    {
      method: 'item/completed',
      params: {
        threadId: THREAD,
        turnId: turn,
        item: { id: `message-${turn}`, type: 'agentMessage', text: `Answer of ${turn}.` },
      },
    },
    ...compactions,
    usage(turn),
  );
  if (inFirst(turn, 'hold')) return;
  if (!inFirst(turn, 'gate')) return complete(turn);
  const gate = setInterval(() => {
    if (!existsSync(`${statePath}.go`)) return;
    clearInterval(gate);
    complete(turn);
  }, 5);
}

function complete(turn) {
  state.turns[turn] = 'completed';
  save();
  const frames = [
    { method: 'turn/completed', params: { threadId: THREAD, turn: { id: turn, status: 'completed' } } },
  ];
  if (inFirst(turn, 'foreign')) {
    frames.push({ method: 'turn/started', params: { threadId: THREAD, turn: { id: 'foreign-turn' } } });
  }
  if (inFirst(turn, 'late')) {
    // More in one write than the Runner takes for an ended turn, so a busy host cannot make a quiet gap of its own.
    for (let index = 0; index < 300; index += 1) frames.push(usage(turn));
    const until = Date.now() + 300;
    const timer = setInterval(() => {
      send(usage(turn));
      if (Date.now() >= until) clearInterval(timer);
    }, 5);
  }
  send(...frames);
}

const calls = new Map();
function finish(turn) {
  calls.set(`finish-${turn}`, turn);
  send({
    id: `finish-${turn}`,
    method: 'item/tool/call',
    params: {
      threadId: THREAD,
      turnId: turn,
      callId: `finish-${turn}`,
      tool: 'paperclip_finish',
      arguments: {
        reportedWorkDisposition: 'done',
        summary: `Result of ${turn}.`,
        completionClaim: {
          contractRevision: '1',
          objectiveSatisfied: true,
          criteria: [{ criterionId: 'checks', status: 'satisfied', evidenceRefs: [] }],
          remainingWork: [],
        },
        evidence: [],
        verification: [],
        attentionRequests: [],
        artifacts: [],
      },
    },
  });
}

const thread = (withTurns) => ({
  id: THREAD,
  sessionId: 'late-session',
  status: { type: Object.values(state.turns).includes('inProgress') ? 'active' : 'idle' },
  ...(withTurns
    ? { turns: Object.entries(state.turns).map(([id, status]) => ({ id, status })) }
    : {}),
});

createInterface({ input: process.stdin }).on('line', (line) => {
  const { id, method, params = {}, result, error } = JSON.parse(line);
  if (!method) {
    const turn = calls.get(String(id));
    calls.delete(String(id));
    if (turn && !error && result?.success === true) end(turn);
    return;
  }
  if (id === undefined) return;
  if (method === 'initialize') {
    send({ id, result: { user: { sessionId: 'late-session' } } });
  } else if (['thread/start', 'thread/resume', 'thread/read'].includes(method)) {
    if (method === 'thread/resume' && state.processes === 2 && first.has('mute')) return;
    if (method === 'thread/resume') {
      state.resumed += 1;
      save();
    }
    send({
      id,
      result: { model: params.model ?? 'fixture', modelProvider: 'fixture', thread: thread(params.includeTurns) },
    });
  } else if (method === 'thread/turns/list') {
    const turns = Object.entries(state.turns).map(([turnId, status]) => ({
      id: turnId,
      status,
      items: [],
      itemsView: 'notLoaded',
    }));
    if (params.sortDirection === 'desc') turns.reverse();
    send({ id, result: { data: turns, nextCursor: null } });
  } else if (method === 'turn/start') {
    const turn = `late-turn-${Object.keys(state.turns).length + 1}`;
    state.turns[turn] = 'inProgress';
    save();
    send(
      { id, result: { turn: { id: turn, status: 'inProgress' } } },
      { method: 'turn/started', params: { threadId: THREAD, turn: { id: turn, status: 'inProgress' } } },
    );
    if (turn !== 'late-turn-1' || first.has('finish')) finish(turn);
    else end(turn);
  } else {
    send({ id, error: { code: -32601, message: 'fixture: unsupported method' } });
  }
});
