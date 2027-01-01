// Stands in for the Pi proxy: one turn makes the Paperclip calls of a plan, a JSON list of call IDs, each after the
// last one's answer. After an ID with a + before it, the next call does not wait. An ID that comes again is a retry of
// a client that lost the answer. A new process on the same log goes on where the last one stopped. The stock fixture
// owns the session protocol.
import { spawn } from 'node:child_process';
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';

const [planFile, log, server, ...args] = process.argv.slice(2);
const plan = JSON.parse(readFileSync(planFile, 'utf8'));
const turnFile = `${log}.turn`;
const child = spawn(server, args, { stdio: ['pipe', 'pipe', 'inherit'] });
child.on('close', code => process.exit(code ?? 1));
let next = existsSync(log) ? readFileSync(log, 'utf8').split('\n').length - 1 : 0;
let threadId, turnId;
const call = () => {
  if (next === plan.length) return;
  const callId = plan[next].replace('+', '');
  console.log(JSON.stringify({ id: `many-${next}`, method: 'item/tool/call', params: {
    threadId, turnId, callId, tool: 'get_task_context', arguments: { id: callId },
  } }));
  next += 1;
  if (plan[next - 1].startsWith('+')) call();
};
createInterface({ input: child.stdout }).on('line', line => {
  const frame = JSON.parse(line);
  threadId = frame.result?.thread?.id ?? threadId;
  console.log(line);
  if (frame.method === 'turn/started') {
    turnId = frame.params.turn.id;
    writeFileSync(turnFile, turnId);
    call();
  } else if (!turnId && next > 0 && frame.result?.thread && existsSync(turnFile)) {
    turnId = readFileSync(turnFile, 'utf8');
    call();
  }
});
createInterface({ input: process.stdin }).on('line', line => {
  const id = String(JSON.parse(line).id ?? '');
  if (!id.startsWith('many-')) { child.stdin.write(`${line}\n`); return; }
  appendFileSync(log, `${id} ${line.length} ${line.slice(0, 400)}\n`);
  if (!plan[id.slice(5)].startsWith('+')) call();
}).on('close', () => child.stdin.end());
