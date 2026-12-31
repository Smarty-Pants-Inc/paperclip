// Stands in for the Pi proxy: one turn makes `total` Paperclip calls with the proxy's own call IDs, each after the
// last one's answer. At the end it repeats the first call, as a client does that lost an old answer.
// The stock fixture owns the session protocol.
import { spawn } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { createInterface } from 'node:readline';

const [total, log, server, ...args] = process.argv.slice(2);
const child = spawn(server, args, { stdio: ['pipe', 'pipe', 'inherit'] });
child.on('close', code => process.exit(code ?? 1));
const scope = '0123456789abcdef'.repeat(2);
let threadId, turnId;
const call = (id, number) => console.log(JSON.stringify({ id, method: 'item/tool/call', params: {
  threadId, turnId, callId: `pi2-${scope}-${String(number).padStart(16, '0')}`, tool: 'get_task_context', arguments: { number },
} }));
createInterface({ input: child.stdout }).on('line', line => {
  const frame = JSON.parse(line);
  threadId = frame.result?.thread?.id ?? threadId;
  console.log(line);
  if (frame.method === 'turn/started') { turnId = frame.params.turn.id; call('many-1', 1); }
});
createInterface({ input: process.stdin }).on('line', line => {
  const id = String(JSON.parse(line).id ?? '');
  if (!id.startsWith('many-')) { child.stdin.write(`${line}\n`); return; }
  appendFileSync(log, `${id} ${line.length} ${line.slice(0, 400)}\n`);
  const number = Number(id.slice(5));
  if (number < Number(total)) call(`many-${number + 1}`, number + 1);
  else if (number === Number(total)) call('many-again', 1);
}).on('close', () => child.stdin.end());
