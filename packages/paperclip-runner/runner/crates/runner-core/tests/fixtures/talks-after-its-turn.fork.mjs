// External provider fixture. Send the tail on a signal from the next run, never a timer.
// One finite burst exceeds both old 256-frame passes together. In the endless case
// the provider continues to write at pipe speed even after the diagnostic cap.
import { spawn } from 'node:child_process';
import { existsSync, watch, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

const [folder, mode, then, server, ...args] = process.argv.slice(2);
const child = spawn(server, args, { stdio: ['pipe', 'pipe', 'inherit'] });
process.stdin.pipe(child.stdin);
process.stdin.on('end', () => process.exit(0));
child.on('exit', code => process.exit(code ?? 1));

function tail({ threadId, turn }) {
  const params = { threadId, ...(mode === 'tagged' ? { turnId: turn.id } : {}) };
  const line = JSON.stringify({ method: 'a/late/notification', params }) + '\n';
  const write = frame => process.stdout.write(JSON.stringify(frame) + '\n');
  process.stdout.write(line.repeat(800));
  if (then === 'turn/started') write({ method: then, params: { threadId, turn: { id: 'another-turn' } } });
  if (then === 'request') write({ id: 'late-1', method: 'item/tool/requestUserInput', params: { threadId, questions: [] } });
  writeFileSync(join(folder, 'sent'), String(process.pid));
  if (then === 'exit') return process.stdout.end(() => process.exit(3));
  if (mode === 'tagged') {
    const send = () => {
      while (process.stdout.write(line)) {}
      process.stdout.once('drain', send);
    };
    send();
  }
}

let first = true;
let threadId;
createInterface({ input: child.stdout }).on('line', line => {
  const { method, params, result } = JSON.parse(line);
  threadId ??= result?.thread?.id;
  if (first && method === 'turn/completed') {
    first = false;
    const watcher = watch(folder, () => {
      if (!existsSync(join(folder, 'go'))) return;
      watcher.close();
      tail({ threadId, turn: params.turn });
    });
  }
  process.stdout.write(line + '\n');
});
