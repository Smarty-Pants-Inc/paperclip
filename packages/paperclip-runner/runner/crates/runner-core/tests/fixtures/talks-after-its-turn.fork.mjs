// Fork fixture: a provider that goes on talking after its turn has ended. It forwards the stock fake app-server. From the end of
// a turn on it writes harmless notifications: about one each millisecond, until `talkMs` after a file named `go` appears in its
// folder, or with `talkMs` "forever" as many as its reader takes. With `then` it says one more thing when it sees that file:
// `turn/started`, a request, or it exits.
import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

const [folder, talkMs, then, server, ...args] = process.argv.slice(2);
const child = spawn(server, args, { stdio: ['pipe', 'pipe', 'inherit'] });
process.stdin.pipe(child.stdin);
process.stdin.on('end', () => process.exit(0));
child.on('exit', (code) => process.exit(code ?? 1));

const write = (frame) => process.stdout.write(`${JSON.stringify(frame)}\n`);
let threadId;
let written = 0;
const talk = () => write({ method: 'a/late/notification', params: { threadId, index: (written += 1) } });
let asked = false;
function nextRunCame() {
  if (asked || !existsSync(join(folder, 'go'))) return asked;
  asked = true;
  if (then === 'turn/started') write({ method: then, params: { threadId, turn: { id: 'another-turn' } } });
  if (then === 'request') write({ id: 'late-1', method: 'item/tool/requestUserInput', params: { threadId, questions: [] } });
  if (then === 'exit') process.exit(3);
  return asked;
}

function talkForever() {
  nextRunCame();
  while (talk()) {}
  process.stdout.once('drain', talkForever);
}

function talkOn() {
  const started = performance.now();
  let until = Infinity;
  const timer = setInterval(() => {
    if (nextRunCame() && until === Infinity) until = performance.now() + Number(talkMs);
    // A timer can be late on a busy machine: make up for it, so that the number of lines goes with the time.
    for (const due = performance.now() - started; written < due && performance.now() < until; ) talk();
    if (performance.now() >= until) clearInterval(timer);
  }, 1);
}

createInterface({ input: child.stdout }).on('line', (line) => {
  process.stdout.write(`${line}\n`);
  const { method, result } = JSON.parse(line);
  threadId ??= result?.thread?.id;
  if (written > 0 || method !== 'turn/completed') return;
  if (talkMs === 'forever') talkForever();
  else talkOn();
});
