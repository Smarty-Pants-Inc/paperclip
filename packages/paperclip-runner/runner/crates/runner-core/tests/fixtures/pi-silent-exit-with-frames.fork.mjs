// Fork fixture: a Pi proxy stand-in that forwards the stock fake app-server,
// then, after the turn starts, writes a bounded-tail-overflowing burst of RPC
// frames carrying private message text and a final response with a known id,
// and exits 1 with an empty stderr.
import { spawn } from 'node:child_process';
import { closeSync } from 'node:fs';
import { createInterface } from 'node:readline';

// --close-stderr-first: close stderr at start, long before stdout ends, so the
// Runner sees the two ends in the opposite order from a plain exit.
const argv = process.argv.slice(2);
if (argv[0] === '--close-stderr-first') {
  argv.shift();
  closeSync(2);
}
const [server, ...args] = argv;
const child = spawn(server, args, { stdio: ['pipe', 'pipe', 'ignore'] });
process.stdin.pipe(child.stdin);

let leaving = false;
const writeFrame = (frame) => process.stdout.write(`${JSON.stringify(frame)}\n`);

function leaveSilently() {
  if (leaving) return;
  leaving = true;
  try {
    child.kill('SIGKILL');
  } catch {
    // The fixture is already exiting.
  }
  writeFrame({
    id: 'pi-frame-id-42',
    result: { text: 'SECRET_PI_RESULT_TEXT' },
  });
  process.stdout.end(() => process.exit(1));
}

const lines = createInterface({ input: child.stdout });
lines.on('line', (line) => {
  if (leaving) return;
  let frame;
  try {
    frame = JSON.parse(line);
  } catch {
    return;
  }
  if (frame.method === 'turn/started') {
    leaving = true;
    for (let index = 0; index < 40; index += 1) {
      writeFrame({
        method: 'warning',
        params: {
          code: 'fixture_warning',
          message: `SECRET_PI_FRAME_TEXT_${index}`,
        },
      });
    }
    process.stdout.write(`${line}\n`);
    leaving = false;
    leaveSilently();
    return;
  }
  process.stdout.write(`${line}\n`);
});
