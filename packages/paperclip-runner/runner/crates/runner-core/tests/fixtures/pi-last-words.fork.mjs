// Fork fixture: a Pi proxy stand-in that forwards the stock fake app-server and, once the turn has started, writes the bytes of
// a file on stderr and ends with exit code 1. The words come from a file so that no argument, and so no saved start setting,
// holds them.
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, writeSync } from 'node:fs';
import { createInterface } from 'node:readline';

const [wordsFile, server, ...args] = process.argv.slice(2);
const child = spawn(server, args, { stdio: ['pipe', 'pipe', 'ignore'] });
process.stdin.pipe(child.stdin);

let ended = false;
createInterface({ input: child.stdout }).on('line', (line) => {
  if (ended) return;
  let method;
  try {
    ({ method } = JSON.parse(line));
  } catch {
    return;
  }
  process.stdout.write(`${line}\n`);
  if (method !== 'turn/started' || !existsSync(wordsFile)) return;
  ended = true;
  child.kill('SIGKILL');
  const words = readFileSync(wordsFile);
  for (let sent = 0; sent < words.length; ) {
    try {
      sent += writeSync(2, words, sent);
    } catch (error) {
      if (error.code !== 'EAGAIN') throw error;
    }
  }
  process.stdout.end(() => process.exit(1));
});
