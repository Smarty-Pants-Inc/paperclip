import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

// The supervisor owns and reaps the family. Closing the pipe asks for graceful stop;
// even loss of the controller closes it. Never signal a numeric pid from JS.
export function launch(command: string[], cwd: string, log: string, env: NodeJS.ProcessEnv, grace = 5) {
  const fd = fs.openSync(log, 'a', 0o600);
  const child = spawn('python3', ['-I', path.join(import.meta.dirname, 'family.py'), String(grace), ...command],
    { cwd, env, detached: true, stdio: ['pipe', fd, fd] });
  fs.closeSync(fd);
  child.stdin!.on('error', () => {}); // already closed; the close status decides
  let error: Error | undefined;
  const done = new Promise<number>(resolve => {
    child.once('error', e => { error = e; });
    child.once('close', code => {
      if (error || code === null) console.error(error?.message ?? `lost supervisor for ${log}; descendants may still run`);
      resolve(error ? 1 : code ?? 1);
    });
  });
  return { done, stop: () => child.stdin!.end() };
}
