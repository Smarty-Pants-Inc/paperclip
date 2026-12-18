import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('../resolve-stale-lockfile.mjs', import.meta.url));

// Black box: the helper runs as the macOS runtime workflow runs it (`node .github/scripts/resolve-stale-lockfile.mjs`),
// in a real git checkout, against the real pnpm on PATH. Nothing is replaced.
test('a non-stale pnpm failure puts only pnpm error codes and the exit status in the error text', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'resolve-stale-lockfile-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  assert.equal(spawnSync('git', ['init', '-q'], { cwd: dir }).status, 0);
  writeFileSync(
    join(dir, 'package.json'),
    `${JSON.stringify({ name: 'probe', version: '1.0.0', private: true, dependencies: { 'left-pad': '1.3.0' } })}\n`,
  );

  // No pnpm-lock.yaml: the offline frozen check fails with ERR_PNPM_NO_LOCKFILE, which is not a stale lockfile.
  const result = spawnSync(process.execPath, [script], { cwd: dir, encoding: 'utf8' });

  assert.equal(result.status, 1, result.stderr);
  // Node prints the uncaught error's message, then its stack. The message names pnpm's error code and exit status,
  // and none of pnpm's own output follows it.
  assert.match(
    result.stderr,
    /\nError: Offline frozen-lockfile check failed with non-stale error \(exit 1\): ERR_PNPM_NO_LOCKFILE\n {4}at /,
  );
});
