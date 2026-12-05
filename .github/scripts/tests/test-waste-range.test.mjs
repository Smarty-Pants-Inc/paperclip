import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const rangeScript = fileURLToPath(new URL('../../ci/fork-test-range.py', import.meta.url));

test('test waste range accepts an ancestor and rejects a rewritten push range', (t) => {
  const cwd = mkdtempSync(join(tmpdir(), 'test-waste-range-'));
  t.after(() => rmSync(cwd, { force: true, recursive: true }));
  const env = {
    ...process.env,
    GIT_AUTHOR_NAME: 'Range fixture',
    GIT_AUTHOR_EMAIL: 'ci@example.invalid',
    GIT_COMMITTER_NAME: 'Range fixture',
    GIT_COMMITTER_EMAIL: 'ci@example.invalid',
  };
  const git = (...args) => execFileSync('git', args, { cwd, env, encoding: 'utf8' }).trim();
  git('init', '-q');
  git('commit', '-qm', 'Common history', '--allow-empty');
  const common = git('rev-parse', 'HEAD');
  git('commit', '-qm', 'Previous branch tip', '--allow-empty');
  const previous = git('rev-parse', 'HEAD');
  git('switch', '-q', '--detach', common);
  git('commit', '-qm', 'Replacement branch tip', '--allow-empty');
  const candidate = git('rev-parse', 'HEAD');
  const resolve = (base) => spawnSync('python3', ['-I', '-B', rangeScript, '--base', base, '--upstream', common], {
    cwd, env, encoding: 'utf8',
  });

  const valid = resolve(common);
  assert.equal(valid.status, 0, valid.stderr);
  assert.equal(valid.stdout.trim(), common);
  const invalid = resolve(previous);
  assert.equal(invalid.status, 1, invalid.stderr);
  assert.equal(invalid.stdout, '');
  assert.match(invalid.stderr, /range base must be an ancestor/);
  assert.equal(git('rev-parse', 'HEAD'), candidate);
});
