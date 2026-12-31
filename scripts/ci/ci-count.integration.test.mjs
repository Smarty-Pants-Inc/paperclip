import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const count = fileURLToPath(new URL('./ci-count.mjs', import.meta.url));
const job = 'fork journeys (own server)';
const native = job + ' / e2e native';
const configs = ['pinned-navigation', 'steer-placement', 'chat-messages-in-a-row', 'reasoning-display']
  .map(name => `playwright-${name}.config.ts`);
const ended = (name, code = 0) => `ci-count: ${name} ended with ${code}\n`;
const green = configs.map(name => ended(name)).join('');
const title = '[chromium] › tests/e2e/pinned-navigation.journey.ts › a pin survives a reload';
const red = `  1) ${title}

    Error: pin not visible

  1 failed
##[error]${configs[0]} failed: exit 1
` + ended(configs[0], 1);

// Only GitHub stands in. The count reads a real checkout, fetches the jobs and their logs, and writes its verdict.
function run(jobs, env = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'ci-count-'));
  const out = join(dir, 'result.json');
  const known = join(dir, 'known.json');
  writeFileSync(known, JSON.stringify({ standing: [{ title, error: 'Error: pin not visible' }] }));
  writeFileSync(join(dir, 'gh'), `#!/usr/bin/env node
const jobs = JSON.parse(process.env.JOBS);
const path = process.argv.find(arg => arg.startsWith('repos/'));
if (path.includes('/jobs?')) jobs.forEach(({ name, conclusion }, id) => console.log(JSON.stringify({ id, name, conclusion })));
else if (path.endsWith('/logs')) process.stdout.write(jobs[path.split('/').at(-2)].log);
else if (path.endsWith('/runs/42')) console.log('abcd1234');
else throw new Error(path);
`, { mode: 0o755 });
  const stdout = execFileSync(process.execPath, [count, '--run', '42', '--repo', 'example/project', '--base', 'abcd1234', '--known', known, '--out', out], {
    encoding: 'utf8', env: { PATH: dir + delimiter + process.env.PATH, JOBS: JSON.stringify(jobs), ...env },
  });
  const result = JSON.parse(readFileSync(out, 'utf8'));
  assert.ok(stdout.includes(result.line));
  return result;
}

test('a skipped own-server job is not a result', () => {
  assert.equal(run([{ name: job, conclusion: 'skipped' }]).state, 'pending');
});

test('a full run missing the own-server job is not green', () => {
  assert.equal(run([{ name: 'suite / Full-suite plan', conclusion: 'success' }]).state, 'pending');
});

test('a known red cannot cover a config that failed to start', () => {
  const log = red + `##[error]${configs[1]} failed: missing binary\n` + ended(configs[1], 1) + configs.slice(2).map(name => ended(name)).join('');
  const result = run([{ name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
  assert.match(result.own[0].error, /missing binary/);
});

test('a failed start with no exit line still counts against the run', () => {
  const log = red + `##[error]${configs[1]} failed: missing binary\n` + configs.slice(2).map(name => ended(name)).join('');
  const result = run([{ name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'failure');
});

test('a known red cannot cover a script cut short before the remaining configs', () => {
  const result = run([{ name: 'suite / ' + native, conclusion: 'failure', log: red + '##[error]Process completed with exit code 137.\n' }]);
  assert.equal(result.standing, 1);
  assert.notEqual(result.state, 'success');
});

test('all four configs finished, with only a known red', () => {
  const log = red + configs.slice(1).map(name => ended(name)).join('');
  const result = run([{ name: native, conclusion: 'failure', log }]);
  assert.equal(result.standing, 1);
  assert.equal(result.state, 'success');
});

test('a green called suite can skip test selection', () => {
  assert.equal(run([{ name: 'suite / ' + native, conclusion: 'success', log: green },
    { name: 'suite / Select Vitest files', conclusion: 'skipped' }]).state, 'success');
});

test('even a green job needs a result for each distinct config', () => {
  const log = green.replace(configs[1], configs[0]);
  assert.notEqual(run([{ name: native, conclusion: 'success', log }]).state, 'success');
});

test('no journeys are required when the full suite was not due', () => {
  assert.equal(run([{ name: job, conclusion: 'skipped' }], { FULL_CI: 'false' }).state, 'success');
  assert.equal(run([{ name: 'Is a run due', conclusion: 'success' }, { name: 'suite', conclusion: 'skipped' }]).state, 'success');
});
