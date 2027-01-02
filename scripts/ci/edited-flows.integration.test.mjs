import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { judge } from './ci-count.mjs';

// A made-up repository with real Git, as the first job of Fix-line CI sees it: the merge of a pull request, and its base
// beside it. The choice, the run of the chosen flows and the count are the real programs. Only Playwright stands in.
const scripts = dirname(dirname(fileURLToPath(import.meta.url)));
const dir = mkdtempSync(join(tmpdir(), 'edited-flows-'));
test.after(() => rmSync(dir, { recursive: true, force: true }));
const origin = join(dir, 'example/project.git'), work = join(dir, 'work');
const git = (cwd, ...args) => execFileSync('git', ['-C', cwd, '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', ...args], { encoding: 'utf8' }).trim();
const put = (root, files) => {
  for (const [name, text] of Object.entries(files)) {
    if (text === null) { rmSync(join(root, name)); continue; }
    mkdirSync(dirname(join(root, name)), { recursive: true });
    writeFileSync(join(root, name), typeof text === 'string' ? text : JSON.stringify(text, null, 2));
  }
};
const flow = (name, more = {}) => ({ config: `playwright-${name}.config.ts`, mode: 'strict', ...more });
const LIST = 'tests/e2e/native-configs.json';
const config = (match, before = '') => `import base from "./playwright.config";\n${before}export default defineConfig({\n  ...base,\n  testMatch: ${JSON.stringify(match)},\n});\n`;
const entries = [flow('marked', { journeys: true }), flow('near', { seconds: 100 }), flow('glob', { seconds: 300 }), flow('plugin', { seconds: 20 }),
  flow('known', { mode: 'report', reason: 'a case of it is red on the line' }), flow('long', { seconds: [600, 500] })];
const list = configs => ({ version: 1, configs });
const shared = 'export default defineConfig({\n  testIgnore: ["near.spec.ts"],\n  workers: 1,\n});\n';
const before = {
  [LIST]: list(entries),
  'tests/e2e/playwright.config.ts': shared,
  'tests/e2e/playwright-marked.config.ts': config('marked.journey.ts'),
  'tests/e2e/playwright-near.config.ts': config('near.spec.ts'),
  'tests/e2e/playwright-glob.config.ts': config('glob-*.journey.ts').replace('});', '  testIgnore: ["glob-other.journey.ts"],\n});'),
  'tests/e2e/playwright-plugin.config.ts': config(['plugin.journey.ts'], 'const command = path.resolve(import.meta.dirname, "fixtures/bin/agent");\n'),
  'tests/e2e/playwright-known.config.ts': config('known*.journey.ts'),
  'tests/e2e/playwright-long.config.ts': config('long.journey.ts'),
  'tests/e2e/marked.journey.ts': 'import { open } from "./pages.shared";\n',
  'tests/e2e/near.spec.ts': '// Listed in native-configs.json.\nimport { open } from "./pages.shared";\nimport { app } from "../../server/src/app.js";\n',
  'tests/e2e/pages.shared.ts': 'export * from "../helpers/people.js";\n',
  'tests/helpers/people.ts': 'export const ann = "Ann Archer";\n',
  'tests/e2e/glob-one.journey.ts': '// like near.spec.ts\n',
  'tests/e2e/glob-other.journey.ts': '',
  'tests/e2e/plugin.journey.ts': 'const packageName = path.resolve("tests/e2e/fixtures/plugin");\n',
  'tests/e2e/fixtures/plugin/worker.js': '',
  'tests/e2e/fixtures/bin/agent': '#!/bin/sh\n',
  'tests/e2e/known.journey.ts': 'import "../helpers/known";\n',
  'tests/helpers/known.ts': '',
  'tests/e2e/long.journey.ts': '',
  'server/src/app.ts': '',
};
mkdirSync(work, { recursive: true });
git(work, 'init', '-q', '-b', 'line');
put(work, before);
for (const name of ['native-e2e.mjs', 'ci/flow-parts.mjs']) cpSync(join(scripts, name), join(work, 'scripts', name));
git(work, 'add', '-A');
git(work, 'commit', '-qm', 'base');
git(dir, 'clone', '-q', '--bare', work, origin);
for (const key of ['allowFilter', 'allowAnySHA1InWant']) git(origin, 'config', `uploadpack.${key}`, 'true');
const base = join(dir, 'base');
git(dir, 'clone', '-q', origin, base);

/** What the first job of a pull request with this change says and hands on. */
function choose(files, { from = base, sha } = {}) {
  git(work, 'checkout', '-q', '-f', '-B', 'change', 'line');
  git(work, 'clean', '-qfd');
  put(work, files);
  git(work, 'add', '-A');
  git(work, 'commit', '-qm', 'change');
  const merge = git(work, 'commit-tree', 'HEAD^{tree}', '-p', 'line', '-p', 'HEAD', '-m', 'merge');
  git(work, 'push', '-q', '-f', origin, `${merge}:refs/pull/1/merge`);
  const output = join(dir, 'output');
  writeFileSync(output, '');
  const log = execFileSync(process.execPath, [join(scripts, 'ci/edited-flows.mjs'), `--base=${from}`], { cwd: work, encoding: 'utf8',
    env: { PATH: process.env.PATH, TMPDIR: dir, GITHUB_SERVER_URL: `file://${dir}`, GITHUB_REPOSITORY: 'example/project', GITHUB_SHA: sha ?? merge, GITHUB_OUTPUT: output } });
  const handed = readFileSync(output, 'utf8');
  const parts = handed ? JSON.parse(handed.slice('edited_flows='.length)) : [];
  const flows = JSON.parse(/^ci-count: edited flows (.+)$/m.exec(log)[1]).flows;
  assert.deepEqual(parts.flatMap(part => part.flows.map(row => row.flow)).sort(), [...flows].sort(), 'the parts hold what the log names, each once');
  return { log, parts, flows: flows.map(name => name.replace(/^playwright-|\.config\.ts/g, '')).sort(), modes: Object.fromEntries(parts.flatMap(part => part.flows.map(row => [row.flow, row.mode]))) };
}

test('a change runs the flows whose test, config, entry or helper it touches, and no others', () => {
  const cases = {
    'tests/e2e/near.spec.ts': ['near'],
    'tests/e2e/playwright-near.config.ts': ['near'],
    'tests/e2e/pages.shared.ts': ['near'],
    'tests/helpers/people.ts': ['near'],
    'tests/e2e/glob-one.journey.ts': ['glob'],
    'tests/e2e/glob-other.journey.ts': [],
    'tests/e2e/fixtures/plugin/worker.js': ['plugin'],
    'tests/e2e/fixtures/bin/agent': ['plugin'],
    'tests/e2e/marked.journey.ts': [],
    'server/src/app.ts': [],
    'tests/e2e/playwright.config.ts': ['glob', 'known', 'long 1/2', 'long 2/2', 'near', 'plugin'],
  };
  for (const [file, flows] of Object.entries(cases)) assert.deepEqual(choose({ [file]: `${before[file]}// edited\n` }).flows, flows, file);
  assert.deepEqual(choose({ 'tests/helpers/people.ts': null }).flows, ['near'], 'a deleted helper');
  assert.deepEqual(choose({ 'tests/e2e/playwright.config.ts': shared.replace('"near.spec.ts"', '"near.spec.ts", "new.spec.ts"') }).flows, [], 'a name more in a list of the shared run');
  assert.deepEqual(choose({ 'tests/e2e/playwright-near.config.ts': config('near.spec.ts').replace('"near.spec.ts"', 'pattern') , 'tests/e2e/near.spec.ts': '' }).flows, ['near']);
});

test('an entry counts, but not a newly measured time', () => {
  const change = (name, more) => choose({ [LIST]: list(entries.map(entry => (entry.config === flow(name).config ? { ...entry, ...more } : entry))) });
  assert.deepEqual(change('near', { seconds: 140 }).flows, []);
  assert.deepEqual(change('near', { native: true }).flows, ['near']);
  assert.deepEqual(change('glob', { seconds: [150, 150] }).flows, ['glob 1/2', 'glob 2/2']);
  assert.deepEqual(change('marked', { journeys: undefined }).flows, ['marked'], 'without its mark it no longer runs with the marked ones');
  const demoted = change('near', { mode: 'report', reason: 'made up' });
  assert.deepEqual(demoted.modes, { 'playwright-near.config.ts': 'strict' }, 'a change can\'t excuse its own flow');
});

test('without an edited flow nothing is handed on, so no machine starts', () => {
  const { parts, log } = choose({ 'server/src/app.ts': '// edited\n' });
  assert.deepEqual(parts, []);
  assert.match(log, /No flow with a server of its own is added or edited/);
});

test('a change that can\'t be read runs every flow', () => {
  const all = ['glob', 'known', 'long 1/2', 'long 2/2', 'near', 'plugin'];
  assert.deepEqual(choose({ 'server/src/app.ts': '// edited\n' }, { from: join(dir, 'nothing') }).flows, all);
  assert.deepEqual(choose({ 'server/src/app.ts': '// edited\n' }, { sha: 'f'.repeat(40) }).flows, all);
});

/** Plays the chosen parts, each as a job of its own, and lets the count read their logs. */
function play({ log, parts }, files, { red = [], broken = '', cut = [], skip = false } = {}) {
  const bin = join(dir, 'bin');
  mkdirSync(bin, { recursive: true });
  writeFileSync(join(bin, 'npx'), `#!${process.execPath}
const name = process.argv[process.argv.indexOf('--config') + 1].replace(/^.*playwright-|\\.config\\.ts$/g, '');
if (name === ${JSON.stringify(broken)}) { console.log('Error: Process from config.webServer was not able to start. Exit code: 1'); process.exit(1); }
const tests = name === 'known' ? ['known', 'known-new'] : [name];
const red = tests.filter(test => ${JSON.stringify(red)}.includes(test));
tests.forEach((test, i) => console.log('  ' + (red.includes(test) ? '✘' : '✓') + '  ' + (i + 1) + ' [chromium] › tests/e2e/' + test + '.journey.ts:1:1 › opens the page (1s)'));
red.forEach((test, i) => console.log('\\n  ' + (i + 1) + ') [chromium] › tests/e2e/' + test + '.journey.ts:1:1 › opens the page ───\\n\\n    Error: page not found\\n'));
if (red.length) console.log('  ' + red.length + ' failed');
process.exit(red.length ? 1 : 0);
`, { mode: 0o755 });
  const jobs = parts.map(({ part, flows }) => {
    const name = `suite / edited flows (own server) / e2e native (${part})`;
    if (cut.includes(part)) return { name, conclusion: 'cancelled' };
    const { status, stdout } = spawnSync(process.execPath, ['scripts/native-e2e.mjs', `--part=${part}`, `--flows=${JSON.stringify(flows)}`],
      { cwd: work, encoding: 'utf8', env: { PATH: bin + delimiter + process.env.PATH } });
    return { name, conclusion: status ? 'failure' : 'success', log: '##[group]Run node scripts/native-e2e.mjs\n' + stdout.replace(/^::error[^:]*::/gm, '##[error]') };
  });
  // The other jobs of the suite are not what is asked here.
  process.env.FULL_CI = 'false';
  const gate = { name: 'suite / Full-suite plan', conclusion: 'success', log };
  const verdict = judge({ jobs: [gate, ...(skip ? [{ name: 'suite / edited flows (own server)', conclusion: 'skipped' }] : jobs)], known: {}, ownTests: files });
  return { jobs, verdict };
}

const red = { [LIST]: list([...entries, flow('new', { mode: 'report', reason: 'new: it has not run in CI yet' })]),
  'tests/e2e/playwright-new.config.ts': config('new.journey.ts'), 'tests/e2e/new.journey.ts': '' };
const added = ['tests/e2e/playwright-new.config.ts', 'tests/e2e/new.journey.ts'];

test('a new flow without the mark runs, and if it is red the count is red, whatever its entry says', () => {
  const chosen = choose(red);
  assert.deepEqual(chosen.flows, ['new']);
  assert.equal(play(chosen, added).verdict.state, 'success');
  const { jobs, verdict } = play(chosen, added, { red: ['new'] });
  assert.equal(jobs[0].conclusion, 'failure');
  assert.equal(verdict.state, 'failure');
  assert.match(verdict.own[0].title, /new\.journey\.ts › opens the page/);
});

test('in a flow that the line lists as report, a red counts in a file that the change adds or edits, and only there', () => {
  const file = 'tests/e2e/known-new.journey.ts';
  const chosen = choose({ [file]: '' });
  assert.deepEqual(chosen.modes, { 'playwright-known.config.ts': 'report' });
  const added = play(chosen, [file], { red: ['known-new'] });
  assert.equal(added.jobs[0].conclusion, 'success', 'the job itself only warns');
  assert.equal(added.verdict.state, 'failure');
  assert.deepEqual(added.verdict.own.map(row => row.file), [file]);
  const old = play(chosen, [file], { red: ['known'] }).verdict;
  assert.equal(old.state, 'success');
  assert.deepEqual(old.warned.map(row => row.file), ['tests/e2e/known.journey.ts']);
  assert.deepEqual(play(chosen, [file], { red: ['known', 'known-new'] }).verdict.own.map(row => row.file), [file]);
});

test('a report flow that does not start at all counts by name, also when only a helper of it was edited', () => {
  const file = 'tests/helpers/known.ts';
  const chosen = choose({ [file]: '// edited\n' });
  assert.deepEqual(chosen.modes, { 'playwright-known.config.ts': 'report' });
  const { jobs, verdict } = play(chosen, [], { broken: 'known' });
  assert.equal(jobs[0].conclusion, 'success', 'the job itself only warns');
  assert.equal(verdict.state, 'failure');
  assert.deepEqual(verdict.own.map(row => row.title), ['playwright-known.config.ts']);
  assert.match(verdict.own[0].error, /webServer was not able to start/);
  assert.equal(play(chosen, [], { red: ['known'] }).verdict.state, 'success');
});

test('an edited config of a report flow counts as a whole: it may no longer start at all', () => {
  const file = 'tests/e2e/playwright-known.config.ts';
  const chosen = choose({ [file]: `${before[file]}// edited\n` });
  assert.deepEqual(chosen.modes, { 'playwright-known.config.ts': 'strict' });
  assert.equal(play(chosen, [file], { red: ['known'] }).verdict.state, 'failure');
});

test('a new flow that is red in the same part does not turn a known red beside it into the change\'s own', () => {
  const chosen = choose({ ...red, 'tests/helpers/known.ts': '// edited\n' });
  assert.equal(chosen.parts.length, 1);
  const { jobs, verdict } = play(chosen, added, { red: ['new', 'known'] });
  assert.equal(jobs[0].conclusion, 'failure');
  assert.deepEqual(verdict.own.map(row => row.file), ['tests/e2e/new.journey.ts']);
  assert.deepEqual(verdict.warned.map(row => row.file), ['tests/e2e/known.journey.ts']);
});

test('more than one part: each flow once, and a part that is cut off or never started is red by name', () => {
  const chosen = choose({ 'tests/e2e/playwright.config.ts': `${shared}// edited\n` });
  assert.equal(chosen.parts.length, 3);
  const whole = play(chosen, []);
  assert.equal(whole.verdict.state, 'success');
  assert.equal(whole.jobs.flatMap(job => job.log.match(/^ci-count: .+ ended with 0$/gm)).length, 6);
  const { verdict } = play(chosen, [], { cut: ['1/3'] });
  assert.equal(verdict.state, 'failure');
  assert.deepEqual(verdict.own.map(row => row.title), chosen.parts[0].flows.map(row => row.flow));
  const skipped = play(chosen, [], { skip: true }).verdict;
  assert.equal(skipped.state, 'failure');
  assert.equal(skipped.own.length, 6);
});

test('a flow without a machine is named even if its parts are not in the run at all', () => {
  const { log } = choose(red);
  const { verdict } = play({ log, parts: [] }, added);
  assert.equal(verdict.state, 'failure');
  assert.equal(verdict.own[0].title, 'playwright-new.config.ts');
});
