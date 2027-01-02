#!/usr/bin/env node
/**
 * Which server test files a pull request runs: the ones near its change. A file is near when it changed itself or when
 * its imports reach a changed file in two steps. A worker or script that a test starts by its path counts as an import,
 * and a test that starts the real server in a process of its own is near every change of the server.
 * Of 42 real faults of December two steps find all; with one step for the slowest files it missed five.
 * The files in `always` guard conversations, keys, access and other people's data: every pull request runs them.
 * Unit tests (no database, process, port or page in the file) don't run unless the change edits them; `unitTests` brings them back.
 * The whole suite runs after each landing and every night, so a fault further away still shows, only later.
 *
 * Nothing new decides what runs: the files held back go into the list that run-vitest-stable.mjs already leaves out of
 * pull requests (nightly-only-suites.mjs, PAPERCLIP_CI_NIGHTLY_SUITES_FILE).
 *
 *   node scripts/ci/near-suites.mjs           in a test job: write the list and hand it to the later steps
 *   node scripts/ci/near-suites.mjs --matrix  in the first job: also say how many machines the rest needs
 *   node scripts/ci/near-suites.mjs --print FILE...   by hand: what a change of these files would run
 */
import { execFileSync } from 'node:child_process';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { pullRequestChangedFiles } from './nightly-only-suites.mjs';

// The program and its list come from the base of a pull request; what it reads is the checkout it's started in.
const root = process.cwd();
const read = file => readFileSync(path.join(root, file), 'utf8');
const list = () => JSON.parse(readFileSync(new URL('./near-suites.json', import.meta.url), 'utf8'));

/** A change here can reach any test without an import, so the whole suite runs. */
const WHOLE = [
  /^(?!tests\/).*package\.json$/, /^pnpm-(?:lock|workspace)\.yaml$/, /^\.npmrc$/, /^\.nvmrc$/, /^patches\//,
  /(?:^|\/)vite(?:st)?\.(?:config|setup|workspace)\.[cm]?[jt]s$/, /^(?!tests\/).*tsconfig[^/]*\.json$/, /^turbo\.json$/,
  /^scripts\/run-vitest-stable[^/]*\.mjs$/, /^scripts\/(?:general-server|chat)-shard[^/]*\.mjs$/,
  /^scripts\/ci\/(?:near-suites|nightly-only-suites|vitest-[^/]*)\.mjs$/, /^scripts\/ci\/near-suites\.json$/,
  /^\.github\/workflows\/(?:count-start|fix-line-ci|e2e-native)\.yml$/, /^\.github\/actions\//,
  /^packages\/paperclip-runner\/(?:runner|scripts)\//,
  // Nearly every test uses the tables, and reaches them through three index files.
  /^packages\/db\/src\/(?:schema|migrations)\//,
  /^server\/src\/__tests__\/setup\//,
];
/** These only gather others; what they gather is not near everything that uses them. */
const HUBS = new Set(['server/src/app.ts', 'server/src/index.ts', 'server/src/services/index.ts', 'server/src/routes/index.ts']);
const IMPORT = /(?:from\s+|(?:^|[\s;])import\s+|(?:import|require|vi\.(?:do)?mock|importActual(?:<[^>]*>)?)\s*\(\s*)(['"])((?:\.|@\/|@paperclipai\/)[^'"]+)\1/gm;

/** A file that is started and not imported: a test worker, a script, a server of the test's own. */
const STARTED = /(['"`])((?:\.{1,2}\/)?[\w@./-]*[\w-]\.(?:[\w-]+\.)?[cm]?[jt]s)\1/g;
/** Starts the real server in a process of its own, so every part of the server is in it. */
const SERVER = /['"`/](?:server\/)?src\/index\.ts['"`]|startServerProcess|startMaintenanceServer|dist\/index\.js['"`]/;

function graph() {
  const files = new Set(execFileSync('git', ['-C', root, 'ls-files'], { encoding: 'utf8', maxBuffer: 1 << 28 }).split('\n'));
  const packages = new Map();
  for (const file of files) {
    if (!/(?:^|\/)package\.json$/.test(file) || file.includes('fixtures/')) continue;
    const { name } = JSON.parse(read(file));
    if (name?.startsWith('@paperclipai/')) packages.set(name, path.posix.dirname(file));
  }
  const workers = new Map([...files].filter(file => file.includes('test-worker')).map(file => [path.posix.basename(file), file]));
  const find = (target) => {
    const extension = path.posix.extname(target);
    const stem = extension ? target.slice(0, -extension.length) : target;
    const swapped = { '.js': ['.ts', '.tsx', '.js'], '.jsx': ['.tsx', '.jsx'], '.mjs': ['.mts', '.mjs', '.ts'] }[extension];
    return (swapped ? swapped.map(end => stem + end) : ['', '.ts', '.tsx', '.mts', '.mjs', '.js', '/index.ts', '/index.tsx', '/index.js'].map(end => target + end))
      .find(file => files.has(file));
  };
  const known = new Map();
  const imports = (file) => {
    if (known.has(file)) return known.get(file);
    const found = [];
    known.set(file, found);
    if (HUBS.has(file) || !/\.[cm]?[jt]sx?$/.test(file)) return found;
    for (const [, , target] of read(file).matchAll(IMPORT)) {
      let wanted;
      if (target.startsWith('.')) wanted = path.posix.join(path.posix.dirname(file), target);
      else if (target.startsWith('@/')) wanted = `ui/src/${target.slice(2)}`;
      else {
        const [scope, name, ...rest] = target.split('/');
        const home = packages.get(`${scope}/${name}`);
        if (!home) continue;
        wanted = `${home}/src/${rest.join('/') || 'index'}`;
      }
      const hit = find(wanted);
      if (hit) found.push(hit);
    }
    if (!/(?:__tests__|\.test\.|test-worker)/.test(file)) return found;
    for (const [, , target] of read(file).matchAll(STARTED)) {
      const wanted = target.startsWith('.') ? path.posix.join(path.posix.dirname(file), target) : target;
      if (files.has(wanted)) found.push(wanted);
      else if (workers.has(path.posix.basename(target))) found.push(workers.get(path.posix.basename(target)));
    }
    return found;
  };
  return { files, imports };
}

const REAL = /[pP]ostgres|[dD]escribeDatabase|createTestDb|sandboxConversation|nativeRestartFixture|piCrashFixture|realDatabase|DATABASE_URL|realProcessIt|child_process|spawn\(|fork\(|execFile|supertest|createServer|listen\(0|@testing-library|jsdom|happy-dom|react-dom|renderToStaticMarkup|createRoot/;
const SUPPORT = /(?:__tests__|[tT]est|[fF]ixture|[hH]elper|[hH]arness|[sS]upport)/;
/** A test that starts nothing real: no database, process, port or page, neither in its own file nor in its helpers'. */
const isUnit = (file, imports) => {
  if (file.includes('.integration.') || file.endsWith('.tsx')) return false;
  const seen = new Set([file]);
  for (const each of seen) {
    if (REAL.test(read(each))) return false;
    for (const target of imports(each)) if (SUPPORT.test(target)) seen.add(target);
  }
  return true;
};
const isSuite = file => /^server\/.*\.test\.[cm]?tsx?$/.test(file);

/** null: the whole suite. Otherwise the server test files to run, and the ones held back. */
export function nearSuites(changed, { always, unitTests } = list()) {
  const reason = changed.length ? changed.find(file => WHOLE.some(pattern => pattern.test(file))) : 'no change was read';
  if (reason) return { whole: reason };
  const { files, imports } = graph();
  const change = new Set(changed);
  const kept = new Set(always);
  // A fixture, a page of text or a migration is read by its name. The tests that name it, or whose helpers do, are near.
  const named = changed.filter(file => !/\.[cm]?[jt]sx?$/.test(file) || /(?:fixtures?|scripts)\//.test(file)).map(file => path.posix.basename(file)).filter(name => name.length > 5);
  const serverChanged = changed.some(file => /^server\/src\/(?!.*(?:__tests__|\.test\.))/.test(file));
  const startsServer = suite => [suite, ...imports(suite)].some(file => (file === suite || SUPPORT.test(file)) && SERVER.test(read(file)));
  const near = (suite) => {
    if (kept.has(suite) || change.has(suite)) return true;
    if (!unitTests && isUnit(suite, imports)) return false;
    if (serverChanged && startsServer(suite)) return true;
    const seen = new Set([suite]);
    let last = [suite];
    for (let step = 0; step < 2; step += 1) {
      const next = [];
      if (named.length && last.some(file => file.startsWith('server/src/__tests__/') || file.includes('test') ? named.some(name => read(file).includes(name)) : false)) return true;
      for (const file of last) for (const target of imports(file)) {
        if (change.has(target)) return true;
        if (!seen.has(target)) { seen.add(target); next.push(target); }
      }
      last = next;
    }
    return false;
  };
  // A playPart wrapper adds an import hop but runs cases from the same suite.
  // Select the whole family if the original or any of its parts is near.
  const family = file => file.replace(/\.part-\d+(?=\.fork\.integration\.test\.ts$)/, '');
  const suites = [...files].filter(isSuite);
  const selected = new Set(suites.filter(near).map(family));
  const run = [], held = [];
  for (const file of suites) (selected.has(family(file)) ? run : held).push(file);
  return { whole: null, run: run.sort(), held: held.sort() };
}

/** As many machines as the work needs, EACH minutes of test files on one of them (four run at a time), and never more than today. */
export function laneCount(suites, minutes, most, each = 20) {
  const total = suites.reduce((sum, suite) => sum + (minutes[suite] ?? 0.1), 0);
  return Math.min(most, Math.max(1, Math.ceil(total / each)));
}

/** What the packages of general-workspaces-b are made of, and the files outside them that their tests read. */
export const PACKAGES = /^(?:packages\/(?!db\/|paperclip-runner\/)|skills\/|\.agents\/|doc\/connections\/|scripts\/(?:(?:mcp-fixtures|app-definition-overrides)\/|ingest-app-definitions\.mjs$)|ui\/public\/brands\/apps\/|\.gitignore$)/;

/** The same jobs as in the whole suite, only fewer of them. The tests of a package run when the package changed. */
export function matrices({ native, server }, runnerChanged, packagesChanged) {
  const shards = count => Array.from({ length: count }, (_, index) => index);
  const package_ = [
    { lane_label: 'static checks', command: 'check:static', release_crate: true, task: 'ci:runner-static' },
    { lane_label: 'rust', command: 'check:runner', release_crate: true, task: 'ci:runner-rust' },
    ...shards(3).map(index => ({ lane_label: `vitest package (${index + 1}/3)`, command: `test:typescript:vitest --package-lane=${index + 1}/3`, task: 'ci:runner-package' })),
  ];
  return {
    near_general: [
      ...shards(server).map(index => ({ group: 'general-server-without-chat', group_label: `server (${index + 1}/${server})`, shard_index: index, shard_count: server, task: 'ci:server' })),
      { group: 'general-chat', group_label: 'chat (1/1)', shard_index: 0, shard_count: 1, task: 'ci:chat' },
      ...(packagesChanged ? ['a', 'b'] : ['a']).map(name => ({ group: `general-workspaces-${name}`, group_label: `workspaces-${name} (1/1)`, shard_index: 0, shard_count: 1, task: `ci:workspaces-${name}` })),
      { group: 'general-workspaces-c', group_label: 'workspaces-c', task: 'ci:db' },
    ],
    near_runner: [
      ...(runnerChanged ? package_ : []),
      ...shards(native).map(index => ({ lane_label: `vitest native server (${index + 1}/${native})`, command: `test:typescript:vitest --native-server=${index + 1}/${native}`, release_crate: true, task: 'ci:runner-vitest' })),
    ],
  };
}

function main() {
  const print = process.argv.indexOf('--print');
  if (print > 0) {
    const { whole, run } = nearSuites(process.argv.slice(print + 1));
    console.log(whole ? `the whole suite: ${whole}` : run.join('\n'));
    return;
  }
  const changed = process.env.GITHUB_EVENT_NAME === 'pull_request' ? pullRequestChangedFiles() : null;
  const labels = process.env.LABELS ?? '';
  const result = nearSuites(labels.includes('"full-ci"') || !changed ? [] : [...changed]);
  const say = result.whole ? `The whole suite runs: ${labels.includes('"full-ci"') ? 'label full-ci' : result.whole}.`
    : `${result.run.length} server test files are near the change or always run; ${result.held.length} wait for the landing and the night.`;
  console.log(say);
  if (result.whole) return;
  if (process.argv.includes('--matrix')) {
    const { minutes } = list();
    const own = new Set(JSON.parse(read('scripts/run-vitest-stable-fork-native-suites.json')));
    const native = result.run.filter(suite => own.has(suite)), server = result.run.filter(suite => !own.has(suite));
    // The Runner's suites start processes: 20 minutes of them took 8 to 9 on a machine, the server's 6.
    const lanes = matrices({ native: laneCount(native, minutes, 24, 14), server: laneCount(server, minutes, 18) },
      [...changed].some(file => /^packages\/(?:paperclip-runner|paperclip-eval-kernel|shared)\//.test(file)), [...changed].some(file => PACKAGES.test(file)));
    for (const [name, include] of Object.entries(lanes)) appendFileSync(process.env.GITHUB_OUTPUT, `${name}=${JSON.stringify({ include })}\n`);
    console.log(`Machines: ${lanes.near_general.length} for the server and the workspaces, ${lanes.near_runner.length} for the Runner.`);
    // The count can read job logs but not the step summary. Emit the complement of the held list in short lines.
    console.log('::group::Server files expected in the results');
    for (let i = 0; i < Math.max(result.run.length, 1); i += 32) {
      const row = { chosen: result.run.length, held: result.held.length, files: result.run.slice(i, i + 32) };
      console.log('ci-count: server plan ' + JSON.stringify(row));
    }
    console.log('::endgroup::');
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${say}\n\n<details><summary>These run</summary>\n\n${result.run.map(file => `- ${file}`).join('\n')}\n\n</details>\n`);
    return;
  }
  const heldBack = path.join(process.env.RUNNER_TEMP ?? tmpdir(), 'held-back-suites.json');
  writeFileSync(heldBack, JSON.stringify({ suites: result.held }));
  appendFileSync(process.env.GITHUB_ENV, `PAPERCLIP_CI_FULL=\nPAPERCLIP_CI_EXCLUDE_NIGHTLY=1\nPAPERCLIP_CI_NIGHTLY_SUITES_FILE=${heldBack}\n`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) main();
