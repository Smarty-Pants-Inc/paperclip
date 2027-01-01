#!/usr/bin/env node
/**
 * Which server test files a pull request runs: the ones near its change. A file is near when it changed itself or when
 * its imports reach a changed file in two steps; for the slowest files (near-suites.json, `slowest`) in one step.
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

const root = fileURLToPath(new URL('../../', import.meta.url));
const read = file => readFileSync(path.join(root, file), 'utf8');

/** A change here can reach any test without an import, so the whole suite runs. */
const WHOLE = [
  /(?:^|\/)package\.json$/, /^pnpm-(?:lock|workspace)\.yaml$/, /^\.npmrc$/, /^\.nvmrc$/, /^patches\//,
  /(?:^|\/)vite(?:st)?\.(?:config|setup|workspace)\.[cm]?[jt]s$/, /(?:^|\/)tsconfig[^/]*\.json$/, /^turbo\.json$/,
  /^scripts\/run-vitest-stable[^/]*\.mjs$/, /^scripts\/(?:general-server|chat)-shard[^/]*\.mjs$/,
  /^scripts\/ci\/(?:near-suites|nightly-only-suites|vitest-[^/]*)\.mjs$/, /^scripts\/ci\/near-suites\.json$/,
  /^\.github\/workflows\/fix-line-ci\.yml$/, /^\.github\/actions\//,
  /^packages\/paperclip-runner\/(?:runner|scripts)\//,
  /^server\/src\/__tests__\/setup\//,
];
/** These only gather others; what they gather is not near everything that uses them. */
const HUBS = new Set(['server/src/app.ts', 'server/src/index.ts', 'server/src/services/index.ts', 'server/src/routes/index.ts']);
const IMPORT = /(?:from\s+|(?:^|[\s;])import\s+|(?:import|require|vi\.(?:do)?mock|importActual(?:<[^>]*>)?)\s*\(\s*)(['"])((?:\.|@\/|@paperclipai\/)[^'"]+)\1/gm;

function graph() {
  const files = new Set(execFileSync('git', ['-C', root, 'ls-files'], { encoding: 'utf8', maxBuffer: 1 << 28 }).split('\n'));
  const packages = new Map();
  for (const file of files) {
    if (!/(?:^|\/)package\.json$/.test(file) || file.includes('fixtures/')) continue;
    const { name } = JSON.parse(read(file));
    if (name?.startsWith('@paperclipai/')) packages.set(name, path.posix.dirname(file));
  }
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
export function nearSuites(changed, { slowest, always, unitTests } = JSON.parse(read('scripts/ci/near-suites.json'))) {
  const reason = changed.length ? changed.find(file => WHOLE.some(pattern => pattern.test(file))) : 'no change was read';
  if (reason) return { whole: reason };
  const { files, imports } = graph();
  const change = new Set(changed);
  const slow = new Set(slowest);
  const kept = new Set(always);
  const near = (suite) => {
    if (kept.has(suite) || change.has(suite)) return true;
    if (!unitTests && isUnit(suite, imports)) return false;
    const seen = new Set([suite]);
    let last = [suite];
    for (let step = slow.has(suite) ? 1 : 2; step > 0; step -= 1) {
      const next = [];
      for (const file of last) for (const target of imports(file)) {
        if (change.has(target)) return true;
        if (!seen.has(target)) { seen.add(target); next.push(target); }
      }
      last = next;
    }
    return false;
  };
  const run = [], held = [];
  for (const file of files) if (isSuite(file)) (near(file) ? run : held).push(file);
  return { whole: null, run: run.sort(), held: held.sort() };
}

/** As many machines as the work needs, about 15 minutes each with four files at a time, and never more than today. */
export function laneCount(suites, minutes, most) {
  const total = suites.reduce((sum, suite) => sum + (minutes[suite] ?? 0.1), 0);
  return Math.min(most, Math.max(1, Math.ceil(total / 40)));
}

/** The same jobs as in the whole suite, only fewer of them. The Runner package's own tests run when the package changed. */
export function matrices({ native, server }, runnerChanged) {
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
      ...['a', 'b'].map(name => ({ group: `general-workspaces-${name}`, group_label: `workspaces-${name} (1/1)`, shard_index: 0, shard_count: 1, task: `ci:workspaces-${name}` })),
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
    const { minutes } = JSON.parse(read('scripts/ci/near-suites.json'));
    const own = new Set(JSON.parse(read('scripts/run-vitest-stable-fork-native-suites.json')));
    const native = result.run.filter(suite => own.has(suite)), server = result.run.filter(suite => !own.has(suite));
    const lanes = matrices({ native: laneCount(native, minutes, 18), server: laneCount(server, minutes, 8) },
      [...changed].some(file => /^packages\/(?:paperclip-runner|paperclip-eval-kernel|shared)\//.test(file)));
    for (const [name, include] of Object.entries(lanes)) appendFileSync(process.env.GITHUB_OUTPUT, `${name}=${JSON.stringify({ include })}\n`);
    console.log(`Machines: ${lanes.near_general.length} for the server and the workspaces, ${lanes.near_runner.length} for the Runner.`);
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${say}\n\n<details><summary>These run</summary>\n\n${result.run.map(file => `- ${file}`).join('\n')}\n\n</details>\n`);
    return;
  }
  const list = path.join(process.env.RUNNER_TEMP ?? tmpdir(), 'held-back-suites.json');
  writeFileSync(list, JSON.stringify({ suites: result.held }));
  appendFileSync(process.env.GITHUB_ENV, `PAPERCLIP_CI_FULL=\nPAPERCLIP_CI_EXCLUDE_NIGHTLY=1\nPAPERCLIP_CI_NIGHTLY_SUITES_FILE=${list}\n`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) main();
