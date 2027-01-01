// Does the kit's verdict hold? Runs the example as it is, and then with one mistake at a time, always from outside: the command as a
// person types it, its exit code and what it prints. usage: node example/check.ts [ONLY]
import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const dir = import.meta.dirname, all = fs.mkdtempSync(path.join(os.tmpdir(), 'pocket-list-')), only = new RegExp(process.argv[2] ?? '.');
let bad = 0;
const run = (args: string[], demo = '', cwd = dir) => { const r = spawnSync(process.execPath, ['run.ts', ...args], { cwd, encoding: 'utf8', env: { ...process.env, DEMO: demo } }); return { code: r.status, says: r.stdout + r.stderr }; };
const say = (name: string, ok: boolean, says: string) => { console.log(`${ok ? 'ok ' : 'BAD'} ${name}`); if (!ok) { bad += 1; console.log(says.replaceAll(/^/gm, '      ')); } };
const wants = (name: string, r: { code: number | null; says: string }, code: number, text: RegExp) => say(name, r.code === code && text.test(r.says), `exit ${r.code}, wanted ${code} and ${text}\n${r.says.slice(-1500)}`);

const idOf = (state: string) => JSON.parse(fs.readFileSync(path.join(state, 'plan.json'), 'utf8')).run as string;
let n = 0;
function prepared(shares = 1) {
  const at = path.join(all, String(++n)), state = path.join(at, 'state'), out = path.join(at, 'out'), r = run(['make', state, '--machines', String(shares)]);
  if (r.code) throw Error(r.says);
  return { at, state, out, id: idOf(state) };
}
const share = (p: { state: string; out: string; id: string }, k: string, demo = '', cwd = dir) => { fs.cpSync(p.state, `${p.state}-${k}`, { recursive: true }); return run(['share', `${p.state}-${k}`, p.out, '--run', p.id, '--share', k], demo, cwd); };
const sum = (p: { state: string; out: string; id: string }, out = p.out) => run(['sum', path.join(p.state, 'plan.json'), out, '--run', p.id]);

// ---- as it is
if (only.test('as it is')) {
  wants('here, all of it with one command', run(['here', path.join(all, 'here')]), 0, /GREEN: 8 of 8 flows green, 10 states, 20 pictures, 1 of 1 shares/);
  const one = prepared(3); share(one, '1+3'); share(one, '2');
  wants('three shares on two machines', sum(one), 0, /GREEN: 8 of 8 .* 3 of 3 shares, 2 machines/);
}

// ---- refused before anything starts
const refused: [string, string[], string, RegExp][] = [
  ['no such flow', ['--only', 'lsit'], '', /no flow selected/], ['machines that are no number', ['--machines', '1.5'], '', /whole number/], ['no workers', ['--workers', '0'], '', /whole number/],
  ['two flows of one name', [], 'twice', /same name/], ['an unknown window size', [], 'size', /unknown window size/], ['a flow without a window size', [], 'sizeless', /no window size/],
];
for (const [name, args, demo, text] of refused) if (only.test(name)) {
  const state = path.join(all, String(++n));
  wants(name, run(['make', state, ...args], demo), 1, text);
  say(`${name}: nothing is there`, !fs.existsSync(state), state);
}

// ---- red while it runs
const red: [string, string, RegExp][] = [
  ['a red flow', 'fail', /list: add \| shopper \| phone/], ['a red warm-up', 'warm', /warm-up red: list: empty/], ['a step on no page', 'nowhere', /on no page/], ['a flow without a step', 'idle', /no step/],
  ['a server that ends badly', 'stop', /teardown failed/],
];
for (const [name, demo, text] of red) if (only.test(name)) {
  const p = prepared();
  wants(name, share(p, '1', demo), 1, /"exit":1/);
  wants(`${name}: the verdict`, sum(p), 1, text);
}
// Score a real failed browser run against different editions of the list, without changing the failure.
if (only.test('known')) {
  const p = prepared(), file = path.join(p.at, 'known.json');
  wants('known: original failure', share(p, '1', 'fail'), 1, /expected .*Bread.* to equal .*Jam/);
  const today = Date.now(), date = (offset: number) => new Date(today + offset * 86400000).toISOString().slice(0, 10);
  const entry = { flow: 'list: add', role: 'shopper', size: 'phone', step: 'outside a step',
    errorPrefix: 'expected ["Bread"] to equal', entered: date(0), expires: date(7) };
  const score = (change = {}, trial = p) => {
    fs.writeFileSync(file, JSON.stringify([{ ...entry, ...change }]));
    return run(['sum', path.join(trial.state, 'plan.json'), trial.out, '--run', trial.id, '--known', file]);
  };
  wants('known: exact failure', score(), 0, /KNOWN until .*list: add .*phone .*\nGREEN: 7 of 8/);
  for (const field of ['flow', 'role', 'size', 'step', 'errorPrefix']) {
    wants('known: different ' + field, score({ [field]: 'different' }), 1, /flow red: list: add/);
  }
  wants('known: empty prefix', score({ errorPrefix: '' }), 1, /expected .*errorPrefix/);
  wants('known: expired', score({ entered: date(-1), expires: date(0) }), 1, /expired on/);
  wants('known: eight days', score({ expires: date(8) }), 1, /one to seven days/);
  wants('known: future', score({ entered: date(1) }), 1, /starts in the future/);
  const fixed = prepared();
  wants('known: fix', share(fixed, '1'), 0, /8 of 8 flows green/);
  wants('known: green again', score({}, fixed), 0, /GREEN AGAIN: list: add .*phone; remove/);
  wants('known: expired even after repair', score({ entered: date(-1), expires: date(0) }, fixed), 1, /expired on/);
  const report = path.join(p.out, 'share-1.result.json'), original = JSON.parse(fs.readFileSync(report, 'utf8'));
  const red = original.results.find((r: { ok: boolean }) => !r.ok);
  for (const [name, results, reason] of [
    ['missing', original.results.filter((r: unknown) => r !== red), /flow missing/],
    ['doubled', [...original.results, red], /or twice/],
  ] as const) {
    fs.writeFileSync(report, JSON.stringify({ ...original, results }));
    wants('known: ' + name, score(), 1, reason);
  }
  fs.writeFileSync(report, JSON.stringify({ ...original, errors: ['teardown failed'] }));
  wants('known: worker error', score(), 1, /teardown failed/);
  fs.writeFileSync(report, JSON.stringify({ run: p.id, shares: [1], notRun: 'package', results: [] }));
  wants('known: undelivered', score(), 2, /NOT RUN/);
}
// The tool's own files changed: a test that nobody planned, one left out, a second try for a red one, no tool at all.
const changed: [string, string, string, string, RegExp][] = [
  ['a test nobody planned', 'all.e2e.ts', 'made, units);', "made, units); (await import('@e2e-dev/web')).test('stranger', async () => {});", /unknown or repeated flow: stranger/],
  ['a flow left out', 'all.e2e.ts', 'made, units);', 'made, units.slice(1));', /not in the report/],
  ['a second try', 'e2e.config.ts', 'retries: 0', 'retries: 1', /2 attempts/],
];
for (const [name, file, from, to, text] of changed) if (only.test(name)) {
  const p = prepared(), copy = path.join(p.at, 'fast-flows');
  fs.cpSync(path.dirname(dir), copy, { recursive: true, filter: (f) => !/\/(node_modules|\.e2e|flows)$/.test(f) || f === path.join(dir, 'flows') });
  fs.symlinkSync(path.join(path.dirname(dir), 'node_modules'), path.join(copy, 'node_modules'));
  const at = path.join(copy, 'example', file), before = fs.readFileSync(at, 'utf8');
  if (!before.includes(from)) throw Error(`${file} has no ${from}`);
  fs.writeFileSync(at, before.replace(from, to));
  share(p, '1', name === 'a second try' ? 'fail' : '', path.join(copy, 'example'));
  wants(`${name}: the verdict`, sum(p), 1, text);
}
// Ended from outside while a flow runs: it stops the server, leaves nothing running, and is red.
if (only.test('ended from outside')) {
  const p = prepared(), child = spawn(process.execPath, ['run.ts', 'share', p.state, p.out, '--run', p.id], { cwd: dir, env: { ...process.env, DEMO: 'live' }, stdio: ['ignore', 'ignore', 'ignore', 'ipc'] });
  const family = (pid: number): number[] => { try { return fs.readFileSync(`/proc/${pid}/task/${pid}/children`, 'utf8').trim().split(' ').filter(Boolean).flatMap((c) => [Number(c), ...family(Number(c))]); } catch { return []; } };
  await new Promise((done) => child.once('message', done));
  const mine = family(child.pid!), born = (pid: number) => { try { return fs.readFileSync(`/proc/${pid}/stat`, 'utf8').split(') ').at(-1)!.split(' ')[19]; } catch { return ''; } }, was = mine.map(born);
  child.kill('SIGTERM');
  const code = await new Promise<number | null>((done) => child.once('close', done));
  const left = mine.filter((pid, i) => was[i] && born(pid) === was[i]);
  say('ended from outside', code === 1 && mine.length > 2 && !left.length && fs.existsSync(path.join(p.state, 'stopped')), `exit ${code}, ${mine.length} programs, still there: ${left}`);
  wants('ended from outside: the verdict', sum(p), 1, /interrupted by SIGTERM/);
}

// ---- what comes back is not what was planned
if (only.test('sum')) {
  const p = prepared(2), old = prepared(2); for (const x of [p, old]) { share(x, '1'); share(x, '2'); }
  const file = (x: typeof p, k: number) => path.join(x.out, `share-${k}.result.json`), first = JSON.parse(fs.readFileSync(file(p, 1), 'utf8'));
  const cases: [string, (at: string) => void, RegExp][] = [
    ['a share is missing', (at) => fs.rmSync(path.join(at, 'share-2.result.json')), /share 2 is missing/],
    ['a share came twice', (at) => fs.copyFileSync(file(p, 1), path.join(at, 'again.result.json')), /share 1 came already/],
    ['a share came twice, once as a word', (at) => fs.writeFileSync(path.join(at, 'again.result.json'), JSON.stringify({ ...first, shares: ['1'] })), /its shares are/],
    ['a share of an older run', (at) => fs.copyFileSync(file(old, 2), path.join(at, 'share-2.result.json')), /of another run/],
    ['a file cut short', (at) => fs.writeFileSync(path.join(at, 'share-1.result.json'), JSON.stringify(first).slice(0, 200)), /cannot be read/],
    ...([['a flow is missing', (d) => d.results.pop(), /flow missing/], ['a flow came twice', (d) => d.results.push(d.results[0]), /or twice/], ['a red flow under a green exit', (d) => { d.results[0].ok = false; }, /flow red/],
      ['no exit code', (d) => { delete d.exit; }, /exit undefined/], ['no pictures', (d) => { d.results[0].pictures = 0; }, /without its pictures/], ['no warm-up', (d) => { d.warm = []; }, /warm-up missing/], ['a share that was never planned', (d) => { d.shares = [3]; }, /not in the plan/],
    ] as [string, (d: any) => void, RegExp][]).map(([name, does, text]): [string, (at: string) => void, RegExp] => [name, (at) => { const d = structuredClone(first); does(d); fs.writeFileSync(path.join(at, 'share-1.result.json'), JSON.stringify(d)); }, text]),
  ];
  wants('sum: as it came', sum(p), 0, /GREEN: 8 of 8/);
  wants('sum: another run than the plan', run(['sum', path.join(p.state, 'plan.json'), p.out, '--run', old.id]), 1, /is of run/);
  cases.forEach(([name, does, text], i) => { const at = path.join(p.at, `sum-${i}`); fs.cpSync(p.out, at, { recursive: true }); does(at); wants(`sum: ${name}`, sum(p, at), 1, text); });
  fs.writeFileSync(file(p, 2), JSON.stringify({ run: p.id, shares: [2], notRun: 'package', results: [] }));
  wants('sum: package not delivered', sum(p), 2, /Share 2: not run, GitHub didn't deliver the package\.\nNOT RUN: .* 1 of 2 shares/);
}
console.log(bad ? `${bad} BAD, see ${all}` : `all ok, ${all}`);
process.exit(Number(bad > 0));
