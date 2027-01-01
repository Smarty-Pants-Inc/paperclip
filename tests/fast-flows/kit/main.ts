// The commands. See README.md.
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { launch } from './end.ts';
import { load } from './flow.ts';
import { cut, lettersOf, unitsOf } from './plan.ts';
import { pictures } from './pictures.ts';
import { read, times, type Result } from './result.ts';
import { planOf, sum, type Delivery, type Plan } from './sum.ts';
import type { Made, Product, Share, Times, Unit } from './types.ts';

interface State { run: string; workers: number; shares: Unit[][]; warm: Unit[]; taken: number }
export interface Setup { dir: string; product: Product; flows: string; sources: string; times: string }

const since = (t: number) => +((Date.now() - t) / 1000).toFixed(2);
const write = (file: string, data: unknown) => { fs.writeFileSync(file + '.part', JSON.stringify(data), { mode: 0o600 }); fs.renameSync(file + '.part', file); };
const processors = () => { const a = /^cpu +(.*)/.exec(fs.readFileSync('/proc/stat', 'utf8'))![1].split(' ').slice(0, 8).map(Number); return { idle: a[3] + a[4], all: a.reduce((x, y) => x + y) }; };

export async function main({ dir, product, flows: where, sources, times: timesFile }: Setup, argv: string[]): Promise<number> {
  const { positionals: [command, ...args], values } = parseArgs({ args: argv, allowPositionals: true, options: {
    only: { type: 'string', default: '.' }, machines: { type: 'string', default: '1' }, workers: { type: 'string' }, copies: { type: 'string', default: '1' }, times: { type: 'string', default: '1' },
    run: { type: 'string', default: '' }, commit: { type: 'string', default: 'unknown' }, share: { type: 'string', default: '1' }, tag: { type: 'string' }, measure: { type: 'boolean' } } });
  const whole = (s: string) => { if (!/^[1-9]\d{0,5}$/.test(s)) throw Error(`a whole number above zero is needed, not "${s}"`); return Number(s); };
  if (command === 'sum') return sum(args[0], args[1], values.run);
  // pictures RESULTS BEFORE OUT [--commit ID]: what looks different from the album in BEFORE, and the next album
  if (command === 'pictures') { pictures(args[0], args[1], args[2], values.commit); return 0; }

  let interrupted = '', end = () => {};
  for (const s of ['SIGINT', 'SIGTERM'] as const) process.on(s, () => { interrupted ||= s; end(); });
  const active = () => { if (interrupted) throw Error('interrupted by ' + interrupted); };

  const flows = await load(product, where, sources), looks = product.other ? 2 : 1;
  const known: Times = fs.existsSync(timesFile) ? JSON.parse(fs.readFileSync(timesFile, 'utf8')) : { open: 1, flows: {} };
  const only = new RegExp(values.only), copies = whole(values.copies), machines = whole(values.machines), rounds = whole(values.times), workers = whole(values.workers ?? '2');
  const units = () => unitsOf(flows, Object.keys(product.sizes), only, copies), ids = (of: Unit[]) => of.map((u) => u.id);
  const stateOf = (state: string): State => JSON.parse(fs.readFileSync(path.join(state, 'flows.json'), 'utf8'));

  // Runs these flows on the server that is there. What it throws is a fault of the run; a red flow is a result.
  const run = async (made: Made, out: string, tag: string, list: Unit[], n: number): Promise<Result[]> => {
    active();
    const given = path.join(out, tag + '.given.json'), output = path.join('.e2e', `${tag}-${randomUUID().slice(0, 8)}`), log = path.join(out, tag + '.log');
    write(given, { made, units: list });
    const modules = [dir, path.dirname(dir)].find((d) => fs.existsSync(path.join(d, 'node_modules/.bin/e2e')));
    if (!modules) throw Error('the test tool is not installed');
    // The browser reaches this machine and nothing else: everything else would go through a proxy that isn't there.
    const nowhere = 'http://127.0.0.1:9', alone = { http_proxy: nowhere, https_proxy: nowhere, no_proxy: '127.0.0.1,localhost' };
    // letters in grey: with coloured edges they come out a little different whenever the browser paints only a part of the page anew
    const letters = { FONTCONFIG_FILE: path.join(dir, 'kit/fonts.conf') };
    const tool = launch([path.join(modules, 'node_modules/.bin/e2e'), 'run', '--output', output], dir, log, { ...process.env, ...alone, ...letters, E2E_TELEMETRY_DISABLED: '1', DO_NOT_TRACK: '1', FLOWS_GIVEN: path.resolve(given), FLOWS_WORKERS: String(n) });
    end = tool.stop;
    const code = await tool.done;
    end = () => {};
    active();
    const keep = path.join(out, 'pictures');
    fs.mkdirSync(keep, { recursive: true });
    try { return read(path.join(dir, output), list, code, looks, tag.endsWith('-warm') ? undefined : keep); } catch (e) { throw Error(`${tag}: ${e}; see ${log}`); }
  };
  const tell = (rows: Result[]) => { for (const r of rows) if (!r.ok) console.log(`RED ${r.id} | step ${r.step}\n    ${r.error!.replaceAll('\n', '\n    ')}\n    ${r.picture ?? 'no picture'}`); };

  // make STATE: the plan, and the server state that all machines start from
  if (command === 'make') {
    const state = path.resolve(args[0]), t0 = Date.now(), id = randomUUID();
    const shares = cut(units(), known, machines, workers).map((s) => s.units);
    const warm = unitsOf(flows, Object.keys(product.sizes), /./, 1).filter((u) => flows.get(u.flow)!.warms).slice(0, 3).map((u) => ({ ...u, id: u.id + ' | warm', person: u.person + '-warm', letters: lettersOf(u.id + ' | warm') }));
    if (fs.existsSync(state)) throw Error(state + ' is there already');
    fs.mkdirSync(state, { recursive: true, mode: 0o700 });
    const server = await product.start(state, { fresh: true, log: path.join(state, 'server.log') });
    // Keep only a started, migrated server. Even a signed-out session can survive in database files.
    await server.stop();
    active();
    write(path.join(state, 'flows.json'), { run: id, workers, shares, warm, taken: 0 } satisfies State);
    write(path.join(state, 'plan.json'), { run: id, looks, shares: shares.map(ids), warm: ids(warm) } satisfies Plan);
    console.log(`${shares.flat().length} flows for ${machines} machines, ${since(t0)} s\nRUN ${id}`);
    return 0;
  }

  // share STATE OUT --run ID --share K: one machine's part, on a server of its own. 7+57 are two shares on one machine
  if (command === 'share') {
    const [state, out] = args, tag = values.tag ?? 'share-' + values.share, plan = planOf(path.join(state, 'plan.json'), values.run), s = stateOf(state);
    const mine = values.share.split('+').map(whole), file = path.join(out, tag + '.result.json');
    if (new Set(mine).size !== mine.length || mine.some((k) => k > s.shares.length)) throw Error(`no share ${values.share} of ${s.shares.length}`);
    if (s.run !== plan.run || JSON.stringify(s.shares.map(ids)) !== JSON.stringify(plan.shares)) throw Error('the state is not the one of this plan');
    fs.mkdirSync(out, { recursive: true });
    if (fs.existsSync(file)) throw Error(file + ' is there already');
    // the longest flow of each share first, as the plan has cut them
    const list = mine.flatMap((k) => s.shares[k - 1].map((u, i) => [i, u] as const)).sort(([a], [b]) => a - b).map(([, u]) => u);
    const d: Delivery & Record<string, unknown> = { run: plan.run, shares: mine, exit: 1, errors: [], seconds: 0, results: [], warm: [] };
    try {
      let t = Date.now();
      const lap = () => { const x = since(t); t = Date.now(); return x; };
      const server = await product.start(state, { log: path.join(out, tag + '.server.log') });
      try {
        d.serverSeconds = lap();
        active();
        // each machine makes the worlds of its own flows, before the time is taken
        const made = await product.make(state, [...list, ...s.warm], flows, 0);
        d.worldSeconds = lap();
        if (s.warm.length) tell(d.warm = await run(made, out, tag + '-warm', s.warm, s.warm.length));
        d.warmSeconds = lap();
        const before = processors();
        tell(d.results = await run(made, out, tag, list, whole(values.workers ?? String(s.workers))));
        const after = processors();
        d.seconds = lap();
        if (values.measure) Object.assign(d, { cpu: os.cpus()[0].model, cores: os.availableParallelism(), busy: +(1 - (after.idle - before.idle) / Math.max(1, after.all - before.all)).toFixed(3) });
      } finally { await server.stop(); }
      active();
    } catch (e) { d.errors.push(String(e)); }
    d.exit = Number(d.errors.length > 0 || [...d.warm, ...d.results].some((r) => !r.ok));
    write(file, d); // last, when everything has ended, and in one step
    const { results, warm, ...rest } = d;
    console.log(`${results.filter((r) => r.ok).length} of ${list.length} flows green, warm-up ${warm.filter((r) => r.ok).length} of ${s.warm.length}\nRESULT ${JSON.stringify(rest)}`);
    return d.exit;
  }

  // here [OUT] [--only TEXT]: all of it on this machine, one after the other
  if (command === 'here') {
    const out = args[0] ?? fs.mkdtempSync(path.join(os.tmpdir(), 'flows-')), state = path.join(out, 'state'), again = (...a: string[]) => main({ dir, product, flows: where, sources, times: timesFile }, a);
    await again('make', state, '--only', values.only, '--workers', values.workers ?? '8');
    const { run: id } = stateOf(state);
    await again('share', state, path.join(out, 'results'), '--run', id);
    return again('sum', path.join(state, 'plan.json'), path.join(out, 'results'), '--run', id);
  }

  // serve STATE: a server that stays, for whoever writes flows
  if (command === 'serve') {
    const server = await product.start(args[0], { log: path.join(args[0], 'server.log') });
    console.log(`ready at ${product.base}`);
    if (!interrupted) await new Promise<void>((done) => { end = done; });
    await server.stop();
    return 0;
  }
  // try STATE OUT [--only TEXT] [--times N]: new worlds on that server, N rounds
  if (command === 'try') {
    const [state, out] = args, s = stateOf(state);
    let red = 0;
    fs.mkdirSync(out, { recursive: true });
    for (let round = 1; round <= rounds; round++) {
      const stamp = Date.now().toString(36), list = cut(units(), known, 1, 1)[0].units.map((u) => ({ ...u, id: `${u.id} | ${stamp}`, person: `${u.person}-${stamp}`, letters: lettersOf(u.id + stamp) }));
      const made = await product.make(state, list, flows, s.taken);
      s.taken += list.length;
      write(path.join(state, 'flows.json'), s);
      const t0 = Date.now(), results = await run(made, out, 'try-' + stamp, list, whole(values.workers ?? '8')), bad = results.filter((r) => !r.ok).length;
      write(path.join(out, `try-${stamp}.result.json`), { results });
      console.log(`round ${round} of ${rounds}: ${results.length - bad} green, ${bad} red, ${results.reduce((n, r) => n + r.states, 0)} states, ${since(t0)} s`);
      tell(results);
      red += bad;
    }
    return Number(red > 0);
  }

  // times OUT...: takes the seconds of each flow out of the results in these folders
  if (command === 'times') {
    const files = args.flatMap((d) => fs.readdirSync(d, { recursive: true }).map((f) => path.join(d, String(f)))).filter((f) => f.endsWith('.result.json'));
    const next = times(files.map((f) => JSON.parse(fs.readFileSync(f, 'utf8')).results), known);
    for (const id of Object.keys(next.flows)) { const [flow, role] = id.split(' | '); if (!flows.get(flow)?.roles[role]) delete next.flows[id]; }
    fs.writeFileSync(timesFile, `${JSON.stringify(next, null, 1)}\n`);
    console.log(`${Object.keys(next.flows).length} flows, ${next.open} s to open the page`);
    return 0;
  }

  // shares N...: how long each of N machines would need, by the seconds measured
  if (command === 'shares') {
    for (const n of args.map(whole)) {
      const shares = cut(units(), known, n, workers), three = (of: (x: Share) => number) => { const v = shares.map(of).sort((a, b) => a - b); return `largest ${v.at(-1)!.toFixed(1)} s, middle ${v[n >> 1].toFixed(1)} s, smallest ${v[0].toFixed(1)} s`; };
      console.log(`${n} machines, ${workers} side by side, ${units().length} flows\n    time: ${three((x) => x.seconds)}\n    work: ${three((x) => x.work)}`);
    }
    return 0;
  }

  // list: every flow, who does it, and what it covers
  if (command === 'list') {
    for (const f of flows.values()) console.log(`${f.name}\n    ${Object.keys(f.roles).join(', ')} | ${(f.sizes ?? Object.keys(product.sizes)).join(', ')}\n    ${f.covers.join('\n    ')}`);
    console.log(`${flows.size} flows, ${units().length} with every role and window size`);
    return 0;
  }

  throw new Error('usage: run.ts here | make | share | sum | pictures | serve | try | times | shares | list (see README.md)');
}
