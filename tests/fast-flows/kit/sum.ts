// The verdict on a whole run. It believes no totals: green is only a run that brought each flow of its plan exactly once, green.
import fs from 'node:fs';
import path from 'node:path';
import type { Result } from './result.ts';

export interface Plan { run: string; looks: number; shares: string[][]; warm: string[] }
export interface Delivery { run: string; shares: number[]; exit: number; errors: string[]; seconds: number; results: Result[]; warm: Result[] }

export const planOf = (file: string, run: string): Plan => {
  const p: Plan = JSON.parse(fs.readFileSync(file, 'utf8')), all = p.shares.flat();
  if (!run || p.run !== run) throw Error(`${file} is of run ${p.run}, asked for is ${run}`);
  if (!all.length || new Set(all).size !== all.length) throw Error(`${file} has no flow, or one twice`);
  return p;
};

export function sum(file: string, dir: string, run: string): number {
  const plan = planOf(file, run), wrong: string[] = [], notRun = new Set<number>(), from = new Map<number, string>(), green: Result[] = [], took: number[] = [];
  for (const name of fs.readdirSync(dir, { recursive: true }).map(String).filter((f) => f.endsWith('.result.json')).sort()) {
    const say = (what: string) => wrong.push(`${name}: ${what}`);
    try {
      const d: Delivery | { run: string; shares: number[]; notRun: 'package'; results: [] } = JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8'));
      if (d.run !== run) { say(`is of another run, ${d.run}`); continue; }
      if (!Array.isArray(d.shares) || !d.shares.every(Number.isInteger)) throw Error(`its shares are ${JSON.stringify(d.shares)}`);
      for (const n of d.shares) {
        if (!plan.shares[n - 1]) say(`share ${n} is not in the plan`);
        if (from.has(n)) say(`share ${n} came already, in ${from.get(n)}`);
        from.set(n, name);
      }
      if ('notRun' in d) {
        if (d.notRun !== 'package' || d.shares.length !== 1 || !Array.isArray(d.results) || d.results.length || 'exit' in d || 'warm' in d || 'errors' in d) say('invalid package delivery report');
        else notRun.add(d.shares[0]);
        continue;
      }
      const compare = (what: string, rows: Result[], want: string[]) => {
        const left = new Set(want);
        for (const r of rows) {
          if (!left.delete(r.id)) say(`${what} not asked for, or twice: ${r.id}`);
          else if (r.ok !== true) say(`${what} red: ${r.id} | step ${r.step} | ${r.error}`);
          else if (!(r.states > 0) || r.pictures !== r.states * plan.looks) say(`${what} without its pictures: ${r.id}`);
        }
        for (const id of left) say(`${what} missing: ${id}`);
      };
      compare('flow', d.results, d.shares.flatMap((n) => plan.shares[n - 1] ?? []));
      compare('warm-up', d.warm, plan.warm);
      for (const e of d.errors) say(e);
      if (d.exit !== 0) say(`exit ${d.exit}`);
      green.push(...d.results.filter((r) => r.ok === true)); took.push(d.seconds);
    } catch (e) { say(`cannot be read: ${e}`); }
  }
  plan.shares.forEach((ids, i) => { if (!from.has(i + 1)) wrong.push(`share ${i + 1} is missing: ${ids.join(', ')}`); });
  const add = (k: 'states' | 'pictures') => green.reduce((n, r) => n + r[k], 0);
  took.sort((a, b) => a - b);
  const verdict = wrong.length ? 'RED' : notRun.size ? 'NOT RUN' : 'GREEN';
  const missing = [...notRun].map((n) => `Share ${n}: not run, GitHub didn't deliver the package.`);
  const text = [...missing, ...wrong.map((w) => `RED ${w}`), `${verdict}: ${green.length} of ${plan.shares.flat().length} flows green, ${add('states')} states, ${add('pictures')} pictures, ${from.size - notRun.size} of ${plan.shares.length} shares, ${took.length} machines: ${[took[0], took[took.length >> 1], took.at(-1)].map((s) => s?.toFixed(1)).join(', ')} s`].join('\n');
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, `\`\`\`\n${text}\n\`\`\`\n`);
  return wrong.length ? 1 : notRun.size ? 2 : 0;
}
