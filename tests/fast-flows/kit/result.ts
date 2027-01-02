// One run's results from the tool's own report: every flow with its verdict, its seconds and, when red, the step.
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { OPEN } from './names.ts';
import type { Times, Unit } from './types.ts';

export interface Result { id: string; ok: boolean; seconds: number; open: number; states: number; pictures: number; step?: string; error?: string; picture?: string; shots?: Shot[] }
// One picture: the step it shows, and its file, which is named after what is in it.
export interface Shot { step: string; file: string }

// Throws when the report isn't exactly one attempt of each of these flows.
export function read(output: string, units: Unit[], code: number, looks: number, keep?: string): Result[] {
  const { run, schemaVersion } = JSON.parse(fs.readFileSync(path.join(output, 'report.json'), 'utf8'));
  if (schemaVersion !== 'report-1') throw Error('unknown report version ' + schemaVersion);
  const missing = new Set(units.map((u) => u.id)), out: Result[] = [];
  for (const r of run.results) {
    const id = r.titlePath.at(-1), a = r.attempts[0];
    if (!missing.delete(id)) throw Error('unknown or repeated flow: ' + id);
    if (r.attempts.length !== 1 || r.repeat || !['passed', 'failed'].includes(r.status) || a.status !== r.status) throw Error(`${id}: ${r.attempts.length} attempts, ${r.status}`);
    const ok = r.status === 'passed', steps = a.steps.filter((s: any) => s.api === 'test.step'), red = steps.findLast((s: any) => s.status !== 'passed');
    const open = (steps.find((s: any) => s.label === OPEN)?.durationMs ?? 0) / 1000;
    const states = steps.filter((s: any) => /^\d+ /.test(s.label) && s.status === 'passed').length;
    const taken: [string, string][] = a.steps.filter((s: any) => s.api === 'app.screenshot' && s.status === 'passed').map((s: any) => [s.label, a.artifacts.find((x: any) => x.kind === 'screenshot' && x.producer?.stepId === s.id)?.path]);
    const there = taken.filter(([, s]) => s && fs.statSync(path.join(output, 'results', s), { throwIfNoEntry: false })?.size).length;
    if (ok && (red || !states || there !== states * looks)) throw Error(`${id}: ${states} states, ${there} pictures`);
    const shots = ok && keep ? taken.map(([step, s]) => {
      const bytes = fs.readFileSync(path.join(output, 'results', s)), file = createHash('sha256').update(bytes).digest('hex').slice(0, 24) + '.png';
      fs.writeFileSync(path.join(keep, file), bytes);
      return { step, file };
    }) : undefined;
    const picture = a.artifacts.findLast((x: any) => x.kind === 'screenshot')?.path;
    out.push({ id, ok, seconds: a.durationMs / 1000 - open, open, states, pictures: there, ...(shots && { shots }),
      ...(ok ? {} : { step: red?.label ?? 'outside a step', error: String(a.error?.message ?? r.status).split('\n').slice(0, 6).join('\n'), picture: picture && path.join(output, 'results', picture) }) });
  }
  if (missing.size) throw Error('not in the report: ' + [...missing].join(', '));
  if (run.errors.length || run.exitCode !== code || code !== Number(out.some((r) => !r.ok))) throw Error(`the report says ${run.exitCode}, the tool ${code}: ${JSON.stringify(run.errors).slice(0, 500)}`);
  return out;
}

const middle = (a: number[]) => [...a].sort((x, y) => x - y)[a.length >> 1];

// The seconds of each flow, from one or more runs: the middle one of what was measured.
export function times(runs: Result[][], before: Times): Times {
  const all = new Map<string, number[]>(), opens: number[] = [];
  for (const r of runs.flat()) if (r.ok) {
    const id = r.id.split(' | ').slice(0, 3).join(' | ');
    all.set(id, [...(all.get(id) ?? []), r.seconds]);
    opens.push(r.open);
  }
  const flows = { ...before.flows, ...Object.fromEntries([...all].map(([id, s]) => [id, +middle(s).toFixed(2)])) };
  return { open: opens.length ? +middle(opens).toFixed(2) : before.open, flows: Object.fromEntries(Object.entries(flows).sort(([a], [b]) => (a < b ? -1 : 1))) };
}
