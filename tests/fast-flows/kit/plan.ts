// Which flows run on which machine.
import { createHash } from 'node:crypto';
import type { Flow, Share, Times, Unit } from './types.ts';

// Three letters from a flow's name. No Z: flows search for "zzz" where nothing is to be found, and the search also takes names that are only like it.
const abc = 'BCDEFGHIJKLMNOPQRSTUVWXY';
export const lettersOf = (id: string) => [...createHash('sha256').update(id).digest().subarray(0, 3)].map((b) => abc[b % abc.length]).join('');

export function unitsOf(flows: Map<string, Flow<any>>, sizes: string[], only: RegExp, copies: number): Unit[] {
  const out: Unit[] = [], seen = new Set<string>(), taken = new Set<string>();
  for (let copy = 1; copy <= copies; copy++) for (const f of flows.values()) for (const role of Object.keys(f.roles)) for (const size of f.sizes ?? sizes) {
    const id = `${f.name} | ${role} | ${size}${copy > 1 ? ` | ${copy}` : ''}`;
    if (seen.has(id)) throw Error('duplicate id: ' + id);
    seen.add(id);
    let letters = lettersOf(id);
    for (let k = 1; taken.has(letters); k++) letters = lettersOf(`${id} ${k}`);
    taken.add(letters);
    if (!only.test(id)) continue;
    out.push({ id, flow: f.name, role, size, person: `${role}-${letters.toLowerCase()}`, letters });
  }
  if (!out.length) throw Error('no flow selected');
  return out;
}

// Each machine runs `workers` flows side by side, so the work is cut into that many rows for each machine: the longest flow first,
// each to the row that is shortest so far. A flow that no run has measured yet counts as an average one.
export function cut(units: Unit[], times: Times, machines: number, workers: number): Share[] {
  const known = Object.values(times.flows), average = known.length ? known.reduce((a, b) => a + b) / known.length : 1;
  const seconds = (u: Unit) => times.open + (times.flows[`${u.flow} | ${u.role} | ${u.size}`] ?? average);
  const rows = Array.from({ length: machines * workers }, () => ({ units: [] as Unit[], seconds: 0 }));
  for (const u of [...units].sort((a, b) => seconds(b) - seconds(a))) {
    const row = rows.reduce((least, r) => (r.seconds < least.seconds ? r : least));
    row.units.push(u); row.seconds += seconds(u);
  }
  // the longest row together with the shortest one, so that the machines have about the same work, too
  rows.sort((a, b) => b.seconds - a.seconds);
  return Array.from({ length: machines }, (_, m) => {
    const mine = Array.from({ length: workers }, (_, k) => rows[k * machines + (k % 2 ? machines - 1 - m : m)]);
    return { units: mine.flatMap((r) => r.units).sort((a, b) => seconds(b) - seconds(a)),
      seconds: Math.max(...mine.map((r) => r.seconds)), work: mine.reduce((a, r) => a + r.seconds, 0) };
  });
}
