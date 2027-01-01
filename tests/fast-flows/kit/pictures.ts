// What a person sees differently: each step's picture beside the one of the last green run on the main line. It only reports.
// A flow that is red or missing in a run on the line keeps the pictures of the run before.
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { PNG } from 'pngjs';
import { OTHER } from './names.ts';
import type { Delivery } from './sum.ts';
import type { Shot } from './result.ts';

// `flows` by id; `commit` is the one the pictures were taken of
export interface Album { commit: string; flows: Record<string, Shot[]> }
interface Box { x: number; y: number; w: number; h: number }
export interface Change { flow: string; step: string; look: string; before: string; after: string; pixels: number; box: Box; same: string }

const files = (dir: string) => fs.readdirSync(dir, { recursive: true }).map((f) => path.join(dir, String(f)));
const other = `, ${OTHER}`;

// A step goes by its words, not by its number: one more step before it doesn't make it another one.
const steps = (shots: Shot[]) => {
  const out = new Map<string, Shot>();
  for (const s of shots) { const words = s.step.replace(/^\d+ /, ''); let key = words; for (let k = 2; out.has(key); k++) key = `${words} (${k})`; out.set(key, s); }
  return out;
};

// The browser doesn't always round the edge of a corner the same way: a few pixels come out a shade or two different, also with one
// build on one machine. So fewer than FEW pixels, none of them by more than FAINT of 255, are no change. Nobody could see it.
const FEW = 100, FAINT = 8;
// Where two pictures differ, or null when they are the same. `same` is equal for two changes that look the same, so that a
// changed menu shows up once and not a thousand times.
export function differ(before: Buffer, after: Buffer): { pixels: number; box: Box; same: string } | null {
  const a = PNG.sync.read(before), b = PNG.sync.read(after), w = Math.max(a.width, b.width), h = Math.max(a.height, b.height);
  const at = (p: PNG, x: number, y: number) => (x < p.width && y < p.height ? p.data.readUInt32BE((y * p.width + x) * 4) : -1);
  let x0 = w, y0 = h, x1 = -1, y1 = -1, pixels = 0, most = 0;
  const far = (x: number, y: number) => { if (x >= a.width || x >= b.width || y >= a.height || y >= b.height) return 255; const i = (y * a.width + x) * 4, j = (y * b.width + x) * 4; return Math.max(...[0, 1, 2, 3].map((k) => Math.abs(a.data[i + k] - b.data[j + k]))); };
  for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (at(a, x, y) !== at(b, x, y)) { pixels++; if (most <= FAINT) most = Math.max(most, far(x, y)); x0 = Math.min(x0, x); x1 = Math.max(x1, x); y0 = Math.min(y0, y); y1 = y; }
  if (!pixels || (pixels < FEW && most <= FAINT)) return null;
  const hash = createHash('sha256').update(`${x0} ${y0} ${x1} ${y1}`);
  for (const p of [a, b]) for (let y = y0; y <= Math.min(y1, p.height - 1); y++) hash.update(p.data.subarray((y * p.width + x0) * 4, (y * p.width + Math.min(x1 + 1, p.width)) * 4));
  return { pixels, box: { x: x0, y: y0, w: x1 - x0 + 1, h: y1 - y0 + 1 }, same: hash.digest('hex') };
}

const safe = (s: string) => s.replace(/[&<>"]/g, (c) => `&#${c.charCodeAt(0)};`);
const count = (n: number, what: string) => `${n} ${what}${n === 1 ? '' : 's'}`;

function page(groups: Change[][], title: string, notes: string[], read: (c: Change, side: 'before' | 'after') => Buffer): string {
  const shown = (c: Change, side: 'before' | 'after') => {
    const bytes = read(c, side), w = bytes.readUInt32BE(16), h = bytes.readUInt32BE(20), pc = (n: number, of: number) => `${((n / of) * 100).toFixed(3)}%`;
    return `<figure><figcaption>${side}</figcaption><div><img loading="lazy" width="${w}" height="${h}" src="data:image/png;base64,${bytes.toString('base64')}" alt=""><i style="left:${pc(c.box.x, w)};top:${pc(c.box.y, h)};width:${pc(c.box.w, w)};height:${pc(c.box.h, h)}"></i></div></figure>`;
  };
  return `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>${safe(title)}</title>
<style>:root{color-scheme:light dark}body{font:15px/1.5 system-ui,sans-serif;margin:24px;max-width:1800px}h2{font-size:16px;margin:40px 0 4px}p{margin:4px 0}section>div{display:flex;gap:16px;align-items:flex-start;margin-top:8px}figure{margin:0;flex:1 1 0;min-width:0;max-width:max-content}figcaption{opacity:.7}figure div{position:relative}img{display:block;max-width:100%;height:auto;outline:1px solid #8886}i{position:absolute;outline:2px solid #e11;outline-offset:2px}</style>
<h1>${safe(title)}</h1>${notes.map((n) => `<p>${safe(n)}</p>`).join('')}
${groups.map(([c, ...more]) => `<section><h2>${safe(c.flow)}</h2><p>${safe(c.step)}${c.look ? ` (only in the ${safe(c.look)})` : ''}</p>${more.length ? `<details><summary>The same change on ${count(more.length, 'more step')}</summary>${more.map((m) => `<p>${safe(m.flow)}: ${safe(m.step)}</p>`).join('')}</details>` : ''}<div>${shown(c, 'before')}${shown(c, 'after')}</div></section>`).join('\n')}
`;
}

// RESULTS: what the machines delivered. BEFORE: the album of the line, or nothing yet. OUT gets `changes.html` and `list.md`, and in
// `album` what the next run is compared with.
export function pictures(results: string, before: string, out: string, commit: string, most = 200): Change[] {
  const all = files(results), png = new Map(all.filter((f) => f.endsWith('.png')).map((f) => [path.basename(f), f])), now: Album = { commit, flows: {} }, red: string[] = [];
  for (const f of all.filter((f) => f.endsWith('.result.json'))) for (const r of (JSON.parse(fs.readFileSync(f, 'utf8')) as Delivery).results) { if (r.ok && r.shots) now.flows[r.id] = r.shots; else red.push(r.id); }
  const album = path.join(before, 'album.json'), was: Album | null = before && fs.existsSync(album) ? JSON.parse(fs.readFileSync(album, 'utf8')) : null;
  const read = (c: Change, side: 'before' | 'after') => fs.readFileSync(side === 'before' ? path.join(before, c.before) : png.get(c.after)!);
  const changes: Change[] = [], notes: string[] = [], added: string[] = [], gone: string[] = [];
  for (const [flow, shots] of Object.entries(now.flows).sort(([a], [b]) => (a < b ? -1 : 1))) {
    const old = was?.flows[flow];
    if (!old) { added.push(flow); continue; }
    const a = steps(old), b = steps(shots);
    for (const [step, s] of b) {
      const o = a.get(step), look = step.endsWith(other) ? OTHER : '', words = look ? step.slice(0, -other.length) : step;
      if (!o) { if (!look) added.push(`${flow}: ${words}`); continue; }
      if (o.file === s.file || (look && changes.some((c) => c.flow === flow && c.step === words && !c.look))) continue;
      const c = { flow, step: words, look, before: o.file, after: s.file }, d = differ(read(c as Change, 'before'), read(c as Change, 'after'));
      if (d) changes.push({ ...c, ...d });
    }
    for (const step of a.keys()) if (!b.has(step) && !step.endsWith(other)) gone.push(`${flow}: ${step}`);
  }
  const groups = [...Map.groupBy(changes, (c) => c.same).values()].sort((a, b) => b.length - a.length), n = Object.keys(now.flows).length;
  const title = !was ? 'No pictures to compare with yet' : changes.length ? `${count(changes.length, 'step')} look${changes.length === 1 ? 's' : ''} different, ${count(groups.length, 'different change')}` : 'Every step looks the same';
  if (was) notes.push(`Compared with ${was.commit} on the main line: ${count(n, 'flow')}.`);
  if (red.length) notes.push(`Not compared, because they are red: ${red.join(', ')}.`);
  if (was && added.length) notes.push(`New, nothing to compare with: ${added.join(', ')}.`);
  if (gone.length) notes.push(`No longer there: ${gone.join(', ')}.`);
  if (groups.length > most) notes.push(`Only the ${most} most frequent changes are shown with their pictures; the list has all of them.`);
  fs.mkdirSync(path.join(out, 'album'), { recursive: true });
  if (changes.length) fs.writeFileSync(path.join(out, 'changes.html'), page(groups.slice(0, most), title, notes, read));
  const list = groups.slice(0, 100).map(([c, ...more]) => `- ${c.flow}: **${c.step}**${more.length ? `, and the same on ${count(more.length, 'more step')}` : ''}`);
  fs.writeFileSync(path.join(out, 'list.md'), [`### ${title}`, '', ...notes.map((t) => (t.length > 1500 ? t.slice(0, 1500) + ' …' : t) + '\n'), ...list, ...(groups.length > 100 ? [`- … and ${groups.length - 100} more`] : [])].join('\n') + '\n');
  fs.writeFileSync(path.join(out, 'changes.json'), JSON.stringify(changes, null, 1));
  // the album for the next run
  for (const id of red) if (was?.flows[id]) now.flows[id] = was.flows[id];
  for (const s of Object.values(now.flows).flat()) { const to = path.join(out, 'album', s.file); if (!fs.existsSync(to)) fs.copyFileSync(png.get(s.file) ?? path.join(before, s.file), to); }
  fs.writeFileSync(path.join(out, 'album', 'album.json'), JSON.stringify(now));
  console.log([title, ...notes].join('\n'));
  return changes;
}
