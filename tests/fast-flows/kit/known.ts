import fs from 'node:fs';

interface Entry {
  flow: string; role: string; size: string; step: string; errorPrefix: string;
  entered: string; expires: string;
}

function day(date: string): number {
  const time = Date.parse(date);
  if (typeof date !== 'string' || !Number.isFinite(time) || new Date(time).toISOString().slice(0, 10) !== date)
    throw Error(`expected a UTC date (YYYY-MM-DD), got ${date}`);
  return time;
}

// Validate the entire list, even entries that did not fail today. Expiry is exclusive.
export function readKnown(file: string) {
  const rows: Entry[] = JSON.parse(fs.readFileSync(file, 'utf8'));
  if (!Array.isArray(rows)) throw Error('expected a list of known reds');
  const byId = new Map<string, Entry>();
  const now = Date.now();
  for (const entry of rows) {
    const { flow, role, size, step, errorPrefix, entered, expires } = entry;
    if (![flow, role, size, step, errorPrefix].every((s) => typeof s === 'string' && s.trim()) ||
        [flow, role, size].some((s) => s.includes(' | '))) throw Error('expected flow, role, size, step and errorPrefix');
    const id = [flow, role, size].join(' | ');
    const start = day(entered), end = day(expires);
    if (byId.has(id)) throw Error(`${id}: listed twice`);
    if (end <= start || end - start > 7 * 86400000) throw Error(`${id}: expiry must be one to seven days after entry`);
    if (start > now) throw Error(`${id}: entry starts in the future (${entered})`);
    if (end <= now) throw Error(`${id}: expired on ${expires}`);
    byId.set(id, entry);
  }
  return byId;
}
