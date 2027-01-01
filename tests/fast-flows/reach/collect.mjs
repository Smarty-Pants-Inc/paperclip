// Join only a complete measurement of one plan. Never publish a partial map as usable.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';

const [planFile, directory, destination] = process.argv.slice(2);
const plan = JSON.parse(fs.readFileSync(planFile, 'utf8'));
const missing = new Set(plan.shares.flat());
assert(missing.size && missing.size === plan.shares.flat().length, 'invalid plan');
const flows = [];
for (const file of fs.readdirSync(directory, { recursive: true })) {
  if (!file.endsWith('.jsonl')) continue;
  for (const line of fs.readFileSync(path.join(directory, file), 'utf8').trim().split('\n')) {
    const { id, run, page, server } = JSON.parse(line);
    assert.equal(run, plan.run, 'wrong run');
    assert(missing.delete(id), 'duplicate or unknown flow: ' + id);
    assert(page.length && server.length, 'empty coverage: ' + id);
    flows.push({ id, page, server });
  }
}
console.log('Chosen: %d. Measured: %d. Missing: %d.', plan.shares.flat().length, flows.length, missing.size);
assert.equal(missing.size, 0, 'missing: ' + [...missing].join(', '));
fs.writeFileSync(destination, JSON.stringify({
  version: 1, commit: process.env.GITHUB_SHA, run: plan.run, measuredAt: new Date().toISOString(), flows,
}));
