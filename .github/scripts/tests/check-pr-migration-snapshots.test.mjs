import { test } from 'node:test';
import assert from 'node:assert/strict';
import { checkSnapshotPreservation, parseNameStatus } from '../check-pr-migration-snapshots.mjs';

const meta = (name) => `packages/db/src/migrations/meta/${name}`;
const nameStatus = (...entries) => entries.map((entry) => entry.join('\0')).join('\0') + '\0';

test("fails #408's rename of 0518 to 0523", () => {
  const result = checkSnapshotPreservation(parseNameStatus(nameStatus(['R099', meta('0518_snapshot.json'), meta('0523_snapshot.json')])));
  assert.equal(result.passed, false);
  assert.match(result.message, /renamed packages\/db\/src\/migrations\/meta\/0518_snapshot\.json -> .*0523_snapshot\.json/);
});

test('fails a deleted snapshot', () => {
  const result = checkSnapshotPreservation(parseNameStatus(nameStatus(['D', meta('0519_snapshot.json')])));
  assert.equal(result.passed, false);
  assert.match(result.message, /deleted .*0519_snapshot\.json/);
});

test('passes added snapshots and a changed journal', () => {
  const result = checkSnapshotPreservation(parseNameStatus(nameStatus(
    ['A', meta('0525_snapshot.json')], ['M', meta('_journal.json')], ['M', meta('0524_snapshot.json')],
  )));
  assert.equal(result.passed, true);
});

test('passes an upstream merge that takes upstream snapshots', () => {
  const result = checkSnapshotPreservation(parseNameStatus(nameStatus(['D', meta('0491_snapshot.json')])), { upstreamMerge: true });
  assert.equal(result.passed, true);
});
