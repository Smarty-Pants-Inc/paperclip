import assert from "node:assert/strict";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { loadShardDurations } from "../general-server-shard.mjs";
import {
  EFFECTIVE_PARALLEL_SPEEDUP,
  SERIAL_SPECS,
  SERIAL_SLOWDOWN_2W,
  listE2eSpecs,
  partitionE2eShards,
} from "../e2e-shard.mjs";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const durationsManifest = path.join(repoRoot, "scripts", "e2e-shard-durations.json");
const SHARD_COUNT = 4;

test("partitioning names any serial spec that has no duration weight", () => {
  const missingSpec = "tests/e2e/new-serial-spec-without-weight.spec.ts";
  SERIAL_SPECS.push(path.posix.basename(missingSpec));
  try {
    const durations = loadShardDurations(durationsManifest);
    assert.throws(
      () => partitionE2eShards([...listE2eSpecs(), missingSpec], SHARD_COUNT, durations, {
        parallelWorkers: EFFECTIVE_PARALLEL_SPEEDUP,
        serialSlowdown: SERIAL_SLOWDOWN_2W,
      }),
      (error) => {
        assert.ok(error.message.includes(missingSpec), `error must name the missing serial spec, got: ${error.message}`);
        assert.match(error.message, /scripts\/e2e-shard-durations\.json/);
        return true;
      },
    );
  } finally {
    SERIAL_SPECS.pop();
  }
});
