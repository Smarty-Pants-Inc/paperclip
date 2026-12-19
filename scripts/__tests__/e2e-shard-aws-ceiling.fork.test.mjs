// Fork-only. The fork runs e2e on 4 hosted shards, not upstream's 16 AWS shards, so its policy job skips upstream's
// "16-shard AWS partitioning ..." test (fix-line-ci.yml) and runs this one instead. It keeps that test's checks over
// every spec, and measures the 85 s ceiling over upstream's specs only, as #2207 does on future-line.
import assert from "node:assert/strict";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { defaultSuiteWeight, loadShardDurations } from "../general-server-shard.mjs";
import { EFFECTIVE_PARALLEL_SPEEDUP_4W, isSerialE2eSpec, listE2eSpecs, partitionE2eShards } from "../e2e-shard.mjs";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const durationsManifest = path.join(repoRoot, "scripts", "e2e-shard-durations.json");
const TARGET_AWS_SHARD_COUNT = 16;
// Specs the fork carries that are not on upstream master and predate the .fork.spec.ts suffix, plus the two Smoke Lab
// specs upstream has retired. New fork specs use the suffix.
const FORK_CARRIED_E2E_SPECS = new Set([
  "tests/e2e/agent-chat-reporting-chain-repair.spec.ts",
  "tests/e2e/agent-chat-runner-reply-permalink.spec.ts",
  "tests/e2e/definite-failure-settles-with-retry.spec.ts",
  "tests/e2e/hourly-backoff-person-input.spec.ts",
  "tests/e2e/phone-chat-input.spec.ts",
  "tests/e2e/phone-tab-bar.spec.ts",
  "tests/e2e/smoke-lab-p1-p4.spec.ts",
  "tests/e2e/smoke-lab-p5-p7.spec.ts",
  "tests/e2e/subtask-card-live-status.spec.ts",
]);
const isForkSpec = (file) => /\.fork\.spec\.ts$/.test(file) || FORK_CARRIED_E2E_SPECS.has(file);

test("16-shard AWS partitioning stays complete, segregated, and balanced, with upstream's specs under 85s", () => {
  const durations = loadShardDurations(durationsManifest);
  const specs = listE2eSpecs();
  const fallbackWeight = defaultSuiteWeight(durations);
  const wall = (shard) => {
    const serialSum = shard.files.reduce((sum, file) => sum + (durations[file] ?? fallbackWeight), 0);
    return shard.mode === "parallel" ? serialSum / EFFECTIVE_PARALLEL_SPEEDUP_4W : serialSum;
  };
  const shards = partitionE2eShards(specs, TARGET_AWS_SHARD_COUNT, durations, {
    parallelWorkers: EFFECTIVE_PARALLEL_SPEEDUP_4W,
  });
  assert.equal(shards.length, TARGET_AWS_SHARD_COUNT);
  assert.deepEqual(shards.flatMap((shard) => shard.files).sort(), [...specs].sort());
  for (const shard of shards) {
    assert.ok(shard.files.length > 0, "no 16-shard bucket may be empty");
    const serialCount = shard.files.filter(isSerialE2eSpec).length;
    assert.ok(
      serialCount === 0 || serialCount === shard.files.length,
      `16-shard bucket must not mix serial and parallel specs: ${shard.files.join(", ")}`,
    );
  }
  const wallWeights = shards.map(wall);
  const heaviest = Math.max(...wallWeights);
  const totalWall = wallWeights.reduce((sum, weight) => sum + weight, 0);
  const largestSerialSpec = Math.max(
    0,
    ...specs.filter(isSerialE2eSpec).map((file) => durations[file] ?? fallbackWeight),
  );
  const bound = Math.max((totalWall / TARGET_AWS_SHARD_COUNT) * 1.15, largestSerialSpec);
  assert.ok(
    heaviest <= bound,
    `heaviest 16-shard bucket ${Math.round(heaviest)}ms exceeds the balance bound (${Math.round(bound)}ms)`,
  );
  const upstreamShards = partitionE2eShards(specs.filter((file) => !isForkSpec(file)), TARGET_AWS_SHARD_COUNT, durations, {
    parallelWorkers: EFFECTIVE_PARALLEL_SPEEDUP_4W,
  });
  const heaviestUpstream = Math.max(...upstreamShards.map(wall));
  assert.ok(
    heaviestUpstream <= 85_000,
    `heaviest 16-shard bucket of upstream's specs ${Math.round(heaviestUpstream)}ms exceeds 85s Phase 5 ceiling`,
  );
});
