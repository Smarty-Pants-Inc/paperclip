#!/usr/bin/env node
// Fork-only CI check, run by the policy job's "Test e2e shard partition" step in .github/workflows/fix-line-ci.yml.
// The fork runs e2e on 5 hosted shards, not upstream's 16 AWS shards, so that step skips upstream's
// "16-shard AWS partitioning ..." test by name and runs this check instead. It keeps that test's checks over every
// spec, and measures the 85 s ceiling over upstream's specs only, as #2207 does on future-line.
// Exit 1 when a check fails.
import path from "node:path";
import { fileURLToPath } from "node:url";

import { defaultSuiteWeight, loadShardDurations } from "../general-server-shard.mjs";
import { EFFECTIVE_PARALLEL_SPEEDUP_4W, isSerialE2eSpec, listE2eSpecs, partitionE2eShards } from "../e2e-shard.mjs";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const durationsManifest = path.join(repoRoot, "scripts", "e2e-shard-durations.json");
const TARGET_AWS_SHARD_COUNT = 16;
const CEILING_MS = 85_000;
// Specs the fork carries that are not on upstream master and predate the .fork.spec.ts suffix, plus the two Smoke Lab
// specs upstream has retired. New fork specs use the suffix.
export const FORK_CARRIED_E2E_SPECS = new Set([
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
export const isForkSpec = (file) => /\.fork\.spec\.ts$/.test(file) || FORK_CARRIED_E2E_SPECS.has(file);

// Returns the list of failed checks; empty when the split is complete, segregated, balanced, and upstream's specs fit.
export function checkAwsCeiling({ specs = listE2eSpecs(), durations = loadShardDurations(durationsManifest) } = {}) {
  const failures = [];
  const fallbackWeight = defaultSuiteWeight(durations);
  const wall = (shard) => {
    const serialSum = shard.files.reduce((sum, file) => sum + (durations[file] ?? fallbackWeight), 0);
    return shard.mode === "parallel" ? serialSum / EFFECTIVE_PARALLEL_SPEEDUP_4W : serialSum;
  };
  const shards = partitionE2eShards(specs, TARGET_AWS_SHARD_COUNT, durations, {
    parallelWorkers: EFFECTIVE_PARALLEL_SPEEDUP_4W,
  });
  if (shards.length !== TARGET_AWS_SHARD_COUNT) failures.push(`expected ${TARGET_AWS_SHARD_COUNT} buckets, got ${shards.length}`);
  const placed = shards.flatMap((shard) => shard.files).sort();
  if (JSON.stringify(placed) !== JSON.stringify([...specs].sort())) failures.push("the 16-shard buckets do not hold every spec exactly once");
  for (const shard of shards) {
    if (shard.files.length === 0) failures.push("no 16-shard bucket may be empty");
    const serialCount = shard.files.filter(isSerialE2eSpec).length;
    if (serialCount !== 0 && serialCount !== shard.files.length) {
      failures.push(`16-shard bucket must not mix serial and parallel specs: ${shard.files.join(", ")}`);
    }
  }
  const wallWeights = shards.map(wall);
  const heaviest = Math.max(...wallWeights);
  const totalWall = wallWeights.reduce((sum, weight) => sum + weight, 0);
  const largestSerialSpec = Math.max(0, ...specs.filter(isSerialE2eSpec).map((file) => durations[file] ?? fallbackWeight));
  const bound = Math.max((totalWall / TARGET_AWS_SHARD_COUNT) * 1.15, largestSerialSpec);
  if (heaviest > bound) {
    failures.push(`heaviest 16-shard bucket ${Math.round(heaviest)}ms exceeds the balance bound (${Math.round(bound)}ms)`);
  }
  const upstreamShards = partitionE2eShards(specs.filter((file) => !isForkSpec(file)), TARGET_AWS_SHARD_COUNT, durations, {
    parallelWorkers: EFFECTIVE_PARALLEL_SPEEDUP_4W,
  });
  const heaviestUpstream = Math.max(...upstreamShards.map(wall));
  if (heaviestUpstream > CEILING_MS) {
    failures.push(`heaviest 16-shard bucket of upstream's specs ${Math.round(heaviestUpstream)}ms exceeds 85s Phase 5 ceiling`);
  }
  return { failures, heaviest, heaviestUpstream, bound };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const { failures, heaviest, heaviestUpstream, bound } = checkAwsCeiling();
  for (const failure of failures) console.error(`::error::${failure}`);
  console.log(
    `[e2e-aws-ceiling] ${failures.length ? "FAIL" : "PASS"}: all specs heaviest ${Math.round(heaviest)}ms (balance bound ${Math.round(bound)}ms); ` +
      `upstream's specs heaviest ${Math.round(heaviestUpstream)}ms (ceiling ${CEILING_MS}ms)`,
  );
  process.exitCode = failures.length ? 1 : 0;
}
