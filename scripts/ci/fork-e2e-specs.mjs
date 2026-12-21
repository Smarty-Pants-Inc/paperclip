// Fork-only: which e2e specs are the fork's own, not upstream's.
// scripts/__tests__/e2e-shard.test.mjs measures upstream's 85 s 16-shard ceiling over upstream's specs only (#2207's
// rule): the fork runs e2e on hosted shards, not upstream's 16 AWS shards, so its own specs are not counted against it.
// That test runs whole both in the fork's line CI and in the PR workflow the fork calls from upstream, so both gates
// read the same rule.
//
// A fork spec ends in `.fork.spec.ts`. The list names the fork specs that predate the suffix; new fork specs use it.
export const FORK_CARRIED_E2E_SPECS = new Set([
  "tests/e2e/agent-chat-reporting-chain-repair.spec.ts",
  "tests/e2e/agent-chat-runner-reply-permalink.spec.ts",
  "tests/e2e/definite-failure-settles-with-retry.spec.ts",
  "tests/e2e/hourly-backoff-person-input.spec.ts",
  "tests/e2e/phone-chat-input.spec.ts",
  "tests/e2e/phone-tab-bar.spec.ts",
  "tests/e2e/subtask-card-live-status.spec.ts",
]);

export const isForkSpec = (file) => /\.fork\.spec\.ts$/.test(file) || FORK_CARRIED_E2E_SPECS.has(file);
