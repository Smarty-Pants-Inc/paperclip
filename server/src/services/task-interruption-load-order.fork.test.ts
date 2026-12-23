// Fork: the server's files import each other in circles. Opened through this one first, task-interruption-presentation.ts is
// read before the reasons are there. It must know them all the same when it is asked. Keep this import the first.
import * as dispatch from "../modules/run-dispatch/index.js";
import { expect, it } from "vitest";
import { projectTaskInterruption } from "./task-interruption-presentation.js";

it.each(["WORKSPACE_BUSY_RETRY_REASON", "AI_CONNECTION_BUSY_RETRY_REASON", "AI_CONNECTION_POOL_WAIT_RETRY_REASON", "PROVIDER_LIMIT_WAIT_RETRY_REASON",
  "RUNNER_REVISION_WAIT_RETRY_REASON", "RUNTIME_UPDATE_WAIT_RETRY_REASON"] as const)("a run that waits longer than planned still waits: %s", name => {
  const now = Date.now();
  const issue = { id: "issue", companyId: "company", assigneeAgentId: "agent", status: "in_progress" } as Parameters<typeof projectTaskInterruption>[0];
  const run = { id: "run", agentId: "agent", status: "scheduled_retry", scheduledRetryReason: dispatch[name], scheduledRetryAt: new Date(now - 60 * 60_000),
    createdAt: new Date(now - 2 * 60 * 60_000), resultJson: null } as unknown as NonNullable<Parameters<typeof projectTaskInterruption>[1]["run"]>;
  expect(projectTaskInterruption(issue, { run, agent: { status: "idle", pauseReason: null } as never, paused: false, approval: false }, now))
    .toMatchObject({ state: "working", canRetry: false });
});
