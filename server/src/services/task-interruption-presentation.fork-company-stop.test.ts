import { expect, it } from "vitest";
import { projectTaskInterruption } from "./task-interruption-presentation.js";

const task = { id: "task", companyId: "team", status: "in_progress", assigneeAgentId: "worker", projectId: null };
const run = { id: "turn", agentId: "worker", status: "cancelled", errorCode: "company_emergency_stop",
  scheduledRetryAt: null, livenessState: null, resultJson: {} };
const now = Date.now();
const resumed = { status: "active", pauseReason: null, lastResumedAt: new Date(now - 119_999) };
const input = { run, company: resumed, paused: false, approval: false };

it("bounds the company Resume hint without changing Retry permission", () => {
  expect(projectTaskInterruption(task, input, now)).toMatchObject({ state: "failed", canRetry: true,
    companyStopContinuation: { until: new Date(now + 1).toISOString() } });
  expect(projectTaskInterruption(task, input, now + 1)).not.toHaveProperty("companyStopContinuation");
  expect(projectTaskInterruption(task, { ...input, freshContinuation: { state: "continuing" } }, now + 1))
    .toMatchObject({ state: "working", canRetry: false, companyStopContinuation: "planned" });
});

it("recognizes the lifecycle worker's company stamp but not a personal Stop, chat, or unrelated failure", () => {
  const lifecycle = { ...run, errorCode: "cancelled", resultJson: { pauseStop: { companyPauseReason: "emergency_stop" },
    cancellation: { initiator: { type: "system" }, expected: true, reason: "Agent lifecycle stop requested" } } };
  expect(projectTaskInterruption(task, { ...input, run: lifecycle }, now)).toHaveProperty("companyStopContinuation");
  for (const change of [
    { run: { ...run, resultJson: { personStopped: true } } },
    { run: { ...run, errorCode: "cancelled" } },
    { run: { ...run, status: "failed", errorCode: "other" } },
    { company: { ...resumed, status: "paused" } },
    { approval: true },
  ]) expect(projectTaskInterruption(task, { ...input, ...change }, now)).not.toHaveProperty("companyStopContinuation");
  expect(projectTaskInterruption({ ...task, conversationAgentId: "worker" }, input, now)).not.toHaveProperty("companyStopContinuation");
});
