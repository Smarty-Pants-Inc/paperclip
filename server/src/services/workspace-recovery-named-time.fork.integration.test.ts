// Fork: the files of a failed run are saved from its sandbox. The provider refused to start that sandbox again and named the time
// from which it does. The next try is made then, not at the end of a growing delay that passes it by minutes.
import { environmentResumeErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { readSystemRecovery } from "./system-recovery-state.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";
import { action, makeRetryDue, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
const refused = (unavailableUntil?: Date) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "resume refused",
  data: environmentResumeErrorData(Object.assign(new Error("resume refused"), { status: 429, ...(unavailableUntil ? { unavailableUntil: unavailableUntil.toISOString() } : {}) })) });

describe("a sandbox whose provider names when it starts again", () => {
  useWorkspaceRecoveryFixture(targets);
  afterEach(() => { vi.useRealTimers(); });

  it("is asked for the files at that time", async () => {
    const f = await seed(), state = async () => readSystemRecovery((await action(f.actionId)).evidence)!;
    const until = new Date(Date.now() + 13 * 60_000);
    f.runtime.resumeRunLease.mockRejectedValue(refused(until));
    await recoverRetainedWorkspace(f.input);
    expect(await state()).toMatchObject({ state: "scheduled", nextAttemptAt: until.getTime(), providerCooldownAt: until.getTime() });
    // Without a time the ordinary delay stands.
    await makeRetryDue(f.actionId);
    f.runtime.resumeRunLease.mockRejectedValue(refused());
    await recoverRetainedWorkspace(f.input);
    expect(await state()).toMatchObject({ state: "scheduled", providerCooldownAt: null });
  }, 30_000);

  it("is asked at a near time too, not at the end of the longer ordinary delay", async () => {
    const f = await seed(), state = async () => readSystemRecovery((await action(f.actionId)).evidence)!;
    const began = Date.now(), until = began + 6_000;
    vi.useFakeTimers({ toFake: ["Date"], now: began });
    f.runtime.resumeRunLease.mockRejectedValue(refused(new Date(until)));
    await recoverRetainedWorkspace(f.input);
    expect(await state()).toMatchObject({ state: "scheduled", nextAttemptAt: until, providerCooldownAt: until });
    vi.setSystemTime(until - 1);
    await recoverRetainedWorkspace(f.input);
    expect(f.runtime.resumeRunLease, "before the provider's time").toHaveBeenCalledTimes(1);
    // The provider names a near time again: the tries are few, so from here on they are spread out as before.
    f.runtime.resumeRunLease.mockRejectedValue(refused(new Date(until + 6_000)));
    vi.setSystemTime(until);
    await recoverRetainedWorkspace(f.input);
    expect(f.runtime.resumeRunLease, "at the provider's time").toHaveBeenCalledTimes(2);
    const again = await state();
    expect(again).toMatchObject({ state: "scheduled", providerCooldownAt: until + 6_000 });
    expect(again.nextAttemptAt! - until).toBeGreaterThan(40_000);
  }, 30_000);

  it("is not waited for beyond the half hour of the whole recovery", async () => {
    const f = await seed();
    f.runtime.resumeRunLease.mockRejectedValue(refused(new Date(Date.now() + 31 * 60_000)));
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)).toMatchObject({ state: "exhausted", nextAttemptAt: null });
  }, 30_000);
});
