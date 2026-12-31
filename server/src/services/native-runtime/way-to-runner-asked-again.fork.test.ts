// Fork: which refusals of the way to a Runner are asked again, how often and for how long. The start itself: way-to-runner-asked-again.fork.integration.test.ts.
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { environmentRunnerIngressErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, PluginEnvironmentRunnerIngressError } from "@paperclipai/plugin-sdk";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { createNativeRunnerExecutionDriver } from "./native-runner-execution-driver.js";

const { WORKER_ERROR, TIMEOUT } = PLUGIN_RPC_ERROR_CODES;
const refusal = (httpStatus?: number, code: number = WORKER_ERROR) => new JsonRpcCallError({ code, message: "Boat Pi history staging requires private Boat file PUT",
  data: httpStatus === undefined ? undefined : environmentRunnerIngressErrorData(new PluginEnvironmentRunnerIngressError({ phase: "private_preview", httpStatus })) });
const endpoint = { kind: "authenticated_websocket", websocketUrl: "wss://sandbox.invalid/api/runner/v1/connect/run", secretHeaders: [], generation: "1",
  refresh: async () => endpoint, close: async () => {} } as never;

beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });

/** Answers in turn; `takes` is how long each asking takes. */
async function start(answers: (Error | null)[], takes = 0) {
  const asked: number[] = [], from = Date.now();
  const driver = createNativeRunnerExecutionDriver({ binding: { companyId: "company", agentId: "agent", issueId: "issue", runId: "run" } as never, runnerIngressAuthorized: true,
    processStarted: new Promise<void>(() => {}), prepareRemote: async () => {},
    target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", leaseId: "lease", effectiveCapabilities: { runnerWebSocketIngress: true },
      getRunnerIngressEndpoint: async () => {
        const answer = answers[asked.push(Date.now() - from) - 1];
        if (takes) await new Promise(resolve => setTimeout(resolve, takes));
        if (answer) throw answer;
        return endpoint;
      } } as unknown as AdapterExecutionTarget });
  const outcome = driver.controlPlaneRegistration!({} as never).then(() => "started", (error: Error) => error);
  await vi.advanceTimersByTimeAsync(120_000);
  return { asked, outcome: await outcome };
}

it.each([["a file it could not lay", undefined], ["HTTP 502", 502], ["HTTP 429", 429]])("asks again after %s", async (_name, status) => {
  expect(await start([refusal(status), null])).toEqual({ asked: [0, 2_000], outcome: "started" });
});

it("asks three times and then says the last refusal", async () => {
  const last = refusal();
  const { asked, outcome } = await start([refusal(), refusal(), last, null]);
  expect(asked).toEqual([0, 2_000, 7_000]);
  expect(outcome).toBe(last);
});

it("begins no asking after 30 seconds", async () => {
  expect((await start([refusal(), refusal(), null], 20_000)).asked).toEqual([0, 22_000]);
});

it.each([["a refused sign-in", refusal(403)], ["a refusal of this request", refusal(404)], ["no answer in time", refusal(undefined, TIMEOUT)],
  ["the server's own check", new Error("Sandbox provider returned an invalid runner ingress endpoint.")]])("doesn't ask again after %s", async (_name, error) => {
  const { asked, outcome } = await start([error, null]);
  expect(asked).toEqual([0]);
  expect(outcome).toBeInstanceOf(Error);
});
