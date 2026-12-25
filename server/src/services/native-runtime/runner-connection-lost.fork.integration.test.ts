// Fork: when the connection to a sandbox's Runner is lost for good in the middle of a turn, the turn must hear of it. The transport asks
// the registration for its `failure` once, right after `activate`, and the connection is opened later, when the process has started.
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { createNativeRunnerExecutionDriver } from "./native-runner-execution-driver.js";

const outbound = vi.hoisted(() => ({ connect: vi.fn() }));
vi.mock("../../realtime/runner-prp-outbound.js", () => ({ connectRunnerPrpIngress: outbound.connect }));

type Authority = Parameters<NonNullable<ReturnType<typeof createNativeRunnerExecutionDriver>["controlPlaneRegistration"]>>[0];

describe("the connection to a sandbox's Runner", () => {
  let authenticated!: () => void, refused!: (error: Error) => void, lost!: (error: Error) => void, started!: () => void;
  beforeEach(() => {
    const ready = new Promise<void>((resolve, reject) => { authenticated = resolve; refused = reject; });
    const failure = new Promise<never>((_resolve, reject) => { lost = reject; });
    ready.catch(() => undefined); failure.catch(() => undefined);
    outbound.connect.mockReset().mockReturnValue({ ready, failure, quiesce: vi.fn(), close: vi.fn(async () => {}) });
  });

  /** Does what the transport does: activates, and asks for `failure` at once, while the process is still starting. */
  async function connection() {
    const endpoint: RunnerIngressEndpoint = { kind: "authenticated_websocket", websocketUrl: "wss://sandbox.example/runner",
      secretHeaders: [], generation: "1", refresh: vi.fn(), close: vi.fn(async () => {}) };
    const driver = createNativeRunnerExecutionDriver({
      target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", leaseId: "lease",
        effectiveCapabilities: { runnerWebSocketIngress: true }, getRunnerIngressEndpoint: async () => endpoint } as unknown as AdapterExecutionTarget,
      binding: { companyId: "company", issueId: "issue", agentId: "agent", runId: "run" }, runnerIngressAuthorized: true,
      prepareRemote: async () => {}, processStarted: new Promise<void>(resolve => { started = resolve; }),
    });
    const registration = await driver.controlPlaneRegistration!({ queueCommand: vi.fn() } as unknown as Authority);
    await registration.activate!();
    const heard: string[] = [];
    void registration.failure?.catch((error: Error) => heard.push(error.message));
    started();
    await vi.waitFor(() => expect(outbound.connect).toHaveBeenCalledOnce());
    return { registration, heard };
  }

  it("tells the turn when it is lost for good after the Runner had signed in", async () => {
    const { registration, heard } = await connection();
    authenticated();
    await registration.ready!();
    expect(heard).toEqual([]);
    lost(new Error("runner_ingress_unavailable: Runner ingress connection failed."));
    await vi.waitFor(() => expect(heard).toEqual(["runner_ingress_unavailable: Runner ingress connection failed."]));
  });

  it("reports a Runner that never signed in only as a start that failed", async () => {
    const { registration, heard } = await connection();
    const error = new Error("runner_ingress_unavailable: Runner ingress connection failed.");
    refused(error); lost(error);
    await expect(registration.ready!()).rejects.toBe(error);
    await new Promise(resolve => setImmediate(resolve));
    expect(heard).toEqual([]);
  });
});
