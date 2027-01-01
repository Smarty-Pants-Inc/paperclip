import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { codexSemanticToolSpecs } from "../drivers/codex/codex-app-server-driver.js";
import { authorizedToolSetForProvider, createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * Ours: a warm run gets its own tool list, and a run attachment staged for the target run with a different tool list
 * is refused (`native_runner_staged_attachment_tools_changed`). The attach acquires the new run's control-plane
 * registration first, overlapped with the attach readiness wait. The refusal must release that registration exactly
 * once, keep the prior run's route, and queue no run.attach.
 */
it("releases the overlapped attach registration once when a staged attachment's tool list changed", async () => {
  const stateDirectory = await mkdtemp(join(tmpdir(), "runnerd-staged-tools-refusal-"));
  const server = createServer();
  const authorities = new Map<string, DurablePrpControlPlane>();
  const released: string[] = [];
  server.on("upgrade", (request, socket, head) => {
    const route = request.url ?? "";
    const authority = authorities.get(route);
    if (!authority) {
      socket.destroy();
      return;
    }
    authority.handleUpgrade(request, socket, route, head);
  });
  await new Promise<void>(resolveListen => server.listen(0, "127.0.0.1", resolveListen));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected staged tools refusal test listener");
  let registrationCount = 0;
  const bundle = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(stateDirectory),
    stateDirectory,
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    controlPlaneRegistration: async authority => {
      registrationCount += 1;
      const route = `/runner-${registrationCount}`;
      authorities.set(route, authority);
      return {
        connectUrl: `ws://127.0.0.1:${address.port}${route}`,
        release: () => {
          released.push(route);
          if (authorities.get(route) === authority) authorities.delete(route);
        },
      };
    },
  });
  bundle.transport.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
  const priorTools = [{ name: "resolve_review", description: "Resolve review.", inputSchema: { type: "object" } }];
  const changedTools = [{ name: "call_api", description: "Call API.", inputSchema: { type: "object" } }];
  const queued = vi.spyOn(DurablePrpControlPlane.prototype, "queueCommand");
  let runnerPid: number | null = null;
  try {
    await bundle.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [...priorTools, ...codexSemanticToolSpecs()] });
    runnerPid = bundle.evidence().runnerPid;
    const core = authorities.get("/runner-1")!;
    const target = { ...core.store.state.identity, runId: "run-staged-tools", turnId: "turn-staged-tools", itemId: "item-staged-tools" };
    // The target run's attachment, staged durably with the prior tool list.
    const template = structuredClone(core.store.state.runAttachTemplate) as Record<string, unknown>;
    core.stageRunAttachment(target, { ...template, authorizedTools: authorizedToolSetForProvider("codex", [...priorTools, ...codexSemanticToolSpecs()]) });
    const attachesBefore = queued.mock.calls.filter(([type]) => type === "run.attach").length;

    await expect(bundle.transport.attachRun!({
      runId: target.runId, turnId: target.turnId, itemId: target.itemId, dynamicTools: changedTools,
    })).rejects.toThrow("native_runner_staged_attachment_tools_changed");

    expect({ registrations: registrationCount, released,
      attachesQueued: queued.mock.calls.filter(([type]) => type === "run.attach").length - attachesBefore })
      .toEqual({ registrations: 2, released: ["/runner-2"], attachesQueued: 0 });
    // The prior run's route stays registered.
    expect([...authorities.keys()]).toEqual(["/runner-1"]);
  } finally {
    queued.mockRestore();
    await bundle.transport.close().catch(() => undefined);
    if (runnerPid) {
      try {
        process.kill(-runnerPid, "SIGKILL");
      } catch {
        // A successful durable close already stopped the runner process group.
      }
    }
    server.closeAllConnections();
    if (server.listening) await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await rm(stateDirectory, { recursive: true, force: true });
  }
}, 30_000);
