import path from "node:path";
import { fileURLToPath } from "node:url";
import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { describe, expect, it } from "vitest";
import type { PluginEnvironmentSyncInParams } from "@paperclipai/plugin-sdk";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createRunPreparationTiming, drainRunPreparationPhases, withRunExecutionTiming } from "../services/execution-preparation-timing.js";
import { createNativeRunTrace } from "../services/native-runtime/native-run-trace.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";

const FIXTURES_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), "fixtures");
const DELAYED_WORKER_ENTRYPOINT = path.join(FIXTURES_DIR, "plugin-worker-delayed.cjs");
const PLUGIN_ID = "test.plugin";
const TEST_MANIFEST: PaperclipPluginManifestV1 = {
  id: PLUGIN_ID,
  apiVersion: 1,
  version: "1.0.0",
  displayName: "Test plugin",
  description: "Test plugin",
  author: "Paperclip",
  categories: ["automation"],
  capabilities: [],
  entrypoints: { worker: "dist/worker.js" },
};

describe("execution.plugin_dispatch span details", () => {
  it("names the dispatched worker method on the span, its recorded phase, and its run-performance event", async () => {
    const previousEndpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
    const exporter = new InMemorySpanExporter();
    const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
    process.env.OTEL_EXPORTER_OTLP_ENDPOINT = "http://collector.test";
    expect(trace.setGlobalTracerProvider(provider)).toBe(true);
    const manager = createPluginWorkerManager();
    const runId = "plugin-dispatch-span-run";
    try {
      await manager.startWorker(PLUGIN_ID, {
        entrypointPath: DELAYED_WORKER_ENTRYPOINT,
        manifest: TEST_MANIFEST,
        config: {},
        instanceInfo: { instanceId: "instance-1", hostVersion: "1.0.0" },
        apiVersion: 1,
        hostHandlers: {},
      });
      await withRunExecutionTiming(runId, () => createRunPreparationTiming(runId)("workspace_environment_realize", async () => {
        await manager.call(PLUGIN_ID, "configChanged", { companyId: "company-1", config: { delayMs: 70 } });
        await manager.call(PLUGIN_ID, "environmentExecute", {
          driverKey: "test-driver",
          companyId: "company-1",
          environmentId: "environment-1",
          config: {},
          lease: { providerLeaseId: "lease-1", expiresAt: null },
          command: "true",
          cwd: "/workspace",
          delayMs: 70,
        } as never);
        // A real, typed sync request with operations: the dispatch span must still carry the method only, never a
        // count or size derived from the request.
        const syncInParams: PluginEnvironmentSyncInParams = {
          driverKey: "test-driver",
          companyId: "company-1",
          environmentId: "environment-1",
          config: {},
          lease: { providerLeaseId: "lease-1", expiresAt: null },
          operations: [
            { operationId: "op-1", files: [] },
            { operationId: "op-2", files: [] },
            { operationId: "op-3", files: [] },
          ],
        };
        await expect(manager.call(PLUGIN_ID, "environmentSyncIn", syncInParams as never)).rejects.toThrow("Unhandled method");

        await provider.forceFlush();
        const dispatchSpans = exporter.getFinishedSpans().filter(span => span.name === "execution.plugin_dispatch");
        expect(dispatchSpans.map(span => span.attributes["paperclip.execution.method"])).toEqual([
          "configChanged",
          "environmentExecute",
          "environmentSyncIn",
        ]);
        for (const span of dispatchSpans) {
          expect(Object.keys(span.attributes).filter(key => key.startsWith("paperclip.execution."))).toEqual([
            "paperclip.execution.method",
          ]);
        }

        const phases = drainRunPreparationPhases(runId).filter(phase => phase.name === "execution.plugin_dispatch");
        expect(phases).toHaveLength(2);
        expect(phases.map(phase => phase.attributes)).toEqual([
          { method: "configChanged" },
          { method: "environmentExecute" },
        ]);

        const events: Array<{ eventType: string; payload?: Record<string, unknown> }> = [];
        const nativeTrace = createNativeRunTrace({
          runId,
          startedAtMs: 1_000,
          onEvent: async event => { events.push(event as { eventType: string; payload?: Record<string, unknown> }); },
        });
        for (const phase of phases) {
          await nativeTrace.record({
            name: phase.name,
            parentName: "task.prepare",
            startedAtMs: phase.startedAtMs,
            endedAtMs: phase.endedAtMs,
            ...(phase.outcome === "failed" ? { outcome: "failed" as const } : {}),
            ...(phase.attributes ? { attributes: phase.attributes } : {}),
          });
        }
        await nativeTrace.finish("ok");
        const dispatchEvents = events.filter(event =>
          event.eventType === "run.performance.span" && event.payload?.span === "execution.plugin_dispatch");
        expect(dispatchEvents.map(event => event.payload?.method)).toEqual(["configChanged", "environmentExecute"]);
      }));
    } finally {
      await manager.stopAll();
      if (previousEndpoint === undefined) delete process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
      else process.env.OTEL_EXPORTER_OTLP_ENDPOINT = previousEndpoint;
      trace.disable();
      await provider.shutdown();
    }
  }, 30_000);
});
