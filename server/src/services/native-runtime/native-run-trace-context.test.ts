import { context, trace, TraceFlags } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { AlwaysOffSampler, ParentBasedSampler, TracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from "@opentelemetry/sdk-trace";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createRunnerdCodexTransport } from "@paperclipai/paperclip-runner";
import { createNativeRunTrace, getNativeRunnerLifecycleStepRecorder } from "./native-run-trace.js";
import { redactEventPayload } from "../../redaction.js";

// Load the existing Rust-backed fixture by URL, as the server's other Runner
// integration tests do, without pulling its source tree into server rootDir.
const { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } = await import(
  new URL("../../../../packages/paperclip-runner/test/support/runnerd-transport.ts", import.meta.url).href
) as { defaultCapabilityRunnerdBinary(): string; fakeCodex: string; fakeCodexArgs(root: string, ...args: string[]): string[] };

beforeEach(() => vi.stubEnv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector.test"));
afterEach(() => { vi.unstubAllEnvs(); trace.disable(); context.disable(); });

it.each([TraceFlags.NONE, TraceFlags.SAMPLED])("exports a complete native run independently of trigger flags %i", async traceFlags => {
  const manager = new AsyncLocalStorageContextManager().enable();
  const exporter = new InMemorySpanExporter();
  const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
  expect(context.setGlobalContextManager(manager)).toBe(true);
  expect(trace.setGlobalTracerProvider(provider)).toBe(true);
  const trigger = {
    traceId: "11111111111111111111111111111111", spanId: "2222222222222222", traceFlags, isRemote: true,
  };
  try {
    await context.with(trace.setSpanContext(context.active(), trigger), async () => {
      const native = createNativeRunTrace({ runId: "diagnostic-native-run" });
      await native.measure("native.session.execute", async () => undefined);
      await native.finish("ok");
      expect(trace.getActiveSpan()?.spanContext()).toEqual(trigger);
    });
    await provider.forceFlush();
    const spans = exporter.getFinishedSpans();
    expect(spans.map(span => span.name).sort()).toEqual(["native.session.execute", "task.provider_session"]);
    const root = spans.find(span => span.name === "task.provider_session")!;
    const child = spans.find(span => span.name === "native.session.execute")!;
    expect(root.parentSpanContext).toBeUndefined();
    expect(root.links.map(link => link.context)).toEqual([trigger]);
    expect(root.spanContext().traceId).not.toBe(trigger.traceId);
    expect(child.parentSpanContext?.spanId).toBe(root.spanContext().spanId);
    expect(child.spanContext().traceId).toBe(root.spanContext().traceId);
  } finally {
    trace.disable(); context.disable(); manager.disable(); await provider.shutdown();
  }
});

it("honors an operator who disables root sampling despite a sampled trigger", async () => {
  const manager = new AsyncLocalStorageContextManager().enable();
  const exporter = new InMemorySpanExporter();
  const provider = new TracerProvider({
    sampler: new ParentBasedSampler({ root: new AlwaysOffSampler() }),
    spanProcessors: [new SimpleSpanProcessor({ exporter })],
  });
  expect(context.setGlobalContextManager(manager)).toBe(true);
  expect(trace.setGlobalTracerProvider(provider)).toBe(true);
  try {
    await context.with(trace.setSpanContext(context.active(), {
      traceId: "11111111111111111111111111111111", spanId: "2222222222222222", traceFlags: TraceFlags.SAMPLED, isRemote: true,
    }), async () => {
      const native = createNativeRunTrace({ runId: "disabled-native-run" });
      await native.measure("native.session.execute", async () => undefined);
      await native.finish("ok");
    });
    await provider.forceFlush();
    expect(exporter.getFinishedSpans()).toEqual([]);
  } finally {
    trace.disable(); context.disable(); manager.disable(); await provider.shutdown();
  }
});

// Never-OK guard: real PRP/runnerd attachment, real run-log recorder and real
// OTel exporter. A retained transport must not write the next run into the old trace.
it.each([true, false])("keeps real warm attachment timings ordered and run-owned (OTLP enabled: %s)", async enabled => {
  vi.stubEnv("OTEL_EXPORTER_OTLP_ENDPOINT", enabled ? "http://collector.test" : "");
  const manager = new AsyncLocalStorageContextManager().enable();
  const exporter = new InMemorySpanExporter();
  const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
  expect(context.setGlobalContextManager(manager)).toBe(true);
  expect(trace.setGlobalTracerProvider(provider)).toBe(true);
  const root = await mkdtemp(join(tmpdir(), "native-runner-timing-"));
  const events = new Map<string, Record<string, unknown>[]>();
  const bundle = createRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(root, "--thread-start-delay-ms", "1500"), stateDirectory: root,
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    get onLifecycleStep() { return getNativeRunnerLifecycleStepRecorder(); },
  });
  const run = async (runId: string, mode: "bootstrap" | "resume", work: () => Promise<unknown>) => {
    const rows: Record<string, unknown>[] = [];
    events.set(runId, rows);
    const native = createNativeRunTrace({ runId, onEvent: async event => {
      if (event.eventType === "run.performance.span") rows.push(event.payload as Record<string, unknown>);
    } });
    try {
      await native.measure("native.session.execute", async () => {
        const startup = native.start("runner.session.startup");
        await native.run(startup, work);
        await native.record({ name: `runner.session.${mode}`, parentName: "runner.session.startup",
          startedAtMs: startup.startedAtMs, endedAtMs: Date.now() });
        await native.end(startup);
      });
    } finally { await native.finish("ok"); }
  };
  const warmNames = ["runner.attach.claim", "runner.attach.readiness", "runner.attach.registration",
    "runner.attach.prepare", "runner.attach.command_ack", "runner.attach.identity_rotation", "runner.attach.activation"];
  try {
    await run("timing-cold", "bootstrap", () => bundle.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] }));
    const cold = events.get("timing-cold")!;
    const firstRunCount = cold.length;
    for (const runId of ["timing-warm-1", "timing-warm-2"]) {
      await run(runId, "resume", () => bundle.transport.attachRun!({ runId, turnId: `${runId}-turn`, itemId: `${runId}-item` }));
      const rows = events.get(runId)!;
      const inner = rows.filter(row => String(row.span).startsWith("runner.attach."));
      expect(inner.map(row => row.span)).toEqual(warmNames);
      const parent = rows.find(row => row.span === "runner.session.resume")!;
      const end = (row: Record<string, unknown>) => Number(row.wallStartedAtMs) + Number(row.durationMs);
      for (const [index, row] of inner.entries()) {
        expect(row.parentSpan).toBe("runner.session.resume");
        expect(row.outcome).toBe("ok");
        expect(Number(row.wallStartedAtMs)).toBeGreaterThanOrEqual(Number(parent.wallStartedAtMs));
        expect(end(row)).toBeLessThanOrEqual(end(parent));
        if (index > 0) expect(Number(row.wallStartedAtMs)).toBeGreaterThanOrEqual(end(inner[index - 1]!));
        expect(redactEventPayload(row)).toMatchObject({ span: row.span, parentSpan: row.parentSpan });
        expect(Object.keys(row).sort()).toEqual(["durationMs", "duration_ms", "outcome", "parentSpan", "schema", "span", "startOffsetMs", "traceSchemaVersion", "wallStartedAtMs"].sort());
      }
      expect(inner.find(row => row.span === "runner.attach.readiness")!.durationMs).toBeGreaterThanOrEqual(25);
      expect(cold).toHaveLength(firstRunCount);
    }
    const coldNames = ["runner.bootstrap.process_launch", "runner.bootstrap.prp_authenticate",
      "runner.bootstrap.run_prepare_ack", "runner.bootstrap.session_open_ack", "runner.bootstrap.provider_ready"];
    expect(cold.filter(row => String(row.span).startsWith("runner.bootstrap.")).map(row => row.span).sort()).toEqual(coldNames.sort());
    expect(Number(cold.find(row => row.span === "runner.bootstrap.session_open_ack")!.durationMs)).toBeGreaterThanOrEqual(100);
    await provider.forceFlush();
    const spans = exporter.getFinishedSpans();
    if (enabled) {
      for (const name of [...warmNames, ...coldNames]) {
        const children = spans.filter(span => span.name === name);
        expect(children).toHaveLength(name.startsWith("runner.attach.") ? 2 : 1);
        for (const child of children) {
          const parent = spans.find(span => span.spanContext().spanId === child.parentSpanContext?.spanId)!;
          expect(parent.name).toBe(name.startsWith("runner.attach.") ? "runner.session.resume" : "runner.session.bootstrap");
          expect(child.spanContext().traceId).toBe(parent.spanContext().traceId);
        }
      }
    } else expect(spans).toEqual([]);
    console.info("runner-lifecycle-proof", JSON.stringify({ enabled, events: Object.fromEntries(events),
      spans: spans.map(span => ({ name: span.name, traceId: span.spanContext().traceId,
        spanId: span.spanContext().spanId, parentSpanId: span.parentSpanContext?.spanId })) }));
  } finally {
    await bundle.transport.close().catch(() => undefined);
    trace.disable(); context.disable(); manager.disable(); await provider.shutdown();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

it("stays silent without a tracer provider", async () => {
  trace.disable(); context.disable();
  const methods = ["log", "info", "warn", "error", "debug"] as const;
  const spies = methods.map(method => vi.spyOn(console, method));
  try {
    const native = createNativeRunTrace({ runId: "unconfigured-native-run" });
    const value = {};
    await expect(native.measure("native.session.execute", async () => value)).resolves.toBe(value);
    const error = new Error("original failure");
    await expect(native.measure("native.session.execute", async () => { throw error; })).rejects.toBe(error);
    await native.finish("ok");
    for (const spy of spies) expect(spy).not.toHaveBeenCalled();
  } finally { for (const spy of spies) spy.mockRestore(); }
});
