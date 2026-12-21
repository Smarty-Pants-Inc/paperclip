import { describe, expect, it } from "vitest";

import type { StartupTraceContextHandle } from "../../instrumentation.js";
import { createNativeRunTrace } from "./native-run-trace.js";

type RecordedSpan = {
  name: string;
  parentName: string | null;
  attributes: Record<string, unknown>;
  endedAtMs: number | null;
};

function createRecordingTraceContext(): {
  traceContext: StartupTraceContextHandle;
  spans: RecordedSpan[];
} {
  const spans: RecordedSpan[] = [];
  const spanRecords = new WeakMap<object, RecordedSpan>();
  const traceContext: StartupTraceContextHandle = {
    tracer: {
      startSpan(name, options, context) {
        const parent = (context as { span?: RecordedSpan } | undefined)?.span;
        const record: RecordedSpan = {
          name,
          parentName: parent?.name ?? null,
          attributes:
            (options as { attributes?: Record<string, unknown> } | undefined)
              ?.attributes ?? {},
          endedAtMs: null,
        };
        spans.push(record);
        const span = {
          setAttribute(key: string, value: unknown) {
            record.attributes[key] = value;
          },
          setStatus() {},
          end(endTime?: unknown) {
            record.endedAtMs =
              typeof endTime === "number" ? endTime : Date.now();
          },
        };
        spanRecords.set(span, record);
        return span;
      },
    },
    contextWithSpan(span) {
      return {
        span:
          typeof span === "object" && span !== null
            ? spanRecords.get(span)
            : undefined,
      };
    },
  };
  return { traceContext, spans };
}

async function measureFailedSpan(failureCheck?: string) {
  const { traceContext, spans } = createRecordingTraceContext();
  const events: Array<Record<string, unknown>> = [];
  const trace = createNativeRunTrace({
    runId: "native-run-trace-check-fork",
    startedAtMs: 1000,
    traceContext,
    onEvent: async (event) => {
      events.push(event.payload as Record<string, unknown>);
    },
  });
  const error =
    failureCheck === undefined
      ? new Error("failed without a failureCheck")
      : Object.assign(new Error("failed"), { failureCheck });
  await expect(
    trace.measure("provider_pack.verify", async () => {
      throw error;
    }),
  ).rejects.toBe(error);
  await trace.finish("ok");
  return {
    event: events.find((event) => event.span === "provider_pack.verify"),
    span: spans.find((span) => span.name === "provider_pack.verify"),
    serialized: JSON.stringify({ events, spans }),
  };
}

describe("native run span failure check", () => {
  it("keeps only the closed leading code from a manifest mismatch check", async () => {
    const { event, span, serialized } = await measureFailedSpan(
      "manifest_mismatch:someKey,other",
    );

    expect(event).toMatchObject({
      outcome: "failed",
      check: "manifest_mismatch",
    });
    expect(span?.attributes["paperclip.native.span.check"]).toBe(
      "manifest_mismatch",
    );
    expect(serialized).not.toContain("someKey");
  });

  it("replaces a check carrying host, path and delimiter text with unrecognized_check", async () => {
    const { event, span, serialized } = await measureFailedSpan(
      "user@host:/tmp/x",
    );

    expect(event).toMatchObject({
      outcome: "failed",
      check: "unrecognized_check",
    });
    expect(span?.attributes["paperclip.native.span.check"]).toBe(
      "unrecognized_check",
    );
    expect(serialized).not.toContain("user@host");
    expect(serialized).not.toContain("/tmp/x");
  });

  it("keeps only the closed leading code for an artifact check", async () => {
    const { event, serialized } = await measureFailedSpan(
      "artifact:nodeCommand",
    );

    expect(event).toMatchObject({ outcome: "failed", check: "artifact" });
    expect(serialized).not.toContain("nodeCommand");
  });

  it("leaves a plain known check unchanged", async () => {
    const { event, span } = await measureFailedSpan("link_failed");

    expect(event).toMatchObject({ outcome: "failed", check: "link_failed" });
    expect(span?.attributes["paperclip.native.span.check"]).toBe("link_failed");
  });

  it("records no check when the error has no failureCheck", async () => {
    const { event, span } = await measureFailedSpan();

    expect(event).toMatchObject({ outcome: "failed" });
    expect(event).not.toHaveProperty("check");
    expect(span?.attributes).not.toHaveProperty(
      "paperclip.native.span.check",
    );
  });
});
