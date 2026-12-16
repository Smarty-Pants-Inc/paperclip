import { describe, expect, it, vi } from "vitest";
import type { StorageProvider } from "../storage/types.js";

// The server's run-log store is the execution caller of the object store: the run's signal (Stop, a shutdown that drains runs first) must only refuse NEW writes.
// The object store's own default stays upstream's; this pins that the server's call site opts in.
const captured = vi.hoisted(() => ({ options: [] as Array<Record<string, unknown>> }));
vi.mock("./run-evidence-storage.js", () => ({
  resolveRunEvidenceStorage: () => ({ provider: { id: "s3" } as unknown as StorageProvider, keyPrefix: "run-logs", tracePrefix: "provider-traces" }),
}));
vi.mock("./object-run-log-store.js", async () => {
  const actual = await vi.importActual<typeof import("./object-run-log-store.js")>("./object-run-log-store.js");
  return { ...actual, createObjectRunLogStore: (options: Parameters<typeof actual.createObjectRunLogStore>[0]) => {
    captured.options.push(options as unknown as Record<string, unknown>);
    return actual.createObjectRunLogStore(options);
  } };
});

describe("the server's run-log store", () => {
  it("publishes admitted bytes past an aborted run signal", async () => {
    const { getRunLogStore } = await import("./run-log-store.js");
    getRunLogStore();
    expect(captured.options).toHaveLength(1);
    expect(captured.options[0]).toMatchObject({ publishAdmittedBytesPastAbort: true });
  });
});
