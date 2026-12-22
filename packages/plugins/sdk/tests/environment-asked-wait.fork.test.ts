import { describe, expect, it } from "vitest";
import { environmentExecuteErrorData, environmentSyncErrorData, readAskedWaitMs, readEnvironmentSyncErrorDiagnostic } from "../src/environment-sync-error.js";

const NOW = Date.parse("2026-01-01T00:00:00.000Z");

describe("the wait that a provider's error asks for", () => {
  it.each([
    [{ retryAfterMs: 900_000 }, 900_000],
    [{ retryAfterSeconds: 900 }, 900_000],
    [{ unavailableUntil: "2026-01-01T00:15:00.000Z" }, 900_000],
    [{ unavailableUntil: new Date(NOW + 900_000) }, 900_000],
    [{ retryAt: "2026-01-01T00:15:00Z" }, 900_000],
    [{ retryAfterAt: NOW + 900_000 }, 900_000],
    [{ retryAfterSeconds: 2, unavailableUntil: "2026-01-01T00:15:00.000Z" }, 900_000],
    [{ retryAfterSeconds: 0 }, undefined],
    [{ unavailableUntil: "2025-12-31T23:59:59.000Z" }, undefined],
    [{ retryAfterMs: "900000", unavailableUntil: "in 15 minutes", message: "retry after 900 s" }, undefined],
    [null, undefined],
  ])("%j", (error, asked) => expect(readAskedWaitMs(error, NOW)).toBe(asked));

  it("crosses the transfer envelope by itself, from a cause too, and stands beside the known fields", () => {
    const read = (error: unknown) => readEnvironmentSyncErrorDiagnostic({ data: JSON.parse(JSON.stringify(environmentSyncErrorData(error))) });
    expect(read({ cause: { retryAfterSeconds: 900 } })).toEqual({ errorCode: "unknown", retryAfterMs: 900_000 });
    expect(read({ status: 429, retryAfterSeconds: 900 })).toEqual({ errorCode: "unknown", httpStatus: 429, retryAfterMs: 900_000 });
  });

  it("a plug-in that names no wait sends what it always sent", () => {
    expect(environmentSyncErrorData({ status: 429 })).toEqual({ schema: "paperclip/environment-sync-error/v1", diagnostic: { errorCode: "unknown", httpStatus: 429 } });
    expect(environmentExecuteErrorData({ status: 429, message: "retry after 900 s" })).toBeUndefined();
  });
});
