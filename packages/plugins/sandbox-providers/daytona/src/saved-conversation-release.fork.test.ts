// Fork: a kept sandbox that can't be stopped is not deleted here when its lease carries a saved conversation. The server decides.
import { afterEach, expect, it, vi } from "vitest";

const get = vi.hoisted(() => vi.fn());
vi.mock("@daytonaio/sdk", () => ({
  Daytona: class { get = get; }, DaytonaNotFoundError: class extends Error {}, DaytonaTimeoutError: class extends Error {},
}));
const { default: plugin } = await import("./plugin.js");

afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });

it.each([["with a saved conversation", { nativeHarnessBackup: {} }, 0], ["without one", {}, 1]])("a sandbox that can't be stopped, %s", async (_what, leaseMetadata, deletes) => {
  vi.stubEnv("DAYTONA_API_KEY", "fixture");
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
  const sandbox = { id: `sandbox-${deletes}`, state: "started", autoStopInterval: 15, refreshData: vi.fn(async () => undefined), delete: vi.fn(async () => undefined),
    stop: vi.fn(async () => { throw new Error("api timeout"); }) };
  get.mockResolvedValue(sandbox);
  const release = plugin.definition.onEnvironmentReleaseLease!({ driverKey: "daytona", companyId: "company", environmentId: "environment", providerLeaseId: sandbox.id,
    leaseMetadata, config: { timeoutMs: 300_000, reuseLease: true } });
  if (deletes) await release; else await expect(release).rejects.toThrow("api timeout");
  expect(sandbox.stop).toHaveBeenCalledTimes(1);
  expect(sandbox.delete).toHaveBeenCalledTimes(deletes);
});
