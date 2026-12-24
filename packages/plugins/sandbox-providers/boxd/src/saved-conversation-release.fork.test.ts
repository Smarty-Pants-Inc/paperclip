// Fork: a kept machine that can't be suspended is not deleted here when its lease carries a saved conversation. The server decides.
import { afterEach, expect, it, vi } from "vitest";

const sdk = vi.hoisted(() => {
  class BoxdError extends Error {}
  class NotFoundError extends BoxdError {}
  return { BoxdError, NotFoundError, machines: { get: vi.fn(), pause: vi.fn(), delete: vi.fn() } };
});
vi.mock("@boxd-sh/sdk", () => ({
  Boxd: class { machines = sdk.machines; close = async () => undefined; }, BoxdError: sdk.BoxdError, NotFoundError: sdk.NotFoundError,
  ConflictError: class extends sdk.BoxdError {}, AgentOutdatedError: class extends sdk.BoxdError {}, FilesystemError: class extends sdk.BoxdError {},
}));
const { default: plugin } = await import("./plugin.js");

afterEach(() => { vi.restoreAllMocks(); sdk.machines.delete.mockReset(); });

it.each([["with a saved conversation", { nativeHarnessBackup: {} }, 0], ["without one", {}, 1]])("a machine that can't be suspended, %s", async (_what, leaseMetadata, deletes) => {
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
  sdk.machines.get.mockResolvedValueOnce({ id: "machine", status: "running" }).mockRejectedValue(new sdk.NotFoundError("gone"));
  sdk.machines.pause.mockRejectedValueOnce(new Error("pause failed"));
  sdk.machines.delete.mockResolvedValue(undefined);
  const release = plugin.definition.onEnvironmentReleaseLease!({ driverKey: "boxd", companyId: "company", environmentId: "environment", providerLeaseId: "machine",
    leaseMetadata, config: { apiKey: "fixture", reuseLease: true } });
  if (deletes) await release; else await expect(release).rejects.toThrow("pause failed");
  expect(sdk.machines.delete).toHaveBeenCalledTimes(deletes);
});
