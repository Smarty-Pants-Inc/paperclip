// Fork: a kept sandbox that can't be paused is not killed here when its lease carries a saved conversation. The server decides.
import { afterEach, expect, it, vi } from "vitest";

const connect = vi.hoisted(() => vi.fn());
vi.mock("e2b", () => ({
  CommandExitError: class extends Error {}, SandboxNotFoundError: class extends Error {}, TimeoutError: class extends Error {}, Sandbox: { connect },
}));
const { default: plugin } = await import("./plugin.js");

afterEach(() => { vi.restoreAllMocks(); });

it.each([["with a saved conversation", { nativeHarnessBackup: {} }, 0], ["without one", {}, 1]])("a sandbox that can't be paused, %s", async (_what, leaseMetadata, kills) => {
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
  const sandbox = { sandboxId: "sandbox", kill: vi.fn(async () => undefined), pause: vi.fn(async () => { throw new Error("pause failed"); }) };
  connect.mockResolvedValue(sandbox);
  const release = plugin.definition.onEnvironmentReleaseLease!({ driverKey: "e2b", companyId: "company", environmentId: "environment", providerLeaseId: "sandbox",
    leaseMetadata, config: { template: "base", apiKey: "fixture", timeoutMs: 300_000, reuseLease: true } });
  if (kills) await release; else await expect(release).rejects.toThrow("pause failed");
  expect(sandbox.pause).toHaveBeenCalledTimes(1);
  expect(sandbox.kill).toHaveBeenCalledTimes(kills);
});
