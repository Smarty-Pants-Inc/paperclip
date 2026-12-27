// Fork: the sandbox provider says with the lease whether the sandbox's own disk is still being brought back
// (`boatHydration.hydrated`). Only its plain "no" gives the start of Pi the longer wait; no word, or any other word, does not.
import { expect, it, vi } from "vitest";

vi.mock("../services/environment-config.js", () => ({
  resolveEnvironmentDriverConfigForRuntime: async () => ({ driver: "sandbox", config: { provider: "fake-plugin", reuseLease: true, timeoutMs: 30_000 } }),
}));

import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";

const acquisition = async (boatHydration: unknown, outcome = "resumed") => {
  const metadata = { sandboxLeaseAcquisition: { outcome, providerLeaseId: "same-box" }, ...(boatHydration === undefined ? {} : { boatHydration }) };
  const target = await resolveEnvironmentExecutionTarget({ db: {} as never, companyId: "company", adapterType: "paperclip_runner",
    environment: { id: "environment", driver: "sandbox", config: { provider: "fake-plugin" } }, leaseId: "lease", leaseMetadata: metadata,
    lease: { providerLeaseId: "same-box", metadata } as never, environmentRuntime: null });
  if (target?.kind !== "remote" || target.transport !== "sandbox") throw new Error("no sandbox target");
  return target.sandboxLeaseAcquisition;
};

it.each(["resumed", "created", "replacement"])("a %s sandbox handed over while its disk comes back says so", async outcome => {
  expect(await acquisition({ hydrated: false, hydrationWaitMs: 20_000 }, outcome)).toEqual({ outcome, providerLeaseId: "same-box", diskRestoring: true });
});

it.each([undefined, null, {}, { hydrated: true }, { hydrated: "false" }, { hydrated: null }, { hydrationWaitMs: 5 }, "false"])("%j is no such word", async word => {
  expect(await acquisition(word)).toEqual({ outcome: "resumed", providerLeaseId: "same-box" });
});
