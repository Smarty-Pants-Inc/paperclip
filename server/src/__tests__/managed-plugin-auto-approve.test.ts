import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { managedPluginAutoApproval, PLUGIN_AUTO_APPROVE_ENV } from "../services/managed-plugin-auto-approve.js";

// Fork policy: a managed boot never approves a bundled plugin's new
// capabilities by itself unless the operator opts in. Upstream's own tests call
// ensureBundledPlugins with explicit options and stay unchanged.
describe("managed plugin capability auto-approval", () => {
  const off = { autoApproveDistributionCapabilities: false, recoverUpgradePendingDistributionPlugins: false };

  it("is off on a managed instance by default", () => {
    expect(managedPluginAutoApproval({ managed: true, operatorManagedPlugins: true, env: {} })).toEqual(off);
  });

  it("stays off for any value other than the exact opt-in", () => {
    for (const value of ["", "1", "true", "ON", "yes", " on"]) {
      expect(managedPluginAutoApproval({ managed: true, operatorManagedPlugins: true, env: { [PLUGIN_AUTO_APPROVE_ENV]: value } }))
        .toEqual(off);
    }
  });

  it("follows upstream's managed rule only when the operator opts in", () => {
    const env = { [PLUGIN_AUTO_APPROVE_ENV]: "on" };
    expect(managedPluginAutoApproval({ managed: true, operatorManagedPlugins: true, env }))
      .toEqual({ autoApproveDistributionCapabilities: true, recoverUpgradePendingDistributionPlugins: true });
    expect(managedPluginAutoApproval({ managed: true, operatorManagedPlugins: false, env }))
      .toEqual({ autoApproveDistributionCapabilities: true, recoverUpgradePendingDistributionPlugins: false });
    expect(managedPluginAutoApproval({ managed: false, operatorManagedPlugins: false, env })).toEqual(off);
  });

  it("is the only source of the boot's approval options", () => {
    const app = readFileSync(new URL("../app.ts", import.meta.url), "utf8");
    expect(app).toContain("...managedPluginAutoApproval({");
    expect(app).not.toMatch(/autoApproveDistributionCapabilities:\s*managedAutoInstallKeys/);
    expect(app).not.toMatch(/recoverUpgradePendingDistributionPlugins:\s*operatorManagedPlugins/);
  });
});
