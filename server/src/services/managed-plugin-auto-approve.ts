/**
 * Whether a managed instance's boot may grant a bundled plugin capabilities by itself:
 * approve a distribution plugin's new capabilities (upstream e0649ffc, #25974), recover
 * upgrade_pending rows by approving them, and reinstall a plugin an operator uninstalled
 * (which installs it with its bundle's full manifest).
 *
 * Fork: OFF unless opted in (the fork's plugin policy). A capability grant is an access
 * decision, and an operator's Uninstall can be how a pending upgrade was rejected. Upstream
 * does all three on every instance with managed auto-install keys; the fork keeps the
 * stored approval and the operator's uninstall unless PAPERCLIP_PLUGIN_AUTO_APPROVE_CAPABILITIES=on.
 */
export const PLUGIN_AUTO_APPROVE_ENV = "PAPERCLIP_PLUGIN_AUTO_APPROVE_CAPABILITIES";

export function managedPluginAutoApproval(input: {
  managed: boolean;
  operatorManagedPlugins: boolean;
  env?: NodeJS.ProcessEnv;
}): {
  reinstallUninstalled: boolean;
  autoApproveDistributionCapabilities: boolean;
  recoverUpgradePendingDistributionPlugins: boolean;
} {
  const optedIn = input.managed && (input.env ?? process.env)[PLUGIN_AUTO_APPROVE_ENV] === "on";
  return {
    reinstallUninstalled: optedIn,
    autoApproveDistributionCapabilities: optedIn,
    recoverUpgradePendingDistributionPlugins: optedIn && input.operatorManagedPlugins,
  };
}
