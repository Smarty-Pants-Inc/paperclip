/**
 * Whether a managed instance's boot may approve a bundled distribution plugin's new
 * capabilities by itself (upstream e0649ffc, #25974), and recover upgrade_pending rows
 * by approving them.
 *
 * Fork: OFF unless opted in (the fork's plugin policy). A capability
 * upgrade is an access decision. Upstream turns it on for every instance with managed
 * auto-install keys; the fork keeps the stored approval gate unless the operator sets
 * PAPERCLIP_PLUGIN_AUTO_APPROVE_CAPABILITIES=on.
 */
export const PLUGIN_AUTO_APPROVE_ENV = "PAPERCLIP_PLUGIN_AUTO_APPROVE_CAPABILITIES";

export function managedPluginAutoApproval(input: {
  managed: boolean;
  operatorManagedPlugins: boolean;
  env?: NodeJS.ProcessEnv;
}): { autoApproveDistributionCapabilities: boolean; recoverUpgradePendingDistributionPlugins: boolean } {
  const optedIn = (input.env ?? process.env)[PLUGIN_AUTO_APPROVE_ENV] === "on";
  return {
    autoApproveDistributionCapabilities: optedIn && input.managed,
    recoverUpgradePendingDistributionPlugins: optedIn && input.managed && input.operatorManagedPlugins,
  };
}
