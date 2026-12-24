import type { Environment } from "@paperclipai/shared";

export type EnvironmentAccessSnapshot = Pick<Environment, "driver" | "config">;

/** The SSH permission to use the remote machine's own authentication. An edit
 * can revoke it during a run start; other environment settings stay pinned. */
function allowsRemoteHostAuth(environment: EnvironmentAccessSnapshot) {
  return environment.driver !== "ssh" || environment.config?.useHostAuth !== false;
}

export function environmentAccessNarrowed(
  before: EnvironmentAccessSnapshot,
  after: EnvironmentAccessSnapshot,
) {
  return before.driver === "ssh" && allowsRemoteHostAuth(before) && !allowsRemoteHostAuth(after);
}
