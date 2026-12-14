import { createHash } from "node:crypto";
import { githubBrokerEnvironment } from "@paperclipai/adapter-utils/github-launcher";
import { cleanupGitHubOperationLaunchers, prepareGitHubOperationLaunchers, retainedAnonymousLauncherEnvironment, verifyRetainedAnonymousLaunchers } from "@paperclipai/adapter-utils/execution-target";

type LauncherInput = Parameters<typeof prepareGitHubOperationLaunchers>[0];

export async function prepareHeartbeatGitHubLaunchers(
  input: LauncherInput & {
    native: boolean;
    githubConfigured: boolean;
    agentId: string;
    brokerUrl: string;
    createBrokerToken: () => string;
    /** Return a warm hit's known environment at once with `deferred`: the caller starts its read-only
     * probe, and before anything can run the launchers (and before releasing the box on any exit)
     * settles it, re-staging with `restage` when it is false. */
    deferWarmVerification?: boolean;
  },
  prepareLaunchers = prepareGitHubOperationLaunchers,
  cleanupLaunchers = cleanupGitHubOperationLaunchers,
  retainedEnvironment = retainedAnonymousLauncherEnvironment,
  verifyRetained = verifyRetainedAnonymousLaunchers,
): Promise<{ env: Record<string, string>; cleanupLocation: { runId: string; target: LauncherInput["target"] } | null;
  deferred?: { probe: () => Promise<boolean>; restage: () => Promise<void> } }> {
  if (input.target?.kind === "remote" && input.target.transport === "sandbox" && input.target.runnerTask) {
    // Provider-owned tasks decide their own runtime layout and command environment.
    return { env: githubBrokerEnvironment(input.env, {
      url: input.githubConfigured ? input.brokerUrl : "",
      token: input.githubConfigured ? input.createBrokerToken() : "",
    }), cleanupLocation: null };
  }
  // Native configured access is owned by the provider session supervisor.
  // Defer staging until it has acquired that session; never mutate a live
  // process's authorization from heartbeat preparation.
  if (input.native && input.githubConfigured) {
    return { env: githubBrokerEnvironment(input.env, { url: "", token: "" }), cleanupLocation: null };
  }
  // An unconfigured sandbox has no managed GitHub identity to broker. Its
  // token-free wrappers still isolate image credentials, but may live as long
  // as the workspace so a warm provider never inherits a deleted run path.
  // Other adapter paths retain their run-scoped capability/retirement rules.
  const anonymous = input.native && !input.githubConfigured &&
    input.target?.kind === "remote" && input.target.transport === "sandbox";
  const location = {
    runId: anonymous
      ? `anonymous-${input.agentId}-${createHash("sha256").update(input.env.PATH ?? "").digest("hex").slice(0, 16)}`
      : input.runId,
    target: input.target,
  };
  const env = githubBrokerEnvironment(input.env, {
    url: anonymous ? "" : input.brokerUrl,
    token: anonymous ? "" : input.createBrokerToken(),
  });
  const speculative = anonymous && input.deferWarmVerification
    ? retainedEnvironment({ ...location, env, anonymous: true, warmProcess: input.warmProcess }) : null;
  if (speculative) {
    const retained = { ...location, cwd: input.cwd, env, anonymous: true as const, warmProcess: input.warmProcess };
    return { env: speculative, cleanupLocation: null, deferred: {
      // Read-only: the warm hit's own check, which may overlap other preparation.
      probe: () => verifyRetained(retained).catch(() => false),
      // A miss stages exactly as below, while the caller still owns the box. Anonymous files carry no
      // credential and are never deleted here; an environment unlike the one already used is refused.
      restage: async () => {
        if (!sameEnvironment(await prepareLaunchers({ ...retained, skipWarmProbe: true }), speculative)) {
          throw new Error("github_launcher_environment_changed");
        }
      },
    } };
  }
  try {
    return {
      env: await prepareLaunchers({ ...location, cwd: input.cwd, env, ...(anonymous ? { anonymous: true, warmProcess: input.warmProcess } : {}) }),
      cleanupLocation: anonymous ? null : location,
    };
  } catch (error) {
    // The caller cannot retain a cleanup location until staging returns. Clean
    // partial run-specific files here, preserving the original staging failure.
    // Anonymous files may still belong to a live warm provider; never delete them.
    if (!anonymous) await cleanupLaunchers(location).catch(() => undefined);
    throw error;
  }
}

function sameEnvironment(a: Record<string, string>, b: Record<string, string>): boolean {
  const keys = Object.keys(a);
  return keys.length === Object.keys(b).length && keys.every((key) => Object.hasOwn(b, key) && a[key] === b[key]);
}
