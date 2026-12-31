import { configuredEnvironment, configuredEnvironmentProjection, GENERATED_RUNTIME_ENVIRONMENT_KEYS, PROVIDER_CREDENTIAL_ENVIRONMENT_KEYS } from "../../vendor/paperclip-runner/index.js";
import { nativeSha256 } from "./canonical.js";

/** Fork: the configured variables that reach the process but that nativeProcessReuseKey's own two comparisons leave out:
 * reserved names (NODE_OPTIONS, PYTHONPATH), not our own per-run ones. Undefined for a run that has none, as nearly all do. */
export function otherConfiguredEnvironmentDigest(configured: NodeJS.ProcessEnv): string | undefined {
  const compared = configuredEnvironment(configuredEnvironmentProjection(configured));
  const others = Object.entries(configured).filter(([key, value]) => value !== undefined && !Object.hasOwn(compared, key)
    && !PROVIDER_CREDENTIAL_ENVIRONMENT_KEYS.includes(key) && !GENERATED_RUNTIME_ENVIRONMENT_KEYS.has(key)).sort(([a], [b]) => a.localeCompare(b));
  return others.length > 0 ? nativeSha256(others) : undefined;
}
