import type { S3Client } from "@aws-sdk/client-s3";
import { isCredentialRejectionCode } from "./storage-unavailable.js";

type CredentialProvider = (options?: { forceRefresh?: boolean }) => Promise<unknown>;

function rejectsCredentials(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const { name, Code, $metadata } = error as { name?: unknown; Code?: unknown; $metadata?: { httpStatusCode?: unknown } };
  const status = typeof $metadata?.httpStatusCode === "number" ? $metadata.httpStatusCode : null;
  return isCredentialRejectionCode(name, status) || isCredentialRejectionCode(Code, status);
}

/** The answer to a HEAD has no body, so a refusal of its key names no code. A refused permission looks the same. */
function mayRejectCredentials(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const { Code, $metadata } = error as { Code?: unknown; $metadata?: { httpStatusCode?: unknown } };
  return Code === undefined && ($metadata?.httpStatusCode === 400 || $metadata?.httpStatusCode === 403);
}
const UNNAMED_AGAIN_MS = 60_000;

/** Only the key is asked for again; the request itself is never repeated here. `unnamed`: also after a refusal that names no code, for a
 * client that sends little else than HEADs, at most once a minute. */
export function refreshS3CredentialsOnRejection(client: S3Client, options: { unnamed?: boolean } = {}): void {
  let refreshing: Promise<unknown> | null = null, unnamedAgainAt = 0;
  const provider = () => {
    const credentials = client.config.credentials as unknown as CredentialProvider | undefined;
    return typeof credentials === "function" ? credentials : null;
  };
  const current = () => provider()?.().catch(() => undefined) ?? Promise.resolve(undefined);
  const refresh = async (used: unknown) => {
    const credentials = provider();
    if (!credentials) return;
    if (!refreshing) {
      if (used !== undefined && await current() !== used) return;
      refreshing ??= credentials({ forceRefresh: true }).catch(() => undefined).finally(() => { refreshing = null; });
    }
    await refreshing;
  };
  client.middlewareStack.add(
    (next) => async (args) => {
      const used = await current();
      try {
        return await next(args);
      } catch (error) {
        const unnamed = options.unnamed === true && mayRejectCredentials(error) && performance.now() >= unnamedAgainAt;
        if (unnamed) unnamedAgainAt = performance.now() + UNNAMED_AGAIN_MS;
        if (unnamed || rejectsCredentials(error)) await refresh(used);
        throw error;
      }
    },
    { step: "initialize", priority: "low", name: "paperclipS3CredentialRefresh" },
  );
}
