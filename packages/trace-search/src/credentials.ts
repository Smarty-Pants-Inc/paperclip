import { AssumeRoleCommand, STSClient } from "@aws-sdk/client-sts";

export type RoleCredentials = { accessKeyId: string; secretAccessKey: string; sessionToken?: string; expiration?: Date };

/** One request for the role, its retries included. Every caller waits on the same request, so it must end. */
const ASSUME_ROLE_DEADLINE_MS = 5_000;

/**
 * Credentials of a role assumed from the host's own role (the default AWS chain),
 * cached until five minutes before expiry. No key is stored or printed.
 * A request that is not answered within the deadline fails, its connection is
 * closed, and the next call asks again.
 */
export function assumeRoleCredentials(roleArn: string, sessionName: string, region: string): () => Promise<RoleCredentials> {
  let cached: RoleCredentials | null = null;
  let pending: Promise<RoleCredentials> | null = null;
  return async () => {
    if (cached?.expiration && cached.expiration.getTime() - Date.now() > 5 * 60_000) return cached;
    pending ??= (async () => {
      const sts = new STSClient({ region });
      const abort = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;
      const deadline = new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error("trace_search_assume_role_timeout")), ASSUME_ROLE_DEADLINE_MS);
      });
      try {
        const output = await Promise.race([
          sts.send(new AssumeRoleCommand({ RoleArn: roleArn, RoleSessionName: sessionName, DurationSeconds: 3600 }), { abortSignal: abort.signal }),
          deadline,
        ]);
        const credentials = output.Credentials;
        if (!credentials?.AccessKeyId || !credentials.SecretAccessKey) throw new Error("trace_search_assume_role_empty");
        cached = { accessKeyId: credentials.AccessKeyId, secretAccessKey: credentials.SecretAccessKey,
          sessionToken: credentials.SessionToken, expiration: credentials.Expiration };
        return cached;
      } finally {
        clearTimeout(timer);
        abort.abort();
        sts.destroy();
        pending = null;
      }
    })();
    return pending;
  };
}
