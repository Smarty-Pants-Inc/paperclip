import { AssumeRoleCommand, STSClient } from "@aws-sdk/client-sts";

export type RoleCredentials = { accessKeyId: string; secretAccessKey: string; sessionToken?: string; expiration?: Date };

/**
 * Credentials of a role assumed from the host's own role (the default AWS chain),
 * cached until five minutes before expiry. No key is stored or printed.
 */
export function assumeRoleCredentials(roleArn: string, sessionName: string, region: string): () => Promise<RoleCredentials> {
  const sts = new STSClient({ region });
  let cached: RoleCredentials | null = null;
  let pending: Promise<RoleCredentials> | null = null;
  return async () => {
    if (cached?.expiration && cached.expiration.getTime() - Date.now() > 5 * 60_000) return cached;
    pending ??= (async () => {
      try {
        const output = await sts.send(new AssumeRoleCommand({ RoleArn: roleArn, RoleSessionName: sessionName, DurationSeconds: 3600 }));
        const credentials = output.Credentials;
        if (!credentials?.AccessKeyId || !credentials.SecretAccessKey) throw new Error("trace_search_assume_role_empty");
        cached = { accessKeyId: credentials.AccessKeyId, secretAccessKey: credentials.SecretAccessKey,
          sessionToken: credentials.SessionToken, expiration: credentials.Expiration };
        return cached;
      } finally { pending = null; }
    })();
    return pending;
  };
}
