import type { McpConnectionCredentialRef, ToolCredentialSecretRef } from "@paperclipai/shared";

/**
 * Secret refs after a write that owns only some of their config paths, as a
 * sign-in, a token's renewal or a client registration does. `refs` is the list
 * as read under that write's lock. `own` names each path the write owns, with
 * the ref it puts there, or with null to leave none. Every other ref stays as
 * it is, so what an edit or a reconnect stored since the write began stays.
 */
export function withOwnRefs(
  refs: ToolCredentialSecretRef[],
  own: Partial<Record<string, ToolCredentialSecretRef | null>>,
): ToolCredentialSecretRef[] {
  return [
    ...refs.filter((ref) => !Object.hasOwn(own, ref.configPath)),
    ...Object.values(own).flatMap((ref) => ref ? [ref] : []),
  ];
}

/** The same for a connection's request credentials, of which a sign-in owns the one that sends its access token. */
export function withAccessTokenHeader(
  refs: McpConnectionCredentialRef[],
  accessRef: Pick<ToolCredentialSecretRef, "secretId"> | null,
): McpConnectionCredentialRef[] {
  const others = refs.filter((ref) => ref.name !== "oauth.access_token");
  return accessRef ? [...others, {
    name: "oauth.access_token", secretId: accessRef.secretId, version: "latest", placement: "header", key: "Authorization", prefix: "Bearer ",
  }] : others;
}

/** Whether two lists name different secrets at one of `paths`, or only one of them names a secret there. */
export function namesOtherSecretsAt(paths: readonly string[], left: ToolCredentialSecretRef[], right: ToolCredentialSecretRef[]): boolean {
  const at = (refs: ToolCredentialSecretRef[], path: string) => refs.find((ref) => ref.configPath === path)?.secretId;
  return paths.some((path) => at(left, path) !== at(right, path));
}
