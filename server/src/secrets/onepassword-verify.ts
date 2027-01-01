import type { Db } from "@paperclipai/db";
import { secretService } from "../services/secrets.js";
import type { OnePasswordFieldIds } from "./onepassword/reference.js";

type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

/**
 * Verifies a 1Password field with one read and returns its SHA-256, for an internal comparison with a local version's
 * `value_sha256`, with the ids that 1Password returned. Not routed; nothing is stored, and the value never leaves the
 * provider's worker.
 * A matching digest shows that the field holds the same value, and does not mean that the field may be linked; whoever
 * links it still refuses an item tagged as a service's own key (`carriesServiceTags`).
 *
 * - Without `pointer`: verifies the secret's stored reference (the secret must be a 1Password pointer).
 * - With `pointer`: verifies that pointer instead (the secret may still be local). `providerConfigId` must be this
 *   company's `onepassword` provider vault.
 *
 * Every verification rule applies: the vault is the one the server maps the company to, the provider vault is
 * `ready`, refused item ids are refused before the read and again on the ids returned, the returned ids must equal
 * the ids asked for, an archived item is `not_found`, and a blank field is `invalid_request`. A failure throws an
 * `HttpError` whose `details.code` is a fixed safe code: `not_found`, `invalid_request`, `throttled`, `access_denied`
 * or `provider_unavailable`.
 *
 * The database is passed in because verification reads the secret's and the provider vault's rows; inside the
 * secret service, `secretService(db).verifyPointerField(input)` is the same call.
 */
export async function verifyPointerField(
  input: {
    companyId: string;
    secretId: string;
    pointer?: { providerConfigId: string; externalRef: string };
  },
  db: Db | DbTransaction,
): Promise<{ sha256: string; ids: OnePasswordFieldIds; carriesServiceTags: boolean }> {
  const { sha256, vaultId, itemId, sectionId, fieldId, carriesServiceTags } = await secretService(db).verifyPointerField(input);
  return { sha256, ids: { vaultId, itemId, sectionId, fieldId }, carriesServiceTags };
}
