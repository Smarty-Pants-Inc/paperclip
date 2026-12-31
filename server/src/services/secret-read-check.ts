import type { Db } from "@paperclipai/db";
import { onePasswordReadCheckService } from "./onepassword-read-check.js";

export type PolicyMadeBindingsFailingReadCheckInput = {
  companyId: string;
  secretId: string;
  /** `op://<vaultId>/<itemId>[/<sectionId>]/<fieldId>`, made of ids. Without it, the secret's stored reference. */
  externalRef?: string;
};

/**
 * Preview only: list bindings of `secretId` that the company's policy made
 * and whose receiving agent fails the field read check with no run.
 * With `externalRef`, that field is checked and the secret's stored reference
 * is ignored. Pass the database or the transaction the caller runs in.
 * Refuses with 422 `invalid_request` when `externalRef` is not made of ids, or
 * when it is absent and the secret is not a 1Password pointer.
 */
export function policyMadeBindingsFailingReadCheck(
  input: PolicyMadeBindingsFailingReadCheckInput,
  db: Db,
): Promise<Array<{ agentId: string; configPath: string }>> {
  return onePasswordReadCheckService(db).policyMadeBindingsFailingReadCheck(input);
}
