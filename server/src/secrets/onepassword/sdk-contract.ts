/**
 * The contract between the provider's worker operations and the 1Password SDK, checked by the server's typecheck
 * against the SDK that is installed. `server/package.json` and the lockfile pin `@1password/sdk` to exactly 0.5.0;
 * any other version that changes what the operations read fails the typecheck here. Nothing in this file runs.
 *
 * What the operations rely on (`operations.ts`):
 * - `secrets.resolveAll(references)`: one call; per reference, the value with its item and vault ids, or a typed error.
 * - `items.get(vaultId, itemId)`: the item with its vault id, tags and fields; a field is found by its own id and its
 *   section's id, never by its label. The item has no state in 0.5.0, so how an archived item reads is proven only by
 *   the live test.
 * - `items.list(vaultId)`: overviews with id, title, category and state (`active` or `archived`).
 * - `vaults.getOverview(vaultId)`: the vault's id.
 * - The error classes that set the safe codes `throttled` and `access_denied`.
 *
 * `ONEPASSWORD_RESOLVE_ERROR_CODES` in `operations.ts` maps every `ResolveReferenceError` type to a safe code; it is a
 * `Record` over that union, so a type added or removed by another SDK version fails the typecheck there too.
 */
import type {
  AuthExpiredError,
  Client,
  DesktopSessionExpiredError,
  Item,
  ItemField,
  ItemOverview,
  ItemState,
  RateLimitExceededError,
  ResolveAllResponse,
  ResolvedReference,
  ResolveReferenceError,
  VaultOverview,
} from "@1password/sdk";
import type { OnePasswordSdkClient } from "./operations.js";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;
type Holds<T extends true> = T;

type ResolveAll = Client["secrets"]["resolveAll"];
type IndividualResponse = ResolveAllResponse["individualResponses"][string];

export type OnePasswordSdkContract = [
  // The surface the operations use is the SDK's own.
  Holds<Client extends OnePasswordSdkClient ? true : false>,

  // secrets.resolveAll
  Holds<Equal<Parameters<ResolveAll>["length"], 1>>,
  Holds<Equal<Parameters<ResolveAll>[0], string[]>>,
  Holds<Equal<Awaited<ReturnType<ResolveAll>>, ResolveAllResponse>>,
  Holds<Equal<ResolveAllResponse["individualResponses"], Record<string, IndividualResponse>>>,
  Holds<Equal<keyof IndividualResponse, "content" | "error">>,
  Holds<Equal<IndividualResponse["content"], ResolvedReference | undefined>>,
  Holds<Equal<IndividualResponse["error"], ResolveReferenceError | undefined>>,
  Holds<Equal<keyof ResolvedReference, "secret" | "itemId" | "vaultId">>,
  Holds<Equal<ResolvedReference["secret"] | ResolvedReference["itemId"] | ResolvedReference["vaultId"], string>>,
  Holds<Equal<ResolveReferenceError["type"],
    | "parsing" | "fieldNotFound" | "vaultNotFound" | "tooManyVaults" | "itemNotFound" | "tooManyItems"
    | "tooManyMatchingFields" | "noMatchingSections" | "incompatibleTOTPQueryParameterField" | "unableToGenerateTotpCode"
    | "sSHKeyMetadataNotFound" | "unsupportedFileFormat" | "incompatibleSshKeyQueryParameterField"
    | "unableToParsePrivateKey" | "unableToFormatPrivateKeyToOpenSsh" | "other">>,

  // items.get
  Holds<Equal<Parameters<Client["items"]["get"]>["length"], 2>>,
  Holds<Equal<Parameters<Client["items"]["get"]>[0] | Parameters<Client["items"]["get"]>[1], string>>,
  Holds<Equal<Awaited<ReturnType<Client["items"]["get"]>>, Item>>,
  Holds<Equal<Item["id"] | Item["vaultId"], string>>,
  Holds<Equal<Item["tags"], string[]>>,
  Holds<Equal<Item["fields"], ItemField[]>>,
  Holds<Equal<"state" extends keyof Item ? true : false, false>>,
  Holds<Equal<ItemField["id"] | ItemField["value"], string>>,
  Holds<Equal<ItemField["sectionId"], string | undefined>>,

  // items.list
  Holds<Equal<Parameters<Client["items"]["list"]>[0], string>>,
  Holds<Equal<Awaited<ReturnType<Client["items"]["list"]>>, ItemOverview[]>>,
  Holds<Equal<ItemOverview["id"] | ItemOverview["title"], string>>,
  Holds<Equal<ItemOverview["state"], ItemState>>,
  Holds<Equal<`${ItemState}`, "active" | "archived">>,

  // vaults.getOverview
  Holds<Equal<Parameters<Client["vaults"]["getOverview"]>, [vaultId: string]>>,
  Holds<Equal<Awaited<ReturnType<Client["vaults"]["getOverview"]>>, VaultOverview>>,
  Holds<Equal<VaultOverview["id"], string>>,

  // The error classes the safe codes read.
  Holds<RateLimitExceededError extends Error ? true : false>,
  Holds<AuthExpiredError extends Error ? true : false>,
  Holds<DesktopSessionExpiredError extends Error ? true : false>,
];
