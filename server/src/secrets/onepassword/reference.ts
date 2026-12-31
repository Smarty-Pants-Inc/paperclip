import { createHash } from "node:crypto";

/** Vault and item ids: 26 letters and digits. */
export const ONEPASSWORD_OBJECT_ID_RE = /^[a-z0-9]{26}$/i;
/** Section and field ids: 1 to 128 letters, digits, `_`, `-` or `.`. */
export const ONEPASSWORD_PART_ID_RE = /^[A-Za-z0-9_.-]{1,128}$/;

/** A 1Password field named only by ids. `sectionId` is null for a field that is in no section. */
export interface OnePasswordFieldIds {
  vaultId: string;
  itemId: string;
  sectionId: string | null;
  fieldId: string;
}

const OBJECT = "[A-Za-z0-9]{26}";
const PART = "[A-Za-z0-9_.-]{1,128}";
const REFERENCE_RE = new RegExp(`^op://(${OBJECT})/(${OBJECT})/(?:(${PART})/)?(${PART})$`);

/**
 * Parses a reference made of ids only: `op://<vaultId>/<itemId>/<fieldId>` or
 * `op://<vaultId>/<itemId>/<sectionId>/<fieldId>`. A name, a query part, surrounding spaces or any other
 * spelling returns null. Vault and item ids are compared without regard to case, so they are kept in lowercase.
 */
export function parseOnePasswordReference(reference: unknown): OnePasswordFieldIds | null {
  if (typeof reference !== "string" || reference.length > 2048) return null;
  const match = REFERENCE_RE.exec(reference);
  if (!match) return null;
  const [, vaultId, itemId, sectionId, fieldId] = match;
  return {
    vaultId: vaultId!.toLowerCase(),
    itemId: itemId!.toLowerCase(),
    sectionId: sectionId ?? null,
    fieldId: fieldId!,
  };
}

/** The stored form of a reference, built from ids (never from a caller's text). */
export function formatOnePasswordReference(ids: OnePasswordFieldIds): string {
  const section = ids.sectionId ? `${ids.sectionId}/` : "";
  return `op://${ids.vaultId.toLowerCase()}/${ids.itemId.toLowerCase()}/${section}${ids.fieldId}`;
}

export function sameOnePasswordObjectId(a: string | null | undefined, b: string | null | undefined): boolean {
  return typeof a === "string" && typeof b === "string" && a.toLowerCase() === b.toLowerCase();
}

/** Whether two sets of field ids name the same field: vault and item ids without regard to case, section and field exactly. */
export function sameOnePasswordField(a: OnePasswordFieldIds, b: OnePasswordFieldIds): boolean {
  return sameOnePasswordObjectId(a.vaultId, b.vaultId)
    && sameOnePasswordObjectId(a.itemId, b.itemId)
    && (a.sectionId ?? null) === (b.sectionId ?? null)
    && a.fieldId === b.fieldId;
}

/**
 * A pointer's catalog name and key, built from the field's ids and never from the item's title, so the catalog
 * shows no vault title. The name is the stored reference. The key is short and stable: the item id, the field id,
 * and a hash of the whole reference so that two fields never share a key.
 */
export function onePasswordPointerIdentity(ids: OnePasswordFieldIds): { name: string; key: string } {
  const reference = formatOnePasswordReference(ids);
  const digest = createHash("sha256").update(reference, "utf8").digest("hex").slice(0, 12);
  const field = ids.fieldId.toLowerCase().replace(/[^a-z0-9_.-]+/g, "-").slice(0, 40);
  return { name: reference, key: `op.${ids.itemId.toLowerCase()}.${field}.${digest}` };
}
