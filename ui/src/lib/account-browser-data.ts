import { hashKey, type QueryClient } from "@tanstack/react-query";
import { classifyError } from "@/api/errors";
import { queryKeys } from "./queryKeys";
import { legacyPinKey } from "./navigation-pin-keys";
import { legacyReasoningKeyPrefix } from "./reasoning-display-keys";
import { DEVICE_STORAGE_KEYS } from "./device-storage";
import { QUERY_CACHE_CLEARED, QUERY_CACHE_PREFIX, REVISION_PREFIX, revokeSavedReads } from "./persisted-query-cache";
import { STAGED_FILES_PENDING_DELETE_KEY, deleteStagedIssueFileStore } from "./staged-issue-files";

/**
 * Account data that the UI keeps in this browser: drafts, setup state, staged
 * task files, the saved page cache and anything else a page writes to Web
 * Storage. It must not outlive the account that wrote it.
 *
 * Sign-out clears it. Sign-out can also happen where this page cannot see it
 * (another tab or site, another device, an expired session), so the account
 * that owns the data is recorded too. When the server reports a different
 * account, or no account, the data is cleared before the next account can
 * read it.
 *
 * The rule fails closed: every Web Storage key is account data unless it is on
 * `DEVICE_STORAGE_KEY_PREFIXES`. A key added later is cleared unless someone
 * deliberately lists it there.
 *
 * Two owners are recorded, because the data lives in two scopes. The owner in
 * `localStorage` covers data shared by every tab. The owner in
 * `sessionStorage` covers this tab's own data, which another tab cannot reach
 * and therefore cannot clear.
 */
export const BROWSER_DATA_OWNER_KEY = "paperclip:browser-data-owner";
export const SIGNED_OUT_OWNER = "signed-out";
/** This tab's note for the sign-in page. Kept on sign-out: it starts with the owner key. */
const SIGNED_OUT_NOTICE_KEY = `${BROWSER_DATA_OWNER_KEY}:notice`;

/**
 * Keys that are kept: the device keys each owner module registers in
 * `device-storage.ts`, and this module's own bookkeeping. Everything else is
 * cleared. The saved page cache is listed because it has its own revocation
 * protocol, which `revokeSavedReads` follows.
 */
export const DEVICE_STORAGE_KEY_PREFIXES: readonly string[] = [
  ...Object.values(DEVICE_STORAGE_KEYS),
  BROWSER_DATA_OWNER_KEY,
  STAGED_FILES_PENDING_DELETE_KEY,
  QUERY_CACHE_PREFIX,
  QUERY_CACHE_CLEARED,
  REVISION_PREFIX,
];

type StorageName = "localStorage" | "sessionStorage";

function storageArea(name: StorageName): Storage | null {
  try { return typeof window === "undefined" ? null : window[name]; } catch { return null; }
}

export const isAccountStorageKey = (key: string) =>
  !DEVICE_STORAGE_KEY_PREFIXES.some(prefix => key.startsWith(prefix));

/**
 * Recovery records are not drafts: each is this browser's only copy of
 * something the user already submitted. They are a message Pi's Stop handed
 * back (its comment is deleted once the copy exists), a comment send that is
 * not confirmed yet, with its draft and uploaded attachments, and the keyed
 * requests that resend themselves (`pending-send.ts`, the background queues,
 * channel sends, a new task's upload receipts). Clearing one can lose the
 * text, so it is kept for its verified owner: the account the server now
 * reports keeps its records in place, and the account this browser recorded
 * as leaving has them parked under its ID, out of every other account's
 * reach, until the server reports that account again, whichever accounts
 * come in between. A record that names another account is parked for that
 * account. A record saved before this browser recorded any owner (the first
 * load after the upgrade) is adopted by the first account the server reports,
 * as before the upgrade. A record of an unknown owner otherwise, and every
 * ordinary draft, is cleared like the rest.
 *
 * An unconfirmed send and its draft are one group: they are parked together or
 * not at all, because the draft alone names no owner. A group storage refuses
 * to park stays at its own keys, marked with its owner
 * (`HELD_RECOVERY_PREFIX`), and the readers (`composer-draft.ts`) do not show
 * it to any other account. A parked copy is never overwritten by a different
 * value: it may be the only whole copy, and the record at its key may be a
 * part or an empty draft. That group is held instead.
 *
 * A parked group also comes back whole or not at all: only when none of its
 * keys is in use or held for another account, and only if storage takes every
 * member. Otherwise it stays parked, whole, until its owner's next arrival.
 */
const PARKED_RECOVERY_PREFIX = "paperclip:browser-data-recovery:v1:";
/** `<prefix><record key>` = the owner of a recovery record storage refused to park. */
export const HELD_RECOVERY_PREFIX = "paperclip:browser-data-held:v1:";
const SUBMISSION_SUFFIX = ":submission:v1";
const SUBMITTED_DRAFT_SUFFIXES = ["", ":attachments:v1", ":included-stopped:v1", SUBMISSION_SUFFIX];
const STOPPED_RETURN = /^(.+):(?:stopped-comment:v1:[^:]*|stopped-order:v1)$/;
/** A returned agent chat message as older builds kept it (`composer-draft.ts` still recovers it). */
const RESTORED_RETURN = /^(.+):restored:v1$/;
const CHAT_DRAFT_OWNER = /^(?:paperclip:agent-chat-draft:recovered:)?paperclip:agent-chat-draft:[^:]+:([^:]+):[^:]+$/;
const QUEUED_SEND_OWNER = /:queue:([^:]+)(?::request:[^:]*)?$/;
const CHANNEL_SEND_PREFIX = "paperclip:board-send:v2:";
const CREATE_UPLOAD_RECEIPTS_PREFIX = "paperclip:issue-draft:create-uploads:";

function parseJson(raw: string | null): unknown {
  try { return raw === null ? null : JSON.parse(raw); } catch { return null; }
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === "object" && !Array.isArray(value);

/** An agent chat draft key names its account; other draft keys are shared by every account. */
const chatDraftOwner = (draftKey: string) => CHAT_DRAFT_OWNER.exec(draftKey)?.[1] ?? null;

/** The owner of records saved before any owner was recorded: the first account the server reports. */
const UNCLAIMED = "";

const parkedKey = (owner: string, key: string) => `${PARKED_RECOVERY_PREFIX}${JSON.stringify([owner, key])}`;

/**
 * The keys a parked record returns to as one: its unconfirmed send's whole
 * group when that send is parked with it for the same owner, else its own key.
 */
function parkedGroupKeys(present: ReadonlySet<string>, owner: string, key: string): { id: string; keys: string[] } {
  for (const suffix of SUBMITTED_DRAFT_SUFFIXES) {
    if (!key.endsWith(suffix)) continue;
    const draftKey = key.slice(0, key.length - suffix.length);
    if (present.has(parkedKey(owner, draftKey + SUBMISSION_SUFFIX))) {
      return { id: JSON.stringify([owner, "group", draftKey]), keys: SUBMITTED_DRAFT_SUFFIXES.map(s => draftKey + s) };
    }
  }
  return { id: JSON.stringify([owner, "key", key]), keys: [key] };
}

function parkedEntry(key: string): [owner: string, key: string] | null {
  if (!key.startsWith(PARKED_RECOVERY_PREFIX)) return null;
  const entry = parseJson(key.slice(PARKED_RECOVERY_PREFIX.length));
  return Array.isArray(entry) && typeof entry[0] === "string" && typeof entry[1] === "string" ? [entry[0], entry[1]] : null;
}

/** The owner of a recovery record left at its own key because storage refused to park it. */
export function heldRecoveryOwner(storage: Storage, key: string): string | null {
  try { return storage.getItem(HELD_RECOVERY_PREFIX + key) || null; } catch { return null; }
}

/**
 * The owner of one recovery record: an account ID, or `null` when only the
 * owner recorded for this storage area can vouch for it. `undefined`: not a
 * recovery record.
 */
function recoveryOwner(key: string, raw: string | null): string | null | undefined {
  const parked = parkedEntry(key);
  if (parked) return parked[0];
  const task = /^paperclip:inline-draft:[^:]+:([^:]+):(?:tab:[^:]+:)?issue:[^:]+:(?:title|description)$/.exec(key);
  if (task) return task[1];
  const stopped = STOPPED_RETURN.exec(key) ?? RESTORED_RETURN.exec(key);
  if (stopped) return chatDraftOwner(stopped[1]);
  if (key.startsWith(CREATE_UPLOAD_RECEIPTS_PREFIX)) return null;
  const value = parseJson(raw);
  if (isRecord(value) && value.version === 1 && value.key === key && typeof value.idempotencyKey === "string") {
    return key.slice(key.lastIndexOf(":") + 1);
  }
  const queued = QUEUED_SEND_OWNER.exec(key);
  if (queued && (Array.isArray(value) || (isRecord(value) && typeof value.idempotencyKey === "string"))) return queued[1];
  if (key.startsWith(CHANNEL_SEND_PREFIX) && isRecord(value) && typeof value.idempotencyKey === "string") {
    const scope = parseJson(key.slice(CHANNEL_SEND_PREFIX.length));
    return Array.isArray(scope) && typeof scope[0] === "string" ? scope[0] : undefined;
  }
  return undefined;
}

/**
 * Recovery records among `keys`, with their owners. A send not confirmed yet
 * keeps its whole draft: `groups` maps each of its keys to the draft key.
 */
function recoveryOwners(storage: Storage, keys: readonly string[]) {
  const owners = new Map<string, string | null>();
  const groups = new Map<string, string>();
  const present = new Set(keys);
  for (const key of keys) {
    const raw = storage.getItem(key);
    const owner = recoveryOwner(key, raw);
    if (owner !== undefined) owners.set(key, owner);
    if (!key.endsWith(SUBMISSION_SUFFIX)) continue;
    const draftKey = key.slice(0, -SUBMISSION_SUFFIX.length);
    const submission = parseJson(raw);
    if (!isRecord(submission) || submission.version !== 1 || submission.draftKey !== draftKey || typeof submission.attemptId !== "string") continue;
    const submitter = typeof submission.requestOwner === "string" ? submission.requestOwner : chatDraftOwner(draftKey);
    for (const suffix of SUBMITTED_DRAFT_SUFFIXES) {
      if (!present.has(draftKey + suffix)) continue;
      owners.set(draftKey + suffix, submitter);
      groups.set(draftKey + suffix, draftKey);
    }
  }
  return { owners, groups };
}

const accountOwner = (owner: string | null) => owner && owner !== SIGNED_OUT_OWNER ? owner : null;

/**
 * Removes every account key from one storage area, except recovery records:
 * the account `arriving` keeps its own, and every other owner's are parked.
 * A record without an owner of its own belongs to the owner the area recorded
 * (`leaving`); when none was ever recorded, the arriving account adopts it.
 * The arriving account's parked records come back; other accounts' parked
 * records stay parked.
 */
function clearAccountKeys(name: StorageName, leaving: string | null = null, arriving: string | null = null) {
  const storage = storageArea(name);
  if (!storage) return;
  try {
    // Read every key first: removal can reorder native Storage enumeration.
    const all = Array.from({ length: storage.length }, (_, i) => storage.key(i))
      .filter((key): key is string => key !== null && isAccountStorageKey(key));
    const held = new Map<string, string>();
    for (const key of all) {
      if (!key.startsWith(HELD_RECOVERY_PREFIX)) continue;
      const owner = storage.getItem(key);
      if (owner) held.set(key.slice(HELD_RECOVERY_PREFIX.length), owner);
    }
    const keys = all.filter(key => !key.startsWith(HELD_RECOVERY_PREFIX));
    const { owners, groups } = recoveryOwners(storage, keys);
    const to = accountOwner(arriving);
    const unbound = leaving === null ? UNCLAIMED : accountOwner(leaving);
    const claims = (owner: string) => to !== null && (owner === to || owner === UNCLAIMED);
    const present = new Set(keys);
    const returning = new Map<string, { owner: string; keys: string[]; members: Array<[parked: string, key: string]> }>();
    const parking = new Map<string, { owner: string; keys: string[]; ownOwner: boolean }>();
    // First upgrade only: let the verified account import its own legacy pins and Show reasoning choices.
    const importing = name === "localStorage" && leaving === null && to
      ? (key: string) => key === legacyPinKey(to) || key.startsWith(legacyReasoningKeyPrefix(to)) : null;
    for (const key of keys) {
      if (importing?.(key)) continue;
      const parked = parkedEntry(key);
      if (parked) {
        if (!claims(parked[0])) continue;
        const group = parkedGroupKeys(present, parked[0], parked[1]);
        const entry = returning.get(group.id) ?? { owner: parked[0], keys: group.keys, members: [] };
        entry.members.push([key, parked[1]]);
        returning.set(group.id, entry);
        continue;
      }
      const found = owners.get(key);
      const owner = found === undefined ? held.get(key) ?? null : found ?? held.get(key) ?? unbound;
      if (owner === null) storage.removeItem(key);
      else if (!claims(owner)) {
        const group = groups.get(key) ?? key;
        const entry = parking.get(group) ?? { owner, keys: [], ownOwner: true };
        entry.keys.push(key);
        entry.ownOwner &&= found !== undefined && found !== null;
        parking.set(group, entry);
      }
    }
    // After the sweep, so parking has the room the cleared keys freed. The
    // originals go only once every parked copy of the group is confirmed: a
    // write refused by storage leaves the whole group in place, because it may
    // be the only copy and its draft alone names no owner. Records without an
    // owner of their own go first, while there is most room.
    const ordered = [...parking.values()].sort((a, b) => Number(a.ownOwner) - Number(b.ownOwner));
    for (const { owner, keys: members } of ordered) {
      const written: string[] = [];
      let parkedAll = true;
      for (const key of members) {
        const copy = parkedKey(owner, key);
        try {
          const value = storage.getItem(key);
          if (value === null) continue;
          const previous = storage.getItem(copy);
          if (previous === value) continue;
          // A parked copy that differs is kept whole: hold this group instead.
          if (previous !== null) throw new Error("Parked copy exists");
          written.push(copy);
          storage.setItem(copy, value);
          if (storage.getItem(copy) !== value) throw new Error("Parked copy differs");
        } catch {
          parkedAll = false;
          break;
        }
      }
      if (parkedAll) {
        for (const key of members) {
          storage.removeItem(key);
          storage.removeItem(HELD_RECOVERY_PREFIX + key);
        }
        continue;
      }
      // Refused: undo this group's copies and mark its records with their
      // owner, so no later arrival clears, adopts or shows them.
      for (const copy of written) {
        try { storage.removeItem(copy); } catch { /* Kept as a parked copy. */ }
      }
      for (const key of members) {
        try { storage.setItem(HELD_RECOVERY_PREFIX + key, owner); } catch { /* Storage full. */ }
      }
    }
    // A mark ends when its record is gone, parked, or back with its owner.
    for (const [key, owner] of held) {
      if (storage.getItem(key) === null || claims(owner)) storage.removeItem(HELD_RECOVERY_PREFIX + key);
    }
    // After the sweep, so a record that returns cannot collide with one just
    // cleared. A group returns whole or stays parked whole: if any of its keys
    // is in use or held for another account, or storage refuses any member,
    // nothing of it is restored, so no part can join another owner's group
    // and no reader can rebuild it from a part. It returns on this account's
    // next arrival.
    for (const { owner, keys: destination, members } of returning.values()) {
      const restored: string[] = [];
      try {
        if (destination.some(key => storage.getItem(key) !== null || (storage.getItem(HELD_RECOVERY_PREFIX + key) ?? owner) !== owner)) continue;
        for (const [parked, key] of members) {
          const value = storage.getItem(parked);
          if (value === null) continue;
          restored.push(key);
          storage.setItem(key, value);
          if (storage.getItem(key) !== value) throw new Error("Restored copy differs");
        }
      } catch {
        for (const key of restored) {
          try { storage.removeItem(key); } catch { /* The parked copy is still whole. */ }
        }
        continue;
      }
      for (const [parked] of members) {
        try { storage.removeItem(parked); } catch { /* Storage unavailable. */ }
      }
    }
  } catch {
    // Storage can be unavailable (private windows). Nothing was saved then.
  }
}

function read(name: StorageName, key: string): string | null {
  try { return storageArea(name)?.getItem(key) ?? null; } catch { return null; }
}

function write(name: StorageName, key: string, value: string | null) {
  try {
    const storage = storageArea(name);
    if (value === null) storage?.removeItem(key);
    else storage?.setItem(key, value);
  } catch { /* Storage unavailable. */ }
}

/**
 * Clears the data every tab shares, keeping the saved pages of `keepUserId`.
 * Web Storage is cleared, and the staged-file store's pending-delete marker
 * written, before the first await, so callers can record the new owner right
 * after calling this. An unconfirmed deletion is finished by the store's next
 * open, before anything reads it.
 */
async function clearSharedAccountData(keepUserId: string | null, previousOwner: string | null): Promise<void> {
  // Saved pages go first, so recovery records have the room to be parked.
  revokeSavedReads(keepUserId, previousOwner && previousOwner !== SIGNED_OUT_OWNER ? [previousOwner] : []);
  clearAccountKeys("localStorage", previousOwner, keepUserId);
  await deleteStagedIssueFileStore();
}

/**
 * Records that `owner`'s session ended without a sign-out in this tab, so the
 * sign-in page can say what happened to their text. It says only whether an
 * unconfirmed send is parked for them, never whose it is or what it says.
 */
function noteSignedOut(owner: string | null) {
  const account = accountOwner(owner);
  if (!account) return;
  const kept = (["localStorage", "sessionStorage"] as const).some(name => {
    try {
      return Object.keys(storageArea(name) ?? {}).some(key => {
        const parked = parkedEntry(key);
        return parked?.[0] === account && parked[1].endsWith(SUBMISSION_SUFFIX);
      });
    } catch { return false; }
  });
  write("sessionStorage", SIGNED_OUT_NOTICE_KEY, kept ? "kept" : "cleared");
}

/** Why this tab shows the sign-in page: `null` unless a session ended without a sign-out here. */
export const signedOutNotice = () => read("sessionStorage", SIGNED_OUT_NOTICE_KEY);

/** Sign-out: clears the account's browser data and records that no account owns it. */
export async function clearBrowserDataForSignOut(): Promise<void> {
  clearAccountKeys("sessionStorage", read("sessionStorage", BROWSER_DATA_OWNER_KEY), null);
  write("sessionStorage", BROWSER_DATA_OWNER_KEY, SIGNED_OUT_OWNER);
  const deleting = clearSharedAccountData(null, read("localStorage", BROWSER_DATA_OWNER_KEY));
  write("localStorage", BROWSER_DATA_OWNER_KEY, SIGNED_OUT_OWNER);
  write("sessionStorage", SIGNED_OUT_NOTICE_KEY, null);
  await deleting;
}

/**
 * Compares the account the server reports (`null` when signed out) with the
 * accounts that own the stored data, and clears the data whose owner differs
 * or is unknown. Data saved before any owner was recorded is unknown too: an
 * earlier build may have left another account's drafts behind, so it is
 * cleared rather than adopted. Recovery records are the exception (see
 * `PARKED_RECOVERY_PREFIX`). Each owner is written only after its data is
 * cleared.
 */
export async function reconcileBrowserDataOwner(userId: string | null): Promise<void> {
  const next = userId ?? SIGNED_OUT_OWNER;
  const shared = read("localStorage", BROWSER_DATA_OWNER_KEY);
  const tab = read("sessionStorage", BROWSER_DATA_OWNER_KEY);

  if (tab !== next) clearAccountKeys("sessionStorage", tab, userId);
  write("sessionStorage", BROWSER_DATA_OWNER_KEY, next);

  const deleting = shared === next ? null : clearSharedAccountData(userId, shared);
  if (deleting) write("localStorage", BROWSER_DATA_OWNER_KEY, next);
  if (userId) write("sessionStorage", SIGNED_OUT_NOTICE_KEY, null);
  else noteSignedOut(accountOwner(tab) ?? shared);
  await deleting;
}

export function sessionUserId(session: unknown): string | null {
  if (!session || typeof session !== "object") return null;
  const value = session as { user?: { id?: unknown } | null; session?: { userId?: unknown } | null };
  const id = value.user?.id ?? value.session?.userId;
  return typeof id === "string" && id.length > 0 ? id : null;
}

/**
 * Watches the session the server reports. Restored or locally written session
 * data does not count: only a completed session read decides the owner. When
 * another tab records a different owner, this tab clears its own data at
 * once, because the other tab cannot reach it. A request refused because
 * nobody is signed in has the session read again, so the page doesn't keep
 * looking signed in.
 */
export function startBrowserDataOwnerGuard(
  client: QueryClient,
  eventTarget: Window | null = typeof window === "undefined" ? null : window,
): () => void {
  const sessionHash = hashKey(queryKeys.auth.session);
  const checkSession = (error: unknown) => {
    if (classifyError(error) !== "auth" || !sessionUserId(client.getQueryData(queryKeys.auth.session))) return;
    void client.refetchQueries({ queryKey: queryKeys.auth.session, type: "active" }, { cancelRefetch: false });
  };
  const unsubscribeMutations = client.getMutationCache().subscribe((event) => {
    if (event.type === "updated" && event.action.type === "error") checkSession(event.action.error);
  });
  const unsubscribe = client.getQueryCache().subscribe((event) => {
    if (event.type === "updated" && event.action.type === "error") checkSession(event.action.error);
    if (event.type !== "updated" || event.action.type !== "success" || event.action.manual) return;
    if (hashKey(event.query.queryKey) !== sessionHash) return;
    void reconcileBrowserDataOwner(sessionUserId(event.query.state.data));
  });
  const onStorage = (event: StorageEvent) => {
    if (event.key !== BROWSER_DATA_OWNER_KEY || event.newValue === null) return;
    const tab = read("sessionStorage", BROWSER_DATA_OWNER_KEY);
    if (tab === event.newValue) return;
    clearAccountKeys("sessionStorage", tab, event.newValue);
    write("sessionStorage", BROWSER_DATA_OWNER_KEY, event.newValue);
    if (event.newValue === SIGNED_OUT_OWNER) noteSignedOut(tab);
    else write("sessionStorage", SIGNED_OUT_NOTICE_KEY, null);
  };
  eventTarget?.addEventListener("storage", onStorage);
  return () => {
    unsubscribe();
    unsubscribeMutations();
    eventTarget?.removeEventListener("storage", onStorage);
  };
}
