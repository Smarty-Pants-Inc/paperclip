/**
 * Values read from 1Password, kept for a set time so that each use of a secret is not a new read. Off unless the server sets
 * `PAPERCLIP_SECRETS_ONEPASSWORD_KEEP_SECONDS`. They are held only here, in this server process's memory.
 *
 * Only the read is saved: the caller makes the server's own checks at every use, before it asks for a value here. What
 * 1Password itself would say now (a changed or blank field, an archived item, access taken away) is known at the next read.
 */
export const ONEPASSWORD_KEEP_SECONDS_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_KEEP_SECONDS";
export const ONEPASSWORD_KEEP_SECONDS_MAX = 3_600;
/** How many values are kept at once. The one read longest ago goes first. */
export const ONEPASSWORD_KEPT_VALUES_MAX = 500;

/** The secret a value is read for. The value is used again only while all of this is the same. */
export interface OnePasswordKeptSecret {
  companyId: string;
  secretId: string;
  /** The stored reference: vault, item, section and field by their ids. */
  reference: string;
  /** When the secret's row last changed, so switching it off and on makes every server process read anew. */
  changedAt: Date;
}

interface KeptRead {
  secret: OnePasswordKeptSecret;
  startedAt: number;
  /** Shared by uses at the same moment, also when it fails. */
  value: Promise<unknown>;
  /** Drops the value when its time is over and nobody asks for it again. Not set while the read runs. */
  expiry?: NodeJS.Timeout;
}

/** By secret id, in the order in which the reads started. */
const kept = new Map<string, KeptRead>();

/** How long a value is kept: the setting when it is a whole number from 0 to 3600, else 0, which keeps nothing. */
export function onePasswordKeepSeconds(): number {
  const raw = process.env[ONEPASSWORD_KEEP_SECONDS_ENV]?.trim() ?? "";
  const seconds = /^[0-9]{1,4}$/.test(raw) ? Number(raw) : 0;
  return seconds <= ONEPASSWORD_KEEP_SECONDS_MAX ? seconds : 0;
}

function drop(secretId: string, entry: KeptRead | undefined): void {
  if (!entry || kept.get(secretId) !== entry) return;
  clearTimeout(entry.expiry);
  kept.delete(secretId);
}

/** Drops a secret's value, once a use of it was refused or the secret was removed. */
export function dropKeptOnePasswordValue(secretId: string): void {
  const key = secretId.toLowerCase();
  drop(key, kept.get(key));
}

function sameSecret(a: OnePasswordKeptSecret, b: OnePasswordKeptSecret): boolean {
  return a.companyId === b.companyId && a.reference === b.reference && a.changedAt.getTime() === b.changedAt.getTime();
}

/**
 * The secret's value from `read`, from a read that still runs, or from one that started less than `keepSeconds` ago. Using
 * a value does not make its time longer. A read that fails, or whose result is not `good`, is shared by the uses that wait
 * for it and then dropped.
 */
export function keptOnePasswordValue<T>(
  secret: OnePasswordKeptSecret, keepSeconds: number, read: () => Promise<T>, good: (value: T) => boolean,
): Promise<T> {
  const keepMs = keepSeconds * 1000;
  const key = secret.secretId.toLowerCase();
  const now = Date.now();
  const earlier = kept.get(key);
  if (earlier && sameSecret(earlier.secret, secret)
    && (!earlier.expiry || (now >= earlier.startedAt && now - earlier.startedAt < keepMs))) {
    return earlier.value as Promise<T>;
  }
  drop(key, earlier);
  const value = read();
  const entry: KeptRead = { secret, startedAt: now, value };
  kept.set(key, entry);
  value.then((result) => {
    const leftMs = Math.min(keepMs, now + keepMs - Date.now());
    if (!good(result) || leftMs <= 0) drop(key, entry);
    else if (kept.get(key) === entry) entry.expiry = setTimeout(() => drop(key, entry), leftMs).unref();
  }, () => drop(key, entry));
  if (kept.size > ONEPASSWORD_KEPT_VALUES_MAX) {
    const [oldest] = kept.keys();
    dropKeptOnePasswordValue(oldest!);
  }
  return value;
}
