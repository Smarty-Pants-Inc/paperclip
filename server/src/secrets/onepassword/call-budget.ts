import { onePasswordProviderError } from "./client.js";

/**
 * Aggregate bounds on a company's 1Password reads, each refused with `throttled` before any call.
 *
 * - Board work (listing a vault for import, verifying a field to link or import it, a provider vault's health check)
 *   has an hourly budget.
 * - Runtime reads (a run's or an agent's read of a pointer, which is read on every use) have their own hourly ceiling,
 *   set above normal run use, and a limit on how many of one company's reads are in flight at once.
 *
 * A vault's listing is also kept for sixty seconds and shared by requests made at the same time, so paging, searching and
 * reopening the import dialog reuse one listing. The state is in memory, per server process.
 */
export const ONEPASSWORD_BUDGET_WINDOW_MS = 60 * 60 * 1000;
/** Listings that reach 1Password, per company per hour, whether they succeed or fail. */
export const ONEPASSWORD_LISTINGS_PER_HOUR = 20;
/** All board reads that reach 1Password (listings, verifications, health checks), per company per hour. */
export const ONEPASSWORD_BOARD_READS_PER_HOUR = 300;
/** How long a successful listing is reused. */
export const ONEPASSWORD_LISTING_TTL_MS = 60 * 1000;

export const ONEPASSWORD_BUDGET_REFUSAL =
  "This company has used its hourly budget of 1Password reads for listing, linking and health checks. Try again later.";

/**
 * Runtime reads that reach 1Password, per company per hour, counted per reference. The default is the design's
 * stage-1 gate for the busiest hour (2,000 reads, a fifth of a service account token's hourly limit), so normal run use
 * stays under it; `PAPERCLIP_SECRETS_ONEPASSWORD_RUN_READS_PER_HOUR` sets another.
 */
export const ONEPASSWORD_RUN_READS_PER_HOUR_DEFAULT = 2_000;
export const ONEPASSWORD_RUN_READS_PER_HOUR_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_RUN_READS_PER_HOUR";
/** One company's runtime reads in flight at once; each runs in its own worker. A run reads its secrets one by one. */
export const ONEPASSWORD_RUN_READS_IN_FLIGHT = 16;

export const ONEPASSWORD_RUN_BUDGET_REFUSAL =
  "This company has reached its limit of 1Password reads for runs. Try again later.";

/** The hourly ceiling on a company's runtime reads: the setting when it is a whole number from 1, else the default. */
export function onePasswordRunReadsPerHour(): number {
  const raw = process.env[ONEPASSWORD_RUN_READS_PER_HOUR_ENV]?.trim();
  if (!raw || !/^[1-9][0-9]{0,6}$/.test(raw)) return ONEPASSWORD_RUN_READS_PER_HOUR_DEFAULT;
  return Number(raw);
}

type BoardRead = "provider_list" | "provider_verify" | "provider_health";

const reads = new Map<string, number[]>();
const runReads = new Map<string, number[]>();
const runReadsInFlight = new Map<string, number>();
const listings = new Map<string, number[]>();
const listed = new Map<string, { at: number; value: Promise<unknown> }>();

function recent(store: Map<string, number[]>, key: string, now: number): number[] {
  const kept = (store.get(key) ?? []).filter((at) => now - at < ONEPASSWORD_BUDGET_WINDOW_MS);
  store.set(key, kept);
  return kept;
}

/** Takes one board read from the company's budget, or refuses with `throttled` before any call. */
export function takeOnePasswordBoardRead(companyId: string, operation: BoardRead, now = Date.now()): void {
  const key = companyId.toLowerCase();
  const all = recent(reads, key, now);
  const lists = recent(listings, key, now);
  if (all.length >= ONEPASSWORD_BOARD_READS_PER_HOUR || (operation === "provider_list" && lists.length >= ONEPASSWORD_LISTINGS_PER_HOUR)) {
    throw onePasswordProviderError("throttled", operation, ONEPASSWORD_BUDGET_REFUSAL);
  }
  all.push(now);
  if (operation === "provider_list") lists.push(now);
}

/**
 * A company's listing of one vault: reused for sixty seconds after it succeeds, and shared while it runs. A failure is not
 * kept, so the next request reads again, within the budget.
 */
export function onePasswordListingOnce<T>(companyId: string, vaultId: string, read: () => Promise<T>, now = Date.now()): Promise<T> {
  const key = `${companyId.toLowerCase()}:${vaultId.toLowerCase()}`;
  const cached = listed.get(key);
  if (cached && now - cached.at < ONEPASSWORD_LISTING_TTL_MS) return cached.value as Promise<T>;
  takeOnePasswordBoardRead(companyId, "provider_list", now);
  const value = read();
  listed.set(key, { at: now, value });
  value.catch(() => {
    if (listed.get(key)?.value === value) listed.delete(key);
  });
  return value;
}

/**
 * Takes `count` runtime reads (one per reference) from the company's hourly ceiling and one place among its reads in
 * flight, or refuses with `throttled` before any call. Returns the release of that place, to call once the read ends.
 */
export function takeOnePasswordRunReads(companyId: string, count: number, now = Date.now()): () => void {
  const key = companyId.toLowerCase();
  const recentReads = recent(runReads, key, now);
  const inFlight = runReadsInFlight.get(key) ?? 0;
  if (inFlight >= ONEPASSWORD_RUN_READS_IN_FLIGHT || recentReads.length + count > onePasswordRunReadsPerHour()) {
    throw onePasswordProviderError("throttled", "provider_resolve", ONEPASSWORD_RUN_BUDGET_REFUSAL);
  }
  for (let index = 0; index < count; index += 1) recentReads.push(now);
  runReadsInFlight.set(key, inFlight + 1);
  let released = false;
  return () => {
    if (released) return;
    released = true;
    const left = (runReadsInFlight.get(key) ?? 1) - 1;
    if (left > 0) runReadsInFlight.set(key, left);
    else runReadsInFlight.delete(key);
  };
}
