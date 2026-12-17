import { onePasswordProviderError } from "./client.js";

/**
 * An aggregate bound on the 1Password reads a company's board work makes: listing a vault for import, verifying a
 * field to link or import it, and a provider vault's health check. Each is refused with `throttled` before any call
 * once the company has used its budget for the past hour. Reads for a run's secrets are not counted: a pointer is
 * read on every use by design, and those reads follow the runs.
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

type BoardRead = "provider_list" | "provider_verify" | "provider_health";

const reads = new Map<string, number[]>();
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
