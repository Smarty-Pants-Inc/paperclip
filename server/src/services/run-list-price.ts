// Fork: a run's value at the model maker's list price, kept beside its recorded cost. It is a measure for
// sharing out what was really paid. It is never spend: nothing here feeds cost_cents, cost_status or a budget.
import { unitsToCents, usdToUnits } from "@paperclipai/shared";
import { findAnthropicListPriceCard } from "./anthropic-pricing.js";
import { findOpenAiListPriceCard } from "./codex-pricing.js";
import { NATIVE_LOST_TURN_USAGE_EVIDENCE } from "./native-runtime/native-usage-accounting.js";

/** Saved in cost_events.pricing_provenance as `listPrice`. */
export interface RunListPrice {
  amountCents: string;
  card: string;
  cardVersion: string;
  /** exact: every token class had its own rate. upper / lower: the note says what was assumed. */
  precision: "exact" | "upper" | "lower";
  note: string;
  /** The part of the event's input tokens that was priced as cache writes. The event itself does not say it. */
  cacheWriteTokens: number;
}
/** A run without a figure keeps the reason, as `listPriceMissing`. Unknown is never 0. A script marked as making no paid
 * calls has nothing to price, as `listPriceNotNeeded`. */
export type RunListPriceResult = { listPrice: RunListPrice } | { listPriceMissing: string } | { listPriceNotNeeded: string };
/** The pricing version of the receipt of such a script (adapters/process/execute.ts). */
export const NO_PAID_CALLS_VERSION = "calls-no-model/v1";

export interface RunListPriceTokens {
  /** Ordinary input plus cache writes, without cache reads (UsageSummary). */
  inputTokens?: number | null;
  cachedInputTokens?: number | null;
  /** The part of inputTokens that was written to the cache. */
  cacheWriteTokens?: number | null;
  outputTokens?: number | null;
}

export const FINAL_USAGE_MISSING = "The run was charged without its final usage, so its token counts can be incomplete.";
/** Why a receipt cannot vouch for its tokens: it closed a lost turn, so it never saw all of them, or it adds up attempts. */
export function receiptGap(receipt: { pricingProvenance?: { evidence?: unknown; version?: unknown } | null }, unreported: readonly string[] | undefined) {
  if (unreported?.includes("a turn") || String(receipt.pricingProvenance?.evidence ?? "").includes(NATIVE_LOST_TURN_USAGE_EVIDENCE)) return FINAL_USAGE_MISSING;
  return receipt.pricingProvenance?.version === "per-attempt/v1"
    ? "The receipt adds up several attempts and does not say which model each one used." : null;
}
/** The figure for a receipt, or for the part of it that one `charge` holds. A count the provider left out (`unreported`) is
 * unknown, also where a sum put a 0 in its place. */
export function receiptListPrice(receipt: { model?: string | null; pricingProvenance?: { evidence?: unknown; version?: unknown } | null },
  tokens: RunListPriceTokens, unreported: readonly string[] | undefined, charge?: RunListPriceTokens): RunListPriceResult {
  const gap = receiptGap(receipt, unreported);
  if (gap) return { listPriceMissing: gap };
  return runListPrice(receipt.model, { ...tokens, ...(unreported?.includes("cache reads") ? { cachedInputTokens: null } : {}),
    ...(unreported?.includes("cache writes") ? { cacheWriteTokens: null } : {}) }, charge);
}

const OPENAI_LONG_CONTEXT_TOKENS = 272_000;
const LONG_REQUESTS = "requests with over 272,000 input tokens would cost more";
/** Codex, Pi and the Runner each put a 0 where a cache-write count was left out, so a 0 is never proof that there were none.
 * Cache writes are input: only tokens without any input surely had none. */
const UNREPORTED_CACHE_WRITES = "no cache writes were reported, and any would cost more";

/** The figure for the `tokens` of a run. A run can have several charges. Then all its tokens still decide whether there is
 * a figure and what kind it is, and `charge` is only the part of them that the amount is for: which charge holds a cache
 * write or a large request is our division, and no provider said it. */
export function runListPrice(model: string | null | undefined, tokens: RunListPriceTokens, charge: RunListPriceTokens = tokens): RunListPriceResult {
  // A gateway names a model with its provider in front ('paperclip/claude-opus-5-5'). Only this lookup drops it.
  const name = model?.trim().split("/").at(-1) || "unknown";
  const anthropic = findAnthropicListPriceCard(name);
  const card = anthropic ?? findOpenAiListPriceCard(name);
  if (!card) return { listPriceMissing: `No list-price card for the model ${name.slice(0, 200)}.` };
  const { inputTokens, cachedInputTokens, cacheWriteTokens, outputTokens } = tokens;
  const unknown = [
    ...(inputTokens == null ? ["input"] : []), ...(cachedInputTokens == null ? ["cache reads"] : []),
    ...(cacheWriteTokens == null ? ["cache writes"] : []), ...(outputTokens == null ? ["output"] : []),
  ];
  if (inputTokens == null || cachedInputTokens == null || cacheWriteTokens == null || outputTokens == null)
    return { listPriceMissing: `The run's receipt does not say how many tokens were ${unknown.join(", ")}.` };
  const held = charge.cacheWriteTokens ?? NaN;
  const counts = [(charge.inputTokens ?? NaN) - held, charge.cachedInputTokens ?? NaN, held, charge.outputTokens ?? NaN];
  if ([inputTokens - cacheWriteTokens, cachedInputTokens, cacheWriteTokens, outputTokens, ...counts].some(count => !Number.isSafeInteger(count) || count < 0))
    return { listPriceMissing: "The run's token counts do not add up." };
  const writesUnclear = cacheWriteTokens === 0 && inputTokens > 0;
  // This card's rate is the higher of two, so its figure can be too high. Without the cache writes it can be too low as well.
  if (card.id === TWO_RATE_CARD && writesUnclear) return { listPriceMissing:
    `No cache writes were reported, and ${card.id} is priced as if every request had over 100,000 prompt tokens. So the figure could be too low or too high.` };
  const units = counts.reduce((total, count, index) => total + BigInt(count) * usdToUnits(card.rates[index]!), 0n);
  return { listPrice: listPriceInRunOf(inputTokens + cachedInputTokens, { amountCents: unitsToCents((units + 500_000n) / 1_000_000n),
    card: card.id, cardVersion: card.version, cacheWriteTokens: held,
    ...(anthropic ? anthropicPrecision(card.id, cacheWriteTokens, writesUnclear) : openAiPrecision(writesUnclear)) }) };
}

/** A run total cannot show the size of one request. Up to the limit, no request can have been long. Above it, none of the
 * run's figures is exact, also when it is usage charged later that brings the run there. Only OpenAI's rates depend on it. */
export function listPriceInRunOf(promptTokens: number, price: RunListPrice): RunListPrice {
  if (promptTokens <= OPENAI_LONG_CONTEXT_TOKENS || price.note.includes(LONG_REQUESTS) || !findOpenAiListPriceCard(price.card)) return price;
  return { ...price, precision: "lower", note: [price.note, LONG_REQUESTS].join("; ") };
}

const TWO_RATE_CARD = "claude-haiku-5-5";
function anthropicPrecision(card: string, cacheWrites: number, writesUnclear: boolean): Pick<RunListPrice, "precision" | "note"> {
  const assumed = [
    ...(cacheWrites > 0 ? ["cache writes are priced at the one-hour rate"] : []),
    ...(card === TWO_RATE_CARD ? ["every request is priced as one with over 100,000 prompt tokens"] : []),
  ];
  if (assumed.length) return { precision: "upper", note: ["Standard rates", ...assumed].join("; ") };
  return writesUnclear ? { precision: "lower", note: ["Standard rates", UNREPORTED_CACHE_WRITES].join("; ") } : { precision: "exact", note: "Standard rates" };
}

function openAiPrecision(writesUnclear: boolean): Pick<RunListPrice, "precision" | "note"> {
  return { precision: writesUnclear ? "lower" : "exact",
    note: ["Standard short-context rates, cache writes at the default 30-minute rate", ...(writesUnclear ? [UNREPORTED_CACHE_WRITES] : [])].join("; ") };
}

const saved = (key: string) => key === "listPrice" || key === "listPriceMissing" || key === "listPriceNotNeeded";
/** The figure saved with an event, for a write that replaces the event's pricing evidence. */
export function savedRunListPrice(provenance: Record<string, unknown> | null | undefined): Record<string, unknown> {
  return Object.fromEntries(Object.entries(provenance ?? {}).filter(([key]) => saved(key)));
}
/** The event's pricing evidence as its receipt stated it. */
export function withoutRunListPrice(provenance: Record<string, unknown> | null) {
  return provenance && Object.fromEntries(Object.entries(provenance).filter(([key]) => !saved(key)));
}
