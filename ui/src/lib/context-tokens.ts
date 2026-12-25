/** Compact token count for context-window labels: 950, 1.2k, 258k, 1M. */
export function formatContextTokens(value: number): string {
  if (value >= 1_000_000) return `${trimDecimal(value / 1_000_000)}M`;
  if (value >= 1_000) return value >= 10_000 ? `${Math.round(value / 1_000)}k` : `${trimDecimal(value / 1_000)}k`;
  return String(Math.round(value));
}

const fullContextTokens = new Intl.NumberFormat();

/** A full context token count, grouped in the viewer's locale. */
export function formatFullContextTokens(value: number): string {
  return fullContextTokens.format(value);
}

function trimDecimal(value: number): string {
  return value.toFixed(1).replace(/\.0$/, "");
}
