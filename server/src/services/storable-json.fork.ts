/**
 * PostgreSQL's jsonb refuses NUL and half of an emoji, which a text cut at a fixed length can end in. A log entry with
 * either would fail the change it records, so leave those characters out. Any other value is returned as it is.
 */
export function storableJson<T>(value: T): T {
  // JSON.stringify writes these characters as an escape and leaves a whole emoji as it is.
  const json = JSON.stringify(value);
  if (!json || !/\\u(?:0000|d[89a-f])/.test(json)) return value;
  return JSON.parse(json, (_key, entry) =>
    typeof entry === "string" ? entry.replace(/[\u0000\p{Surrogate}]/gu, "") : entry) as T;
}
