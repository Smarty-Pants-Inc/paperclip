import { sql } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";

// A whole heartbeat_runs row is large: provider output, tool receipts and the
// wake context put ~125 KB a row in result_json, context_snapshot, usage_json
// and the two output excerpts in production. A hot caller selects the columns
// it reads by name, and of a large jsonb column only the keys it reads. Named
// columns matter too: decoding the ~90 other columns (timestamps, smaller
// jsonb) costs about three times what a dozen named columns cost.

type JsonObjectColumn = typeof heartbeatRuns.resultJson | typeof heartbeatRuns.contextSnapshot | typeof heartbeatRuns.usageJson
  | typeof heartbeatRuns.runnerProfileJson;

/**
 * Only the named top-level keys of a jsonb object column, so a caller that
 * reads a few keys does not receive the whole value. A key the stored object
 * lacks stays absent (not null). A stored string is returned whole and decoded
 * by the column's own decoder, because a whole-column read parses a string that
 * holds an encoded object. Any other stored value (an array, a number, a
 * boolean, JSON null) has none of the keys and reads as null. Property reads on
 * the result therefore see what they would have seen on the whole value. The
 * result is typed with only these keys.
 *
 * `within` narrows a picked key's own object the same way, for a key such as
 * `paperclipWake` that carries the task's whole thread. A picked value that is
 * not an object is returned as it is stored.
 */
export function heartbeatRunJsonKeys<const K extends string>(
  column: JsonObjectColumn,
  keys: readonly [K, ...K[]],
  within: { readonly [P in NoInfer<K>]?: readonly [string, ...string[]] } = {},
) {
  // The keys are code constants; inline them so the statement text is stable.
  const literal = (key: string) => `'${key.replaceAll("'", "''")}'`;
  const list = sql.raw(keys.map(literal).join(", "));
  const nested = (Object.entries(within) as [string, readonly string[]][]).map(([key, inner]) =>
    `when picked.key = ${literal(key)} and jsonb_typeof(picked.value) = 'object' then (
        select coalesce(jsonb_object_agg(part.key, part.value), '{}'::jsonb)
        from jsonb_each(picked.value) as part where part.key in (${inner.map(literal).join(", ")}))`);
  const value = sql.raw(nested.length > 0 ? `case ${nested.join(" ")} else picked.value end` : "picked.value");
  return sql`case jsonb_typeof(${column})
    when 'object' then (select coalesce(jsonb_object_agg(picked.key, ${value}), '{}'::jsonb)
      from jsonb_each(${column}) as picked where picked.key in (${list}))
    when 'string' then ${column}
    else null end`.mapWith((value: unknown) => column.mapFromDriverValue(value) as { [P in K]?: unknown } | null);
}
