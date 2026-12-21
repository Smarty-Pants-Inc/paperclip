import { heartbeatRuns, type Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { runActivityTouch } from "../run-activity-clock.js";
import type { RunLogHandle, RunLogPublishedSpanBatch } from "../run-log-store.js";

export const runSpanCountSql = sql<number>`coalesce((${heartbeatRuns.logSpanIndex}->>'spanCount')::bigint, 0)`;
export const latestRunSpanAtSql = sql<Date | null>`(${heartbeatRuns.logSpanIndex}->>'latestSpanAt')::timestamptz`;

export function runSpanIndexForWriter(attemptId: string | null) {
  return sql`coalesce(${heartbeatRuns.logSpanIndex}, '{}'::jsonb) || jsonb_build_object(
    'attemptId', ${attemptId}::text,
    'ranges', coalesce(${heartbeatRuns.logSpanIndex}->'ranges', '[]'::jsonb)
  )`;
}

export async function publishRunSpanBatches(
  db: Db,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId">,
  handle: RunLogHandle,
  batches: readonly Omit<RunLogPublishedSpanBatch, "spanEvents">[],
): Promise<number> {
  if (handle.store !== "s3_segments" || !handle.attemptId) {
    throw new Error("run_span_writer_mismatch");
  }
  if (batches.length === 0) throw new Error("run_span_batch_empty");

  let count = 0;
  let end = 0;
  let latestSpanTime = -Infinity;
  const descriptors = batches.map(({ offset, length, count: rangeCount, ts }) => {
    const time = Date.parse(ts);
    if (!Number.isSafeInteger(offset) || offset < end ||
        !Number.isSafeInteger(length) || length < 1 || !Number.isSafeInteger(offset + length) ||
        !Number.isSafeInteger(rangeCount) || rangeCount < 1 || !Number.isSafeInteger(count + rangeCount) ||
        !Number.isFinite(time)) {
      throw new Error("run_span_batch_invalid");
    }
    const firstSeq = count;
    count += rangeCount;
    end = offset + length;
    latestSpanTime = Math.max(latestSpanTime, time);
    return { offset, length, count: rangeCount, firstSeq };
  });
  const firstOffset = descriptors[0]!.offset;
  const latestSpanAt = new Date(latestSpanTime).toISOString();

  const [receipt] = await db.execute<{ first_seq: string }>(sql`
    with locked_run as (
      select ${heartbeatRuns.nextEventSeq} as next_seq,
             coalesce(${heartbeatRuns.logSpanIndex}->'ranges', '[]'::jsonb) as prior_ranges
      from ${heartbeatRuns}
      where ${heartbeatRuns.id} = ${run.id}
        and ${heartbeatRuns.companyId} = ${run.companyId}
        and ${heartbeatRuns.agentId} = ${run.agentId}
        and ${heartbeatRuns.logStore} = 's3_segments'
        and ${heartbeatRuns.logRef} = ${handle.logRef}
        and ${heartbeatRuns.logSpanIndex}->>'attemptId' = ${handle.attemptId}
      for no key update
    ), bounds as (
      select *, coalesce((prior_ranges->-1->>'offset')::bigint + (prior_ranges->-1->>'length')::bigint, 0) as prior_end
      from locked_run
    ), candidate as (
      select prior_ranges, prior_end <= ${firstOffset}::bigint as is_new,
        case
          when prior_end <= ${firstOffset}::bigint then next_seq
          when prior_end = ${end}::bigint then (prior_ranges -> (-${descriptors.length}::integer) ->> 'firstSeq')::bigint
        end as first_seq
      from bounds
    ), prepared as (
      select *, (
        select jsonb_agg(
          jsonb_set(item.descriptor, '{firstSeq}', to_jsonb(first_seq + (item.descriptor->>'firstSeq')::bigint))
          order by item.ordinality
        )
        from jsonb_array_elements(${JSON.stringify(descriptors)}::jsonb) with ordinality as item(descriptor, ordinality)
      ) as indexed_ranges
      from candidate
      where first_seq is not null
    ), published as (
      update ${heartbeatRuns}
      set next_event_seq = prepared.first_seq + ${count}::bigint,
          updated_at = ${runActivityTouch(sql`now()`, "latest")},
          log_span_index = ${heartbeatRuns.logSpanIndex} || jsonb_build_object(
            'ranges', prepared.prior_ranges || prepared.indexed_ranges,
            'spanCount', ${runSpanCountSql} + ${count}::bigint,
            'latestSpanAt', case
              when ${latestRunSpanAtSql} >= ${latestSpanAt}::text::timestamptz
                then ${heartbeatRuns.logSpanIndex}->>'latestSpanAt'
              else ${latestSpanAt}::text
            end
          )
      from prepared
      where ${heartbeatRuns.id} = ${run.id} and prepared.is_new
      returning prepared.first_seq
    )
    select first_seq from published
    union all
    select first_seq from prepared
    where not is_new and not exists (
      select 1
      from jsonb_array_elements(indexed_ranges) with ordinality as item(descriptor, ordinality)
      where prior_ranges -> (item.ordinality::integer - ${descriptors.length}::integer - 1) is distinct from item.descriptor
    )
  `);
  if (!receipt) throw new Error("run_span_writer_or_batch_mismatch");
  return Number(receipt.first_seq);
}
