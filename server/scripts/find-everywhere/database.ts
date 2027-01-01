import type { Db } from "@paperclipai/db";
import { sql, type SQL } from "drizzle-orm";
import { type Group, type Report, id } from "./report.js";

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export function read<T>(db: Db, step: (tx: Tx) => Promise<T>) {
  return db.transaction(async tx => {
    await tx.execute(sql`set local statement_timeout = '15s'`);
    return step(tx);
  }, { accessMode: "read only" });
}

const pageSize = 64;
type Shape = { name: string; columns: string[]; pk: string[] };
type Row = {
  keys: string[]; bytes: number; time: string | null; state: string | null;
  revision: string; refs: Record<string, string | null>;
};
export const ident = (name: string) => {
  if (!/^[a-z_][a-z_0-9]*$/.test(name)) throw new Error("invalid identifier");
  return sql`${sql.identifier(name)}`;
};
export const list = (values: string[]) => sql.join(values.map(v => sql`${v}`), sql`, `);
export const timestamp = (expr: SQL) => sql`to_char(${expr} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;

// Some child rows have no company_id. Never admit them by bare id.
const owner: Record<string, [string, string]> = {
  status_card_updates: ["status_cards", "card_id"],
  decision_effect_executions: ["decisions", "decision_id"],
  mcp_event_deliveries: ["mcp_event_subscriptions", "subscription_id"],
};

export class Reader {
  readonly shapes = new Map<string, Shape>();
  constructor(readonly db: Db, readonly report: Report) {}

  async catalog() {
    this.report.step = "database schema";
    let after = "";
    for (;;) {
      const rows = await read(this.db, tx => tx.execute<Shape>(sql`
        select c.relname::text as name, array_agg(a.attname::text order by a.attnum) as columns,
          array_agg(a.attname::text order by a.attnum) filter (where a.attnum = any(i.indkey)) as pk
        from pg_catalog.pg_class c join pg_catalog.pg_attribute a on a.attrelid = c.oid
          left join pg_catalog.pg_index i on i.indrelid = c.oid and i.indisprimary
        where c.relnamespace = 'public'::regnamespace and c.relkind in ('r','p')
          and a.attnum > 0 and not a.attisdropped and c.relname > ${after}
        group by c.oid, c.relname order by c.relname limit ${pageSize}`));
      for (const row of rows) this.shapes.set(row.name, row);
      if (rows.length < pageSize) break;
      after = rows.at(-1)!.name;
    }
  }

  shape(table: string) {
    this.report.step = table;
    const shape = this.shapes.get(table);
    if (!shape?.pk?.length) throw new Error("unavailable table or key");
    return shape;
  }

  async *rows(table: string, where: SQL, refs: Record<string, SQL> = {}) {
    const { columns, pk } = this.shape(table);
    const t = ident(table);
    const company = this.report.target.company;
    let fence: SQL;
    if (columns.includes("company_id")) fence = sql`${t}.company_id = ${company}`;
    else {
      const [parent, link] = owner[table]!;
      fence = sql`exists (select 1 from ${ident(parent)} p where p.company_id = ${company} and p.id = ${t}.${ident(link)})`;
    }
    const key = sql.join(pk.map(ident), sql`, `);
    const time = ["created_at", "updated_at", "timestamp", "started_at", "first_attempt_at", "executed_at",
      "verified_at", "sent_at", "accepted_at", "occurred_at", "shortened_at", "next_attempt_at"].find(k => columns.includes(k));
    const status = ["status", "state"].find(k => columns.includes(k));
    let state = status ? ident(status) : sql`null`;
    if (columns.includes("deleted_at")) state = sql`case when deleted_at is not null then 'deleted' else ${state} end`;
    if (table === "heartbeat_runs") state = sql`case when result_json ? 'contentDeletedAt' then 'deleted' else ${state} end`;
    const fields = Object.entries(refs).map(([k, expr]) => sql`${k}::text, (${expr})::text`);
    // Execution inputs can contain a whole turn. Never fetch a large batch.
    const limit = refs.execution ? 4 : pageSize;
    let after: string[] | undefined;
    for (;;) {
      this.report.step = table;
      const cursor: SQL = after ? sql`and (${key}) > (${list(after)})` : sql``;
      const rows: Row[] = await read(this.db, tx => tx.execute<Row>(sql`
        select array[${sql.join(pk.map(k => sql`${ident(k)}::text`), sql`, `)}] as keys,
          pg_column_size(${t}) as bytes, xmin::text as revision,
          ${time ? timestamp(ident(time)) : sql`null`} as time,
          ${state} as state,
          jsonb_build_object(${sql.join(fields, sql`, `)}) as refs
        from ${t} where ${fence} and (${where}) ${cursor}
        order by ${key} limit ${limit}`));
      for (const row of rows) yield row;
      if (rows.length < limit) break;
      after = rows.at(-1)!.keys;
    }
  }

  record(group: Group, table: string, row: Row) {
    // Even a status column is free text in some deployments.
    const known = /^(pending|queued|running|completed|succeeded|failed|cancelled|timed_out|interrupted|deleted|expired|ready|open|closed|active|current|superseded|verified|resolved|dismissed|approved|rejected|todo|in_progress|done|blocked)$/;
    this.report.add(group, {
      place: "database", source: table, id: row.keys.map(id).join("/"), bytes: row.bytes,
      version: row.revision, time: row.time, state: row.state && known.test(row.state) ? row.state : "present",
    });
  }
}
