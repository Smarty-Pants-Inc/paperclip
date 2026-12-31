// The line on which the database says that somebody's rights may have changed:
// one connection of its own, held only while a document may be open.
//
//   - A trigger on every table that Paperclip's answer about a person is read from
//     sends a message (migration "smart_rights"). PostgreSQL passes it on when the
//     change is committed, whichever server or program made it. It names nobody.
//   - IS THE LINE STILL THERE? The right to write is renewed on this connection
//     (write-right.ts), first when it opens, and each renewal sends a message to this
//     connection itself. If that isn't back within PATIENCE_MS, the line is down: also
//     one that the network dropped without a word, or one behind a pooler that passes
//     no messages on.
//   - IS A MESSAGE MISSING? They are numbered. A number that the database has given
//     out and that hasn't come belongs to a change that isn't committed yet, was
//     rolled back, or got lost. Nobody can tell which, so it counts as a change, now
//     and once more at the next renewal.
//   - DOWN: whoever listens is told, and nobody's access counts as confirmed until it is up again
//     (access.ts). It comes back by itself for as long as it is wanted.
import { randomUUID } from "node:crypto";
import pg from "pg";

import { kindOf } from "./kind-of.ts";

const CHANNEL = "smart_rights";
/** A renewal, or the opening of the line, takes no longer than this. */
const PATIENCE_MS = 3_000;
const AGAIN_MS = 100;
const AGAIN_MAX_MS = 2_000;
/** More numbers missing than this: they aren't looked at one by one. */
const MISSING_LIMIT = 1_000;

/** What this file itself finds wrong with the line, in words for the log. */
class LineFault extends Error {}
const why = (err: unknown) => (err instanceof LineFault ? err.message : kindOf(err));

/** What the database has given out so far. */
const GIVEN_OUT = "(select case when is_called then last_value else 0 end from smart_rights_changes)";

/** What is done on this connection to see that it is still there. `change` runs one UPDATE with RETURNING, and says how many rows it changed. */
export type Renewal = (change: (text: string, values: unknown[]) => Promise<number>) => Promise<void>;

export class Line {
  private readonly url: string;
  private readonly renewal: Renewal;
  /** The connection, once it has heard itself. */
  private client: pg.Client | null = null;
  private wanted = false;
  private opening: Promise<void> | null = null;
  /** The message to itself that is on its way; null once it has come back. */
  private echo: string | null = null;
  /** The highest number that has come or been missed, and those below it that haven't come, with how often that was seen. */
  private top = 0;
  private readonly missing = new Map<number, number>();

  /** Somebody's rights may have changed. */
  onChange: () => void = () => undefined;
  onUp: () => void = () => undefined;
  onDown: () => void = () => undefined;

  constructor(url: string, renewal: Renewal) {
    this.url = url;
    this.renewal = renewal;
  }

  get up() {
    return this.client !== null;
  }

  /** Resolves once it is up, and keeps it up until `close`. Rejects if it is closed before that. */
  open(): Promise<void> {
    this.wanted = true;
    if (this.client) return Promise.resolve();
    return (this.opening ??= this.connect().finally(() => (this.opening = null)));
  }

  close() {
    this.wanted = false;
    const client = this.client;
    this.client = null;
    if (client) void client.end().catch(() => undefined);
  }

  /** Renews on this connection, which shows that it's still there. If it's down, that is done when it's up again. */
  async renew() {
    const client = this.client;
    if (client) await this.renewal((text, values) => this.hearItself(client, text, values)).catch((err) => this.broke(client, err));
  }

  private async connect() {
    for (let wait = AGAIN_MS; this.wanted; wait = Math.min(2 * wait, AGAIN_MAX_MS)) {
      const client = new pg.Client({ connectionString: this.url, application_name: "paperclip-smarts-line", connectionTimeoutMillis: PATIENCE_MS });
      client.on("error", (err) => this.broke(client, err));
      client.on("end", () => this.broke(client, new LineFault("the database closed it")));
      client.on("notification", ({ payload }) => this.hear(payload ?? ""));
      try {
        await client.connect();
        await inTime(client.query(`listen ${CHANNEL}`));
        this.top = Infinity; // what was sent before this moment is no longer missed: whoever is there is asked about once it is up
        await this.renewal((text, values) => this.hearItself(client, text, values));
        if (this.wanted) {
          this.client = client;
          return this.onUp();
        }
      } catch (err) {
        if (this.wanted) console.error("[smarts] can't hear about changed rights, trying again:", why(err));
      }
      void client.end().catch(() => undefined);
      if (this.wanted) await new Promise((go) => setTimeout(go, wait));
    }
    throw new Error("the line was closed before it was up");
  }

  private async hearItself(client: pg.Client, text: string, values: unknown[]) {
    const token = (this.echo = randomUUID());
    const { rows: [row] } = await inTime(client.query<{ changed: number; given: string }>(
      `with changed as (${text}) select (select count(*)::int from changed) as changed, ${GIVEN_OUT} as given, pg_notify('${CHANNEL}', $${values.length + 1})`,
      [...values, token],
    ));
    // PostgreSQL hands over what a connection has sent itself, and all that was sent before it, before it says that the statement is done.
    if (this.echo !== null) throw new LineFault("no message comes through on this connection");
    this.compare(Number(row.given));
    return row.changed;
  }

  private hear(payload: string) {
    if (payload === this.echo) this.echo = null;
    if (!/^\d+$/.test(payload)) return;
    const number = Number(payload);
    if (!this.missing.delete(number)) this.skipTo(number - 1);
    this.top = Math.max(this.top, number);
    if (this.client) this.onChange();
  }

  private skipTo(number: number) {
    for (let n = this.top + 1; n <= number && this.missing.size < MISSING_LIMIT; n++) this.missing.set(n, 0);
    this.top = Math.max(this.top, number);
  }

  private compare(given: number) {
    if (this.top === Infinity) {
      this.top = given;
      return this.missing.clear();
    }
    this.skipTo(given);
    if (this.missing.size === 0) return;
    for (const [n, seen] of this.missing) {
      if (seen === 0) this.missing.set(n, 1);
      else this.missing.delete(n);
    }
    this.onChange();
  }

  private broke(client: pg.Client, err: unknown) {
    if (this.client !== client) return; // closed on purpose, or never up: `connect` sees that by itself
    this.client = null;
    console.error("[smarts] can't hear about changed rights any more:", why(err));
    void client.end().catch(() => undefined);
    this.onDown();
    void this.open().catch(() => undefined);
  }
}

async function inTime<T>(work: Promise<T>): Promise<T> {
  let late: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => (late = setTimeout(() => reject(new LineFault(`no answer within ${PATIENCE_MS} ms`)), PATIENCE_MS)))]);
  } finally {
    clearTimeout(late);
  }
}
