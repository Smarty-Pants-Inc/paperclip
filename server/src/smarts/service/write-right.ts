// The right to write drafts. One process of the whole server holds it at a time:
// while an update replaces the server, the old and the new one can both be
// running for a moment, and two rooms of one document would not know of each
// other's edits.
//
//   - It is one row in the database (smart_writer), and it runs out by the
//     database's clock LASTS_S after it was last renewed. A process that died
//     can't give it back; nobody waits longer than that for it.
//   - `fence` rises with each new holder. Every save looks at it in its own
//     transaction (`sql`), so a late save of an earlier holder is refused.
//   - A save keeps the row (FOR KEY SHARE) until it is committed. Renewing doesn't
//     collide with that. Taking over does (FOR UPDATE): so the next holder starts
//     only when every save of the one before has ended, one way or the other.
//   - It is held only while a document is open, or for a moment to see that it
//     can be had. With nobody there, nothing asks the database.
//   - It is renewed on the connection on which the database says that rights may
//     have changed (line.ts): that shows both that this process goes on, and that
//     it still hears.
import { randomUUID } from "node:crypto";
import type pg from "pg";

import { Line } from "./line.ts";

export const LASTS_S = 15;
const RENEW_MS = 5_000;
/** Asked for at the latest this long after somebody else's was to run out. */
const AGAIN_MS = 250;

/** A save came too late: somebody else holds the right, or it ran out. */
export class RightLost extends Error {}

export class WriteRight {
  /** Up only while the right is held. */
  readonly line: Line;
  private readonly pool: pg.Pool;
  private readonly holder = randomUUID();
  private fence: string | null = null;
  private taking: Promise<void> | null = null;
  private timer: NodeJS.Timeout | null = null;
  private ended = false;
  /** The right is gone although it was wanted: nothing that is open may go on. */
  onLost: (why: string) => void = () => undefined;

  constructor(pool: pg.Pool, listenUrl: string) {
    this.pool = pool;
    this.line = new Line(listenUrl, async (change) => {
      const fence = this.fence;
      const renewed = await change(
        "update smart_writer set expires_at = clock_timestamp() + make_interval(secs => $3) where id = 1 and holder = $1 and fence = $2 and expires_at > clock_timestamp() returning 1",
        [this.holder, fence, LASTS_S],
      );
      // It may have been given back while this was on its way, and even taken anew.
      if (renewed === 0 && this.fence === fence) this.lost("it ran out, or another process has it");
    });
  }

  get held() {
    return this.fence !== null;
  }

  /** The number to save under. Throws if the right isn't held. */
  number(): string {
    if (this.fence === null) throw new RightLost("the right to write isn't held");
    return this.fence;
  }

  /** Waits until this process holds the right. */
  take(): Promise<void> {
    if (this.fence !== null) return Promise.resolve();
    return (this.taking ??= this.takeNow().finally(() => (this.taking = null)));
  }

  private async takeNow() {
    await this.pool.query("insert into smart_writer (id) values (1) on conflict do nothing");
    for (;;) {
      if (this.ended) throw new RightLost("the service is stopping");
      const { got, wait } = await this.tryOnce();
      if (got) {
        this.fence = got;
        this.timer = setInterval(() => void this.line.renew(), RENEW_MS);
        void this.line.open().catch(() => undefined);
        return;
      }
      // One look when it runs out, not one after the other until then.
      await new Promise((go) => setTimeout(go, Math.min(wait, LASTS_S * 1000) + AGAIN_MS));
    }
  }

  private async tryOnce(): Promise<{ got: string | null; wait: number }> {
    const client = await this.pool.connect();
    try {
      await client.query("begin");
      // Waits for the saves of whoever had it. What the clock says is read after that.
      await client.query("select 1 from smart_writer where id = 1 for update");
      const { rows } = await client.query<{ fence: string }>(
        `update smart_writer set holder = $1, fence = fence + 1, expires_at = clock_timestamp() + make_interval(secs => $2)
          where id = 1 and (expires_at <= clock_timestamp() or holder = $1) returning fence`,
        [this.holder, LASTS_S],
      );
      if (rows[0]) {
        await client.query("commit");
        return { got: rows[0].fence, wait: 0 };
      }
      const left = await client.query<{ ms: number }>("select greatest(0, extract(epoch from expires_at - clock_timestamp()) * 1000)::int as ms from smart_writer where id = 1");
      await client.query("rollback");
      return { got: null, wait: left.rows[0]?.ms ?? 0 };
    } catch (err) {
      await client.query("rollback").catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  /** Also called by a save that was refused. */
  lost(why: string) {
    if (this.fence === null) return;
    this.drop();
    console.error(`[smarts] the right to write is lost: ${why}`);
    this.onLost(why);
  }

  private drop() {
    this.fence = null;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.line.close();
  }

  /** Gives it back, so that the next one needn't wait. Only once nothing is being saved any more. */
  async giveBack() {
    const fence = this.fence;
    if (fence === null) return;
    this.drop();
    await this.pool.query("update smart_writer set expires_at = clock_timestamp() where id = 1 and holder = $1 and fence = $2", [this.holder, fence]);
  }

  async end() {
    this.ended = true;
    await this.giveBack().catch(() => undefined);
  }
}
