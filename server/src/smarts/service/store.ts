// The store: an append-only log of edits (Yjs updates) with who made them, and
// delayed whole copies. An edit is written here, in a committed transaction,
// before the service confirms it to its sender or shows it to anyone else.
//
// Its tables are made by Paperclip's own database changes (packages/db,
// schema/smarts.ts), never here. A `documentId` is a Smart; a `docId` is one of
// the Yjs documents in it (column `part`): its page, or its root with the comments.
import { createHash } from "node:crypto";
import pg from "pg";
import * as Y from "yjs";

import { kindOf } from "./kind-of.ts";
import { LARGEST_BYTES } from "./memory.ts";
import { metrics } from "./metrics.ts";
import { RightLost, WriteRight } from "./write-right.ts";

/** Database connections of the whole service. Saves of different documents go side by side, each on one. */
const CONNECTIONS = 10;
/** How a draft is stored, as this code knows it (smart_documents.storage_version). Raised together with a database change. */
export const STORAGE_VERSION = 1;

export type StoredUpdate = {
  documentId: string;
  docId: string;
  update: Uint8Array;
  /** Who made it: a person or an agent. Neither, if a plugin did. */
  actorUserId: string | null;
  actorAgentId?: string | null;
  connectionId: string;
  opId: string;
  yjsClientIds: number[];
};

export type CommittedUpdate = StoredUpdate & { seq: string | null; duplicate: boolean };

/** Where a document's content lies: one large base (its newest copy, or its first edit if it was never copied) and the edits after it. */
export type Outline = {
  /** Null: nothing is stored. */
  baseSeq: string | null;
  baseBytes: number;
  copied: boolean;
  /** What the copy holds, and its deletions; null if they were not written with this copy, or there is none. */
  sv: Buffer | null;
  deletes: Buffer | null;
  tailRows: number;
  tailBytes: number;
  /** The last edit counted here: what is read by this outline ends with it. */
  lastSeq: string;
};
/** What one document takes stored, up to and including `lastSeq`. */
export type Size = { docId: string; snapshotBytes: number; structs: number | null; tailRows: number; tailBytes: number; lastSeq: string };

/** Content is read this many bytes at a time: node-pg holds an answer several times over while it parses it. A multiple of 3, so pieces of base64 join. */
export const SLICE = 3 * 256 * 1024;

/** Its own buffer, so it can be handed to a thread. */
function bytes(base64: string): Uint8Array<ArrayBuffer> {
  const b = Buffer.from(base64, "base64");
  return b.byteOffset === 0 && b.byteLength === b.buffer.byteLength ? new Uint8Array(b.buffer as ArrayBuffer) : new Uint8Array(b);
}

/** Thrown by `base`: the copy it was reading is no longer the newest. */
export class BaseReplaced extends Error {}

/** Thrown by `commit` when `withdrawn()` turned true before COMMIT was sent; nothing was stored. */
export class CommitWithdrawn extends Error {}

/** Thrown by `commit` when the document may not be written any more, by anyone; nothing was stored. */
export class DocumentClosed extends Error {
  readonly why: "gone" | "locked";
  constructor(why: "gone" | "locked") {
    super(`the document is ${why}`);
    this.why = why;
  }
}

/** Thrown by what is saved together with an agent's edit (`commit`): it may not be saved, and nothing was stored. */
export class NotOnThis extends Error {
  readonly why: "outdated" | "waiting" | "being-made";
  constructor(why: "outdated" | "waiting" | "being-made") {
    super(`an agent's text was not saved: ${why}`);
    this.why = why;
  }
}

/** What a whole text is saved with (agent.ts): as a finished version of its own, together with the edit that puts it on the page. */
export type AgentVersion = {
  id: string;
  documentId: string;
  /** Neither: a plugin's. */
  agentId: string | null;
  userId: string | null;
  runId: string | null;
  callId: string | null;
  title: string;
  body: string;
  state: Uint8Array;
  /** The revision it was made from, which has to be the newest. */
  baseRevisionId: string;
  /** This text is that revision already: somebody saved it while nobody could write in the document. */
  isRevision?: true;
  /** There was nothing on the page, so its first content is saved with this. */
  first: boolean;
};

/** Where a document stands: its newest revision, and the page it was made from, if that is known. */
export type Newest = {
  locked: boolean;
  revisionId: string;
  title: string;
  body: string;
  byUserId: string | null;
  byAgentId: string | null;
  /** The page as it was when that revision was made; null if the text was saved in another way. */
  state: Uint8Array | null;
  /** Then: the page of the last revision that has one, or null. */
  before: Uint8Array | null;
  /** A finished version that isn't a revision yet. */
  waiting: boolean;
};

/** What a base holds, where the database doesn't say. */
type Holds = { sv: Buffer; deletes: Buffer };

export class SmartStore {
  readonly pool: pg.Pool;

  /** Told of each saved edit. */
  onSaved: (documentId: string, docId: string) => void = () => undefined;

  /** The right to write (write-right.ts). Every save proves it in its own transaction. */
  readonly right: WriteRight;

  /** `listenUrl`: for the one connection that hears the database's messages. It may not lead through a pooler. */
  constructor(connectionString: string, listenUrl: string) {
    // Each document's save holds one connection until it is on disk.
    this.pool = new pg.Pool({ connectionString, max: CONNECTIONS, application_name: "paperclip-smarts" });
    this.right = new WriteRight(this.pool, listenUrl);
    // An idle client whose server went away emits here; without a listener the
    // process would exit. The next query opens a new connection.
    this.pool.on("error", (err) => console.error("[smarts] idle database client error:", kindOf(err)));
  }

  async close() {
    await this.pool.end();
  }

  /** A newer copy holds all the older one did: if one takes its place while it is read, that one is read. */
  private async again<T>(read: () => Promise<T>): Promise<T> {
    for (let round = 1; ; round++) {
      try {
        return await read();
      } catch (err) {
        if (!(err instanceof BaseReplaced) || round === 5) throw err;
      }
    }
  }

  /** Snapshot (if any) plus every update after it, in commit order, up to `through`: no more than there was room made for. */
  load(documentId: string, docId: string, through?: string) {
    return this.again(() => this.loadOnce(documentId, docId, through));
  }

  private async loadOnce(documentId: string, docId: string, through?: string): Promise<{ snapshot: Uint8Array | null; uptoSeq: string; updates: Uint8Array[]; lastSeq: string }> {
    const o = await this.outline(documentId, docId);
    let snapshot: Uint8Array | null = null;
    if (o.copied) {
      const whole = Buffer.from(new ArrayBuffer(o.baseBytes));
      await this.base(documentId, docId, o, (piece, at) => whole.write(piece, (at / 4) * 3, "base64"));
      snapshot = whole;
    }
    const uptoSeq = o.copied ? o.baseSeq! : "0";
    const updates: Uint8Array[] = [];
    let lastSeq = uptoSeq;
    for await (const page of this.editsSince(documentId, docId, uptoSeq, through)) {
      for (const e of page) updates.push(e.update);
      lastSeq = page.at(-1)!.seq;
    }
    return { snapshot, uptoSeq, updates, lastSeq };
  }

  /**
   * A page always sends what the service seems to lack when it opens, also when
   * that is nothing. The room saves it unless it knows that the log holds it
   * already. The database says so for a whole copy; for a page that was never
   * copied it is looked up here, once.
   */
  outline(documentId: string, docId: string): Promise<Outline> {
    return this.again(async () => {
      const o = await this.outlineOnce(documentId, docId);
      if (o.baseSeq === null || (o.sv && o.deletes) || o.baseBytes > LARGEST_BYTES) return o;
      const key = `${documentId}\n${docId}\n${o.baseSeq}`;
      if (!this.holds.has(key)) await (this.telling = this.telling.catch(() => undefined).then(() => this.tell(key, documentId, docId, o)));
      return { ...o, ...this.holds.get(key)! };
    });
  }

  /** What first edits hold, by document, part and edit. */
  private readonly holds = new Map<string, Holds>();
  private telling: Promise<unknown> = Promise.resolve();

  /** One at a time: it reads the whole base. */
  private async tell(key: string, documentId: string, docId: string, o: Outline) {
    if (this.holds.has(key)) return;
    const base = Buffer.alloc(o.baseBytes);
    await this.base(documentId, docId, o, (piece, at) => base.write(piece, (at / 4) * 3, "base64"));
    const sv = Y.encodeStateVectorFromUpdate(base);
    if (this.holds.size >= 200) this.holds.delete(this.holds.keys().next().value!);
    this.holds.set(key, { sv: Buffer.from(sv), deletes: Buffer.from(Y.diffUpdate(base, sv)) });
  }

  private async outlineOnce(documentId: string, docId: string): Promise<Outline> {
    metrics.dbReads += 1;
    const res = await this.pool.query<{ base_seq: string | null; base_bytes: number | null; copied: boolean; sv: Buffer | null; deletes: Buffer | null; n: string; bytes: string | null; last: string | null }>(
      `with s as (select upto_seq, byte_size, sv, deletes
                    from smart_snapshots where document_id = $1 and part = $2),
            f as (select seq, byte_size from smart_updates where document_id = $1 and part = $2 and not exists (select 1 from s) order by seq limit 1)
       select coalesce(s.upto_seq, f.seq) as base_seq, coalesce(s.byte_size, f.byte_size) as base_bytes, s.upto_seq is not null as copied, s.sv, s.deletes, t.n, t.bytes, coalesce(t.last, s.upto_seq, f.seq) as last
         from (select 1) one left join s on true left join f on true
         left join lateral (select count(*) as n, sum(byte_size) as bytes, max(seq) as last from smart_updates u
                             where u.document_id = $1 and u.part = $2 and u.seq > coalesce(s.upto_seq, f.seq, 0)) t on true`,
      [documentId, docId],
    );
    const r = res.rows[0];
    return { baseSeq: r.base_seq, baseBytes: r.base_bytes ?? 0, copied: r.copied, sv: r.sv, deletes: r.deletes, tailRows: Number(r.n), tailBytes: Number(r.bytes ?? 0), lastSeq: r.last ?? "0" };
  }

  /**
   * The base of a document as base64, the form it is sent in, piece by piece;
   * `at` is where the piece goes. Postgres makes the base64. (node-pg 8.23 can't
   * take bytes as bytes: with `binary: true` it reads them as UTF-8 and spoils them.)
   * Throws if a newer copy took its place meanwhile: ask for the outline again.
   */
  async base(documentId: string, docId: string, o: Outline, take: (piece: string, at: number) => void): Promise<void> {
    for (let from = 0, at = 0; from < o.baseBytes; from += SLICE) {
      metrics.dbReads += 1;
      const res = await this.pool.query<{ data: string }>(
        o.copied
          ? "select replace(encode(substring(state from $4::int for $5::int), 'base64'), E'\\n', '') as data from smart_snapshots where document_id = $1 and part = $2 and upto_seq = $3"
          : "select replace(encode(substring(update from $4::int for $5::int), 'base64'), E'\\n', '') as data from smart_updates where document_id = $1 and part = $2 and seq = $3",
        [documentId, docId, o.baseSeq, from + 1, SLICE],
      );
      if (!res.rows[0]) throw new BaseReplaced("a newer copy took its place");
      take(res.rows[0].data, at);
      at += res.rows[0].data.length;
    }
  }

  /** The edits after `seq`, up to `through` if given, in order, in pages of at most SLICE bytes (or one larger edit). */
  async *editsSince(documentId: string, docId: string, seq: string, through: string | null = null): AsyncGenerator<{ seq: string; update: Uint8Array<ArrayBuffer> }[]> {
    const LIMIT = 5000;
    for (;;) {
      metrics.dbReads += 1;
      const { rows } = await this.pool.query<{ seq: string; update: string; n: string }>(
        `select seq, encode(update, 'base64') as update, n from (
           select *, count(*) over () as n, sum(byte_size) over (order by seq) - byte_size as before from (
             select seq, update, byte_size from smart_updates where document_id = $1 and part = $2 and seq > $3 and ($4::bigint is null or seq <= $4) order by seq limit ${LIMIT}) page) sized
         where before < ${SLICE} order by seq`,
        [documentId, docId, seq, through],
      );
      if (rows.length === 0) return;
      yield rows.map((r) => ({ seq: r.seq, update: bytes(r.update) }));
      if (rows.length === Number(rows[0].n) && rows.length < LIMIT) return;
      seq = rows.at(-1)!.seq;
    }
  }

  /** Every document of a document and what it would take to open it, without reading any content. */
  async sizes(documentId: string): Promise<Size[]> {
    metrics.dbReads += 1;
    const res = await this.pool.query<{ part: string; snapshot_bytes: number | null; structs: number | null; n: string; bytes: string | null; last: string }>(
      // The ids by hops along the index, not by reading the whole edit log.
      `with recursive d as (
         (select part from smart_updates where document_id = $1 order by part limit 1)
         union all
         select (select u.part from smart_updates u where u.document_id = $1 and u.part > d.part order by u.part limit 1) from d where d.part is not null
       )
       select d.part, s.byte_size as snapshot_bytes, s.structs, t.n, t.bytes, coalesce(t.last, s.upto_seq) as last
         from d left join smart_snapshots s on s.document_id = $1 and s.part = d.part
         left join lateral (select count(*) as n, sum(byte_size) as bytes, max(seq) as last from smart_updates u
                             where u.document_id = $1 and u.part = d.part and u.seq > coalesce(s.upto_seq, 0)) t on true
        where d.part is not null`,
      [documentId],
    );
    return res.rows.map((r) => ({ docId: r.part, snapshotBytes: r.snapshot_bytes ?? 0, structs: r.structs, tailRows: Number(r.n), tailBytes: Number(r.bytes ?? 0), lastSeq: r.last }));
  }

  /**
   * The saved edits after `seq` up to and including `through`, in order: for a
   * receiver that fell behind. One page, at most 500 edits and about 256 KB (or
   * one larger edit).
   */
  async editsAfter(documentId: string, docIds: string[], seq: number, through: number): Promise<{ seq: number; docId: string; update: Buffer; by: string; connectionId: string }[]> {
    metrics.dbReads += 1;
    const res = await this.pool.query<{ seq: string; part: string; update: Buffer; by: string; connection_id: string }>(
      `select seq, part, update, coalesce(actor_user_id, 'agent:' || actor_agent_id, '') as by, connection_id from (
         select *, sum(byte_size) over (order by seq) - byte_size as before from (
           select seq, part, update, actor_user_id, actor_agent_id, connection_id, byte_size from smart_updates
            where document_id = $1 and part = any($2::text[]) and seq > $3 and seq <= $4 order by seq limit 500) page) sized
       where before < 262144 order by seq`,
      [documentId, docIds, seq, through],
    );
    return res.rows.map((r) => ({ seq: Number(r.seq), docId: r.part, update: r.update, by: r.by, connectionId: r.connection_id }));
  }

  /**
   * Writes a batch of updates in one transaction. Returns, per input, the
   * committed sequence number, or `duplicate: true` when the same bytes were
   * already stored for that document. Throws if the transaction does not commit.
   * `withdrawn` is asked last thing before COMMIT is sent: true rolls it all back.
   * `version`: saved in the same transaction.
   */
  async commit(batch: StoredUpdate[], withdrawn: () => boolean = () => false, version?: AgentVersion): Promise<CommittedUpdate[]> {
    if (batch.length === 0) return [];
    const doubt = { backend: null as number | null };
    try {
      return await this.commitOnce(batch, withdrawn, doubt, version);
    } catch (err) {
      // Its connection is given back by now: finding out takes another one, and all of them may have failed at once.
      if (doubt.backend !== null) await this.settled(doubt.backend);
      throw err;
    }
  }

  private async commitOnce(batch: StoredUpdate[], withdrawn: () => boolean, doubt: { backend: number | null }, version?: AgentVersion): Promise<CommittedUpdate[]> {
    const client = await this.pool.connect();
    const started = performance.now();
    // Its connection may end under it. The query in progress says so as well, but without a listener the process would exit.
    const ended = (err: Error) => console.error("[smarts] a save lost its database connection:", kindOf(err));
    client.on("error", ended);
    let asked = false;
    try {
      await client.query("begin");
      await this.mayWrite(client, batch[0].documentId);
      const out: CommittedUpdate[] = [];
      for (const u of batch) {
        const sha = createHash("sha256").update(u.update).digest();
        const res = await client.query<{ seq: string }>(
          `insert into smart_updates (document_id, part, update, sha256, actor_user_id, actor_agent_id, connection_id, op_id, yjs_client_ids, byte_size)
           values ($1, $2, $3, $4, $5, $6, $7, $8, $9::numeric[], $10)
           on conflict (document_id, part, sha256) do nothing
           returning seq`,
          [u.documentId, u.docId, Buffer.from(u.update), sha, u.actorUserId, u.actorAgentId ?? null, u.connectionId, u.opId, u.yjsClientIds.map(String), u.update.byteLength],
        );
        out.push({ ...u, seq: res.rows[0]?.seq ?? null, duplicate: res.rows.length === 0 });
      }
      if (version) await this.withVersion(client, version, out);
      if (withdrawn()) throw new CommitWithdrawn("withdrawn before it was committed");
      asked = true;
      await client.query("commit");
      metrics.recordCommit(batch.length, out.filter((o) => !o.duplicate).length, performance.now() - started);
      for (const o of out) if (!o.duplicate) this.onSaved(o.documentId, o.docId);
      return out;
    } catch (err) {
      await client.query("rollback").catch(() => undefined);
      if (err instanceof RightLost) this.right.lost(err.message);
      if (!(err instanceof CommitWithdrawn || err instanceof DocumentClosed || err instanceof NotOnThis)) metrics.commitFailures += 1;
      const answered = err instanceof pg.DatabaseError && err.severity === "ERROR";
      if (asked && !answered) doubt.backend = (client as unknown as { processID: number }).processID;
      throw err;
    } finally {
      client.off("error", ended);
      client.release();
    }
  }

  /**
   * Whether this save may be made at all, asked in its own transaction. Both rows are kept until it ends:
   *   - the right to write: whoever takes it over waits for this save, and refuses the next one;
   *   - Paperclip's own row of the document: locking and deleting it wait for this save, and the next one sees them.
   */
  private async mayWrite(client: pg.PoolClient, documentId: string) {
    const right = await client.query("select 1 from smart_writer where id = 1 and fence = $1 and expires_at > clock_timestamp() for key share", [this.right.number()]);
    if (right.rowCount === 0) throw new RightLost("the right to write ran out before this save");
    const { rows } = await client.query<{ locked: boolean; version: number }>(
      "select d.locked_at is not null as locked, s.storage_version as version from documents d join smart_documents s on s.document_id = d.id where d.id = $1 for share of d",
      [documentId],
    );
    if (!rows[0]) throw new DocumentClosed("gone");
    if (rows[0].locked) throw new DocumentClosed("locked");
    if (rows[0].version !== STORAGE_VERSION) throw new RightLost(`this service doesn't know storage version ${rows[0].version}`);
  }

  /**
   * COMMIT was sent, and the connection ended before its answer came: Postgres may
   * be at it still, or not have it yet. Ends what is left of that connection and
   * waits until it is gone: then the edits are stored or never will be, and
   * whoever is sent away after this and comes back reads what became of them.
   */
  private async settled(backend: number) {
    while (!this.pool.ending) {
      try {
        const left = await this.pool.query("select pg_terminate_backend(pid) from pg_stat_activity where pid = $1 and datname = current_database() and xact_start is not null", [backend]);
        if (left.rowCount === 0) return;
      } catch {
        // Nobody can read or save now. Asked again until the database is back.
      }
      await new Promise((r) => setTimeout(r, 20));
    }
  }

  async writeSnapshot(documentId: string, docId: string, state: Uint8Array, uptoSeq: string, structs: number | null, sv: Uint8Array, deletes: Uint8Array) {
    metrics.recordSnapshot();
    // One statement: the right is looked at as it is written, and a copy never replaces a newer one.
    await this.pool.query(
      `insert into smart_snapshots (document_id, part, state, upto_seq, byte_size, structs, sv, deletes)
       select $1, $2, $3, $4, $5, $6, $7, $8 from smart_writer w
        where w.id = 1 and w.fence = $9 and w.expires_at > clock_timestamp() and exists (select 1 from smart_documents where document_id = $1)
       on conflict (document_id, part) do update set state = excluded.state, upto_seq = excluded.upto_seq, byte_size = excluded.byte_size,
         structs = excluded.structs, sv = excluded.sv, deletes = excluded.deletes, created_at = now()
       where smart_snapshots.upto_seq < excluded.upto_seq`,
      [documentId, docId, Buffer.from(state.buffer, state.byteOffset, state.byteLength), uptoSeq, state.byteLength, structs, Buffer.from(sv), Buffer.from(deletes), this.right.number()],
    );
  }

  /**
   * The right to write the first content of an empty document. One connection holds it at a time: it is
   * granted when nobody holds it, or when its holder is no longer connected
   * (`liveConnectionIds`), and never again once the seed is saved. The update is
   * one compare-and-set row write, so two claims at the same moment get one grant.
   */
  async claimSeed(
    documentId: string,
    connectionId: string,
    liveConnectionIds: string[],
    withdrawn: () => boolean,
  ): Promise<{ granted: boolean; done: boolean }> {
    return this.asASave(documentId, withdrawn, async (client) => {
      const res = await client.query(
        `update smart_documents set seed_state = 'granted', seed_connection_id = $2
         where document_id = $1 and coalesce(seed_state, '') <> 'done'
           and (seed_connection_id is null or seed_connection_id = $2 or not (seed_connection_id = any($3::uuid[])))
         returning document_id`,
        [documentId, connectionId, liveConnectionIds],
      );
      if (res.rowCount === 1) return { granted: true, done: false };
      const state = await client.query<{ seed_state: string | null }>("select seed_state from smart_documents where document_id = $1", [documentId]);
      return { granted: false, done: state.rows[0]?.seed_state === "done" };
    });
  }

  /** The holder says its seed is stored (every push acknowledged): the document is seeded for good. */
  async markSeeded(documentId: string, connectionId: string, withdrawn: () => boolean): Promise<boolean> {
    return this.asASave(documentId, withdrawn, async (client) => {
      const res = await client.query(
        `update smart_documents set seed_state = 'done'
         where document_id = $1 and seed_state = 'granted' and seed_connection_id = $2 returning document_id`,
        [documentId, connectionId],
      );
      return res.rowCount === 1;
    });
  }

  /**
   * One write beside the edits, on the terms of a save: the right to write, a document that is there and not locked (`mayWrite`),
   * and `withdrawn`, asked last thing before COMMIT. If the connection ends during COMMIT, nobody is told that it was written; the
   * page asks again, and what is stored by then answers.
   */
  private async asASave<T>(documentId: string, withdrawn: () => boolean, write: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    metrics.recordOtherWrite();
    const client = await this.pool.connect();
    const ended = (err: Error) => console.error("[smarts] a write lost its database connection:", kindOf(err));
    client.on("error", ended);
    try {
      await client.query("begin");
      await this.mayWrite(client, documentId);
      const written = await write(client);
      if (withdrawn()) throw new CommitWithdrawn("withdrawn before it was committed");
      await client.query("commit");
      return written;
    } catch (err) {
      await client.query("rollback").catch(() => undefined);
      if (err instanceof RightLost) this.right.lost(err.message);
      throw err;
    } finally {
      client.off("error", ended);
      client.release();
    }
  }

  /** The holder left before its seed was stored: the next visitor may seed. Also in a document that was locked meanwhile, but only while this process may write. */
  async releaseSeed(documentId: string, connectionId: string): Promise<boolean> {
    const res = await this.pool.query(
      `update smart_documents set seed_state = null, seed_connection_id = null
       where document_id = $1 and seed_state = 'granted' and seed_connection_id = $2
         and exists (select 1 from smart_writer where id = 1 and fence = $3 and expires_at > clock_timestamp()) returning document_id`,
      [documentId, connectionId, this.right.number()],
    );
    if (res.rowCount === 1) metrics.recordOtherWrite();
    return res.rowCount === 1;
  }

  // ---- finished versions (finish.ts) ----

  /** Every page with edits that no version was made of yet: when the first of them was saved, and the last. */
  async unfinished(docId: string): Promise<{ documentId: string; first: number; last: number }[]> {
    const { rows } = await this.pool.query<{ id: string; first: Date; last: Date }>(
      `select d.document_id as id, t.first, t.last from smart_documents d
         join lateral (select min(received_at) as first, max(received_at) as last from smart_updates u where u.document_id = d.document_id and u.part = $1 and u.seq > d.finished_seq) t on t.first is not null`,
      [docId],
    );
    return rows.map((r) => ({ documentId: r.id, first: r.first.getTime(), last: r.last.getTime() }));
  }

  async hasUnfinished(documentId: string, docId: string): Promise<boolean> {
    const { rowCount } = await this.pool.query("select 1 from smart_documents d join smart_updates u on u.document_id = d.document_id and u.part = $2 and u.seq > d.finished_seq where d.document_id = $1 limit 1", [documentId, docId]);
    return Boolean(rowCount);
  }

  /** The address of each picture that agents can open too, by the editor's name for it: the task's attachment that holds it. */
  async pictures(documentId: string): Promise<[key: string, address: string][]> {
    const { rows } = await this.pool.query<{ key: string; id: string }>("select key, attachment_id as id from smart_files where document_id = $1", [documentId]);
    return rows.map((r) => [r.key, `/api/attachments/${r.id}/content`]);
  }

  /**
   * Keeps a finished version until Paperclip's server has saved its text. False if another one was made of these edits already.
   * It is that of whoever typed last. A text that somebody sent whole (agent.ts, TEXT_EDIT) was finished as it came.
   */
  async saveVersion(documentId: string, docId: string, text: { title: string; body: string; state: Uint8Array; seq: string }): Promise<boolean> {
    const client = await this.pool.connect();
    try {
      await client.query("begin");
      await this.mayWrite(client, documentId);
      const made = await client.query(
        `insert into smart_versions (document_id, upto_seq, title, body, state, by_user_id)
         select $1, $2, $3, $4, $5, (select actor_user_id from smart_updates where document_id = $1 and part = $6 and seq <= $2 and actor_user_id is not null order by op_id like 'text:%', seq desc limit 1)
         on conflict (document_id, upto_seq) where by_agent_id is null do nothing`,
        [documentId, text.seq, text.title, text.body, Buffer.from(text.state.buffer, text.state.byteOffset, text.state.byteLength), docId],
      );
      await client.query("update smart_documents set finished_seq = greatest(finished_seq, $2) where document_id = $1", [documentId, text.seq]);
      await client.query("commit");
      return Boolean(made.rowCount);
    } catch (err) {
      await client.query("rollback").catch(() => undefined);
      if (err instanceof RightLost) this.right.lost(err.message);
      throw err;
    } finally {
      client.release();
    }
  }

  // ---- agents' texts (agent.ts) ----

  /** The version that this very call has made already, if it was sent before. */
  async versionOfCall(documentId: string, callId: string): Promise<string | null> {
    const { rows } = await this.pool.query<{ id: string }>("select id from smart_versions where document_id = $1 and call_id = $2", [documentId, callId]);
    return rows[0]?.id ?? null;
  }

  async hasVersion(id: string): Promise<boolean> {
    return Boolean((await this.pool.query("select 1 from smart_versions where id = $1", [id])).rowCount);
  }

  /** The newest revision wasn't made from this page: its text was saved in another way. */
  async hasOtherText(documentId: string): Promise<boolean> {
    const { rowCount } = await this.pool.query(
      `select 1 from documents d where d.id = $1 and not exists (select 1 from smart_versions v where v.document_id = d.id and v.revision_id = d.latest_revision_id)
          and (d.latest_body <> '' or exists (select 1 from smart_versions v where v.document_id = d.id and v.revision_id is not null))`,
      [documentId],
    );
    return Boolean(rowCount);
  }

  async newest(documentId: string): Promise<Newest | null> {
    const { rows } = await this.pool.query<{ locked: boolean; revision_id: string; title: string | null; body: string; by_user_id: string | null; by_agent_id: string | null; state: Buffer | null; before: Buffer | null; waiting: boolean }>(
      `select d.locked_at is not null as locked, d.latest_revision_id as revision_id, d.title, d.latest_body as body, d.updated_by_user_id as by_user_id, d.updated_by_agent_id as by_agent_id, v.state,
              case when v.state is null then (select p.state from smart_versions p join document_revisions r on r.id = p.revision_id where p.document_id = d.id order by r.revision_number desc limit 1) end as before,
              exists (select 1 from smart_versions w where w.document_id = d.id and w.revision_id is null) as waiting
         from documents d join smart_documents s on s.document_id = d.id
         left join lateral (select state from smart_versions where document_id = d.id and revision_id = d.latest_revision_id order by upto_seq desc limit 1) v on true
        where d.id = $1`,
      [documentId],
    );
    const r = rows[0];
    return r ? { locked: r.locked, revisionId: r.revision_id, title: r.title ?? "", body: r.body, byUserId: r.by_user_id, byAgentId: r.by_agent_id, state: r.state, before: r.before, waiting: r.waiting } : null;
  }

  /** In the transaction that saves an agent's edit: its text as a finished version, if it was made from the newest one. */
  private async withVersion(client: pg.PoolClient, v: AgentVersion, saved: CommittedUpdate[]) {
    // `mayWrite` keeps the document's row until this ends, so no revision can come in between.
    const { rows: [d] } = await client.query<{ revision_id: string; waiting: boolean }>(
      "select latest_revision_id as revision_id, exists (select 1 from smart_versions w where w.document_id = d.id and w.revision_id is null) as waiting from documents d where id = $1",
      [v.documentId],
    );
    if (d.waiting) throw new NotOnThis("waiting");
    if (d.revision_id !== v.baseRevisionId) throw new NotOnThis("outdated");
    if (v.first) {
      // Somebody may be making the first content in their browser at this moment.
      const mine = await client.query("update smart_documents set seed_state = 'done', seed_connection_id = null where document_id = $1 and seed_state is null", [v.documentId]);
      if (mine.rowCount === 0) throw new NotOnThis("being-made");
    }
    const page = saved.find((e) => e.docId === "page")!;
    // What people have typed before it and not finished is still to be finished. If there is nothing, all of the page is in this version.
    const all = await client.query(
      `update smart_documents s set finished_seq = $2 where document_id = $1 and finished_seq < $2
          and not exists (select 1 from smart_updates u where u.document_id = $1 and u.part = $3 and u.seq > s.finished_seq and u.seq < $2)`,
      [v.documentId, page.seq, page.docId],
    );
    // Then people's next version may end with this very edit too, and two that aren't an agent's can't end with the same one.
    const upto = v.agentId || all.rowCount ? page.seq! : String(BigInt(page.seq!) - 1n);
    await client.query(
      `insert into smart_versions (id, document_id, upto_seq, title, body, state, by_user_id, by_agent_id, by_run_id, call_id, revision_id) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
      [v.id, v.documentId, upto, v.title, v.isRevision ? null : v.body, Buffer.from(v.state.buffer, v.state.byteOffset, v.state.byteLength), v.userId, v.agentId, v.runId, v.callId, v.isRevision ? v.baseRevisionId : null],
    );
  }

  /** The names of people, as Paperclip has them now. */
  async namesOf(userIds: string[]): Promise<Record<string, string>> {
    const res = await this.pool.query<{ id: string; name: string }>('select id, name from "user" where id = any($1::text[])', [userIds]);
    return Object.fromEntries(res.rows.map((r) => [r.id, r.name]));
  }

  async namesOfAgents(agentIds: string[]): Promise<Record<string, string>> {
    const res = await this.pool.query<{ id: string; name: string }>("select id, name from agents where id = any($1::uuid[])", [agentIds]);
    return Object.fromEntries(res.rows.map((r) => [r.id, r.name]));
  }
}
