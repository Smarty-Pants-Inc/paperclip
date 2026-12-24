// Controller of read-only Hindsight Pages in an agent's sandbox box: the Boat add-on's root program publishes, this decides
// what and whether to offer. Edits are refused by file modes; a lasting discrepancy an honest root readback sees is detected
// against the off-box record; deception by root in the box is out of scope.
import { createHash } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { safeErrorCauseCode } from "../../vendor/paperclip-runner/index.js";
import { HINDSIGHT_PAGES_BASE } from "./hindsight-pages-base.js";
import { hindsightPagesRemoval, PAGES_STILL_READ } from "./hindsight-pages-removal.js";
import { hindsightPagesPublisherInvocation, loadHindsightPagesProgram, type HindsightPagesMode, type HindsightPagesProgram } from "./hindsight-pages-publisher-program.js";

/** The one first-input line of every run with Pages: constant (cache-friendly), no digests, no claim of success. */
export const HINDSIGHT_PAGES_LINE = "Read-only Hindsight Pages: ~/hindsight-pages (also /opt/hindsight-pages/current); they may still be publishing early in a run.";
export { HINDSIGHT_PAGES_BASE };
export const HINDSIGHT_PAGES_VALIDITY_MS = 6 * 3600_000; // valid_until = derived_at + 6 h
export const HINDSIGHT_PAGES_MAX_PAGES = 12; // the 12-fetch limit; the rest stay on the live tools
const COMMAND_TIMEOUT_MS = 60_000;
const GEN = /^gen-[a-z0-9]{8}-[1-9][0-9]{0,11}$/;

export type PagesGuestRunner = {
  execute(input: { command: string; args: string[]; stdin?: string; timeoutMs: number; bypassSession?: boolean }):
    Promise<{ exitCode: number | null; stdout: string; stderr: string; timedOut?: boolean }>;
};

/** One derivation of the entitled source, in memory only. pages: "<folder>--kf-<id>/<page>--kp-<id>.md" -> markdown. */
export type PagesSource = { pages: Record<string, string>; stamps: Record<string, string>; mentalModelIds: string[]; derivedAt: number; stale?: string[] };

type Generation = {
  gen: string; n: number; digests: Record<string, string>; stamps: Record<string, string>;
  mentalModelIds: string[]; genDigest: string; derivedAt: number; validUntil: number; stale?: string[];
};

/** The off-box record for one box (no page bytes). Retention: current (accepted) plus previous. */
export type PagesBoxRecord = {
  schema: 1; box: string; epoch: number;
  /** The epoch of the last proven wipe, where the server has raised it since (noteSets); else that is `epoch`. */
  wipedAt?: number;
  /** The owner is the agent and its entitlement: a reused box gets a new lease row each run, so the creating row
   * (and its lease8, in generation names) is kept, never compared. rev rises on every save, across lease rows. */
  owner: { agentId: string; leaseId: string; scope: string }; lease8: string; rev: number;
  accepted: Generation | null; previous: string | null; pending: Generation | null;
  nextN: number; isolated: string | null; unconfirmedRuns: string[];
  /** An accepted generation that failed a run-start check: reported once, then replaced, never selected again. */
  distrusted?: string | null;
  /** The digest of `previous`. */
  previousDigest?: string;
  /** Why the guard deselected the accepted generation before a first input; the next publication reports it as replaced. */
  deselected?: string | null;
  /** Whose pages (ownerKey) the box may hold beside this record's own: those there when its wipe failed, and those a restored disk
   * may have brought back. No record of a proven wipe has it. */
  mayHold?: string[];
  /** Whose pages the box ever held before this record's epoch: a restored disk may bring them back. */
  everHeld?: string[];
  /** The restores of the box's disk (restoredFromSnapshotAt, as its lease rows have it) that this record's proven wipe came after. */
  wipedRestores?: string[];
  /** Sets this record names nowhere else any more: those a failed wipe may have left, and those of a run whose receipt could not be
   * saved. Nothing deletes them before their id and digest are in a run's events. */
  leftSets?: PagesSetNote[];
  /** The sets of which that is done. */
  notedSets?: string[];
};

type PagesSetNote = { generation_id: string; generation_digest: string; run_id?: string };
/** Every set the box may hold by this record, by id and digest. */
const setsOf = (record: PagesBoxRecord): PagesSetNote[] => {
  const left = record.leftSets ?? [], named = [...[record.accepted, record.pending].filter(gen => gen !== null)
    .map(gen => ({ generation_id: gen.gen, generation_digest: gen.genDigest })),
  ...(record.previous ? [{ generation_id: record.previous, generation_digest: record.previousDigest ?? "" }] : [])]
    .filter((set, at, all) => all.findIndex(one => one.generation_id === set.generation_id) === at);
  return [...left, ...named.filter(set => !left.some(one => one.generation_id === set.generation_id))];
};

type PagesOwner = { agentId: string; scope: string };
const ownerKey = (owner: PagesOwner): string => `${owner.agentId}:${owner.scope}`;
/** Of a box that named an epoch no record of ours has, whose record does not say, or that was restored from nobody knows what: anyone's. */
const HELD_FOR_ANYONE = "anyone";
/** Whose pages the box may hold by this record alone. N is saved as risen before its generation is sent. An isolated record of an
 * earlier build does not say whose pages its failed wipe left. */
const holdersOf = (record: PagesBoxRecord): string[] =>
  [...new Set([...(record.mayHold ?? (record.isolated ? [HELD_FOR_ANYONE] : [])), ...(record.nextN > 1 ? [ownerKey(record.owner)] : [])])];
/** Whose pages it ever held before. A record of an earlier build does not say; before a first epoch there were none. */
const heldBefore = (record: PagesBoxRecord): string[] => record.everHeld ?? (record.epoch > 1 ? [HELD_FOR_ANYONE] : []);
/** Takes the box out of use, and keeps whose pages it may hold. */
const isolateBox = async (store: PagesBoxStore, record: PagesBoxRecord, why: string) => {
  record.mayHold = holdersOf(record);
  record.isolated = why;
  await store.save(record).catch(() => undefined);
};

export type PagesBoxStore = {
  /** The newest record kept for this box, and the highest epoch any record for it ever took. `restores`: every restore of its disk
   * that its lease rows name. While no proven wipe came after one of them, the record's mayHold also has everyone whose pages this
   * box, or the one it was restored from, ever held; so each save made from it keeps them. */
  load(): Promise<{ record: PagesBoxRecord | null; maxEpoch: number; restores: string[] }>;
  /** Saves that record when a restore added to it. A later attempt of the same run writes over its lease row, and once the restart
   * counts as handled no row names the restore any more. */
  rememberRestored(): Promise<void>;
  /** By the lease rows alone, without asking the box: may it hold pages of anyone but this owner (null: not known, so of anyone)?
   * No for a box that never had any, and for one proven empty since. While a restore of its disk is open, whatever this box, or the
   * box it was restored from, ever held counts again; with no record of this box and no source named, anyone's pages do. */
  mayHoldPagesOfAnother(owner: PagesOwner | null): Promise<boolean>;
  save(record: PagesBoxRecord): Promise<void>;
  /** This run is still the one the lease serves and the box record still names this owner and epoch. */
  stillCurrent(record: PagesBoxRecord): Promise<boolean>;
};

export type PagesReceipt = {
  start_wait_ms: number; publish_ms: number | null; readback_ms: number | null; accept_ms: number;
  published: string | null; unavailable: string | null; counts_as_7b_success: boolean;
  generation_id: string | null; generation_digest: string | null;
  refresh_stamps?: Record<string, string>; stale_pages?: string[]; replaced?: string; epoch?: number; box?: string; cleanup?: string; guard_ms?: number;
  /** guard_ms in parts: waiting for an earlier guard on this box, the record read, and calls into the box. */
  guard_wait_ms?: number; guard_read_ms?: number; guard_box_ms?: number;
};

export type PagesRunStart = { receipt: PagesReceipt; background: Promise<unknown> };

const emptyReceipt = (box: string, unavailable: string | null = null): PagesReceipt => ({ start_wait_ms: 0, publish_ms: null,
  readback_ms: null, accept_ms: 0, published: null, unavailable, counts_as_7b_success: false, generation_id: null, generation_digest: null, box });
const unavailableStart = (box: string, why: string): PagesRunStart =>
  ({ receipt: emptyReceipt(box, why), background: Promise.resolve() });

const sha256 = (value: string): string => createHash("sha256").update(value).digest("hex");

/** The generation digest kept in each run's record: sha256 over the sorted `path:sha256` lines of the inventory. */
export const hindsightPagesGenerationDigest = (digests: Record<string, string>): string =>
  sha256(Object.keys(digests).sort().map(path => `${path}:${digests[path]}\n`).join(""));

type Readback = {
  base: { mode: string; uid: number; gid: number } | null; epoch?: number; selector?: string | null;
  selector_token?: string; tree?: Record<string, { type: string; mode: string; uid: number; gid: number; nlink: number; sha256?: string }>;
  reader_state_complete?: boolean; home_link?: string; home_link_ok?: boolean;
};

/** The publisher's own words, or no_reply with an error's kind. Anything else it says is free text, and stays out of records and logs. */
const PUBLISHER_ERROR = /^(?:[a-z][a-z0-9_]{0,39}|no_reply:[A-Za-z0-9_.:-]{1,80})$/;

class Guest {
  constructor(private readonly runner: PagesGuestRunner, private readonly program: HindsightPagesProgram) {}
  async call(mode: HindsightPagesMode, args: Array<string | number>, stdin?: string) {
    const started = Date.now();
    let obj: Record<string, unknown>;
    try {
      const result = await this.runner.execute({ ...hindsightPagesPublisherInvocation(this.program, mode, args.map(String)),
        ...(stdin === undefined ? {} : { stdin }), timeoutMs: COMMAND_TIMEOUT_MS, bypassSession: true });
      obj = JSON.parse(result.stdout.trim().split("\n").pop() ?? "") as Record<string, unknown>;
      if (!obj || typeof obj !== "object") throw new Error("no_output");
    } catch (error) { // a lost or unreadable reply is never success; the next readback settles it
      obj = { ok: false, error: `no_reply:${safeErrorCauseCode(error)}` }; // never its message: a provider's can hold anything
    }
    return { ok: obj.ok === true, obj, ms: Date.now() - started, readback: (obj.readback ?? null) as Readback | null,
      error: typeof obj.error === "string" ? PUBLISHER_ERROR.test(obj.error) ? obj.error : "publisher_error" : obj.ok === true ? null : "failed" };
  }
}

/** Compare a full-tree readback with the record. Returns a reason or null. */
function treeMismatch(rb: Readback | null, record: PagesBoxRecord, gen: Generation, state: "staged" | "selected"): string | null {
  if (!rb?.base || rb.base.mode !== "0o711" || rb.base.uid !== 0 || rb.base.gid !== 0) return "base";
  if (rb.epoch !== record.epoch) return "epoch";
  // The box user's ~/hindsight-pages must be the root-owned link to the selector (the publisher keeps it).
  if (rb.home_link_ok !== true) return rb.home_link === "missing" ? "home_link:missing" : "home_link"; // never where it points to
  const g = gen.gen;
  const live = state === "staged" ? record.accepted?.gen ?? null : null;
  if (state === "selected" && rb.selector !== g) return "selector";
  if (state === "staged" && (rb.selector ?? null) !== live) return "selector_before_switch";
  const [fmode, dmode] = state === "selected" ? ["0o444", "0o755"] : ["0o400", "0o700"];
  const tree = rb.tree ?? {};
  const want = new Set(Object.keys(gen.digests).map(path => `${g}/pages/${path}`));
  let seen = 0;
  for (const [key, entry] of Object.entries(tree)) {
    const top = key.split("/")[0]!;
    if (top === g) {
      if (entry.uid !== 0 || entry.gid !== 0) return `owner:${key}`;
      if (entry.type === "d") { if (entry.mode !== dmode) return `dir_mode:${key}`; continue; }
      if (entry.type === "f" && key === `${g}/STATUS`) { if (entry.mode !== fmode || entry.nlink !== 1) return "status_mode"; continue; }
      if (entry.type === "f" && want.has(key)) {
        if (entry.mode !== fmode || entry.nlink !== 1 || entry.sha256 !== gen.digests[key.slice(g.length + 7)]) return `page:${key}`;
        seen += 1; continue;
      }
      return `extra:${key}`;
    }
    if (top === live || top === ".epoch" || top === ".lock" || top === "current") continue;
    // Nothing else may be readable by a uid that is not root.
    if (entry.type === "d" && !key.includes("/") && entry.mode !== "0o700") return `other_gen_readable:${key}`;
    if (entry.type === "f" && (parseInt(entry.mode, 8) & 0o044) !== 0) return `other_file_readable:${key}`;
  }
  return seen === want.size ? null : "missing_page";
}

export type PagesRunStartInput = {
  runner: PagesGuestRunner; program: HindsightPagesProgram; store: PagesBoxStore;
  /** Derive the entitled source through the agent's assigned gateway. Throws a short reason on failure. */
  deriveSource: () => Promise<PagesSource>;
  box: string; leaseId: string; agentId: string; scope: string; runId: string; now?: () => number;
};

/** Publication at run start, in the background of the turn, and its receipt. An existing generation never waits on the source; a box without one waits at
 * most a source fetch. Unavailable never counts as success; the source-only rebuild in `background` goes out next run. */
export async function startHindsightPagesRun(input: PagesRunStartInput): Promise<PagesRunStart> {
  const now = input.now ?? Date.now;
  const t0 = Date.now();
  const guest = new Guest(input.runner, input.program);
  const receipt = emptyReceipt(input.box);
  let background: Promise<unknown> = Promise.resolve();
  const finish = (gen: Generation | null, why: string | null, record?: PagesBoxRecord): PagesRunStart => {
    receipt.start_wait_ms = Date.now() - t0;
    if (record) receipt.epoch = record.epoch;
    if (gen && !why) {
      Object.assign(receipt, { published: gen.gen, unavailable: null, counts_as_7b_success: true,
        generation_id: gen.gen, generation_digest: gen.genDigest, refresh_stamps: gen.stamps, stale_pages: gen.stale ?? [] });
      return { receipt, background };
    }
    Object.assign(receipt, { published: null, unavailable: why ?? "unknown", counts_as_7b_success: false });
    return { receipt, background };
  };

  const loaded = await input.store.load().catch(() => null);
  if (!loaded) return finish(null, "record_unreadable");
  let record = loaded.record;
  const owner = { agentId: input.agentId, leaseId: input.leaseId, scope: input.scope };
  // An isolated box starts over: only a retire that proves it empty, with no reader or publisher left, lifts the mark.
  const sameOwner = record !== null && !record.isolated && record.owner.agentId === owner.agentId && record.owner.scope === owner.scope
    && typeof record.lease8 === "string";
  const currentLease8 = input.leaseId.replace(/[^a-z0-9]/g, "").slice(0, 8);
  if (currentLease8.length !== 8) return finish(null, "lease_id_unusable", record ?? undefined);

  const boundary = (previousEpoch: number) => retireBox(guest, input.store, record, Math.max(loaded.maxEpoch, previousEpoch), owner, input.box, currentLease8, loaded.restores);

  if (!sameOwner) { // the guard normally did this before the first input
    const next = await boundary(record?.epoch ?? 0);
    if (typeof next === "string") return finish(null, next, record ?? undefined);
    record = next;
  }
  let rec = record!;
  const E = rec.epoch;
  if (rec.deselected) receipt.replaced = rec.deselected;

  const first = await guest.call("readback", [E]); // The deciding readback: base present and on our epoch? A wiped tree or a fresh box takes the first-run path.
  receipt.readback_ms = first.ms;
  if (first.ok && first.readback && first.readback.base === null) {
    const next = await boundary(0);
    if (typeof next === "string") return finish(null, next, rec);
    rec = next;
  } else if (!first.ok) {
    return finish(null, `readback:${first.error}`, rec);
  }

  const accept = async (gen: Generation, rb: Readback | null, state: "staged" | "selected"): Promise<string | null> => {
    const started = Date.now();
    try {
      if (!await input.store.stillCurrent(rec).catch(() => false)) return "superseded";
      if (gen.n !== rec.accepted?.n && gen.n !== rec.pending?.n) return "unexpected_n";
      return treeMismatch(rb, rec, gen, state) ?? (now() <= gen.validUntil ? null : "expired"); // a change wins over expiry
    } finally { receipt.accept_ms += Date.now() - started; }
  };

  const derive = async (): Promise<Generation & { pages: Record<string, string> }> => {
    const source = await input.deriveSource();
    const digests = Object.fromEntries(Object.entries(source.pages).map(([path, text]) => [path, sha256(text)]));
    return { gen: "", n: 0, digests, stamps: source.stamps, mentalModelIds: source.mentalModelIds, stale: source.stale ?? [],
      genDigest: hindsightPagesGenerationDigest(digests), derivedAt: source.derivedAt,
      validUntil: source.derivedAt + HINDSIGHT_PAGES_VALIDITY_MS, pages: source.pages };
  };

  /** Stage a derivation as the next generation, private (0700/0400) and not selected. */
  const stage = async (built: Generation & { pages: Record<string, string> }): Promise<Generation | string> => {
    const n = rec.nextN;
    rec.nextN += 1;
    const gen: Generation = { gen: `gen-${rec.lease8}-${n}`, n, digests: built.digests, stamps: built.stamps,
      mentalModelIds: built.mentalModelIds, genDigest: built.genDigest, derivedAt: built.derivedAt, validUntil: built.validUntil, stale: built.stale };
    if (!GEN.test(gen.gen)) return "bad_generation_name";
    await input.store.save(rec); // N only rises, even when the stage fails
    const started = Date.now();
    const staged = await guest.call("stage", [E, gen.gen], JSON.stringify({ pages: built.pages,
      status: { generation: gen.gen, human_only: true, digest: gen.genDigest } }));
    receipt.publish_ms = (receipt.publish_ms ?? 0) + (Date.now() - started);
    if (!staged.ok) {
      if (staged.error === "generation_limit") await isolateBox(input.store, rec, "generation_limit");
      return `stage:${staged.error}`;
    }
    rec.pending = gen;
    await input.store.save(rec);
    return gen;
  };

  /** accept #1 -> switch -> accept #2: one acceptance point, evaluated before and after the switch. */
  const publishPending = async (gen: Generation): Promise<string | null> => {
    const before = await guest.call("readback", [E]);
    receipt.readback_ms = (receipt.readback_ms ?? 0) + before.ms;
    const why1 = before.ok ? await accept(gen, before.readback, "staged") : `readback:${before.error}`;
    if (why1) return `accept1:${why1}`;
    const started = Date.now();
    let switched = await guest.call("switch", [E, gen.gen]);
    receipt.publish_ms = (receipt.publish_ms ?? 0) + (Date.now() - started);
    if (!switched.ok || !switched.readback) switched = await guest.call("readback", [E]); // settle by readback only
    const why2 = switched.ok ? await accept(gen, switched.readback, "selected") : `readback:${switched.error}`;
    if (why2) return `accept2:${why2}`;
    if (rec.accepted) { rec.previous = rec.accepted.gen; rec.previousDigest = rec.accepted.genDigest; }
    rec.accepted = gen;
    rec.pending = null;
    rec.deselected = null;
    await input.store.save(rec);
    // Only after final acceptance: prune generations older than the current one, keeping the previous one.
    const cleaned = await guest.call("cleanup", [E, gen.gen, ...(rec.previous && GEN.test(rec.previous) ? [rec.previous] : [])]);
    if (!cleaned.ok) receipt.cleanup = cleaned.error ?? "failed";
    return null;
  };

  /** After the run started: re-derive from source only; stage N+1 when it changed or the check failed. */
  const rebuildLater = (force: boolean, built?: Promise<Generation & { pages: Record<string, string> }>) => withDerivationSlot(async () => {
    let fresh: Generation & { pages: Record<string, string> };
    try { fresh = await (built ?? derive()); } catch (error) {
      return { async: `derive_failed:${reason(error)}` }; // validity is never extended by a failed refresh
    }
    if (rec.isolated) return { async: "isolated" }; // a save from a record another writer moved on fails (store)
    if (!force && rec.accepted && rec.accepted.genDigest === fresh.genDigest) {
      rec.accepted = { ...rec.accepted, stamps: fresh.stamps, derivedAt: fresh.derivedAt, validUntil: fresh.validUntil, stale: fresh.stale };
      await input.store.save(rec);
      return { async: "unchanged_valid_extended" };
    }
    if (rec.pending && rec.pending.genDigest === fresh.genDigest && !force) return { async: "already_staged" };
    const staged = await stage(fresh);
    return typeof staged === "string" ? { async: staged } : { async: "staged", pending: staged.gen };
  }).catch(error => ({ async: error instanceof DerivationBusy ? "busy" : `failed:${reason(error)}` }));

  /** Derive, stage and publish a new generation now: the first run for this owner, or after a selected one was rejected. */
  const publishFresh = (prefix: string): Promise<PagesRunStart> => withDerivationSlot(async () => {
    let fresh: Generation & { pages: Record<string, string> };
    try { fresh = await derive(); } catch (error) { return finish(null, `${prefix}source:${reason(error)}`, rec); }
    const staged = await stage(fresh);
    if (typeof staged === "string") return finish(null, `${prefix}${staged}`, rec);
    const why = await publishPending(staged);
    return finish(why ? null : rec.accepted, why ? `${prefix}${why}` : null, rec);
  }).catch(error => { if (error instanceof DerivationBusy) return finish(null, `${prefix}busy`, rec); throw error; });

  if (rec.accepted || rec.pending) { // Existing generation: fast local checks only, never a source fetch while it is accepted.
    const keep = [rec.pending?.gen, rec.previous].filter((g): g is string => typeof g === "string" && GEN.test(g) && g !== rec.accepted?.gen);
    // No recover when the readback already equals the record with nothing extra; anything else (stale stage too) is recovered.
    const extra = Object.keys(first.readback?.tree ?? {}).some(key => !key.includes("/") && ![".epoch", ".lock", "current", rec.accepted?.gen, ...keep].includes(key));
    const exact = !rec.pending && rec.accepted && rec.distrusted !== rec.accepted.gen && !extra && !treeMismatch(first.readback, rec, rec.accepted, "selected");
    const recovered = exact ? first : await guest.call("recover", [E, first.readback?.selector_token ?? "-", rec.accepted?.gen ?? "-", ...keep.slice(0, 3)]);
    const distrust = async (why: string | null) => { if (why && rec.accepted) { rec.distrusted = rec.accepted.gen; await input.store.save(rec).catch(() => undefined); } };
    let why: string | null;
    if (!recovered.ok) why = `recover:${recovered.error}`;
    else {
      // A changed selected generation is reported even when a verified replacement is waiting.
      const live = rec.pending && rec.accepted && rec.distrusted !== rec.accepted.gen
        ? treeMismatch(recovered.readback, rec, rec.accepted, "selected") : null;
      if (live) { await distrust(live); why = live; }
      else if (rec.pending) why = await publishPending(rec.pending);
      else {
        // Only a tree mismatch distrusts a generation, and a distrusted one is never accepted again.
        why = rec.distrusted === rec.accepted!.gen ? `distrusted:${rec.accepted!.gen}` : await accept(rec.accepted!, recovered.readback, "selected");
        await distrust(why && treeMismatch(recovered.readback, rec, rec.accepted!, "selected"));
      }
      if (!why) { background = rebuildLater(false); return finish(rec.accepted, null, rec); }
    }
    // Another writer moved the record on: it owns the selection, so this run changes nothing in the box.
    if (/^(accept[12]:)?(superseded|unexpected_n)$/.test(why)) { background = rebuildLater(true); return finish(null, why, rec); }
    // The controller rejected what is (or may be) selected: nothing stays selected, and a fresh generation is published now.
    // The rejected generations stay on the box, private, until a later cleanup.
    const rb = await guest.call("readback", [E]);
    const kept = [...new Set([rec.accepted?.gen, rec.pending?.gen, rec.previous].filter((g): g is string => typeof g === "string" && GEN.test(g)))];
    const cleared = rb.ok ? await guest.call("recover", [E, rb.readback?.selector_token ?? "-", "-", ...kept.slice(0, 3)]) : rb;
    if (!cleared.ok) return finish(null, `${why};deselect:${cleared.error}`, rec);
    receipt.replaced = why;
    if (rec.accepted) { rec.previous = rec.accepted.gen; rec.previousDigest = rec.accepted.genDigest; }
    rec.accepted = null;
    rec.pending = null;
    await input.store.save(rec);
    return publishFresh(`${why};`);
  }

  const token = first.readback?.selector_token ?? "-"; // First run on this box for this owner.
  if (first.readback?.base) {
    const cleared = await guest.call("recover", [E, token, "-"]);
    if (!cleared.ok) return finish(null, `recover:${cleared.error}`, rec);
  }
  return publishFresh("");
}

/** A boundary (no record, another agent or entitlement) takes a new per-box epoch by CAS in the box: kill, wipe, verify. */
async function retireBox(guest: Guest, store: PagesBoxStore, record: PagesBoxRecord | null, maxEpoch: number,
  owner: PagesBoxRecord["owner"], box: string, lease8: string, restores: string[]): Promise<PagesBoxRecord | string> {
  if (record && record.unconfirmedRuns.length > 0) { await isolateBox(store, record, "records_unconfirmed"); return "box_isolated:records_unconfirmed"; }
  let previous = record?.epoch ?? 0, epoch = Math.max(maxEpoch, previous) + 1;
  let mayHold = record ? holdersOf(record) : [];
  const everHeld = () => [...new Set([...(record ? heldBefore(record) : []), ...mayHold])];
  let retired = await guest.call("retire", [previous, epoch]);
  if (retired.error === "epoch_cas" && typeof retired.obj.epoch === "number" && retired.obj.epoch !== previous) {
    // The box holds another epoch than the record (a lost record, or a retire that never reached the box): retire from the
    // box's; the epoch still only rises.
    if (retired.obj.epoch > previous) { // someone published here without a record: remembered before the box is asked again
      mayHold = [...mayHold, HELD_FOR_ANYONE];
      await store.save({ schema: 1, box, epoch: previous, owner, lease8, rev: record?.rev ?? 0, accepted: null, previous: null, pending: null,
        nextN: 1, isolated: "retire:epoch_unknown", unconfirmedRuns: [], mayHold, everHeld: everHeld(),
        ...(record ? { leftSets: setsOf(record), notedSets: record.notedSets } : {}) }).catch(() => undefined);
    }
    previous = retired.obj.epoch; epoch = Math.max(epoch, previous + 1);
    retired = await guest.call("retire", [previous, epoch]);
  }
  const fresh: PagesBoxRecord = { schema: 1, box, epoch, owner, lease8, rev: record?.rev ?? 0,
    accepted: null, previous: null, pending: null, nextN: 1, isolated: null, unconfirmedRuns: [], everHeld: everHeld() };
  if (retired.error === "home_link_blocked") return "home_link_blocked"; // refused before any change
  if (!retired.ok) { // the old epoch, kill, readers or wipe could not be verified: never reuse this box for Pages
    const leftSets = record ? setsOf(record) : [];
    await isolateBox(store, { ...fresh, epoch: Math.max(epoch, record?.epoch ?? 0), mayHold, ...(leftSets.length > 0 ? { leftSets, notedSets: record?.notedSets } : {}) }, `retire:${retired.error ?? "unverified"}`);
    return `retire_unverified:${retired.error ?? "unverified"}`;
  }
  if (restores.length > 0) fresh.wipedRestores = restores; // those known before the wipe was asked for
  await store.save(fresh);
  return fresh;
}

const CLEAR_TIMEOUT_MS = 10_000, CLEAR_FIRST_PAUSE_MS = 1_000, CLEAR_LONGEST_PAUSE_MS = 5_000;
/** How long one attempt to start waits for a box that must first lose pages. The server tries a start three times at most, so a
 * silent box holds a run's place for about ten minutes in all. An object, so that a test can shorten it. */
export const HINDSIGHT_PAGES_LONGEST_WAIT = { ms: 3 * 60_000 };
/** A page that is being read is read to its end before its set is deleted. A process that keeps one open longer than this is ended:
 * it would hold back every later turn on the box. */
export const HINDSIGHT_PAGES_LONGEST_READ = { ms: 30_000 };

/** The box may still hold pages this run must not read: its turn must not begin. */
export class HindsightPagesNotClearedError extends Error {
  readonly code = "hindsight_pages_not_cleared";
  constructor() { super("The sandbox did not answer, so memory pages this agent may no longer read could not be removed from it."); this.name = "HindsightPagesNotClearedError"; }
}

/** After a guard that could not vouch for the box: tries until no page is left on it. The turn waits for that, in its own run
 * and conversation. Past the longest wait it throws, and the start ends as one whose box answers no command.
 * `begun`: the turn did not have to wait and has begun, so nothing more is asked. `assertWaiting` throws as soon as the run is
 * stopped or lost. `note` saves which sets go; until it is done they are closed to every new reader, but kept. */
async function clearHindsightPages(input: { runner: PagesGuestRunner; note: () => Promise<{ epoch: number }>; begun: () => boolean;
  assertWaiting: () => Promise<void>; onWaiting: () => Promise<void> }): Promise<void> {
  const started = Date.now();
  let noted: { epoch: number } | null = null, readSince: number | null = null;
  for (let pause = CLEAR_FIRST_PAUSE_MS; !input.begun(); pause = Math.min(pause * 2, CLEAR_LONGEST_PAUSE_MS)) {
    noted ??= await input.note().catch(() => null);
    if (input.begun()) return;
    try {
      const done = await input.runner.execute({ ...hindsightPagesRemoval({ epoch: noted?.epoch ?? 0, deleteSets: noted !== null,
        endReaders: readSince !== null && Date.now() - readSince >= HINDSIGHT_PAGES_LONGEST_READ.ms }), timeoutMs: CLEAR_TIMEOUT_MS, bypassSession: true });
      if (done.exitCode === 0 && !done.timedOut) return;
      if (done.exitCode === PAGES_STILL_READ) readSince ??= Date.now();
    } catch { /* no answer is no proof: asked again */ }
    if (pause === CLEAR_FIRST_PAUSE_MS) await input.onWaiting();
    if (input.begun()) return;
    await input.assertWaiting();
    if (Date.now() - started >= HINDSIGHT_PAGES_LONGEST_WAIT.ms) throw new HindsightPagesNotClearedError();
    await new Promise(resolve => setTimeout(resolve, pause));
  }
}

/** Before a run's first input: a box that held another agent's or entitlement's pages is retired (wiped) first, so no turn
 * can read another scope's pages. On this owner's box, a selected generation the record already rejects (expired or
 * distrusted) is deselected first, so the first input never points at it. Null when the box is ready; otherwise why not. */
export async function guardHindsightPagesBox(input: { runner: PagesGuestRunner; program: HindsightPagesProgram; store: PagesBoxStore;
  box: string; leaseId: string; agentId: string; scope: string; timing?: { read_ms?: number; box_ms?: number } }): Promise<string | null> {
  const timing = input.timing ?? {}, readStarted = Date.now();
  const loaded = await input.store.load().catch(() => null);
  timing.read_ms = Date.now() - readStarted;
  if (!loaded) return "record_unreadable";
  const record = loaded.record, lease8 = input.leaseId.replace(/[^a-z0-9]/g, "").slice(0, 8);
  if (record?.isolated) return `box_isolated:${record.isolated}`;
  // A record-less box is retired here too, also when the provider reports it just created: every box starts from a saved
  // image, and an image saved from a box with Pages carries that box's generations and link.
  const boxStarted = Date.now();
  try { return await guardBox(input, loaded, lease8); } finally { timing.box_ms = Date.now() - boxStarted; }
}

async function guardBox(input: { runner: PagesGuestRunner; program: HindsightPagesProgram; store: PagesBoxStore;
  box: string; leaseId: string; agentId: string; scope: string }, { record, maxEpoch, restores }: Awaited<ReturnType<PagesBoxStore["load"]>>, lease8: string): Promise<string | null> {
  const anothers = record !== null && holdersOf(record).some(holder => holder !== ownerKey(input)); // also on a disk older than the record
  if (record && !anothers && record.owner.agentId === input.agentId && record.owner.scope === input.scope && typeof record.lease8 === "string") {
    const accepted = record.accepted;
    const rejected = !accepted ? null : record.distrusted === accepted.gen ? "distrusted" : Date.now() > accepted.validUntil ? "expired" : null;
    if (!accepted || !rejected) return null; // the common case: no box call
    const guest = new Guest(input.runner, input.program);
    const rb = await guest.call("readback", [record.epoch]);
    const kept = [...new Set([accepted.gen, record.pending?.gen, record.previous].filter((g): g is string => typeof g === "string" && GEN.test(g)))];
    const cleared = rb.ok ? await guest.call("recover", [record.epoch, rb.readback?.selector_token ?? "-", "-", ...kept.slice(0, 3)]) : rb;
    if (!cleared.ok) return `deselect:${cleared.error}`; // no line for this run
    await input.store.save({ ...record, accepted: null, previous: accepted.gen, previousDigest: accepted.genDigest, deselected: rejected });
    return null;
  }
  if (lease8.length !== 8) return "lease_id_unusable";
  const retired = await retireBox(new Guest(input.runner, input.program), input.store, record, maxEpoch,
    { agentId: input.agentId, leaseId: input.leaseId, scope: input.scope }, input.box, lease8, restores);
  return typeof retired === "string" ? retired : null;
}

/** A failure this step names itself. Of any other error only the kind goes into a receipt: its message can hold anything. */
class PagesReason extends Error {}
const reason = (error: unknown): string => error instanceof PagesReason ? error.message.slice(0, 120) : safeErrorCauseCode(error);

type PagesAcquisition = { providerLeaseId?: string | null; previousProviderLeaseId?: string; restoredFromSnapshotAt?: string };
/** A restore of the box's disk, as a lease row names it. When the restart counts as handled it stays on the row, but an acquisition
 * names it no more: a later attempt of the same run, which replaces what the row says, takes it off (hence rememberRestored). */
const restoreOf = (metadata: unknown): { at: string; from?: string } | null => {
  const row = metadata as (PagesAcquisition & { sandboxLeaseAcquisition?: PagesAcquisition | null }) | null, acquired = row?.sandboxLeaseAcquisition;
  const at = row?.restoredFromSnapshotAt ?? acquired?.restoredFromSnapshotAt, from = acquired?.previousProviderLeaseId;
  return typeof at === "string" && at ? { at, ...(typeof from === "string" && from ? { from } : {}) } : null;
};

/** The off-box record, on the lease row (`metadata.hindsightPages`). A box (one provider lease id in one environment) gets a
 * new lease row each run: the record is the newest (epoch, rev) on any row of the box; each save goes to the run's row. */
export function createLeasePagesBoxStore(db: Db, scope: { companyId: string; environmentId: string; leaseId: string; box: string;
  acquisition?: PagesAcquisition | null }): PagesBoxStore {
  const rows = (q: Pick<Db, "select"> = db, box = scope.box) => q.select({ id: environmentLeases.id, status: environmentLeases.status, metadata: environmentLeases.metadata })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, scope.companyId),
      eq(environmentLeases.environmentId, scope.environmentId), eq(environmentLeases.providerLeaseId, box)));
  const recordOf = (metadata: unknown, box = scope.box): PagesBoxRecord | null => {
    const value = (metadata as Record<string, unknown> | null)?.hindsightPages as PagesBoxRecord | undefined;
    return value && value.schema === 1 && value.box === box && Number.isSafeInteger(value.epoch) ? value : null;
  };
  const newestFirst = (a: PagesBoxRecord, b: PagesBoxRecord) => b.epoch - a.epoch || (b.rev ?? 0) - (a.rev ?? 0);
  const read = async (box = scope.box) => {
    const all = await rows(db, box), records = all.map(row => recordOf(row.metadata, box)).filter((r): r is PagesBoxRecord => r !== null).sort(newestFirst);
    const restored = [...all.map(row => restoreOf(row.metadata)), ...(box === scope.box ? [restoreOf(scope.acquisition && { sandboxLeaseAcquisition: scope.acquisition })] : [])]
      .filter(one => one !== null);
    const wiped = new Set(records.flatMap(r => r.isolated ? [] : r.wipedRestores ?? []));
    return { records, restored, open: restored.some(one => !wiped.has(one.at)) };
  };
  /** The same, with whose pages an open restore may have brought back (null: none is open). */
  const readRestored = async () => {
    const { records, restored, open } = await read();
    const before = !open ? [] : await Promise.all([...new Set(restored.flatMap(one => one.from && one.from !== scope.box ? [one.from] : []))].map(box => read(box)));
    const unknown = records.length === 0 && restored.some(one => !one.from); // no record of this box, and none names the disk's source
    const back = open ? [...new Set([...(unknown ? [HELD_FOR_ANYONE] : []), ...[...records, ...before.flatMap(one => one.records)].flatMap(r => [...holdersOf(r), ...heldBefore(r)])])] : null;
    return { records, restored, back };
  };
  const load = async () => {
    const { records, restored, back } = await readRestored(), newest = records[0] ?? null;
    const known = newest ? holdersOf(newest) : [], added = (back ?? []).filter(holder => !known.includes(holder));
    // A box of which nothing is recorded yet gets a record that is nobody's, so that any run wipes it first.
    const record: PagesBoxRecord | null = added.length === 0 ? newest : { ...(newest ?? { schema: 1, box: scope.box, epoch: 0, owner: { agentId: "", leaseId: scope.leaseId, scope: "" },
      lease8: "", rev: 0, accepted: null, previous: null, pending: null, nextN: 1, isolated: null, unconfirmedRuns: [], everHeld: [] }), mayHold: [...known, ...added] };
    return { record, maxEpoch: newest?.epoch ?? 0, restores: [...new Set(restored.map(one => one.at))], added };
  };
  const save: PagesBoxStore["save"] = async record => {
    await db.transaction(async tx => { // Compare-and-set per box: a save made from a record another writer has moved on is refused, never merged.
      await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`hindsight-pages:${scope.environmentId}:${scope.box}`}))`);
      const newest = (await rows(tx)).map(row => recordOf(row.metadata)).filter((r): r is PagesBoxRecord => r !== null).sort(newestFirst)[0];
      if (newest && (newest.epoch > record.epoch || (newest.epoch === record.epoch && newest.rev !== record.rev)))
        throw new PagesReason("hindsight_pages_record_changed");
      const next = { ...record, rev: (record.rev ?? 0) + 1 };
      await tx.update(environmentLeases).set({
        metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ hindsightPages: next })}::jsonb`,
      }).where(and(eq(environmentLeases.id, scope.leaseId), eq(environmentLeases.companyId, scope.companyId)));
      record.rev = next.rev;
    });
  };
  return {
    load, save,
    async rememberRestored() {
      const { record, added } = await load();
      if (record && added.length > 0) await save(record);
    },
    async mayHoldPagesOfAnother(owner) {
      const { records, back } = await readRestored(), mine = owner && ownerKey(owner);
      if (back) return back.some(holder => holder !== mine);
      const emptyAt = Math.max(0, ...records.filter(r => !r.isolated).map(r => r.wipedAt ?? r.epoch)); // such a record began with a proven wipe at that epoch
      return records.some(r => r.epoch >= emptyAt && holdersOf(r).some(holder => holder !== mine));
    },
    async stillCurrent(record) {
      const all = await rows();
      const mine = all.find(row => row.id === scope.leaseId);
      if (!mine || mine.status !== "active") return false;
      const newest = all.map(row => recordOf(row.metadata)).filter((r): r is PagesBoxRecord => r !== null).sort(newestFirst)[0];
      return Boolean(newest && newest.epoch === record.epoch && newest.rev === record.rev
        && newest.owner.agentId === record.owner.agentId && newest.owner.scope === record.owner.scope && !newest.isolated);
    },
  };
}

type GatewayLike = {
  listToolsForNamedGateway(input: { gatewayPublicId: string; bearerToken: string }):
    Promise<Array<{ name: string; connectionId?: string | null; upstreamToolName?: string | null }>>;
  executeTool(input: { gatewayPublicId: string; sessionToken: string; tool: string; parameters: unknown }): Promise<{ status: string; result?: unknown }>;
};

/** Each Pages call into the gateway answers within this, or fails as gateway_timeout. The gateway bounds the upstream
 * call itself (a remote MCP response waits at most 30 s), but not its waits before it, such as a database connection
 * under load; this deadline sits past the gateway's own, so a slow but answering call still lands. A box's guard or
 * publication chain therefore always settles, and the runs queued behind it are freed. */
export const HINDSIGHT_PAGES_GATEWAY_CALL_MS = 45_000;
function withGatewayDeadline<T>(call: Promise<T>, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(Object.assign(new Error(`gateway_timeout:${what.slice(0, 60)}`), { code: "gateway_timeout" })), HINDSIGHT_PAGES_GATEWAY_CALL_MS);
    timer.unref?.();
  });
  return Promise.race([call, late]).finally(() => clearTimeout(timer));
}

const TREE_TOOLS = ["get_knowledge_base_tree", "get_page_tree"] as const;
const PAGE_TOOLS = ["get_knowledge_page", "get_page"] as const;

/** Of an agent's assigned catalog tools, the ones this step reads with: the tree and page tools of each connection that has both. */
export function selectHindsightPagesTools<T extends { connectionId: string; toolName: string }>(tools: T[]): T[] {
  const has = (connectionId: string, names: readonly string[]) => tools.some(tool => tool.connectionId === connectionId && names.includes(tool.toolName));
  return tools.filter(tool => ([...TREE_TOOLS, ...PAGE_TOOLS] as string[]).includes(tool.toolName)
    && has(tool.connectionId, TREE_TOOLS) && has(tool.connectionId, PAGE_TOOLS));
}

/** Opens a gateway of the run with those tools only, for this step; null when the agent has none. `close` ends its key.
 * `tools` are the ones it was opened for: a company policy that allows more shows more in a gateway's list, and this step reads none of it. */
export type OpenPagesGateway = () => Promise<{ url: string; token: string; tools: Array<{ connectionId: string; toolName: string }>;
  close: () => Promise<void> } | null>;

/** The page tools this agent's assigned gateway offers; their names are the entitlement scope. */
export async function hindsightPagesTools(gateway: GatewayLike, binding: { gatewayPublicId: string; bearerToken: string },
  only?: Array<{ connectionId: string; toolName: string }>) {
  // Match by connection + upstream name: a gateway name "<namespace>:<slug>" turns "_" into "-" and may carry a suffix.
  const byConnection = new Map<string, { tree?: string; page?: string }>(), pageLike: string[] = [];
  for (const tool of await withGatewayDeadline(gateway.listToolsForNamedGateway(binding), "tools_list")) {
    const upstream = tool.upstreamToolName ?? tool.name.slice(tool.name.lastIndexOf(":") + 1).replace(/-/g, "_"); // exact when known
    if (only && !only.some(one => one.connectionId === tool.connectionId && one.toolName === upstream)) continue;
    if (/page|base_tree/i.test(upstream)) pageLike.push(tool.name);
    const kind = (TREE_TOOLS as readonly string[]).includes(upstream) ? "tree" : (PAGE_TOOLS as readonly string[]).includes(upstream) ? "page" : null;
    const key = tool.connectionId ?? tool.name.slice(0, Math.max(0, tool.name.lastIndexOf(":")));
    if (kind && !byConnection.get(key)?.[kind]) byConnection.set(key, { ...byConnection.get(key), [kind]: tool.name });
  }
  const toolSets = [...byConnection.values()].flatMap(set => set.tree && set.page ? [{ tree: set.tree, page: set.page }] : [])
    .sort((a, b) => a.tree.localeCompare(b.tree));
  return { toolSets, pageLike, scope: sha256(JSON.stringify([binding.gatewayPublicId, toolSets])) };
}

// The gateway's result (normalizeMcpToolResult): content is the joined text; data keeps the MCP content[] and structuredContent.
type ToolResult = { content?: unknown; structuredContent?: unknown; error?: unknown; isError?: boolean; data?: { content?: unknown; structuredContent?: unknown; isError?: boolean } } | null | undefined;
function toolPayload(result: unknown): unknown {
  const value = result as ToolResult, structured = value?.structuredContent ?? value?.data?.structuredContent, content = value?.content;
  if (structured !== undefined && structured !== null) return structured;
  if (content && typeof content === "object" && !Array.isArray(content)) return content; // already the payload
  const parts = (Array.isArray(content) ? content : Array.isArray(value?.data?.content) ? value.data.content : []) as Array<{ type?: string; text?: string } | null>;
  const text = typeof content === "string" ? content : parts.find(part => part?.type === "text")?.text;
  if (typeof text !== "string") return value; try { return JSON.parse(text); } catch { return text; }
}

const slug = (name: unknown): string => String(name ?? "").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 60) || "page";

type TreeNode = { id?: string; kind?: string; name?: string; mental_model_id?: string | null; timestamp?: string | null;
  is_stale?: boolean | null; last_refresh_failed_at?: string | null; children?: TreeNode[] };

/** Derive the entitled pages through the agent's own assigned gateway (it enforces assignment and token on every call):
 * the tree, at most 12 pages, then the tree again. A page whose last refresh failed, or one refreshed mid-derivation, fails it.
 * A page flagged is_stale (newer memories since its last refresh) is still Hindsight's current page: published, and listed. */
export async function deriveHindsightPagesSource(gateway: GatewayLike, binding: { gatewayPublicId: string; bearerToken: string },
  toolSets: Array<{ tree: string; page: string }>, now: () => number = Date.now): Promise<PagesSource> {
  const call = async (tool: string, parameters: Record<string, unknown>) => {
    const result = await withGatewayDeadline(gateway.executeTool({ gatewayPublicId: binding.gatewayPublicId, sessionToken: binding.bearerToken,
      tool, parameters }), tool);
    if (result.status !== "completed" && result.status !== "replayed") throw new PagesReason(`tool_incomplete:${tool}`);
    const outcome = result.result as ToolResult; if (outcome?.isError || outcome?.data?.isError || outcome?.error) throw new PagesReason(`tool_error:${tool}`);
    return toolPayload(result.result);
  };
  if (toolSets.length === 0) throw new PagesReason("no_knowledge_tools");
  const listPages = async () => {
    const found: Array<{ toolSet: { tree: string; page: string }; id: string; path: string; stamp: string; mm: string | null; stale: boolean; failed: boolean }> = [];
    for (const toolSet of toolSets) {
      const tree = await call(toolSet.tree, {}) as { roots?: TreeNode[] };
      const walk = (nodes: TreeNode[] | undefined, folders: string[]) => {
        for (const node of nodes ?? []) {
          const id = String(node.id ?? "");
          if (node.kind === "folder" && /^kf-[a-z0-9-]+$/.test(id) && folders.length < 8) walk(node.children, [...folders, `${slug(node.name)}--${id}`]);
          else if (node.kind === "page" && /^kp-[a-z0-9-]+$/.test(id)) {
            found.push({ toolSet, id, path: [...folders, `${slug(node.name)}--${id}.md`].join("/"), stamp: String(node.timestamp ?? ""),
              mm: node.mental_model_id ?? null, stale: node.is_stale === true, failed: Boolean(node.last_refresh_failed_at) });
          }
        }
      };
      walk(tree?.roots, []);
    }
    return found.sort((a, b) => a.path.localeCompare(b.path)).slice(0, HINDSIGHT_PAGES_MAX_PAGES);
  };
  const listed = await listPages();
  if (listed.length === 0) throw new PagesReason("no_pages");
  if (listed.some(page => page.failed)) throw new PagesReason("source_refresh_failed");
  const pages: Record<string, string> = {};
  for (const page of listed) {
    const body = await call(page.toolSet.page, { page_id: page.id });
    const text = typeof body === "string" ? body : (body as { markdown?: unknown; content?: unknown })?.markdown ?? (body as { content?: unknown })?.content;
    if (typeof text !== "string" || !text.trim()) throw new PagesReason("page_unreadable"); // an empty page is never published
    pages[page.path] = text;
  }
  const again = await listPages();
  const same = again.length === listed.length && again.every((page, i) => page.path === listed[i]!.path && page.stamp === listed[i]!.stamp && !page.failed);
  if (!same) throw new PagesReason("source_changed_during_derivation");
  return { pages, stamps: Object.fromEntries(listed.map(page => [page.path, page.stamp])),
    mentalModelIds: [...new Set(listed.map(page => page.mm).filter((id): id is string => Boolean(id)))].sort(), derivedAt: now(),
    stale: listed.filter((page, i) => page.stale || again[i]!.stale).map(page => page.path) }; // stale on either read
}

/** `owner`: whose pages the publication under way may bring onto the box; null while that is not known. */
const pagesStartsByBox = new Map<string, { settled: Promise<void>; owner: string | null }>(), pagesGuardsByBox = new Map<string, Promise<unknown>>();

/** A per-process cap on derivations, each held from the source read through its staging (page bodies and the stage input
 * live in that window). Past the slots, a short line waits; past that line, or a wait that runs out, the work is skipped
 * as busy (fail-closed: unavailable, or no background rebuild; the next run tries again). All of it runs after admission. */
export const HINDSIGHT_PAGES_DERIVATION_SLOTS = 8, HINDSIGHT_PAGES_DERIVATION_LINE = 32, HINDSIGHT_PAGES_DERIVATION_WAIT_MS = 30_000;
/** A slot is given back after this long even if its work has not settled (a source that never answers), so one stuck
 * call cannot shrink the cap for the life of the process. */
export const HINDSIGHT_PAGES_DERIVATION_HOLD_MS = 120_000;
class DerivationBusy extends Error { constructor() { super("busy"); } }
let derivationsRunning = 0;
const derivationLine: Array<() => void> = [];
async function withDerivationSlot<T>(work: () => Promise<T>): Promise<T> {
  if (derivationsRunning < HINDSIGHT_PAGES_DERIVATION_SLOTS) derivationsRunning += 1;
  else {
    if (derivationLine.length >= HINDSIGHT_PAGES_DERIVATION_LINE) throw new DerivationBusy();
    await new Promise<void>((resolve, reject) => { // a released slot passes straight to the first in line
      const take = () => { clearTimeout(timer); resolve(); };
      const timer = setTimeout(() => {
        const at = derivationLine.indexOf(take);
        if (at >= 0) derivationLine.splice(at, 1);
        reject(new DerivationBusy());
      }, HINDSIGHT_PAGES_DERIVATION_WAIT_MS);
      timer.unref?.();
      derivationLine.push(take);
    });
  }
  let held = true;
  const release = () => {
    if (!held) return;
    held = false;
    clearTimeout(hold);
    const next = derivationLine.shift();
    if (next) next(); else derivationsRunning -= 1;
  };
  const hold = setTimeout(release, HINDSIGHT_PAGES_DERIVATION_HOLD_MS);
  hold.unref?.();
  try { return await work(); } finally { release(); }
}

/** How long a run lets its first input wait for this whole step: the gateway, its list of tools, and everything asked of the box.
 * Past it the turn begins without HINDSIGHT_PAGES_LINE, and the rest goes on behind it. One case alone waits longer, for the guard:
 * a box that by our own records may hold pages this run must not read (mayHoldPagesOfAnother). */
export const HINDSIGHT_PAGES_FIRST_INPUT_MS = 2_500;

type PagesBinding = { gatewayPublicId: string; bearerToken: string };
type PagesEntitlement = { tools: Awaited<ReturnType<typeof hindsightPagesTools>> | null; binding: PagesBinding | null; close: () => Promise<void> };

/** The agent's page tools and the gateway they are read through: the run's assigned one, or for live apps one this step opens.
 * `tools` is null when it could not be opened or listed, which is not the same as an agent without page tools. Never rejects.
 * The step's own gateway is closed here when nothing will be published through it; `close` is for when the publication has
 * settled. One that opens after its deadline is closed as it comes. The run's end revokes the key as well. */
async function entitledPagesTools(input: Pick<Parameters<typeof prepareHindsightPagesTurnInput>[0], "openGateway" | "assignedMcp" | "providerKind" | "binding" | "log">,
  gateway: GatewayLike | null): Promise<PagesEntitlement> {
  const runId = input.binding.runId;
  const end = async (opened: Awaited<ReturnType<OpenPagesGateway>>) => opened?.close().catch(error =>
    input.log.warn({ hindsightPages: { runId, reason: safeErrorCauseCode(error) } }, "hindsight_pages.gateway_close_failed"));
  const opening = input.openGateway?.();
  let own: Awaited<ReturnType<OpenPagesGateway>> = null;
  try { if (opening) own = await withGatewayDeadline(opening, "open"); } catch (error) {
    input.log.warn({ hindsightPages: { runId, reason: safeErrorCauseCode(error) } }, "hindsight_pages.gateway_not_opened");
    void opening?.then(end, () => undefined);
    return { tools: null, binding: null, close: async () => {} };
  }
  const { url, token } = opening ? own ?? {} : input.assignedMcp;
  const gatewayPublicId = url ? new URL(url).pathname.match(/^\/mcp\/gateways\/([a-zA-Z0-9_-]+)$/)?.[1] : undefined;
  const binding = gatewayPublicId && token ? { gatewayPublicId, bearerToken: token } : null;
  const tools = binding && gateway ? await hindsightPagesTools(gateway, binding, own?.tools).catch(() => null) : { toolSets: [], pageLike: [], scope: "none" };
  const reads = Boolean(tools?.toolSets.length) && input.providerKind === "pi_rpc";
  if (!reads) void end(own);
  return { tools, binding, close: async () => { if (reads) await end(own); } };
}

/** Native executor entry, started at run start. Resolves, before the first input, to HINDSIGHT_PAGES_LINE (or null when Pages do
 * not apply, or are not ready in time): only after the guard has wiped a box that held another owner's or entitlement's pages. Publication then runs in
 * the background, one per box (until its staging settles); its receipt (a log line and a run event, no page bytes) goes out
 * once `afterFirstInput` settles, so it is never written while the first input is being admitted. */
export async function prepareHindsightPagesTurnInput(input: {
  db: Db; gateway: () => GatewayLike; providerKind: string;
  target: { kind: string; transport?: string; providerKey?: string | null; environmentId?: string | null; leaseId?: string | null;
    sandboxLeaseAcquisition?: PagesAcquisition | null; runner?: PagesGuestRunner } | null | undefined;
  binding: { companyId: string; agentId: string; runId: string };
  assignedMcp: { url?: string; token?: string };
  /** Given for a run whose apps are connected live, which has no assigned gateway: used instead of assignedMcp. */
  openGateway?: OpenPagesGateway;
  onEvent?: (event: { eventType: string; level?: "info" | "warn" | "error"; message?: string; payload?: Record<string, unknown> }) => Promise<void>;
  log: { info(obj: object, msg: string): void; warn(obj: object, msg: string): void };
  providers?: Set<string>;
  loadProgram?: () => HindsightPagesProgram | string;
  afterFirstInput?: Promise<unknown>;
  /** True once this run builds a new first input; false when it does not (a reattach that adopts its turn). Publication,
   * which can switch generations, waits for it; the guard does not. */
  newTurn?: Promise<boolean>;
  /** Throws once this run may not begin its turn any more: a first input that still waits for its box then waits no longer. */
  assertWaiting: () => Promise<void>;
}): Promise<string | null> {
  const skip = (skipped: string, detail: Record<string, unknown> = {}) => // Every return without Pages says why, in one controller line (no token, no page data).
    (input.log.info({ hindsightPages: { runId: input.binding.runId, skipped, ...detail } }, "hindsight_pages.skipped"), null);
  const target = input.target;
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner)
    return skip("target", { kind: target?.kind ?? null, transport: target?.transport ?? null, runner: Boolean(target?.runner) });
  // Deployment switch (Core holds no provider policy): the sandbox provider keys whose boxes carry the add-on.
  const providers = input.providers ?? new Set((process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS ?? "").split(",").map(key => key.trim()));
  if (!target.providerKey || !providers.has(target.providerKey)) return skip("provider_not_enabled", { providerKey: target.providerKey ?? null });
  const box = target.sandboxLeaseAcquisition?.providerLeaseId, leaseId = target.leaseId, environmentId = target.environmentId;
  if (!box || !leaseId || !environmentId) return skip("binding", { box: Boolean(box), leaseId: Boolean(leaseId), environmentId: Boolean(environmentId) });
  // No assigned gateway at all (the agent's last connection removed) is no page tools: the box is still guarded below.
  const gateway = input.openGateway || input.assignedMcp.url ? input.gateway() : null, runner = target.runner, agentId = input.binding.agentId;
  let limit: ReturnType<typeof setTimeout> | undefined;
  const limitReached = new Promise<null>(resolve => { limit = setTimeout(() => resolve(null), HINDSIGHT_PAGES_FIRST_INPUT_MS); });
  const store = createLeasePagesBoxStore(input.db, { companyId: input.binding.companyId, environmentId, leaseId, box, acquisition: target.sandboxLeaseAcquisition });
  // Before anything else: only this attempt learns of the restore for certain, and it may end at any time.
  const remembered = target.sandboxLeaseAcquisition?.restoredFromSnapshotAt ? store.rememberRestored().catch(() => undefined) : undefined;
  const reading = entitledPagesTools(input, gateway);
  const known = await Promise.race([reading, limitReached]);
  const tools = known?.tools ?? null; // not known in time counts here as unreadable: the guard wipes what the box holds
  const program = (input.loadProgram ?? loadHindsightPagesProgram)();
  // The guard runs before the first input (one per box at a time, not behind publication): another owner's pages are wiped
  // first. With no page tools left (or an unreadable listing), a box that still holds pages is wiped, and nothing published.
  const boxKey = `${environmentId}:${box}`, guardStarted = Date.now(), scope = !tools ? "unknown" : tools.toolSets.length ? tools.scope : "none";
  const timing: { wait_ms?: number; read_ms?: number; box_ms?: number } = {};
  const owner = tools && { agentId, scope };
  let begun = false; // the turn went ahead of the guard
  const mayHoldPagesOfAnother = async () => {
    const underWay = pagesStartsByBox.get(boxKey); // it may still bring pages no record names yet
    if (underWay && (!owner || underWay.owner !== ownerKey(owner))) return true;
    return store.mayHoldPagesOfAnother(owner).catch(() => true); // records that cannot be read say nothing
  };
  /** Which sets the server is about to take away itself, saved in this run's events first. */
  const noteSets = (refused: string) => async () => {
    const said = new Set<string>();
    for (let attempt = 1; ; attempt += 1) {
      const { record } = await store.load();
      if (!record) return { epoch: 0 };
      const sets = setsOf(record).filter(set => !record.notedSets?.includes(set.generation_id) && !said.has(set.generation_id));
      if (sets.length > 0) await input.onEvent?.({ eventType: "hindsight_pages.sets_removed", level: "warn", message: "Memory pages are taken off this computer by the server itself",
        payload: { box, refused, sets, unconfirmed_runs: record.unconfirmedRuns } });
      for (const set of sets) said.add(set.generation_id);
      // The box takes a new epoch, whatever the refusal was: a late write of the box's earlier user still names the record's present one.
      const epoch = record.epoch + 1;
      const saved = await store.save({ ...record, epoch, wipedAt: record.wipedAt ?? record.epoch, everHeld: heldBefore(record),
        notedSets: [...(record.notedSets ?? []), ...said].slice(-40) }).then(() => true, () => false);
      // Another writer may have moved the record on: read again. A record that cannot be saved at all holds nothing back. The sets are
      // then named twice, and the next guard finds an epoch on the box that no record has, and counts its pages as anyone's.
      if (saved || attempt === 3) return { epoch };
    }
  };
  const guarded = (pagesGuardsByBox.get(boxKey) ?? Promise.resolve()).catch(() => undefined).then(() => remembered).then(async () => {
    timing.wait_ms = Date.now() - guardStarted;
    if (typeof program === "string") return program;
    if (tools && scope !== tools.scope) { // listed, with no page tools: a box with no record has nothing of ours to wipe
      const readStarted = Date.now(), { record } = await store.load();
      timing.read_ms = Date.now() - readStarted;
      if (!record) return null;
    }
    return guardHindsightPagesBox({ runner, program, store, box, leaseId, agentId, scope, timing });
  }).catch(error => `guard:${safeErrorCauseCode(error)}`).then(async refused => {
    // A refusal says the box may hold anything, whoever asked: no turn begins on it before the pages are gone.
    if (refused) await clearHindsightPages({ runner, note: noteSets(refused), begun: () => begun, assertWaiting: input.assertWaiting, onWaiting: async () => {
      if (!await mayHoldPagesOfAnother() || begun) return;
      const waiting = { runId: input.binding.runId, box, refused };
      input.log.warn({ hindsightPages: waiting }, "hindsight_pages.waiting_for_box");
      void Promise.resolve().then(() => input.onEvent?.({ eventType: "hindsight_pages.waiting_for_box", level: "warn", payload: waiting,
        message: "Waiting for the computer to answer: memory pages this agent may no longer read must be removed from it before the agent starts" })).catch(() => undefined);
    } });
    return refused;
  });
  guarded.catch(() => void reading.then(entitlement => entitlement.close())); // stopped or given up while it waited: nothing will be published
  pagesGuardsByBox.set(boxKey, guarded);
  void guarded.catch(() => undefined).then(() => { if (pagesGuardsByBox.get(boxKey) === guarded) pagesGuardsByBox.delete(boxKey); });
  // One limit over the whole step. Past it the turn begins, unless the box may hold pages this run must not read: that one waits for the guard.
  const inTime = await Promise.race([guarded.then(() => true), limitReached]).finally(() => clearTimeout(limit));
  if (!inTime && !await mayHoldPagesOfAnother()) begun = true;
  const guardRefused = begun ? null : await guarded, guardMs = Date.now() - guardStarted;
  if (begun || !known) {
    const without = { runId: input.binding.runId, box, waited_for: known ? "box" : "tools" };
    input.log.warn({ hindsightPages: without }, "hindsight_pages.start_without_pages");
    void (input.afterFirstInput ?? Promise.resolve()).then(() => input.onEvent?.({ eventType: "hindsight_pages.start_without_pages", level: "warn",
      payload: without, message: "The turn began without memory pages: they were not ready in time" })).catch(() => undefined);
  }
  if (tools && tools.toolSets.length === 0) return skip(known?.binding || input.openGateway ? "no_page_tool_pair" : "no_gateway", { pageTools: tools.pageLike });
  // Another harness on this box (an agent moved off Pi) is guarded the same way, but gets no line and publishes nothing.
  if (input.providerKind !== "pi_rpc") return skip("provider_kind", { providerKind: input.providerKind });
  const refused = known && !tools ? "gateway_unavailable" : guardRefused, line = known && !refused && !begun;
  // Publication: one per box at a time, held until its staging settles, so a recover never prunes a stage in flight.
  const previous = pagesStartsByBox.get(boxKey)?.settled ?? Promise.resolve();
  const published = previous.then(() => input.newTurn ?? true).then(async newTurn => {
    const refused = known && !tools ? "gateway_unavailable" : await guarded; // still under way when the turn went ahead of it
    // A box isolated by an earlier run is empty by now: the publication may take it into use again, behind the turn.
    if ((refused && !refused.startsWith("box_isolated:")) || typeof program === "string") return unavailableStart(box, refused ?? "unavailable");
    if (!newTurn) return unavailableStart(box, "no_new_turn");
    const entitled = known ?? await reading, { binding } = entitled; // behind the turn when it began without them
    if (!entitled.tools || !binding || entitled.tools.toolSets.length === 0) return unavailableStart(box, entitled.tools ? "no_page_tool_pair" : "gateway_unavailable");
    const { scope, toolSets } = entitled.tools;
    starting.owner = ownerKey({ agentId, scope });
    return startHindsightPagesRun({ runner, program, store, box, leaseId, agentId, scope, runId: input.binding.runId,
      deriveSource: () => deriveHindsightPagesSource(gateway!, binding, toolSets) });
  }).catch(error => unavailableStart(box, `controller_error:${reason(error)}`));
  const settled = published.then(start => start.background).then(() => undefined, () => undefined);
  const starting = { settled, owner: owner && ownerKey(owner) };
  pagesStartsByBox.set(boxKey, starting);
  void settled.then(() => { if (pagesStartsByBox.get(boxKey) === starting) pagesStartsByBox.delete(boxKey); });
  void Promise.all([reading, settled]).then(([entitlement]) => entitlement.close());
  const report = async (receipt: PagesReceipt) => {
    const fields = { runId: input.binding.runId, agentId, leaseId, ...receipt, ...(line ? {} : { without_line: true }) };
    input.log.info({ hindsightPages: fields }, "hindsight_pages.receipt");
    const recorded = await Promise.resolve().then(() => input.onEvent?.({ eventType: "hindsight_pages.receipt", level: receipt.published ? "info" : "warn",
      message: receipt.published ? `Hindsight Pages published: ${receipt.published}` : `Hindsight Pages not published (${receipt.unavailable})`,
      payload: fields })).then(() => true, () => false);
    if (recorded || !receipt.generation_id) return;
    // A generation an agent may have read is disposable only once its id and digest are in its run's record.
    for (let attempt = 0; attempt < 3; attempt += 1) { // a background save in between makes this one retry
      const loaded = await store.load().catch(() => null);
      if (!loaded?.record || await store.save({ ...loaded.record, unconfirmedRuns: [...loaded.record.unconfirmedRuns, input.binding.runId].slice(-20),
        leftSets: [...(loaded.record.leftSets ?? []), { generation_id: receipt.generation_id, generation_digest: receipt.generation_digest ?? "", run_id: input.binding.runId }].slice(-20) }).then(() => true, () => false)) break;
    }
  };
  void published.then(async start => {
    void start.background.then(result => input.log.info({ hindsightPages: { runId: input.binding.runId, box, background: result } }, "hindsight_pages.background"),
      error => input.log.warn({ hindsightPages: { runId: input.binding.runId, box }, err: error }, "hindsight_pages.background_failed"));
    await (input.afterFirstInput ?? Promise.resolve()).catch(() => undefined);
    await report({ ...start.receipt, guard_ms: guardMs, guard_wait_ms: timing.wait_ms, guard_read_ms: timing.read_ms, guard_box_ms: timing.box_ms });
  }).catch(error => input.log.warn({ hindsightPages: { runId: input.binding.runId, box }, err: error }, "hindsight_pages.report_failed"));
  if (refused) return (input.log.warn({ hindsightPages: { runId: input.binding.runId, box, refused } }, "hindsight_pages.guard_refused"), null);
  return line ? HINDSIGHT_PAGES_LINE : null;
}
