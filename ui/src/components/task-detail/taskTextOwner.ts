import type { QueryClient } from "@tanstack/react-query";
import { normalizeEscapedLineBreaks } from "@paperclipai/shared";
import { createUuid } from "@/lib/uuid";
import { classifyError, describeError, errorCodes } from "@/api/errors";
import type { CurrentBoardAccess } from "@/api/access";
import { issuesApi } from "@/api/issues";
import { startConfirmedIssueTextRead } from "@/hooks/useUpdateIssueMutation";
import { bindAccount } from "@/lib/account-scope";
import { MAX_ONLINE_RESENDS, resendDelayFor } from "@/lib/pending-send";
import { queryKeys } from "@/lib/queryKeys";
import { canBoardWriteTask } from "@/lib/recovery-reconcile";
import { TaskTextCopies, fields, type Copy, type TextField } from "./taskTextCopies";

const IDLE_SEND_MS = 5 * 60_000;
const SLOW_SEND_MS = 4_000;
const CLOSING_TAB_BODY_LIMIT = 60_000;
// The server knows a repeated save for one day. A save older than this waits for the person instead.
const REPEAT_KNOWN_MS = 20 * 60 * 60_000;
const expected = { title: "expectedTitle", description: "expectedDescription" };

type Snapshot = { title: string; description?: string | null };
export interface TextOptions {
  issue: Snapshot & { id: string; identifier: string | null; companyId: string };
  owner?: string;
  canEdit: boolean;
  save: (data: Record<string, unknown>, keepalive?: boolean) => Promise<Snapshot & { textSaveRepeated?: boolean }>;
}
interface Transport extends TextOptions {
  enqueue: (closing: boolean) => void;
  dirty: (changed: boolean) => void;
  currentOwner: () => string | undefined;
}

// A hand-in is an immutable snapshot, not the live input. Object identity
// distinguishes an undo followed by the same words from the original send.
interface HandIn { readonly value: string }
/** One save as it went out, from the field's base. Until its fate is known it can only go again word for word, under
 * the same id: the server then says whether it had arrived, which the words on the server alone cannot. */
interface Send { readonly id: string; readonly value: string; readonly at: number; readonly handed?: HandIn; lost?: boolean }
interface Field {
  base: string;
  flight?: Send;
  handed?: HandIn;
  edit?: string;
  /** Exact spelling still displayed after idle submission, not another unsaved edit. */
  spelling?: string;
  typedAt?: number;
  normalized?: string;
  /** A text on its way in a copy without a usable id; only its words can tell. */
  uncertain?: string;
  restored?: boolean;
  conflict?: boolean;
  older?: boolean;
  storageFailed?: boolean;
  rejection?: string;
}
const busy = (f: Field) => !!(f.handed || f.flight || f.edit !== undefined || f.restored || f.conflict || f.uncertain !== undefined);
const input = (f: Field) => f.edit ?? f.handed?.value ?? f.flight?.value ?? f.base;
function wire(name: TextField, text: string) {
  return name === "description" ? normalizeEscapedLineBreaks(text.trim()) : text.trim();
}

/** One owner per task and document. The views only subscribe, supply the
 * account-bound transport and report keys, departures and explicit choices. */
export class TaskTextOwner {
  private readonly data: Record<TextField, Field>;
  readonly server: Record<TextField, string>;
  private readonly copies: TaskTextCopies;
  private readonly account;
  private transport!: Transport;
  private listeners = new Set<() => void>();
  private revision = 0;
  private arrivals = 0;
  private unsubscribe?: () => void;
  private writingCache = false;
  private checking?: Promise<void>;
  private checkNeeded = false;
  private timer?: ReturnType<typeof setTimeout>;
  private lastKey = 0;
  // A local preview occupies its actual place in the edit and in any
  // submitted snapshot. Only permanent attachment paths may go on the wire.
  private readonly previews = new Map<string, string | null>();
  private uploads = 0;
  /** Why a picture or file did not get in. It says nothing about the words, and goes once the person leaves the page. */
  private uploadError?: string;
  private work?: Promise<void>;
  private parked = false;
  private refused = false;
  /** Of a save the server turned down. The next one takes it over, so a copy of the first still under way is known. */
  private freeId?: string;
  /** The caret is in this field: what stands there stays, and so does its base, until the person leaves it. */
  private entered?: TextField;
  /** After a save or a choice of one's own, a read that began before it can still arrive with the older text. */
  private wrote = false;
  saved = false;
  slow = false;

  constructor(private client: QueryClient, private source: TextOptions,
    key: (owner: string, field: TextField, tab?: string) => string, private end: () => void) {
    this.account = bindAccount(client);
    this.server = { title: source.issue.title, description: source.issue.description ?? "" };
    this.data = { title: { base: this.server.title }, description: { base: this.server.description } };
    this.copies = new TaskTextCopies((field, tab) => key(this.source.owner!, field, tab), this.adopt);
  }

  snapshot = () => this.revision;
  subscribe = (notify: () => void) => {
    this.listeners.add(notify);
    return () => { this.listeners.delete(notify); };
  };
  private publish() {
    this.revision++;
    for (const notify of this.listeners) notify();
    this.retire();
  }
  private attached = 0;
  private retire() {
    if (this.attached || this.work || this.checking || this.changed || this.uploads) return;
    this.stop();
    this.end();
  }
  private stop() {
    clearTimeout(this.timer);
    this.copies.stop();
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    window.removeEventListener("pagehide", this.hide);
    window.removeEventListener("pageshow", this.show);
    document.removeEventListener("visibilitychange", this.idle);
  }
  accepts(owner?: string) {
    return this.account.isCurrentScope() && (this.source.owner === owner ||
      (this.source.owner === undefined && owner !== "signed-out"));
  }
  private current() {
    const owner = this.transport.currentOwner();
    return owner !== "signed-out" && this.accepts(owner);
  }
  // Before the very first session the edit is memory-only. It can follow
  // discovery within its original account generation, never a sign-out.
  private identify() {
    const owner = this.transport.currentOwner();
    if (this.source.owner !== undefined || !owner || !this.current() || !this.account.isCurrentAccount()) return;
    this.source = { ...this.source, owner };
    if (this.allowed()) this.copies.start();
    for (const name of fields) if (busy(this.data[name])) this.persist(name);
  }
  private allowed() {
    const access = this.client.getQueryData<CurrentBoardAccess>(queryKeys.access.currentBoardAccess);
    return this.current() && !this.parked && !this.refused && this.transport.canEdit &&
      (access === undefined || canBoardWriteTask(this.source.issue.companyId, access));
  }
  update(transport: Transport) {
    const before = this.transport?.canEdit;
    this.transport = transport;
    if (before === undefined || before === transport.canEdit) return;
    // Without the right to edit there is no field and no caret, but the words stay. With the right they go on.
    if (!transport.canEdit) return void (this.entered && this.leave(this.entered));
    this.refused = false;
    if (!this.changed) return;
    this.checkNeeded = true;
    this.pump();
  }
  attach() {
    this.attached++;
    if (!this.unsubscribe) {
      this.unsubscribe = this.client.getQueryCache().subscribe(event => {
        if (event.type !== "updated" || this.writingCache) return;
        if (!this.account.isCurrentScope()) {
          this.stop();
          this.end();
          return;
        }
        this.identify();
        const { queryKey: key, state } = event.query;
        if (key[0] !== "issues" || key[1] !== "detail" ||
          (key[2] !== this.source.issue.id && key[2] !== this.source.issue.identifier)) return;
        if (event.action.type === "error") this.checkAccess(state.error);
        if (event.action.type !== "success") return;
        const issue = state.data as TextOptions["issue"] | undefined;
        if (issue?.id === this.source.issue.id) this.observe(issue);
      });
      window.addEventListener("pagehide", this.hide);
      window.addEventListener("pageshow", this.show);
      document.addEventListener("visibilitychange", this.idle);
    }
    this.identify();
    if (this.source.owner && this.allowed()) this.copies.start();
    return () => {
      this.attached--;
      // A view handoff and a React effect replay are not departures.
      queueMicrotask(() => {
        if (this.attached) return;
        if (this.current()) this.leavePage();
        this.retire();
      });
    };
  }
  private checkAccess(error: unknown) {
    if (["forbidden", "not_found"].includes(classifyError(error))) {
      this.refused = true;
      void this.client.invalidateQueries({ queryKey: queryKeys.access.currentBoardAccess });
      this.publish();
    }
  }
  private hide = () => {
    if (this.account.isCurrentAccount() && canBoardWriteTask(this.source.issue.companyId,
      this.client.getQueryData(queryKeys.access.currentBoardAccess))) this.handIn(true, true);
    this.parked = true;
    this.copies.stop();
  };
  private show = (event: PageTransitionEvent) => {
    if (!event.persisted) return;
    this.parked = false;
    if (!this.allowed()) return;
    this.copies.start();
    this.checkNeeded = true;
    this.pump();
  };
  private idle = () => {
    if (!this.lastKey || this.parked) return;
    const remaining = this.lastKey + IDLE_SEND_MS - Date.now();
    clearTimeout(this.timer);
    if (remaining <= 0) this.handIn(false);
    else this.timer = setTimeout(this.idle, remaining);
  };

  private resolveImages(text: string, forStorage = false) {
    for (const [url, src] of this.previews) {
      if (src) text = text.replaceAll(url, src);
      else if (forStorage || src === "") text = text.replaceAll(`![](${url})`, "").replaceAll(url, "");
    }
    return text;
  }
  private pendingImage(text: string) {
    for (const [url, src] of this.previews) if (src === null && text.includes(url)) return true;
    return false;
  }

  upload = async (file: File, handler: (file: File) => Promise<unknown>, preview?: string) => {
    this.uploads++;
    this.uploadError = undefined;
    if (preview) this.previews.set(preview, null);
    this.publish();
    let src = "";
    try {
      const result = await handler(file);
      if (typeof result === "string") src = result;
    } catch (error) {
      this.uploadError = error instanceof Error && error.message ? error.message : "Upload failed. Try the file again.";
    } finally {
      this.uploads--;
      if (preview) {
        this.previews.set(preview, src);
        URL.revokeObjectURL(preview);
      }
      if (preview && this.current()) {
        // Complete only the snapshots that still contain the picture. New
        // keystrokes after Back do not belong to the earlier submission.
        const f = this.data.description;
        if (f.edit !== undefined) f.edit = this.resolveImages(f.edit);
        if (f.spelling !== undefined) f.spelling = this.resolveImages(f.spelling);
        if (f.handed?.value.includes(preview)) f.handed = { value: wire("description", this.resolveImages(f.handed.value)) };
        if (!f.flight && !f.conflict && !f.restored && f.uncertain === undefined) {
          if (f.handed?.value === f.base) delete f.handed;
          if (!f.handed && f.edit === f.base) delete f.edit;
        }
        this.persist("description");
        this.pump();
      }
      this.publish();
    }
  };

  private persist(name: TextField) {
    if (!this.source.owner || !this.current() || this.parked) return;
    const f = this.data[name];
    f.storageFailed = !this.copies.save(name, busy(f) ? {
      version: 1, base: f.base, draft: this.resolveImages(input(f), true), typedAt: f.typedAt,
      rejection: f.edit === undefined ? f.rejection : undefined,
      inFlight: f.flight?.value ?? f.uncertain, saveId: f.flight?.id, sentAt: f.flight?.at,
      submitted: f.handed && this.resolveImages(f.handed.value, true), conflict: f.conflict || f.older,
    } : undefined);
  }
  private adopt = (name: TextField, copy: Copy, older: boolean) => {
    if (!this.allowed() || busy(this.data[name]) || this.entered === name) return false;
    const value = name === "title" && !copy.draft.trim() ? copy.submitted ?? copy.inFlight ?? copy.base : wire(name, copy.draft);
    const handed = { value };
    // A difference that waits for the person is not sent again on its own.
    const flight = copy.saveId && copy.inFlight !== undefined && !older && !copy.conflict ? { id: copy.saveId, value: copy.inFlight,
      at: copy.sentAt ?? 0, handed: copy.inFlight === value ? handed : undefined, lost: true } : undefined;
    this.data[name] = {
      base: copy.base, typedAt: copy.typedAt, handed, restored: true, flight, rejection: copy.rejection,
      uncertain: flight ? undefined : copy.inFlight, older: older || copy.conflict,
    };
    this.persist(name);
    this.checkNeeded = true;
    // Title and text of one save are found together and go again together.
    queueMicrotask(() => this.pump());
    this.publish();
    return true;
  };

  value = (name: TextField) => this.data[name].spelling ?? input(this.data[name]);
  normalized = (name: TextField, text: string) => {
    const f = this.data[name];
    if (!busy(f)) f.normalized = text;
  };
  change = (name: TextField, text: string) => {
    const f = this.data[name];
    if (name === "description") text = this.resolveImages(text);
    if (this.value(name) === text || !this.transport.canEdit) return;
    // Somebody else wrote while the caret stood here. The first key asks what the server has, so the choice shows.
    if (!busy(f) && this.server[name] !== f.base) this.checkNeeded = true;
    delete f.spelling;
    this.lastKey = f.typedAt = Date.now();
    f.edit = text;
    if (!(name === "title" && !text.trim())) {
      if (f.conflict && wire(name, text) === this.server[name]) {
        this.data[name] = { base: this.server[name] };
      } else if (this.entered === name && f.conflict && !f.handed && !f.flight && !f.older &&
        (text === f.normalized || wire(name, text) === wire(name, f.base))) {
        // Nothing of one's own is left. The newer text shows when the person leaves the field.
        this.data[name] = { base: f.base, normalized: f.normalized, spelling: text };
      } else if (!f.flight && !f.conflict && !f.restored && f.uncertain === undefined &&
        (text === f.base || (text !== "" && text === f.normalized))) {
        // Taking back the entire edit before it goes cancels the waiting send.
        delete f.handed;
        delete f.rejection;
        delete f.edit;
      } else if (text === f.handed?.value) delete f.edit; // Handed in already, so nothing new is typed.
    }
    this.persist(name);
    this.transport.dirty(this.changed);
    clearTimeout(this.timer);
    this.timer = setTimeout(this.idle, IDLE_SEND_MS);
    this.publish();
    this.check();
  };
  enter = (name: TextField) => {
    if (this.entered && this.entered !== name) this.leave(this.entered);
    if (this.transport.canEdit) this.entered = name;
  };
  /** True when the field now follows the server, with nothing of the person's own in it. */
  leave = (name: TextField) => {
    if (this.entered !== name) return false;
    this.entered = undefined;
    if (busy(this.data[name])) return false;
    if (this.server[name] !== this.data[name].base) this.data[name] = { base: this.server[name] };
    this.publish();
    this.copies.scan();
    return true;
  };
  private handIn(leaving: boolean, closing = false) {
    clearTimeout(this.timer);
    this.lastKey = 0;
    for (const name of fields) {
      const f = this.data[name];
      if (leaving) delete f.spelling;
      if (f.edit === undefined) continue;
      if (name !== "title" || f.edit.trim()) {
        if (!leaving) f.spelling = f.edit;
        const value = wire(name, f.edit);
        if (f.handed?.value !== value) delete f.rejection;
        if (value === f.base && !f.flight && f.uncertain === undefined && !f.conflict && !f.restored) {
          delete f.handed;
        } else if (f.handed?.value !== value) f.handed = { value };
      }
      if (leaving && f.conflict && !f.handed && name === "title" && !f.edit.trim()) {
        // Somebody else can have written the same title meanwhile. Then nothing is left to choose.
        if (f.base === this.server[name]) delete f.conflict;
        else f.handed = { value: f.base };
      }
      if (leaving || name !== "title" || f.edit.trim()) delete f.edit;
      if (leaving && !f.handed && !f.flight && !f.restored && f.uncertain === undefined) {
        this.data[name] = { base: this.server[name] };
      }
      this.persist(name);
    }
    this.pump(closing);
    this.publish();
  }
  leavePage = () => {
    this.refused = false; // Asked once more with each hand-in.
    this.handIn(true);
    if (this.entered) this.leave(this.entered);
    if (this.uploadError === undefined) return;
    this.uploadError = undefined;
    this.publish();
  };
  cancelTitle = () => {
    delete this.data.title.edit;
    this.persist("title");
    this.publish();
  };

  private cache(name: TextField, value: string) {
    const update = startConfirmedIssueTextRead(this.client, this.source.issue, name);
    this.writingCache = true;
    try { update(value); } finally { this.writingCache = false; }
  }

  // Passive arrivals can paint an untouched field, but cannot accept or
  // reject an edit. Count even a return to the same text during a read.
  observe(issue: Snapshot) {
    this.arrivals++;
    let repaint = false;
    for (const name of fields) {
      if (name === "description" && issue.description === undefined) continue;
      const value = issue[name] ?? "";
      const f = this.data[name];
      if (busy(f)) {
        if (value !== this.server[name] || f.conflict) this.checkNeeded = true;
      } else if (value !== this.server[name] && this.wrote) {
        this.checkNeeded = true;
      } else if (value !== this.server[name]) {
        this.server[name] = value;
        if (this.entered !== name) this.data[name] = { base: value };
        repaint = true;
      }
    }
    if (repaint) this.publish();
    this.check();
  }
  private check() {
    // A text whose base came back goes out again; it was handed in.
    if (this.checkNeeded && this.allowed()) void this.refresh().then(() => this.pump(), error => this.checkAccess(error));
  }

  private apply(name: TextField, current: string) {
    const f = this.data[name];
    this.server[name] = current;
    if (f.flight?.lost) return; // Its answer comes first.
    if (f.restored || f.uncertain !== undefined) {
      if (f.uncertain === current) f.base = current;
      delete f.uncertain;
      delete f.restored;
    }
    const blank = name === "title" && f.edit !== undefined && !f.edit.trim();
    if (!f.flight && f.handed?.value === current) {
      f.base = current;
      delete f.handed;
      delete f.older;
    }
    if (!busy(f) || (!f.flight && !f.handed && f.edit === undefined)) {
      const spelling = f.spelling !== undefined && wire(name, f.spelling) === current ? f.spelling : undefined;
      if (this.entered !== name) this.data[name] = { base: current, spelling };
      else this.data[name] = { base: f.base, spelling: f.spelling, normalized: f.normalized };
    } else if (!blank || !f.conflict) {
      const same = !blank && wire(name, input(f)) === current;
      f.conflict = !same && (f.older || (current !== f.base && current !== f.flight?.value));
      if (same && !f.flight && !f.handed) this.data[name] = { base: current, spelling: f.edit };
    }
    this.persist(name);
    this.cache(name, current);
  }
  private refresh(): Promise<void> {
    if (this.checking) return this.checking;
    const read = async () => {
      let crossed = 0;
      while (this.allowed() && this.checkNeeded) {
        if (crossed) await new Promise(resolve => setTimeout(resolve, resendDelayFor(crossed - 1)));
        if (!this.allowed()) return;
        const before = this.arrivals;
        const current = await issuesApi.getCore(this.source.issue.id, { cache: "no-store", fresh: true });
        if (!this.allowed()) return;
        if (this.arrivals !== before) { crossed++; continue; }
        this.arrivals++;
        this.checkNeeded = false;
        for (const name of fields) this.apply(name, current[name] ?? "");
        this.publish();
      }
    };
    this.checking = read().finally(() => { this.checking = undefined; this.retire(); });
    return this.checking;
  }

  private eligible(name: TextField) {
    const f = this.data[name];
    return f.handed && !f.rejection && !f.flight && !f.conflict && !f.restored && f.uncertain === undefined &&
      !this.pendingImage(f.handed.value);
  }
  private pump(closing = false) {
    if (!this.allowed() || this.work) return;
    if (this.checkNeeded || fields.some(name => this.eligible(name) || this.data[name].flight?.lost)) this.transport.enqueue(closing);
    else if (!this.changed) this.transport.dirty(false);
  }
  /** The save whose answer never came. Nothing else of its field goes before it is settled. */
  private lostSend() {
    for (const name of fields) {
      const f = this.data[name];
      if (!f.flight?.lost) continue;
      if (Date.now() - f.flight.at < REPEAT_KNOWN_MS) return f.flight.id;
      delete f.flight;
      f.restored = f.older = this.checkNeeded = true;
      this.persist(name);
    }
  }
  private async send(closing: boolean) {
    if (!this.source.owner) {
      await this.account.whenAccountReady();
      this.identify();
      if (!this.source.owner) return;
    }
    let refusals = 0;
    while (this.allowed()) {
      // Asked again after each read: meanwhile this page can have taken over the save of a tab that is gone.
      while (!closing && this.allowed() && !this.lostSend() && this.checkNeeded) await this.refresh();
      if (!this.allowed()) return;
      const repeat = this.lostSend();
      const id = repeat ?? this.freeId ?? createUuid();
      const body: Record<string, string> = { textSaveId: id };
      const sent = new Map<TextField, Send>();
      for (const name of fields) {
        const f = this.data[name];
        const flight = repeat ? f.flight : { id, value: f.handed?.value ?? "", handed: f.handed, at: Date.now() };
        if (!flight || (repeat ? flight.id !== id : !this.eligible(name))) continue;
        body[name] = flight.value;
        body[expected[name]] = f.base;
        if (closing && new Blob([JSON.stringify(body)]).size > CLOSING_TAB_BODY_LIMIT) {
          delete body[name];
          delete body[expected[name]];
          continue;
        }
        f.flight = flight;
        sent.set(name, flight);
        this.persist(name);
      }
      if (!sent.size) return;
      if (id === this.freeId) this.freeId = undefined;
      this.wrote = true;
      const before = this.arrivals;
      const result = await this.transport.save(body, closing).catch(async error => {
        const kind = classifyError(error);
        this.checkAccess(error);
        for (const [name, flight] of sent) {
          const f = this.data[name];
          if (f.flight !== flight) continue;
          // An interruption, even of a repeat, says nothing about an earlier delivery.
          if (kind !== "conflict" && kind !== "invalid") flight.lost = true;
          else {
            delete f.flight;
            if (kind === "conflict") {
              f.restored = true;
              if (errorCodes(error).includes("text_save_id_reused")) f.older = true;
            } else if (f.handed === flight.handed) f.rejection = describeError(error).body;
          }
          this.persist(name);
        }
        this.arrivals++;
        this.checkNeeded = true;
        if (kind === "conflict" && !errorCodes(error).includes("text_save_id_reused")) this.freeId = id;
        if (repeat && !closing && sent.size === 1 && (kind === "transient" || kind === "unknown")) {
          const [name, flight] = sent.entries().next().value!;
          const field = this.data[name];
          if (field.flight === flight && field.handed && field.handed.value !== flight.value) {
            // If the first delivery landed, keep seeking its receipt. In
            // particular, a lost repeat after a crash cannot tell us it didn't.
            await this.refresh();
            const next = field.handed;
            if (this.allowed() && this.data[name] === field && field.flight === flight &&
              this.server[name] === field.base && field.base !== flight.value &&
              next && next.value !== flight.value && !this.pendingImage(next.value)) {
              // A repeatedly broken send can be superseded only in its own
              // slot. If it arrives first, the server refuses the correction
              // and we show the choice. No other field borrows this ID.
              field.flight = { id, value: next.value, at: flight.at, handed: next, lost: true };
              this.persist(name);
              return null;
            }
          }
        }
        if (kind !== "conflict" || ++refusals > MAX_ONLINE_RESENDS) throw error;
        return null;
      });
      // Refused again and again: the read that follows shows the choice, or the base is back and the save may go. Not in a rush.
      if (refusals > 1 && !result) await new Promise(resolve => setTimeout(resolve, resendDelayFor(refusals - 2)));
      if (!this.current()) return;
      if (result) {
        const crossed = before !== this.arrivals++;
        for (const [name, flight] of sent) {
          const f = this.data[name];
          if (f.flight !== flight) continue;
          const current = result[name] ?? "";
          const replaced = f.base;
          delete f.flight;
          if (f.handed === flight.handed) delete f.handed;
          // A repeat can answer with a later text of somebody else: only what this save wrote is its base.
          f.base = result.textSaveRepeated ? flight.value : current;
          delete f.normalized;
          if (crossed) {
            // The next read decides. Until then the last text known is this one, unless somebody else's came meanwhile.
            if (this.server[name] === replaced) this.server[name] = current;
            this.checkNeeded = true;
            this.persist(name);
          } else this.apply(name, current);
          this.saved = true;
        }
      }
      this.publish();
      if (closing) return;
    }
  }
  run = (closing: boolean) => {
    if (this.work) return this.work;
    this.slow = false;
    const timer = setTimeout(() => { this.slow = true; this.publish(); }, SLOW_SEND_MS);
    this.work = this.send(closing).catch(error => { this.checkAccess(error); throw error; }).finally(() => {
      clearTimeout(timer);
      this.work = undefined;
      this.publish();
    });
    this.publish();
    return this.work;
  };
  private choose(names: TextField[], shown: Record<TextField, string>, overwrite: boolean) {
    this.wrote = true;
    for (const name of names) {
      const f = this.data[name];
      if (!f.conflict || shown[name] !== this.server[name]) continue;
      const value = wire(name, input(f));
      if (overwrite && name === "title" && !value) continue;
      this.data[name] = { base: shown[name], typedAt: f.typedAt,
        handed: overwrite && value !== shown[name] ? { value } : undefined };
      this.persist(name);
    }
    this.arrivals++;
    this.pump();
    this.publish();
  }
  get changed() { return fields.some(name => busy(this.data[name])); }
  view() {
    const conflicts = fields.filter(name => this.data[name].conflict);
    const server = { ...this.server };
    const reason = fields.map(name => this.data[name].rejection).find(Boolean);
    return {
      upload: this.upload, previews: this.previews, uploading: this.uploads > 0, uploadError: this.uploadError, reason,
      value: this.value, normalized: this.normalized, change: this.change, server, conflicts,
      leavePage: this.leavePage, cancelTitle: this.cancelTitle, enter: this.enter, leave: this.leave,
      reload: () => this.choose(conflicts, server, false),
      overwrite: () => this.choose(conflicts, server, true),
      busy: !!this.work,
      failed: !!reason || this.refused || fields.some(name => this.data[name].storageFailed),
      unsent: fields.some(name => {
        const f = this.data[name];
        return busy(f) && (!f.flight || f.flight.lost || this.slow || f.flight.handed !== f.handed || f.edit !== undefined);
      }),
    };
  }
}
