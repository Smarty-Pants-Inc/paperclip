/**
 * The frame around a document: its bar, the panel for comments, history and
 * people, and an older version in the document's place. Where the document
 * stands on the screen is the app's business (SmartDocument.tsx).
 */
import { effect, type EditorElement, html, nothing, type ReadonlySignal, render, repeat, signal, type Store, type TemplateResult } from "smarts-editor";

import type { Comments } from "./comments";
import { finishEditor } from "./editor";
import { icon } from "./icons";
import { hue, isAgent, nameOf } from "./people";
import type { May, Person, Version } from "./smarts-api";

export type Here = Person & { me: boolean };
export type SaveState = "saved" | "saving" | "offline" | "full" | "partly" | "reading";
/** What is left of words that can't be put back, to read and copy. Or how to have the browser read them again. */
export type Help = { left: string } | { again: () => Promise<void> };
/** `side`: beside the conversation. `full`: on the whole screen. */
export type View = "side" | "full";
type Panel = "comments" | "history" | "people" | null;

/** What the frame asks of the app around it. */
export type Around = {
  /** One step out: from the whole screen to the panel, or back to the conversation. */
  onView: (view: View) => void;
  onClose: () => void;
  onTitle?: (title: string) => void;
  onEnded?: () => void;
};

export type Page = {
  user: Person;
  editor: EditorElement;
  comments: Comments;
  people$: ReadonlySignal<Here[]>;
  save$: ReadonlySignal<SaveState>;
  /** Where somebody's words are while they aren't saved. */
  unsaved$: ReadonlySignal<string | null>;
  help$: ReadonlySignal<Help | null>;
  may$: ReadonlySignal<May>;
  title$: ReadonlySignal<string>;
  history: () => Promise<Version[]>;
  openVersion: (seq: string) => Promise<{ store: Store; editor: EditorElement }>;
  /** False if it wasn't wanted any more once it could be done. */
  restore: (old: Store, still: () => boolean) => Promise<boolean>;
};

const avatar = (p: Person) =>
  html`<span class="avatar" data-agent=${isAgent(p.id) || nothing} style="--sm-hue:${isAgent(p.id) ? "var(--sm-agent)" : hue(p.id)}" title=${p.name}>${nameOf(p).trim().slice(0, 1).toUpperCase() || "?"}</span>`;
const who = (p: Person) => html`${nameOf(p)}${isAgent(p.id) ? html`<span class="badge">Agent</span>` : nothing}`;

function ago(at: number | string): string {
  const d = new Date(at);
  const s = (Date.now() - d.getTime()) / 1000;
  if (s < 60) return "Just now";
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  const time = d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
  if (d.toDateString() === new Date().toDateString()) return `Today, ${time}`;
  return `${d.toLocaleDateString([], { month: "short", day: "numeric" })}, ${time}`;
}

const narrow = matchMedia("(max-width: 767px)");
const SAVE_WORDS: Record<SaveState, string> = { saved: "Saved", saving: "Saving…", offline: "Offline", full: "Not saved", partly: "Not all saved", reading: "Read only" };

/** What the editor opens over the page: menus, toolbars with a field, a cell being edited. Escape is theirs first. */
const OPEN_IN_EDITOR = [
  "affine-slash-menu", "affine-menu", ".affine-menu", "affine-linked-doc-popover", "affine-mobile-linked-doc-menu", "editor-menu-content[data-show]", "affine-filterable-list",
  "embed-card-create-modal", "embed-card-edit-modal", "link-popup", "reference-popup", "affine-ai-panel-widget[data-state]", "blocksuite-overlay",
  "[data-editing='true']", "affine-image-fullscreen", "latex-editor-menu",
].join(",");
const shows = (el: Element) => el.getClientRects().length > 0 || (el.shadowRoot?.childElementCount ?? 0) > 0;

export class Shell {
  private readonly view$ = signal<View>("side");
  private readonly panel$ = signal<Panel>(null);
  private readonly menu$ = signal(false);
  private readonly scrolled$ = signal(false);
  private readonly versions$ = signal<Version[] | null>(null);
  private readonly old$ = signal<{ version: Version; store: Store; editor: EditorElement } | null>(null);
  private readonly restoring$ = signal(false);
  private readonly note$ = signal("");
  private over: ReturnType<typeof setTimeout> | undefined;
  private readonly offs: (() => void)[] = [];
  private readonly gone = new AbortController();
  private page: Page | null = null;

  constructor(private readonly root: HTMLElement, private readonly around: Around, view: View) {
    this.view$.value = view;
    this.offs.push(this.view$.subscribe(now => (root.dataset.view = now)));
  }

  private fresh() {
    const el = document.createElement("div");
    el.className = "doc";
    this.root.replaceChildren(el);
    return el;
  }

  private leave(clear: boolean) {
    for (const off of this.offs.splice(0)) off();
    this.gone.abort();
    if (clear) this.root.replaceChildren();
  }

  /** The document is over for this person: its words go from the screen, and the reason stands there. */
  stop(title: string, body: string, again?: () => void) { this.notice(title, body, false, again); }
  /** The document isn't there yet. Shown only if that takes a moment (smarts.css), so that nothing flashes by. */
  wait(title: string, body: string) { this.notice(title, body, true); }

  private notice(title: string, body: string, late: boolean, again?: () => void) {
    this.leave(false);
    const back = this.view$.peek() === "full" || narrow.matches;
    render(html`<section class="notice" ?data-late=${late} role="status"><h1>${title}</h1><p>${body}</p>
      <p>${again ? html`<button class="primary" @click=${again}>Try again</button>` : nothing}<button class="quiet" @click=${() => this.around.onClose()}>${back ? "Back" : "Close"}</button></p></section>`, this.fresh());
  }

  close() { this.leave(true); }

  /** The app has moved the document. The same live editor goes along; nothing reloads. */
  setView(view: View) {
    this.menu$.value = false;
    this.view$.value = view;
  }

  private show(panel: Panel) {
    this.menu$.value = false;
    this.panel$.value = panel;
    if (panel !== "comments") this.page?.comments.dropEmpty();
    if (panel === "history") {
      this.versions$.value = null;
      this.page?.history().then(list => (this.versions$.value = list), (err: Error) => { this.panel$.value = null; this.say(err.message); });
    }
  }
  private toggle(panel: Panel) { this.show(this.panel$.peek() === panel ? null : panel); }

  private async look(v: Version | null) {
    if (!v) return void (this.old$.value = null);
    try {
      this.old$.value = { version: v, ...(await this.page!.openVersion(v.seq)) };
      // Where the list would cover the old version and its buttons, it makes room.
      if (this.root.clientWidth < 700) this.panel$.value = null;
    } catch (err) {
      this.say((err as Error).message);
    }
  }
  private async restore(old: { store: Store }) {
    if (this.restoring$.peek()) return; // twice would be there twice
    this.restoring$.value = true;
    try {
      if (!(await this.page!.restore(old.store, () => this.old$.peek() === old))) return;
      this.old$.value = null;
      this.say("Restored. The version before it is still in the history.");
    } catch (err) {
      this.say((err as Error).message, 6_000);
    } finally {
      this.restoring$.value = false;
    }
  }
  say(text: string, ms = 3_500) {
    this.note$.value = text;
    clearTimeout(this.over);
    this.over = setTimeout(() => this.unsay(text), ms);
  }
  unsay(text: string) { if (this.note$.peek() === text) this.note$.value = ""; }

  /**
   * Escape closes what is open, one thing at a time, and then the whole screen, also while somebody types. It is
   * looked at before the editor hears of it, because the editor closes its menus on the same key.
   */
  private readonly escape = (ev: KeyboardEvent) => {
    if (ev.key !== "Escape" || ev.isComposing || ev.keyCode === 229) return; // a word being composed is not finished yet
    if (ev.defaultPrevented || document.querySelector("[role=dialog][data-state=open], [role=alertdialog][data-state=open]")) return; // the app's own
    const mine = () => { ev.preventDefault(); ev.stopImmediatePropagation(); };
    const here = this.root.contains(ev.target as Node) || ev.target === document.body;
    if (!here && this.view$.peek() !== "full") return;
    if (this.menu$.peek()) return mine(), void (this.menu$.value = false);
    if ([...document.querySelectorAll(OPEN_IN_EDITOR)].some(shows)) return;
    if (this.panel$.peek()) return mine(), this.show(null);
    if (this.old$.peek()) return mine(), void (this.old$.value = null);
    if (this.view$.peek() === "full") return mine(), narrow.matches ? this.around.onClose() : this.around.onView("side");
  };

  async open(page: Page) {
    this.page = page;
    const { signal: gone } = this.gone;
    addEventListener("keydown", this.escape, { capture: true, signal: gone });
    addEventListener("pointerdown", ev => {
      if (this.menu$.peek() && !(ev.target as Element).closest(".smarts .menu, .smarts .menu-button")) this.menu$.value = false;
    }, { capture: true, signal: gone });
    page.comments.onShow = () => (this.panel$.value = "comments");
    page.comments.onNoWords = () => this.say("A comment goes on words in a line or in code. Pictures and tables can’t have one yet.");

    const el = this.fresh();
    this.offs.push(
      effect(() => void render(this.frame(), el)),
      effect(() => void (this.root.dataset.panel = this.panel$.value ?? "")),
      effect(() => this.around.onTitle?.(page.title$.value)),
    );
    // The live editor and an old version share one place; the live one stays alive behind it.
    const live = el.querySelector<HTMLElement>(".live")!;
    const past = el.querySelector<HTMLElement>(".past")!;
    live.append(page.editor);
    this.offs.push(effect(() => past.replaceChildren(...(this.old$.value ? [this.old$.value.editor] : []))));
    await page.editor.updateComplete;
    requestAnimationFrame(() => { if (!gone.aborted) this.offs.push(finishEditor(page.editor)); });
    live.addEventListener("scroll", ev => {
      const at = ev.target as HTMLElement; // tables scroll too, sideways: only the page counts
      if (at.classList.contains("affine-page-viewport")) this.scrolled$.value = at.scrollTop > 56;
    }, { capture: true, passive: true });
    this.offs.push(effect(() => {
      const id = page.comments.active$.value;
      if (this.panel$.value !== "comments" || !id) return;
      // Only for a comment just started. Whoever presses words that have one may mean to write there.
      if (page.comments.threads$.peek().find(t => t.id === id)?.comments.length) return;
      requestAnimationFrame(() => el.querySelector<HTMLElement>(`.thread[data-id="${CSS.escape(id)}"] textarea`)?.focus());
    }));
    return live;
  }

  private frame(): TemplateResult {
    const { title$, people$, save$, unsaved$, may$, comments } = this.page!;
    const full = this.view$.value === "full";
    const old = this.old$.value;
    const people = people$.value;
    const may = may$.value;
    const count = comments.open$.value.length;
    const save = save$.value;
    const why = unsaved$.value ?? (save === "reading" ? may.why?.say : undefined);
    return html`
        <header class="bar docbar" data-scrolled=${this.scrolled$.value || !!old}>
          <div class="left">
            <button class="ib phone" aria-label="Back" @click=${() => this.around.onClose()}>${icon.back}</button>
            <button class="ib desk" data-testid="smart-full" aria-label=${full ? "Leave full screen" : "Full screen"} title=${full ? "Leave full screen" : "Full screen"}
              @click=${() => this.around.onView(full ? "side" : "full")}>${full ? icon.shrink : icon.expand}</button>
          </div>
          <div class="mid"><span>${title$.value || "Untitled"}</span></div>
          <div class="right">
            ${why
              ? html`<button class="save" data-testid="smart-save" data-state=${save} title=${why} @click=${() => this.say(why, this.page!.help$.value ? 60_000 : 8_000)}>${SAVE_WORDS[save]}</button>`
              : html`<span class="save" data-testid="smart-save" data-state=${save} role="status">${SAVE_WORDS[save]}</span>`}
            <button class="people" data-testid="smart-people" title="People here" aria-label="People here now: ${people.map(p => p.name).join(", ")}" @click=${() => this.toggle("people")}>${repeat(people.slice(0, 4), p => p.id, avatar)}${people.length > 4 ? html`<span class="avatar more">+${people.length - 4}</span>` : nothing}</button>
            <button class="ib" data-testid="smart-comments" aria-label="Comments" title="Comments" aria-pressed=${this.panel$.value === "comments"} @click=${() => this.toggle("comments")}>${icon.comment}${count ? html`<i>${count}</i>` : nothing}</button>
            <button class="ib desk" data-testid="smart-history" aria-label="History" title="History" aria-pressed=${this.panel$.value === "history"} @click=${() => this.toggle("history")}>${icon.history}</button>
            <button class="ib menu-button" data-testid="smart-more" aria-label="More" aria-expanded=${this.menu$.value} @click=${() => (this.menu$.value = !this.menu$.value)}>${icon.more}</button>
            <button class="ib desk" aria-label="Close the document" title="Close" ?hidden=${full} @click=${() => this.around.onClose()}>${icon.close}</button>
          </div>
          ${this.menu$.value ? this.menu() : nothing}
        </header>
        ${old ? html`<div class="oldbar" role="status">
          <span><b>${ago(old.version.to)}</b> ${old.version.people.map(nameOf).join(", ")}</span>
          <button class="quiet" @click=${() => this.look(null)}>Back to now</button>
          ${may.write ? html`<button class="primary" data-testid="smart-restore" ?disabled=${this.restoring$.value} @click=${() => this.restore(old)}>Restore</button>` : nothing}
        </div>` : nothing}
        <div class="stage"><div class="live" ?hidden=${!!old}></div><div class="past" ?hidden=${!old}></div></div>
        ${this.panel$.value ? this.panel() : nothing}
        ${this.note$.value ? html`<div class="toast" role="status"><p>${this.note$.value}</p>${this.note$.value === unsaved$.value ? this.help() : nothing}</div>` : nothing}`;
  }

  private help() {
    const help = this.page!.help$.value;
    if (!help) return nothing;
    if ("again" in help) {
      const told = this.note$.peek();
      const again = () => { this.unsay(told); void help.again().then(() => { if (this.page?.unsaved$.peek() === told) this.say(told, 60_000); }); };
      return html`<button data-testid="smart-read-again" @click=${again}>Try again</button>`;
    }
    // Without a copy from the browser, all of it is selected, for the keyboard or a finger.
    const copy = (event: Event) => {
      const all = (event.currentTarget as HTMLElement).previousElementSibling!;
      void Promise.resolve().then(() => navigator.clipboard.writeText(help.left)).then(() => this.say("Copied."), () => getSelection()?.selectAllChildren(all));
    };
    return html`<pre data-testid="smart-left" tabindex="0">${help.left}</pre><button data-testid="smart-copy-left" @click=${copy}>Copy all of it</button>`;
  }

  private menu() {
    const item = (label: string, on: () => void, mark: unknown) => html`<button role="menuitem" @click=${on}>${mark}<span>${label}</span></button>`;
    return html`<div class="menu" role="menu">
      ${item("People here", () => this.show("people"), icon.people)}
      ${item("History", () => this.show("history"), icon.history)}
    </div>`;
  }

  private panel() {
    const which = this.panel$.value!;
    const title = { comments: "Comments", history: "History", people: "People here" }[which];
    return html`<div class="shade" @click=${() => this.show(null)}></div>
      <aside class="panel" aria-label=${title}>
        <header><h2>${title}</h2><button class="ib" aria-label="Close" @click=${() => this.show(null)}>${icon.close}</button></header>
        <div class="panel-body">${which === "comments" ? this.commentList() : which === "history" ? this.versionList() : this.peopleList()}</div>
      </aside>`;
  }

  /** Sends what is in the field. It stays there until it is saved, and if it isn't, this says why. */
  private async send(id: string, field: HTMLTextAreaElement) {
    const text = field.value.trim();
    if (!text || field.readOnly) return;
    field.readOnly = true;
    try {
      await this.page!.comments.send(id, text);
      field.value = "";
      field.style.height = "";
    } catch (err) {
      this.say((err as Error).message, 8_000);
    } finally {
      field.readOnly = false;
    }
  }

  private commentList() {
    const { comments: c, may$ } = this.page!;
    const { write, why } = may$.value;
    // A lock keeps the text as it is, not the talk about it.
    const talks = write || why?.code === "locked";
    const agent = c.asks$.value;
    const list = c.threads$.value;
    if (!list.length) return html`<p class="empty">${write ? "Select some words and choose the comment button to start a comment." : "No comments yet."}</p>`;
    const tell = (what: Promise<void>) => what.catch((err: Error) => this.say(err.message, 8_000));
    const about = { writing: null, placed: null, waiting: `${agent ?? "An agent"} can read this once the words it’s about are finished.`, gone: "These words are no longer in the document.", dropped: "These words were deleted before they were finished, so no agent reads this." };
    return repeat(list, t => t.id, t => html`
      <article class="thread" data-id=${t.id} data-active=${c.active$.value === t.id} data-state=${t.state} @click=${() => { if (c.active$.value !== t.id) c.highlightComment(t.id); }}>
        ${t.quote ? html`<p class="quoted"><mark>${t.quote.length > 160 ? `${t.quote.slice(0, 160)}…` : t.quote}</mark></p>` : nothing}
        ${about[t.state] ? html`<p class="state" role="note">${about[t.state]}</p>` : nothing}
        ${repeat(t.comments, r => r.id, r => html`<div class="reply">${avatar(r.by)}<div><b>${who(r.by)}</b><time>${ago(r.at)}</time><p>${r.text}</p>
          ${r.asked ? html`<span class="asked" data-testid="smart-asked">${icon.question} Asked</span>`
            : talks && agent && t.state !== "dropped" && !isAgent(r.by.id) && r === t.comments.at(-1) ? html`<button class="quiet ask" data-testid="smart-ask" @click=${(ev: Event) => { ev.stopPropagation(); void tell(c.ask(t.id, r.id)); }}>${icon.question} Ask ${agent}</button>` : nothing}
        </div></div>`)}
        ${(t.state === "writing" ? write : talks) ? html`<form @submit=${(ev: SubmitEvent) => { ev.preventDefault(); void this.send(t.id, (ev.target as HTMLFormElement).elements[0] as HTMLTextAreaElement); }}>
          <textarea rows="1" data-testid="smart-comment-text" placeholder=${t.comments.length ? "Reply" : "Add a comment"} aria-label=${t.comments.length ? "Reply" : "Add a comment"}
            @input=${(ev: Event) => { const b = ev.target as HTMLTextAreaElement; b.style.height = "auto"; b.style.height = `${b.scrollHeight}px`; }}
            @keydown=${(ev: KeyboardEvent) => { if (ev.key === "Enter" && !ev.shiftKey && !ev.isComposing) { ev.preventDefault(); void this.send(t.id, ev.target as HTMLTextAreaElement); } }}></textarea>
          <button class="send" aria-label="Send">${icon.send}</button>
        </form>` : nothing}
        ${talks && t.comments.length ? html`<button class="quiet done" @click=${(ev: Event) => { ev.stopPropagation(); void tell(c.resolveComment(t.id)); }}>${icon.check} Resolve</button>` : nothing}
      </article>`);
  }

  private versionList() {
    const list = this.versions$.value;
    if (!list) return html`<p class="empty">Loading…</p>`;
    const current = this.old$.value?.version.seq;
    return list.map((v, n) => html`<button class="version" aria-current=${current ? current === v.seq : n === 0} @click=${() => this.look(n === 0 ? null : v)}>
      <span><b>${n === 0 ? 'Now' : ago(v.to)}</b><small>${v.people.map(p => (isAgent(p.id) ? `${nameOf(p)} (agent)` : p.name)).join(', ')} · ${v.edits} ${v.edits === 1 ? 'edit' : 'edits'}</small></span>
      <span class="people">${v.people.slice(0, 3).map(avatar)}</span></button>`);
  }

  private peopleList() {
    return this.page!.people$.value.map(p => html`<div class="person">${avatar(p)}<span><b>${who(p)}</b><small>${p.me ? "You" : "Here now"}</small></span></div>`);
  }
}
