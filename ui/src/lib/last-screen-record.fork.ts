/**
 * Ours. A chat's last screen, saved in this browser as plain data so that its text can stand there while the chat is
 * still loading (`last-screen-early.fork.ts` draws it, `last-screen.fork.ts` saves it). It is shown only after the server has
 * confirmed, on this opening, the six facts of `ChatFacts`. Any other answer, or none, deletes it.
 *
 * Imported by an inline script: keep this file free of the app.
 */
import { normalizeAgentUrlKey } from "@paperclipai/shared/agent-url-key";
import { BROWSER_DATA_OWNER_KEY, QUERY_CACHE_CLEARED } from "./browser-data-keys.fork";
import type { EarlyLastScreen } from "./last-screen-early.fork";

const PREFIX = "paperclip:last-screen:v1:";
/** Written by the click on "Sign out", before the server has answered. */
const ENDED_KEY = "paperclip:last-screen-ended";
/** The chats that were refused last, by the name that was refused (`LastScreen.names`), each with a number of its own. A yes from before that no longer counts, in any tab. */
const REFUSED_KEY = "paperclip:last-screen-refused";
const MAX_REFUSED = 50;
/** The person's companies, behind the time of writing as a number of its own. When they change or this entry goes, no yes and no saved screen from before counts, and without it none stands. */
const COMPANIES_KEY = "paperclip:last-screen-companies";
/** Ten minutes short of 24 hours, because an open tab looks every five minutes. */
const MAX_AGE_MS = (24 * 60 - 10) * 60_000;
const MAX_SCREENS = 10;
export const MAX_SCREEN_LENGTH = 48 * 1024;
/** From the question to the drawing. An answer that is older by then is none. */
export const ANSWER_LIFE_MS = 10_000;

/** The server's word on who is asking, about which chat, and under which sign-in. */
export interface ChatFacts { userId: string; companyId: string; agentId: string; conversationId: string; mayRead: true; signIn: string }

/** Left, top, width and height, in pixels from the corner of the thread. */
export type Rect = [number, number, number, number];
/** Values of `TEXT_LOOK`; an empty one is the page's own. */
export type TextLook = string[];
export const TEXT_LOOK = ["textDecorationLine", "textUnderlineOffset", "textDecorationThickness", "color", "fontFamily", "fontSize",
  "fontWeight", "fontStyle", "fontVariantNumeric", "fontFeatureSettings", "letterSpacing", "textTransform"] as const;
export const BOX_LOOK = ["backgroundColor", "borderRadius", "borderWidth", "borderColor", "borderStyle", "boxShadow"] as const;

export interface LastScreen {
  facts: ChatFacts;
  /** All that this chat can be refused as: its id, and both of its addresses (its agent's id and name) as `lastScreenKey`. */
  names: string[];
  /** The window's width and height, and its theme. */
  window: [number, number, string];
  thread: Rect;
  /** The top of the message box. Nothing is drawn from here down. */
  floor: number;
  ground: string;
  /** Where the thread's rows stood, from the first in view to the last. */
  rows: [id: string, top: number, height: number][];
  looks: TextLook[];
  /** The places that cut off what stands in them: first the messages', then for example a question card. One that hangs keeps its distance to the bottom. */
  frames: [...Rect, hangs: boolean][];
  boxes: { in: number; at: Rect; look: string[] }[];
  lines: { in: number; at: Rect; look: number; text: string; time?: string; mark?: [type: string, value: number]; dots?: true }[];
}

function storage(): Storage | null {
  try { return window.localStorage; } catch { return null; }
}

/** The account this browser's data belongs to. Null: nobody has signed in here, or the operator of a local board, who has no sign-in. */
export function browserDataOwner(): string | null {
  const owner = storage()?.getItem(BROWSER_DATA_OWNER_KEY);
  return owner && owner !== "signed-out" && owner !== "local-board" ? owner : null;
}

/** Changes with every sign-out and every other person's sign-in in this browser, whichever tab it happens in. */
export const signInMark = () => JSON.stringify([BROWSER_DATA_OWNER_KEY, QUERY_CACHE_CLEARED, ENDED_KEY].map(key => storage()?.getItem(key) ?? null));

/** `oldest`: of a full note. A name that isn't in it any more may have been refused as late as that. */
interface Refusals { chats: Record<string, number>; oldest: string; companies: string | null }
function refusals(): Refusals {
  let chats = {};
  try { chats = Object(JSON.parse(storage()?.getItem(REFUSED_KEY) ?? "{}")); } catch { /* None that can be read. */ }
  return { chats, oldest: Object.keys(chats).at(-MAX_REFUSED) ?? "", companies: storage()?.getItem(COMPANIES_KEY) ?? null };
}
/** Another tab has written what ends a yes. */
export const endsYes = ({ key }: StorageEvent) => key === REFUSED_KEY || key === COMPANIES_KEY || key === ENDED_KEY;

/** One chat address has one saved screen, however it is written: the server reads a name the same way. Null: not a chat's own page. */
export function lastScreenKey(pathname: string): string | null {
  const [, ...parts] = /^\/([^/]+)\/chats\/([^/]+)\/?$/.exec(pathname) ?? [];
  try {
    const [company, agent] = parts.map(part => normalizeAgentUrlKey(decodeURIComponent(part)));
    return company && agent ? `${PREFIX}/${company}/chats/${agent}` : null;
  } catch { return null; }
}

export const windowTheme = () => {
  const { classList, dataset } = document.documentElement;
  return [classList.contains("dark"), "uiRefresh" in dataset, dataset.uiTheme].join();
};

/** Null: there is none that may be used. It is too old or too large, or this build can't read it. */
export function readLastScreen(key: string): { raw: string; at: number; screen: LastScreen } | null {
  const raw = storage()?.getItem(key);
  if (!raw || raw.length > MAX_SCREEN_LENGTH + 20) return null;
  const at = parseInt(raw, 10), age = Date.now() - at;
  if (!(age >= 0 && age < MAX_AGE_MS)) return null;
  try {
    const screen = JSON.parse(raw.slice(raw.indexOf("\n") + 1));
    return screen?.facts ? { raw, at, screen } : null;
  } catch { return null; }
}

export const lastScreenOpening = () => (window as { __PAPERCLIP_LAST_SCREEN__?: EarlyLastScreen }).__PAPERCLIP_LAST_SCREEN__;

/** Deletes every saved screen that may not be used or that `keep` refuses, and takes a deleted one off the page. */
export function sweepLastScreens(keep?: (screen: LastScreen, key: string) => boolean) {
  const store = storage();
  if (!store) return;
  const kept: [at: number, key: string][] = [];
  const { chats, oldest, companies } = refusals(), ended = Number(store.getItem(ENDED_KEY));
  if (companies === null) store.removeItem(REFUSED_KEY); // Without the companies no yes counts, so there is nothing to end.
  for (const key of Object.keys(store)) {
    if (!key.startsWith(PREFIX)) continue;
    let saved: ReturnType<typeof readLastScreen> = null;
    // Whatever one record holds, the others are looked at too.
    try {
      saved = readLastScreen(key);
      if (saved && keep && !keep(saved.screen, key)) saved = null;
      // The browser tells a tab only between its tasks what another one has written. Until then it may still save on a yes from before.
      // The companies are written anew after every sign-in. A time still to come is from a clock that was ahead, and says nothing.
      if (saved && (companies === null || [ended, parseInt(companies, 10), ...[...saved.screen.names, oldest].map(name => chats[name])]
        .some(time => time > saved!.at && time <= Date.now() + 1_000))) saved = null;
    } catch { saved = null; }
    if (saved) kept.push([saved.at, key]);
    else store.removeItem(key);
  }
  for (const [, key] of kept.sort((a, b) => b[0] - a[0]).slice(MAX_SCREENS)) store.removeItem(key);
  const opening = lastScreenOpening();
  if (opening && !store.getItem(opening.key)) opening.drop();
}

export const removeLastScreen = (key: string) => sweepLastScreens((_, other) => other !== key);

function note(key: string, value: string) {
  try { storage()?.setItem(key, value); } catch { return false; }
  return true;
}

/** Tells every tab first, then deletes. With nobody signed in no yes counts, and nothing is noted. */
function noteAndSweep(key: string, value: string, keep: Parameters<typeof sweepLastScreens>[0]) {
  const noted = !browserDataOwner() || note(key, value);
  sweepLastScreens(keep);
  // In a full storage the deletion can make room. If it didn't, this entry can always go, and with it every yes from before.
  if (!noted && !note(key, value)) {
    storage()?.removeItem(COMPANIES_KEY);
    note(key, value);
  }
}

/** Somebody signs out, or the server says nobody is signed in: every saved screen goes, and what is on its way ends in every tab. */
export function endLastScreens() {
  noteAndSweep(ENDED_KEY, String(Date.now()), () => false);
  for (const key of [REFUSED_KEY, COMPANIES_KEY]) storage()?.removeItem(key);
  recheckQuestions();
}

/** The server or the app refuses these chats. No tab saves one of them again until the server has said yes again. */
export function refuseLastScreens(refused: string[]) {
  const { chats } = refusals();
  for (const name of refused) {
    delete chats[name]; // The newest stand last.
    chats[name] = Date.now() + Math.random();
  }
  noteAndSweep(REFUSED_KEY, JSON.stringify(Object.fromEntries(Object.entries(chats).slice(-MAX_REFUSED))), ({ names }) => !names.some(name => refused.includes(name)));
}

/** The server's list of this person's companies has been read. */
export function keepLastScreensOf(companyIds: string[]) {
  const list = [...companyIds].sort().join();
  const keep = ({ facts }: LastScreen) => companyIds.includes(facts.companyId);
  if (refusals().companies?.split(" ")[1] === list) sweepLastScreens(keep);
  else noteAndSweep(COMPANIES_KEY, `${Date.now() + Math.random()} ${list}`, keep);
}

const RECHECK = "paperclip:last-screen-recheck";
/** This page now shows another address, or somebody signs out in it: a question that was asked before that ends. */
export const recheckQuestions = () => { globalThis.dispatchEvent?.(new Event(RECHECK)); };

export const LINE_IS_BACK = "paperclip:last-screen-line-is-back";
/** The live line was down. The server may have started again with the last screen switched off, or the rights have changed. */
export const askAgainAfterLineWasDown = () => { globalThis.dispatchEvent?.(new Event(LINE_IS_BACK)); };

/** `at`: when the server was last asked about it, which is where its 24 hours start. */
export function writeLastScreen(key: string, screen: LastScreen, at: number) {
  const data = JSON.stringify(screen);
  try {
    if (data.length > MAX_SCREEN_LENGTH) throw new Error("Too large");
    storage()?.setItem(key, `${at}\n${data}`);
    sweepLastScreens();
  } catch { removeLastScreen(key); }
}

const FACTS = ["userId", "companyId", "agentId", "conversationId", "signIn"] as const;

/** The server's yes, with the browser's own state when it was asked. */
export interface Confirmation { facts: ChatFacts; names: string[]; mark: string; before: Refusals; askedAt: number }

const stillGood = ({ facts, mark, askedAt }: Confirmation, life: number) => {
  const age = Date.now() - askedAt;
  return age >= 0 && age < life && mark === signInMark() && facts.userId === browserDataOwner();
};

/** The yes may still be used to draw: it is fresh, and nobody has signed out or in since the question. */
export const confirmsDrawing = (yes: Confirmation) => stillGood(yes, ANSWER_LIFE_MS);
/** The yes may still be used to save: this chat wasn't refused since. After an hour an open chat asks again, also when the computer has slept. */
export function confirmsSaving(yes: Confirmation) {
  const { before, names } = yes, now = refusals();
  return stillGood(yes, 60 * 60_000) && now.companies === before.companies
    && [...names, now.oldest].every(name => now.chats[name] === before.chats[name]);
}

/**
 * Asks the server for the six facts about the chat at this address. Null: a refusal, no answer in time, or a sign-out
 * meanwhile. What the answer disproves is deleted here: a refused chat's record, everything if nobody is signed in, and
 * what was saved under another sign-in. Without an answer that record goes if it is still the one there was. Leaving the
 * page or the address ends the question, and says nothing about the record.
 *
 * `names`: of the chat that the page shows, if it shows one. A refusal at one of its two addresses counts for both.
 */
export async function confirmChat(pathname: string, names: string[] = []): Promise<Confirmation | null> {
  const key = lastScreenKey(pathname);
  if (!key || !browserDataOwner()) return null;
  const [, company, , agent] = pathname.split("/");
  const before = readLastScreen(key);
  const yes = { names: [key, ...names], mark: signInMark(), before: refusals(), askedAt: Date.now(), facts: null as ChatFacts | null };
  let status = 0;
  let left = false;
  const over = new AbortController();
  const { signal } = over;
  const recheck = ({ type }: Event) => {
    left = type === "pagehide" || lastScreenKey(location.pathname) !== key;
    if (left || signInMark() !== yes.mark) over.abort();
  };
  for (const change of ["pagehide", "storage", RECHECK]) addEventListener(change, recheck, { signal });
  const timer = setTimeout(() => over.abort(), ANSWER_LIFE_MS);
  try {
    const response = await fetch(`/api/companies/by-prefix/${company}/chats/${agent}/facts`, {
      credentials: "include", cache: "no-store", headers: { Accept: "application/json" }, signal,
    });
    status = response.status;
    // Read to its end also when it is a no: an answer left unread is cut off, and its connection with it.
    const body = await response.text();
    if (status === 200) yes.facts = JSON.parse(body);
  } catch {
    // No answer is a no. But a page that is being left loses its requests a moment before it is told that it is left.
    await new Promise(resolve => setTimeout(resolve));
  }
  clearTimeout(timer);
  over.abort();
  if (left) return null;
  const { facts } = yes;
  if (status === 401) endLastScreens();
  else if (status === 403 || status === 404) refuseLastScreens([...yes.names, ...(before?.screen.names ?? [])]);
  else if (facts?.mayRead === true && FACTS.every(fact => typeof facts[fact] === "string" && facts[fact]) && confirmsDrawing({ ...yes, facts })) {
    sweepLastScreens(({ facts: saved }) => saved.userId === facts.userId && saved.signIn === facts.signIn);
    return { ...yes, facts };
  } else if (before && readLastScreen(key)?.raw === before.raw) removeLastScreen(key);
  return null;
}

/** Every fact must be there and equal. */
export const sameChatFacts = (a: ChatFacts, b: ChatFacts) => a.mayRead === true && b.mayRead === true && FACTS.every(fact => a[fact] && a[fact] === b[fact]);
