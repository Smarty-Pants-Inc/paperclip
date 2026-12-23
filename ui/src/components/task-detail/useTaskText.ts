import { useEffect, useId, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { ApiError, requestResponse } from "@/api/client";
import { classifyError } from "@/api/errors";
import { useDurableAutosave } from "@/hooks/useDurableAutosave";
import { useDraftOwnerReader } from "@/hooks/useDraftOwner";
import { applyOptimisticIssueUpdate } from "@/hooks/useUpdateIssueMutation";
import { loadStructuredDraft, saveStructuredDraft } from "@/lib/composer-draft";

/**
 * WHEN TYPED TEXT REACHES THE SERVER. Agents must never read half a sentence, so
 * every key is only kept in this browser, and the title and text are sent when
 * the person
 *   1. goes back from the page (`leavePage`), or opens anything else in the app (unmount),
 *   2. closes the tab (`pagehide`),
 *   3. or has not typed for `IDLE_SEND_MS`.
 * Switching to another app or tab sends nothing: he may be looking something up
 * in the middle of a sentence. If the five minutes pass while he is away, it
 * goes when he comes back.
 * A draft found on opening the task (a phone can end a page without a word) is
 * sent only while the server still has the text it was based on. Every write
 * names that text, so the server refuses it when somebody else changed it
 * meanwhile. Change the rule here, nowhere else.
 */
const IDLE_SEND_MS = 5 * 60_000;
/** A send that takes longer than this is no normal save: the card shows "Draft". */
const SLOW_SEND_MS = 4_000;
/** Browsers refuse a request from a closing tab above 64 KiB, so a longer text stays a draft. */
const CLOSING_TAB_BODY_LIMIT = 60_000;

export type TextField = "title" | "description";
const FIELDS: TextField[] = ["title", "description"];
const EXPECTED = { title: "expectedTitle", description: "expectedDescription" } as const;

interface Draft {
  text: string;
  /** The server text the person's change started from. */
  base: string;
  /** The editor's own rewrite of `base`: showing it is not a change. */
  normalized?: string;
}
type Drafts = Partial<Record<TextField, Draft>>;
type Payload = Partial<Record<TextField, { value: string; base: string }>>;
type ServerText = Record<TextField, string>;

function isChanged(field: TextField, draft: Draft | undefined): boolean {
  if (!draft) return false;
  const text = draft.text.trim();
  // A title cannot be empty: the old one stays.
  if (field === "title" && !text) return false;
  return text !== draft.base.trim() && draft.text !== draft.normalized;
}

/** The key and format the task page has always kept unsaved text under: see InlineEditor. */
const DRAFT_KEY_FORMAT = 2;
function storageKey(owner: string, issueId: string, field: TextField) {
  return `paperclip:inline-draft:v${DRAFT_KEY_FORMAT}:${owner}:issue:${issueId}:${field}`;
}

function removeStored(key: string) {
  try {
    localStorage.removeItem(key);
  } catch {
    // Unavailable storage holds nothing to clear.
  }
}

function patchBody(payload: Payload) {
  const body: Record<string, string> = {};
  for (const field of FIELDS) {
    const change = payload[field];
    if (!change) continue;
    body[field] = change.value;
    body[EXPECTED[field]] = change.base;
  }
  return body;
}

export interface UseTaskTextOptions {
  issue: { id: string; identifier?: string | null; companyId: string; title: string; description?: string | null };
  /** The signed-in account that owns drafts in this browser; undefined until known. */
  owner: string | undefined;
  canEdit: boolean;
  pageOpen: boolean;
  save: (data: Record<string, unknown>) => Promise<{ title: string; description?: string | null }>;
  read: (field: TextField) => Promise<string>;
}

export function useTaskText({ issue, owner, canEdit, pageOpen, save, read }: UseTaskTextOptions) {
  const queryClient = useQueryClient();
  const currentOwner = useDraftOwnerReader();
  const server: ServerText = { title: issue.title, description: issue.description ?? "" };
  const serverRef = useRef(server);
  serverRef.current = server;
  const drafts = useRef<Drafts>({});
  const [, setRevision] = useState(0);
  const render = () => setRevision((revision) => revision + 1);
  const [storageFailed, setStorageFailed] = useState(false);
  /** Values on their way to the server, and the last one sent for each field. */
  const sending = useRef(new Map<TextField, string>());
  const lastSent = useRef<Partial<Record<TextField, string>>>({});
  const idleTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const slowTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  /** The last send was refused or slow, so a send under way no longer hides "Draft". */
  const notNormal = useRef(false);
  const lastKeyAt = useRef(0);
  const pageOpenRef = useRef(pageOpen);
  pageOpenRef.current = pageOpen;

  const persist = (field: TextField) => {
    if (owner === undefined) return;
    const key = storageKey(owner, issue.id, field);
    const draft = drafts.current[field];
    if (!isChanged(field, draft)) {
      removeStored(key);
      return;
    }
    setStorageFailed(!saveStructuredDraft(key, { version: 1, draft: draft!.text, base: draft!.base }));
  };

  const drop = (field: TextField) => {
    delete drafts.current[field];
    persist(field);
  };

  /** Somebody else's text is on the server and the person's change does not include it. */
  const hasConflict = (field: TextField) => {
    const draft = drafts.current[field];
    if (!isChanged(field, draft)) return false;
    const current = serverRef.current[field];
    return current !== draft!.base && current.trim() !== draft!.text.trim() && current !== lastSent.current[field];
  };

  const pending = (): Payload => {
    const payload: Payload = {};
    // Signing into another account never sends the drafts of the one before.
    if (!canEdit || currentOwner() !== owner) return payload;
    for (const field of FIELDS) {
      const draft = drafts.current[field];
      if (!isChanged(field, draft) || hasConflict(field)) continue;
      const value = draft!.text.trim();
      if (sending.current.get(field) !== value) payload[field] = { value, base: draft!.base };
    }
    return payload;
  };

  const begin = (payload: Payload) => {
    for (const field of FIELDS) {
      const change = payload[field];
      if (change) sending.current.set(field, change.value);
    }
    if (slowTimer.current) clearTimeout(slowTimer.current);
    slowTimer.current = setTimeout(() => {
      if (!sending.current.size) return;
      notNormal.current = true;
      render();
    }, SLOW_SEND_MS);
    render();
  };

  /** The server answered: the sent text is the new base. Keys typed since stay a change. */
  const settle = (payload: Payload, saved: Partial<ServerText>) => {
    for (const field of FIELDS) {
      const change = payload[field];
      if (!change) continue;
      sending.current.delete(field);
      const draft = drafts.current[field];
      if (!draft) continue;
      const stored = saved[field] ?? change.value;
      if (draft.text.trim() === change.value) {
        if (!pageOpenRef.current) delete drafts.current[field];
        else drafts.current[field] = { text: stored === change.value ? draft.text : stored, base: stored };
      } else {
        drafts.current[field] = { text: draft.text, base: stored };
      }
      persist(field);
    }
    if (Object.keys(payload).length) notNormal.current = false;
    render();
  };

  const release = (payload: Payload) => {
    for (const field of FIELDS) if (payload[field]) sending.current.delete(field);
    notNormal.current = true;
    render();
  };

  const write = async (payload: Payload, retried = false): Promise<void> => {
    if (!Object.keys(payload).length) return;
    begin(payload);
    try {
      const result = await save(patchBody(payload));
      for (const field of FIELDS) if (payload[field]) lastSent.current[field] = payload[field]!.value;
      settle(payload, { title: result.title, description: result.description ?? "" });
    } catch (error) {
      if (classifyError(error) !== "conflict" || retried) {
        release(payload);
        throw error;
      }
      // Our own earlier write can have landed: after a lost answer, or from a closing tab.
      const next: Payload = {};
      const landed: Payload = {};
      let foreign = false;
      for (const field of FIELDS) {
        const change = payload[field];
        if (!change) continue;
        const current = await read(field);
        if (current === change.value) landed[field] = change;
        else if (current === change.base) next[field] = change;
        else if (current === lastSent.current[field]) next[field] = { value: change.value, base: current };
        else foreign = true;
      }
      settle(landed, {});
      if (Object.keys(next).length) await write(next, true);
      if (foreign) {
        release(payload);
        throw new ApiError("Somebody else changed this text. Yours is kept here.", 409, {});
      }
    }
  };

  // Declared before the autosave below, so that leaving the task still sends through it.
  const flushRef = useRef(() => {});
  useEffect(() => () => {
    if (idleTimer.current) clearTimeout(idleTimer.current);
    flushRef.current();
  }, []);

  const sourceId = useId();
  const autosave = useDurableAutosave<Payload>({
    sourceId: `task-text:${sourceId}`,
    targetKey: `issue:${issue.id}:text`,
    save: (payload) => write(payload),
    action: "save the task text",
  });

  const flush = () => {
    const payload = pending();
    if (Object.keys(payload).length) void autosave.run(payload);
  };
  flushRef.current = flush;

  /** A restored draft: read first, so nothing is sent over a newer text or sent twice. */
  const sendRestored = () => {
    const payload = pending();
    if (!Object.keys(payload).length) return;
    // At once, so a normal send of a restored draft never shows the card's "Draft" mark.
    begin(payload);
    void autosave.run(payload, {
      beforeSave: async (next) => {
        // The read is part of a normal save.
        begin(next);
        try {
          for (const field of FIELDS) {
            const change = next[field];
            if (!change) continue;
            const current = await read(field);
            if (current === change.value) {
              settle({ [field]: change }, {});
              delete next[field];
            } else if (current !== change.base) {
              throw new ApiError("Somebody else changed this text. Yours is kept here.", 409, {});
            }
          }
        } catch (error) {
          release(next);
          throw error;
        }
      },
    });
  };

  const flushClosingTab = () => {
    const payload = pending();
    const size = () => new Blob([JSON.stringify(patchBody(payload))]).size;
    if (size() > CLOSING_TAB_BODY_LIMIT) delete payload.description;
    if (!Object.keys(payload).length || size() > CLOSING_TAB_BODY_LIMIT) return;
    begin(payload);
    requestResponse(`/issues/${issue.id}`, { method: "PATCH", body: JSON.stringify(patchBody(payload)), keepalive: true })
      .then(() => {
        // Only reached when the tab stayed: show the saved text and move the base on.
        const data: Record<string, string> = {};
        for (const field of FIELDS) {
          if (!payload[field]) continue;
          data[field] = payload[field]!.value;
          lastSent.current[field] = payload[field]!.value;
        }
        const refs = new Set([issue.id, issue.identifier].filter((ref): ref is string => Boolean(ref)));
        applyOptimisticIssueUpdate(queryClient, issue.companyId, refs, data);
        settle(payload, {});
      })
      // The draft stays; the next opening sends it or shows both versions.
      .catch(() => release(payload));
  };
  const closingTabRef = useRef(flushClosingTab);
  closingTabRef.current = flushClosingTab;
  useEffect(() => {
    const pagehide = () => closingTabRef.current();
    // Back after more than the idle time: the timer may have fired while away, or never.
    const back = () => {
      if (document.visibilityState === "visible" && lastKeyAt.current && Date.now() - lastKeyAt.current >= IDLE_SEND_MS) flushRef.current();
    };
    window.addEventListener("pagehide", pagehide);
    document.addEventListener("visibilitychange", back);
    return () => {
      window.removeEventListener("pagehide", pagehide);
      document.removeEventListener("visibilitychange", back);
    };
  }, []);

  // A draft left by a reload, a crash or an outage comes back.
  const restoredFor = useRef<string | null>(null);
  useEffect(() => {
    if (owner === undefined || !canEdit || restoredFor.current === owner) return;
    restoredFor.current = owner;
    for (const field of FIELDS) {
      const key = storageKey(owner, issue.id, field);
      // Typed before the account was known: keep it, and store it now.
      if (drafts.current[field]) {
        persist(field);
        continue;
      }
      const stored = loadStructuredDraft<{ version?: unknown; draft?: unknown; base?: unknown } | null>(key, null);
      if (!stored || stored.version !== 1 || typeof stored.draft !== "string" || typeof stored.base !== "string") continue;
      if (stored.draft.trim() === serverRef.current[field].trim()) removeStored(key);
      else drafts.current[field] = { text: stored.draft, base: stored.base };
    }
    render();
    if (FIELDS.some((field) => drafts.current[field]?.base === serverRef.current[field])) sendRestored();
  }, [owner, canEdit]);

  // The server text moved. Follow it unless the person has a change of their own.
  const seenServer = useRef(server);
  useEffect(() => {
    let back = false;
    for (const field of FIELDS) {
      const current = server[field];
      if (seenServer.current[field] === current) continue;
      const draft = drafts.current[field];
      if (!draft || sending.current.has(field)) continue;
      if (!isChanged(field, draft)) {
        if (current !== draft.base) drop(field);
      } else if (current.trim() === draft.text.trim()) drop(field);
      else if (current === draft.base) back = true;
    }
    seenServer.current = server;
    render();
    if (back && !pageOpenRef.current) flush();
  }, [server.title, server.description]);

  const armIdleSend = () => {
    lastKeyAt.current = Date.now();
    if (idleTimer.current) clearTimeout(idleTimer.current);
    // Nothing goes while he is in another app or tab; coming back sends it.
    idleTimer.current = setTimeout(() => {
      if (document.visibilityState !== "hidden") flushRef.current();
    }, IDLE_SEND_MS);
  };

  const draftFor = (field: TextField) => (drafts.current[field] ??= { text: server[field], base: server[field] });

  const change = (field: TextField, text: string) => {
    const draft = draftFor(field);
    if (draft.text === text) return;
    draft.text = text;
    persist(field);
    if (FIELDS.some((name) => isChanged(name, drafts.current[name]))) autosave.markDirty();
    else autosave.clearDirty();
    armIdleSend();
    render();
  };

  /** The editor rewrote the shown Markdown on its own. */
  const normalized = (field: TextField, text: string) => {
    const draft = draftFor(field);
    if (isChanged(field, draft)) return;
    draft.normalized = text;
  };

  const leavePage = () => {
    if (idleTimer.current) clearTimeout(idleTimer.current);
    pageOpenRef.current = false;
    flush();
    for (const field of FIELDS) if (!isChanged(field, drafts.current[field])) drop(field);
    render();
  };

  const conflicts = canEdit ? FIELDS.filter(hasConflict) : [];
  const changed = canEdit && FIELDS.some((field) => isChanged(field, drafts.current[field]));
  const unsent = canEdit && FIELDS.some((field) => {
    const draft = drafts.current[field];
    return isChanged(field, draft) && (notNormal.current || sending.current.get(field) !== draft!.text.trim());
  });
  const status = conflicts.length ? "Not saved"
    : autosave.status === "error" || autosave.status === "waiting" || autosave.status === "stalled" ? autosave.label
    : sending.current.size ? "Saving…"
      : storageFailed ? "Not saved yet"
        : changed ? "Saved in this browser"
          : autosave.status === "saved" || lastSent.current.title !== undefined || lastSent.current.description !== undefined
            ? "Saved" : null;

  return {
    value: (field: TextField) => drafts.current[field]?.text ?? server[field],
    server,
    change,
    normalized,
    leavePage,
    /** A change that has not left this browser. */
    unsent,
    conflicts,
    status,
    failed: autosave.status === "error",
    stalled: autosave.status === "stalled",
    retry: autosave.resendNow,
    /** "Overwrite remote": the person's text replaces the newer one. */
    overwrite: () => {
      for (const field of conflicts) {
        drafts.current[field]!.base = server[field];
        persist(field);
      }
      flush();
      render();
    },
    /** "Reload remote": the newer text replaces the person's. */
    reload: () => {
      for (const field of conflicts) drop(field);
      autosave.reset();
      render();
    },
  };
}

export type TaskText = ReturnType<typeof useTaskText>;
