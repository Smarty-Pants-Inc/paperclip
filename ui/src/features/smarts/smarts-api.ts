import type { SmartComments } from "@paperclipai/shared";

import { apiFetch } from "@/api/client";

export type { SmartComment, SmartComments, SmartThread } from "@paperclipai/shared";

/** Why somebody may read but not write: a code, and the service's words for the person. */
export type Why = { code: string; say: string };
export type May = { read: boolean; write: boolean; why?: Why };
export type Person = { id: string; name: string };
export type Smart = {
  id: string;
  key: string;
  title: string;
  task: { id: string; identifier: string; title: string; companyId: string; projectId: string | null };
  you: Person;
  may: May;
};
export type Version = { seq: string; from: string; to: string; edits: number; people: Person[] };

/** What Paperclip's no means for a document that is open. Every other status says nothing about the person. */
const ENDS: Record<number, "gone" | "off"> = { 401: "gone", 403: "gone", 404: "gone", 409: "off" };

/** A refusal of the documents' service, in its own words. */
export class SmartRefusal extends Error {
  /** Set if Paperclip itself said no. A proxy's error page has no words of Paperclip's, and is no answer. */
  readonly ends: "gone" | "off" | undefined;
  constructor(readonly status: number, readonly code: string, words: string | undefined) {
    super(words ?? `That didn’t work (${status}).`);
    this.ends = words === undefined ? undefined : ENDS[status];
  }
}

async function call(path: string, init?: RequestInit): Promise<Response> {
  const res = await apiFetch(`/api${path}`, { credentials: "same-origin", ...init });
  if (res.ok) return res;
  const body = (await res.json().catch(() => ({}))) as { code?: string; error?: string };
  throw new SmartRefusal(res.status, body.code ?? "", body.error);
}

const at = (id: string, rest = "") => `/smarts/${encodeURIComponent(id)}${rest}`;
const send = async (method: string, path: string, body: object = {}) =>
  void (await call(path, { method, headers: { "content-type": "application/json" }, body: JSON.stringify(body) }));

export const smartsApi = {
  get: async (id: string, signal?: AbortSignal) => (await call(at(id), { signal })).json() as Promise<Smart>,
  history: async (id: string) => ((await (await call(at(id, "/history"))).json()) as { versions: Version[] }).versions,
  version: async (id: string, seq: string) => new Uint8Array(await (await call(at(id, `/at/${encodeURIComponent(seq)}`))).arrayBuffer()),
  comments: async (id: string) => (await call(at(id, "/comments"))).json() as Promise<SmartComments>,
  comment: (id: string, comment: { thread: string; quote: string; line: string | null; text: string }) => send("POST", at(id, "/comments"), comment),
  answer: (id: string, thread: string, text: string) => send("POST", at(id, `/comments/${thread}/answers`), { text }),
  ask: (id: string, thread: string, comment: string) => send("PUT", at(id, `/comments/${thread}/${comment}/question`)),
  resolve: (id: string, thread: string) => send("PUT", at(id, `/comments/${thread}/resolved`)),
  picture: async (id: string, key: string) => (await call(at(id, `/files/${encodeURIComponent(key)}`))).blob(),
  /** The upload Paperclip has for every task, then the editor's name for the picture. */
  savePicture: async (smart: Smart, key: string, picture: Blob) => {
    const form = new FormData();
    const kind = picture.type.split("/")[1]?.replace(/\W.*$/, "") || "bin";
    form.append("file", picture instanceof File ? picture : new File([picture], `picture.${kind}`, { type: picture.type }));
    form.append("issueLevel", "true");
    const saved = (await (await call(`/companies/${smart.task.companyId}/issues/${smart.task.id}/attachments`, { method: "POST", body: form })).json()) as { id: string };
    await call(at(smart.id, `/files/${encodeURIComponent(key)}`), {
      method: "PUT", headers: { "content-type": "application/json" }, body: JSON.stringify({ attachmentId: saved.id }),
    });
  },
};

export const liveAddress = (id: string) => `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/api${at(id, "/live")}`;
