import { apiFetch } from "@/api/client";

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

/** A refusal of the documents' service, in its own words. */
export class SmartRefusal extends Error {
  constructor(readonly status: number, readonly code: string, words: string) {
    super(words);
  }
}

async function call(path: string, init?: RequestInit): Promise<Response> {
  const res = await apiFetch(`/api${path}`, { credentials: "same-origin", ...init });
  if (res.ok) return res;
  const body = (await res.json().catch(() => ({}))) as { code?: string; error?: string };
  throw new SmartRefusal(res.status, body.code ?? "", body.error ?? `That didn’t work (${res.status}).`);
}

const at = (id: string, rest = "") => `/smarts/${encodeURIComponent(id)}${rest}`;

export const smartsApi = {
  get: async (id: string) => (await call(at(id))).json() as Promise<Smart>,
  history: async (id: string) => ((await (await call(at(id, "/history"))).json()) as { versions: Version[] }).versions,
  version: async (id: string, seq: string) => new Uint8Array(await (await call(at(id, `/at/${encodeURIComponent(seq)}`))).arrayBuffer()),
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
