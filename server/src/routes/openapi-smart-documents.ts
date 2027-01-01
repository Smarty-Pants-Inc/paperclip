import { newSmartOnTaskSchema, putSmartFileSchema } from "@paperclipai/shared";
import type { z } from "zod";

type RegisterRouteFn = (input: { method: string; path: string; tags: string[]; summary: string; description?: string; body?: z.ZodTypeAny }) => void;

const ONLY_PEOPLE = "For signed-in people, while Smarts are switched on. Every refusal has a `code` and, in `error`, words for a person.";

export function registerSmartDocumentOpenApiRoutes(register: RegisterRouteFn) {
  const add = (method: string, path: string, summary: string, description = ONLY_PEOPLE, body?: z.ZodTypeAny) =>
    register({ method, path, tags: ["smarts"], summary, description, ...(body ? { body } : {}) });
  add("post", "/api/issues/{id}/smarts", "Make a new Smart on a task", `${ONLY_PEOPLE} The key comes from the title; a number is added if it is taken or one of Paperclip's own.`, newSmartOnTaskSchema);
  add("post", "/api/issues/{id}/documents/{key}/smart", "Open a document in the editor", `${ONLY_PEOPLE} The first time, its text becomes the page of a Smart; no new version is saved. With \`not-in-editor\` it stays as it is.`);
  add("get", "/api/smarts/{id}", "Get a Smart, its task, and what you may do");
  add("get", "/api/smarts/{id}/may", "Get what you may do with a Smart", `${ONLY_PEOPLE} \`until\` is when the sign-in runs out if it isn't used before. The documents' process asks this as the person when they open a document, before it saves an edit, and when somebody's rights may have changed.`);
  add("get", "/api/smarts/{id}/history", "List the versions of a Smart");
  add("get", "/api/smarts/{id}/at/{seq}", "Get a Smart as it was after one edit", `${ONLY_PEOPLE} Answers one Yjs update.`);
  add("get", "/api/smarts/{id}/files/{key}", "Get a picture of a Smart", `${ONLY_PEOPLE} Leads on to the attachment of the task that holds it.`);
  add("get", "/api/instance/smarts/metrics", "Get counters of the documents' process", "For instance admins. Numbers only: no names, titles or ids.");
  add("put", "/api/smarts/{id}/files/{key}", "Tie a picture of a Smart to an attachment of its task", ONLY_PEOPLE, putSmartFileSchema);
}
