import { z } from "zod";

/** One Smart, a living document, as its editor sees it: what its addresses take and answer. */

export const newSmartOnTaskSchema = z.object({ title: z.string().trim().max(200).default("") });
export type NewSmartOnTask = z.input<typeof newSmartOnTaskSchema>;

/** Ties the editor's name for a picture to an attachment of the Smart's task. */
export const putSmartFileSchema = z.object({ attachmentId: z.guid() });
export type PutSmartFile = z.infer<typeof putSmartFileSchema>;

export type SmartReadOnlyCode = "read-only" | "locked";

/** What the person who asks may do. `why` is there only if they may not write; `say` is for them to read. */
export type SmartRights = { read: true; write: boolean; why?: { code: SmartReadOnlyCode; say: string } };

export type SmartPerson = { id: string; name: string };

export type OpenSmart = {
  id: string;
  key: string;
  title: string;
  task: { id: string; identifier: string | null; title: string; companyId: string; projectId: string | null };
  you: SmartPerson;
  may: SmartRights;
};

export type SmartRefusalCode = "signed-out" | "not-found" | "people-only" | "smarts-off" | "starting" | "failed" | "no-file" | "no-version" | "not-in-editor";
/** Every refusal of these addresses: `error` is in words for a person. */
export type SmartRefusal = { code: SmartRefusalCode | SmartReadOnlyCode; error: string };
