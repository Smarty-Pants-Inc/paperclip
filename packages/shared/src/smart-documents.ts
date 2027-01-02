import { z } from "zod";

/** One Smart, a living document, as its editor sees it: what its addresses take and answer. */

export const newSmartOnTaskSchema = z.object({ title: z.string().trim().max(200).default("") });
export type NewSmartOnTask = z.input<typeof newSmartOnTaskSchema>;

/** Ties the editor's name for a picture to an attachment of the Smart's task. */
export const putSmartFileSchema = z.object({ attachmentId: z.guid() });
export type PutSmartFile = z.infer<typeof putSmartFileSchema>;

const commentText = z.string().trim().min(1).max(20_000);
/**
 * Begins a comment on words that carry the id `thread` as their mark in the page. `line`: the whole line they are in, if they
 * are in one, and the page has that line only once.
 */
export const newSmartThreadSchema = z.object({ thread: z.guid(), quote: z.string().trim().min(1).max(10_000), line: z.string().max(20_000).nullable().default(null), text: commentText }).strict();
export type NewSmartThread = z.input<typeof newSmartThreadSchema>;
export const smartAnswerSchema = z.object({ text: commentText }).strict();

export type SmartReadOnlyCode = "read-only" | "locked";

/** What the person who asks may do. `why` is there only if they may not write; `say` is for them to read. */
export type SmartRights = { read: true; write: boolean; why?: { code: SmartReadOnlyCode; say: string } };

export type SmartPerson = { id: string; name: string };

/** `asked`: somebody has put a question mark on it. */
export type SmartComment = { id: string; by: SmartPerson; at: string; text: string; asked: boolean };
/**
 * A comment and its answers. `state`:
 *   - `placed`: agents can read it, and the words it is about;
 *   - `waiting`: its words are in no finished version yet, so only people see it;
 *   - `dropped`: they were deleted before any finished version had them, so it stays with people;
 *   - `gone`: its words are no longer in the document. It keeps them as `quote`.
 * `marked`: the words have carried its mark, so whoever doesn't find the mark must not look for the words elsewhere.
 */
export type SmartThread = { id: string; quote: string; prefix: string; suffix: string; state: "placed" | "waiting" | "dropped" | "gone"; marked: boolean; comments: SmartComment[] };
/** `asks`: the agent that a question mark starts; null if the task has none, or is closed. */
export type SmartComments = { threads: SmartThread[]; resolved: string[]; asks: string | null };

export type OpenSmart = {
  id: string;
  key: string;
  title: string;
  task: { id: string; identifier: string | null; title: string; companyId: string; projectId: string | null };
  you: SmartPerson;
  may: SmartRights;
};

export type SmartRefusalCode = "signed-out" | "not-found" | "people-only" | "no-lists" | "no-figure" | "smarts-off" | "starting" | "failed" | "no-file" | "no-version" | "too-many";
/** Every refusal of these addresses: `error` is in words for a person. */
export type SmartRefusal = { code: SmartRefusalCode | SmartReadOnlyCode; error: string };

/** What a live dashboard can show. Who asks gets what they would find in Paperclip's own lists, and nothing says that there is more. */
export const SMART_FIGURES = ["org.agents", "org.tasks", "org.blocked", "org.done"] as const;
export type SmartFigureName = (typeof SMART_FIGURES)[number];
export type SmartFigureItem = { id: string; title: string; state: string; detail: string | null; at: string };
/** `number`: agents at work, open tasks, blocked ones, or those finished in the last 24 hours. `states`: how many in each state. `items`: the newest, not always all. */
export type SmartFigure = { number: number; states: Record<string, number>; items: SmartFigureItem[] };
export const smartFiguresQuerySchema = z.object({ show: z.preprocess((v) => (typeof v === "string" ? v.split(",") : v), z.array(z.enum(SMART_FIGURES)).min(1)) });
/** `at`: when it was read. A figure is null if its reader may not see that list at all. */
export type SmartFigures = { at: string; figures: Partial<Record<SmartFigureName, SmartFigure | null>> };
