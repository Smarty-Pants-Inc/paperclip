import { createHash } from "node:crypto";
import { and, eq, gt, sql } from "drizzle-orm";
import { activityLog, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";

const fields = ["title", "description"] as const;

/** One save of a task's text, as its `issue.updated` entry keeps it: the id from its page and a fingerprint per text. */
export type TaskTextSave = { id: string } & Partial<Record<(typeof fields)[number], string>>;

export function taskTextSave(id: string, texts: { title?: string; description?: string | null }) {
  const save: TaskTextSave = { id };
  for (const field of fields) if (texts[field] !== undefined) save[field] = createHash("sha256").update(texts[field] ?? "").digest("hex");
  return save;
}

/** This save was taken before, so nothing is written a second time. */
export class RepeatedTaskTextSave extends Error {}

/** Asked under the task's row lock, before anything is written. A refused save leaves no entry, so its id stays free. */
export async function assertNewTaskTextSave(tx: Db, task: { id: string; companyId: string }, userId: string, save: TaskTextSave) {
  const [taken] = await tx.select({ save: sql<TaskTextSave>`${activityLog.details}->'textSave'` }).from(activityLog).where(and(
    eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
    gt(activityLog.createdAt, sql`now() - interval '1 day'`),
    eq(activityLog.actorType, "user"), eq(activityLog.actorId, userId), eq(activityLog.action, "issue.updated"),
    sql`${activityLog.details}->'textSave'->>'id' = ${save.id}`)).limit(1);
  if (!taken) return;
  if (fields.some((field) => save[field] !== undefined && save[field] !== taken.save[field]))
    throw conflict("This save's id was already used for another text, so nothing was saved.", { code: "text_save_id_reused" });
  throw new RepeatedTaskTextSave();
}
