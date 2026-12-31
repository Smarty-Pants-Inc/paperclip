import type { Db } from "@paperclipai/db";

// Called outside the target task's transaction. Leave the durable work pending
// until the sender-notification worker ships.
export async function deliverAgentMessageNotice(
  _db: Db, _commentId: string, _event: "returned" | "delayed",
): Promise<void> {}
