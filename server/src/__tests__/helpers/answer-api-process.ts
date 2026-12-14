// The API process of a split deployment (PAPERCLIP_CROSS_PROCESS_WORK=true, PAPERCLIP_SERVER_ROLE=api):
// it saves a person's answer and delivers it the way the respond route does, and owns no run.
import { createDb } from "@paperclipai/db";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { issueThreadInteractionService } from "../../services/issue-thread-interactions.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { deliverNativeQuestionResponse } from "../../services/native-runtime/native-question-bridge.js";
import { processMayOwnRuns } from "../../services/server-process-role.js";
import { questionResponseDeliveryService } from "../../services/question-response-delivery.js";

type Answer = {
  kind: "answer"; connectionString: string; issue: { id: string; companyId: string; status: string };
  interactionId: string; userId: string; answers: unknown[];
  /** False: save the answer only, and leave its delivery to the controller's outbox worker. */
  deliver: boolean;
};
let stop: (() => Promise<void>) | undefined;
process.on("message", async (message: Answer | { kind: "stop" }) => {
  try {
    if (message.kind === "stop") {
      await stop?.();
      process.send?.({ kind: "stopped" }, () => process.exit(0));
      return;
    }
    if (processMayOwnRuns()) throw new Error("the answer fixture must run as the api role");
    const db = createDb(message.connectionString);
    const unregister = registerNativeCommandTopics(db);
    const stopWork = await startCrossProcessWork(db, message.connectionString, processMayOwnRuns);
    stop = async () => { try { await stopWork(); } finally { unregister(); } };
    const heartbeat = heartbeatService(db);
    const deliveries = questionResponseDeliveryService(db, {
      heartbeat, resolveNativeQuestion: interaction => deliverNativeQuestionResponse(db, interaction),
    });
    const interaction = await issueThreadInteractionService(db).answerQuestions(message.issue, message.interactionId,
      { answers: message.answers } as never, { userId: message.userId });
    const outcome = message.deliver ? await deliveries.deliver(interaction.id) : null;
    process.send?.({ kind: "answered", pid: process.pid, outcome });
  } catch (error) {
    process.send?.({ kind: "failed", error: error instanceof Error ? error.stack ?? error.message : String(error) });
  }
});
// Without its parent there is nothing to answer: leave on our own, signalling nothing.
process.once("disconnect", () => { void (stop?.() ?? Promise.resolve()).finally(() => process.exit(0)); });
process.send?.({ kind: "ready", pid: process.pid });
