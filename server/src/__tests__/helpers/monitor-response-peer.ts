import { createDb } from "@paperclipai/db";
import { currentControllerBootId } from "../../services/controller-process-identity.js";
import { nativeResponsePresentationWork } from "../../services/native-runtime/native-response-presentation-work.js";

// A second process gives recovery its own real controller identity and database pool.
process.once("message", (url: string) => {
  const db = createDb(url);
  const work = nativeResponsePresentationWork(db);
  process.on("message", async (scope: { companyId: string; issueId: string; runId: string } | "stop") => {
    if (scope === "stop") {
      await db.$client.end();
      process.disconnect();
      return;
    }
    try {
      const [candidate] = await work.load(scope);
      const next = candidate ? await work.check(candidate) : null;
      process.send!({ found: Boolean(candidate), dueAt: next?.dueAt ?? null });
    } catch (error) {
      process.send!({ error: error instanceof Error ? error.name : "check failed" });
    }
  });
  process.send!({ bootId: currentControllerBootId() });
});
