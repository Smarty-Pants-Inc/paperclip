import { agents, createDb } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { createLifecycleDriver } from "../../services/agent-lifecycle-driver.js";
import { currentControllerBootId } from "../../services/controller-process-identity.js";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";

// A controller without the paused agent's run: it does the lifecycle worker's step for an agent, once per message.
async function start(url: string) {
  const db = createDb(url);
  // As index.ts sets it up: the servers tell each other of their work.
  registerNativeCommandTopics(db);
  await startCrossProcessWork(db, url);
  const driver = createLifecycleDriver(db, {} as never);
  process.on("message", (agentId: string) => {
    void (async () => {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      process.send!({ result: await driver.runHost(agent as never) });
    })().catch(fail("step"));
  });
  process.send!({ bootId: currentControllerBootId() });
}

// The parent reports this code in test output. Never forward exception text
// because a database error can include query parameters.
function fail(step: "start" | "step") {
  return () => { process.send!({ error: `controller_${step}_failed` }); };
}
process.once("message", (url: string) => { void start(url).catch(fail("start")); });
