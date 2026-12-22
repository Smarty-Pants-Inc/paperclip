// Fork-only. A controller process for run-log-closed-whole.fork.integration.test.ts. It owns one run the way heartbeat does: the real
// recorder over the real store and S3 provider, the real control-plane port, which commits each event before the log gets it, and at
// the end the steps of completeRun that close the log. The test drives it over IPC, and can kill it at any moment.
import { eq } from "drizzle-orm";
import { createDb, heartbeatRuns } from "@paperclipai/db";
import { createHeartbeatRunOutput } from "../../services/heartbeat/run-output.js";
import { formatNativeRunLogEvent } from "../../services/native-runtime/native-run-log-export.js";
import { PaperclipControlPlanePort } from "../../services/native-runtime/paperclip-control-plane-port.js";
import { getRunLogStore } from "../../services/run-log-store.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";

export type EndControllerCommand = { do: "event"; event: PrpEvent } | { do: "line"; text: string } | { do: "finish" };

const { databaseUrl, runId, takeover, exportsEvents, binding } = JSON.parse(process.env.RUN_LOG_CONTROLLER!) as {
  databaseUrl: string; runId: string; takeover: boolean;
  /** False: the events are committed, and the log never gets them. A short log is then closed, as it was before the fix. */
  exportsEvents: boolean;
  binding: ConstructorParameters<typeof PaperclipControlPlanePort>[1];
};
const db = createDb(databaseUrl);
const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
const store = getRunLogStore();
const warnings: string[] = [];
const output = createHeartbeatRunOutput(db, {
  run: run!, runId, issueId: null, runLogStore: store,
  identityRedactor: { chunk: (_stream, chunk) => chunk, redact: value => value },
  secretKeys: new Set(),
  appendRunEvent: async (_run, event) => { warnings.push(String(event.payload?.reason)); return undefined as never; },
  getCurrentUserRedactionOptions: async () => ({ enabled: false }),
  assertWriterAuthority: async () => undefined,
  deferNativeLogRecovery: takeover,
});
const recorder = await output.begin(run!);
const port = new PaperclipControlPlanePort(db, binding, exportsEvents
  ? { onCommittedEvent: (event, cursor) => recorder.onPersistedNativeLog!(cursor, formatNativeRunLogEvent(event)) } : {});

async function apply(command: EndControllerCommand): Promise<unknown> {
  switch (command.do) {
    case "event": return (await port.appendEvent(command.event)).cursor;
    case "line": return recorder.onLog("stderr", command.text);
    case "finish": {
      await output.settleDeferredLogRecovery();
      const whole = exportsEvents ? await output.completeNativeLog?.() ?? true : true;
      const summary = await store.finalize(output.handle!, whole ? undefined : { leaveOpen: true });
      await db.update(heartbeatRuns).set({ status: "succeeded", logBytes: summary.bytes, logSha256: summary.sha256 }).where(eq(heartbeatRuns.id, runId));
      return { warnings };
    }
  }
}
let queue = Promise.resolve();
process.on("message", ({ id, command }: { id: number; command: EndControllerCommand }) => {
  queue = queue.then(() => apply(command)).then(
    result => { process.send!({ id, result }); },
    error => { process.send!({ id, error: String(error) }); });
});
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });
