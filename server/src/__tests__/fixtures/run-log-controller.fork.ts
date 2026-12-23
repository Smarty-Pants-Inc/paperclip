// Fork-only. A controller process for run-log-background-flush.fork.integration.test.ts. It owns one run the way heartbeat does:
// the real recorder over the real store and S3 provider, and the real control-plane port, which commits each event before the log
// gets it. The test drives it over IPC, and can kill it at any moment.
import { eq } from "drizzle-orm";
import { createDb, heartbeatRuns } from "@paperclipai/db";
import { createHeartbeatRunOutput } from "../../services/heartbeat/run-output.js";
import { formatNativeRunLogEvent } from "../../services/native-runtime/native-run-log-export.js";
import { PaperclipControlPlanePort } from "../../services/native-runtime/paperclip-control-plane-port.js";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { getRunLogStore } from "../../services/run-log-store.js";
import { publishLiveEvent } from "../../services/live-events.js";
import { buildHeartbeatRunStatusLiveEventPayload } from "../../services/heartbeat-run-status-payload.js";
import { registerRunLogWatch } from "../../services/run-log-watch.fork.js";
import { registerCrossProcessLiveEvents } from "../../realtime/cross-process-live-events.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";

export type ControllerCommand =
  | { do: "event"; event: PrpEvent }
  | { do: "line"; text: string }
  | { do: "unknown-kind"; text: string; sourceCursor: number }
  | { do: "stop" }
  | { do: "server-shutdown" }
  | { do: "finish"; endAll?: boolean };

type Binding = ConstructorParameters<typeof PaperclipControlPlanePort>[1];
const { databaseUrl, runId, chat, deaf, binding, others } = JSON.parse(process.env.RUN_LOG_CONTROLLER!) as {
  databaseUrl: string; runId: string; chat?: boolean; deaf?: boolean; binding: Binding; others?: Binding[];
};
const db = createDb(databaseUrl);
await startCrossProcessWork(db, databaseUrl, () => true);
const live = registerCrossProcessLiveEvents(db);
await live.ready;
// A process that cannot hear who watches is the same process without this line.
const watch = deaf ? undefined : registerRunLogWatch(db);

const store = getRunLogStore();
const stop = new AbortController();
async function own(binding: Binding) {
  const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, binding.runId));
  const output = createHeartbeatRunOutput(db, {
    run: run!, runId: binding.runId, issueId: null, runLogStore: store, chat,
    identityRedactor: { chunk: (_stream, chunk) => chunk, redact: value => value },
    secretKeys: new Set(), appendRunEvent: async () => undefined as never,
    getCurrentUserRedactionOptions: async () => ({ enabled: false }),
    assertWriterAuthority: async () => undefined,
    signal: stop.signal,
  });
  const recorder = await output.begin(run!);
  const port = new PaperclipControlPlanePort(db, binding, {
    onCommittedEvent: (event, cursor) => recorder.onPersistedNativeLog!(cursor, formatNativeRunLogEvent(event)),
  });
  return { output, recorder, port };
}
const first = await own(binding);
const { output, recorder } = first;
const owners = new Map([[runId, first]]);
for (const other of others ?? []) owners.set(other.runId, await own(other));

async function apply(command: ControllerCommand): Promise<unknown> {
  switch (command.do) {
    case "event": return (await owners.get(command.event.runId)!.port.appendEvent(command.event)).cursor;
    case "line": return recorder.onLog("stderr", command.text);
    case "unknown-kind":
      return void (await store.enqueue!(output.handle!, { stream: "stdout", chunk: command.text, ts: new Date().toISOString(),
        kind: "added_later", sourceCursor: command.sourceCursor })).committed.catch(() => undefined);
    // What the server does first when it is told to stop.
    case "server-shutdown": return watch!.stop();
    case "stop": return stop.abort(new Error("stopped by a person"));
    case "finish": {
      const ids = command.endAll ? [...owners.keys()] : [runId];
      const [summary] = await Promise.all(ids.map(async id => {
        const runOutput = owners.get(id)!.output;
        const result = await store.finalize(runOutput.handle!);
        // As in run completion, flush before marking the run ended: live pieces can still be waiting on progress.
        await runOutput.flushOutputProgress({ force: true });
        const [ended] = await db.update(heartbeatRuns).set({ status: "succeeded", logBytes: result.bytes, logSha256: result.sha256 })
          .where(eq(heartbeatRuns.id, id)).returning();
        if (command.endAll) publishLiveEvent({ companyId: ended!.companyId, type: "heartbeat.run.status",
          payload: buildHeartbeatRunStatusLiveEventPayload(ended!) });
        return result;
      }));
      await live.stop();
      return summary;
    }
  }
}
let queue = Promise.resolve();
process.on("message", ({ id, command }: { id: number; command: ControllerCommand }) => {
  queue = queue.then(() => apply(command)).then(
    result => { process.send!({ id, at: Date.now(), result }); },
    error => { process.send!({ id, error: String(error) }); });
});
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });
