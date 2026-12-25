// Disposable controller for the claim crash test. The parent owns the database and may kill this process.
import { createServer } from "node:http";
import { once } from "node:events";
import { closeRegisteredClients, createDb } from "@paperclipai/db";
import { registerRunnerPrpAuthority, setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import type { buildNativeExecutionInput } from "../../services/native-runtime/native-execution-input.js";
import { claimNativeRestartRecoveries } from "../../services/native-runtime/native-restart-recovery.js";
import { executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";
import { createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";

type Transport = NonNullable<Parameters<typeof createRunnerdCodexTransport>[0]>;

export type ClaimWorkerInput = {
  connectionString: string;
  execution: ReturnType<typeof buildNativeExecutionInput>;
  /** Take the run over as a restarted server does, before the executor claims it. */
  restarted: boolean;
  transport: Pick<Transport, "runnerBinary" | "codexCommand" | "codexArgs" | "stateDirectory" | "lifecyclePolicy">
    & { prpIdentity: NonNullable<Transport["prpIdentity"]> };
};
export type ClaimWorkerMessage = { claimed: true } | { exitCode: number | null; recovery: string | null } | { error: string };

const send = (message: ClaimWorkerMessage) => new Promise<void>(resolve => process.send!(message, () => resolve()));
const [{ connectionString, execution, restarted, transport }] = await once(process, "message") as [ClaimWorkerInput];
const { companyId, runId } = execution.binding;
const db = createDb(connectionString);
const api = createServer();
registerLocalRuntimeApiServer(api);
await new Promise<void>(resolve => api.listen(0, "127.0.0.1", resolve));
setupRunnerPrpWebSocketServer(api);
const environment = { PATH: process.env.PATH, HOME: process.env.HOME, CODEX_HOME: process.env.CODEX_HOME };
const bundle = createRunnerdCodexTransport({ ...transport, environment, sourceCodexHome: process.env.CODEX_HOME,
  runtimeContext: execution.runtimeContext, runnerRuntimeContext: execution.runtimeContext,
  controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
const { runnerInstanceId } = transport.prpIdentity;
let outcome: ClaimWorkerMessage;
try {
  const [recovery] = restarted ? await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [runId] }) : [];
  if (restarted && recovery?.kind !== "bootstrap_incomplete") throw new Error(`Unexpected recovery ${JSON.stringify(recovery)}`);
  const claim = recovery?.kind === "bootstrap_incomplete" ? recovery : undefined;
  const result = await executePaperclipNativeSession({ db, execution, runnerInstanceId, useRunnerd: true,
    backend: createNativeSessionBackend(execution, { runnerInstanceId, environment, codexTransportFactory: () => bundle.transport }),
    ...(claim ? { leaseOwner: claim.leaseOwner, restartRecovery: claim } : {}),
    // The claim has committed and no provider work has started: let the parent look at it first.
    onExecutionLeaseAcquired: async () => {
      const proceed = once(process, "message");
      await send({ claimed: true });
      await proceed;
    },
  });
  outcome = { exitCode: result.exitCode, recovery: claim?.kind ?? null };
} catch (error) {
  outcome = { error: error instanceof Error ? error.stack ?? error.message : String(error) };
} finally {
  await bundle.transport.close().catch(() => undefined);
  api.closeAllConnections();
  api.close();
  await closeRegisteredClients(connectionString, { scope: "database" });
}
await send(outcome);
process.exit(0);
