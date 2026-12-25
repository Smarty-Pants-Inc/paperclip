import { parentPort, workerData } from "node:worker_threads";
import { createClient } from "@1password/sdk";
import { runOnePasswordOperation, type OnePasswordOperationInput } from "./operations.js";
import { encodeOnePasswordWorkerFailure, encodeOnePasswordWorkerResult, type OnePasswordWorkerMessage } from "./worker-result.js";

// The provider's isolated worker. It starts with an empty environment and receives the token and one operation in
// its worker data. It posts exactly one message: the serialized result, or a safe code.
const { token, input } = workerData as { token: string; input: OnePasswordOperationInput };
let client: Awaited<ReturnType<typeof createClient>> | null = null;
try {
  client = await createClient({ auth: token, integrationName: "Paperclip secrets provider", integrationVersion: "1.0.0" });
} catch {
  // The SDK refused the provider's token: a credential problem, whatever its text says.
  parentPort!.postMessage({ ok: false, code: "access_denied" } satisfies OnePasswordWorkerMessage);
}
if (client) {
  try {
    const result = await runOnePasswordOperation(client, input);
    parentPort!.postMessage(encodeOnePasswordWorkerResult(result, token));
  } catch (error) {
    parentPort!.postMessage(encodeOnePasswordWorkerFailure(error));
  }
}
