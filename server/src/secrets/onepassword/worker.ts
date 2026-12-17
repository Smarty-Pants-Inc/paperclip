import { parentPort, workerData } from "node:worker_threads";
import { createClient } from "@1password/sdk";
import { runOnePasswordOperation, type OnePasswordOperationInput } from "./operations.js";
import { encodeOnePasswordWorkerFailure, encodeOnePasswordWorkerResult } from "./worker-result.js";

// The provider's isolated worker. It starts with an empty environment and receives the token and one operation in
// its worker data. It posts exactly one message: the serialized result, or a safe code.
const { token, input } = workerData as { token: string; input: OnePasswordOperationInput };
try {
  const client = await createClient({ auth: token, integrationName: "Paperclip secrets provider", integrationVersion: "1.0.0" });
  const result = await runOnePasswordOperation(client, input);
  parentPort!.postMessage(encodeOnePasswordWorkerResult(result, token));
} catch (error) {
  parentPort!.postMessage(encodeOnePasswordWorkerFailure(error));
}
