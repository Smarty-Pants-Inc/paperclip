import { spawn } from "node:child_process";
import { join } from "node:path";

export type SecondControllerClaim = { kind: string; reason?: string; controllerGeneration?: number };

/**
 * A second controller in a process of its own. Loading the server's code there can take longer than the 30 seconds that a
 * statement of a run's call waits for a lock, and than the lease of a run lasts. A test that takes a run over during such a
 * wait therefore waits for `ready` before it makes the run.
 */
export function startSecondController(databaseUrl: string) {
  const child = spawn(process.execPath, ["--import", import.meta.resolve("tsx"), join(import.meta.dirname, "native-restart-claim-process.fork.ts")],
    { env: { ...process.env, PEER_DATABASE_URL: databaseUrl }, stdio: ["pipe", "pipe", "pipe"] });
  let out = "", errors = "";
  child.stdout.setEncoding("utf8").on("data", part => { out += part; });
  child.stderr.setEncoding("utf8").on("data", part => { errors += part; });
  const said = (line: RegExp) => new Promise<string>((resolve, reject) => {
    const look = () => { const found = line.exec(out); if (found) resolve(found[1] ?? ""); };
    child.stdout.on("data", look);
    child.once("error", reject).once("close", code => { look(); reject(new Error(`the second controller ended with ${code}: ${errors}`)); });
  });
  const ready = said(/^READY\n/m), claimed = said(/^PEER (.*)\n/m);
  // A test that ends early awaits neither.
  ready.catch(() => undefined);
  claimed.catch(() => undefined);
  return {
    ready,
    claim: async (runId: string) => {
      await ready;
      child.stdin.write(`${runId}\n`);
      return JSON.parse(await claimed) as SecondControllerClaim;
    },
    stop: async () => { child.kill("SIGKILL"); },
  };
}
