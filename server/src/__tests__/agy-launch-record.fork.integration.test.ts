// Fork-only, native Runner lane. An operator-managed agy launch is recorded once, as a harness.diagnostic run
// event with code acpx_agy_launch, on the run a board reads over HTTP. The record names the executable by the
// fixed label `agy`, never by the operator's file name, and neither the stored events, the run log nor anything
// the stack wrote to stderr holds a secret-shaped executable name. The real server stack, native Runner and ACPX
// sidecar run one wake of the assigned agent against a stand-in agy (helpers/agy-operator-run.fork.ts). The
// harness uses the machine's own account, so this runs only on a disposable hosted CI machine.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { onDisposableCiMachine, standInAgy, startAgyOperatorRun, type AgyOperatorRun } from "./helpers/agy-operator-run.fork.js";

interface RunEvent { eventType: string; payload?: Record<string, unknown> | null }

function launchRecords(body: unknown): RunEvent[] {
  return ((Array.isArray(body) ? body : []) as RunEvent[])
    .filter(event => event.eventType === "harness.diagnostic" && event.payload?.code === "acpx_agy_launch");
}

/** The ACP launches the stand-in itself logged (one line per start, `--version` and `login --status` included). */
async function acpLaunches(run: AgyOperatorRun) {
  const lines = (await readFile(join(run.home, ".gemini", "launches"), "utf8")).trim().split("\n");
  return lines.map(line => JSON.parse(line) as Array<string | null>).filter(entry => entry[1] === "--settings");
}

describe.skipIf(!onDisposableCiMachine)("operator-managed agy launch record, read back over HTTP", () => {
  it("stores exactly one record for the one launch, with the fixed label, the update switch and the binary digest", async () => {
    const run = await startAgyOperatorRun();
    try {
      const events = await run.get(`/api/heartbeat-runs/${run.runId}/events?limit=1000`);
      expect(events.status).toBe(200);
      const launches = await acpLaunches(run);
      expect(launches).toHaveLength(1);
      expect(launches[0]![0]).toBe("true");
      const records = launchRecords(events.body);
      expect(records).toHaveLength(1);
      const facts = JSON.parse(String(records[0]!.payload!.message)) as { argv: string[]; updateSwitch: unknown; binarySha256: string };
      expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
      expect(facts.argv[0]).toBe("agy");
      expect(facts.argv.slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
      expect(facts.updateSwitch).toEqual({ AGY_CLI_DISABLE_AUTO_UPDATE: "true" });
      expect(facts.binarySha256).toBe(createHash("sha256").update(standInAgy()).digest("hex"));
      // No path under the account home survives in the record.
      expect(String(records[0]!.payload!.message).includes(`${run.home}/`)).toBe(false);
    } finally { await run.close(); }
  }, 300_000);

  it("never stores or prints the operator's executable name, even one that holds a token", async () => {
    const marker = "PCMARKER5b8e21f04c7d";
    const run = await startAgyOperatorRun({ executableName: `agy token=${marker}` });
    try {
      const events = await run.get(`/api/heartbeat-runs/${run.runId}/events?limit=1000`);
      expect(events.status).toBe(200);
      expect(await acpLaunches(run)).toHaveLength(1);
      const records = launchRecords(events.body);
      expect(records).toHaveLength(1);
      expect((JSON.parse(String(records[0]!.payload!.message)) as { argv: string[] }).argv[0]).toBe("agy");
      const log = await run.get(`/api/heartbeat-runs/${run.runId}/log`);
      // Booleans only: the marker reaches neither the stored events, the run log nor the stack's own output
      // (the Runner keeps a sidecar's stderr lines for its failure reports, which reach these).
      expect(events.text.includes(marker)).toBe(false);
      expect(log.text.includes(marker)).toBe(false);
      expect(run.stderr().includes(marker)).toBe(false);
      expect(run.stdout().includes(marker)).toBe(false);
    } finally { await run.close(); }
  }, 300_000);
});
