// Fork-only, native Runner lane. An operator-managed agy launch is recorded once, as a harness.diagnostic run
// event with code acpx_agy_launch, on the run a board reads over HTTP. The record names the executable by the
// fixed label `agy`, never by the operator's file name, and neither the stored events, the run log nor anything
// the stack wrote holds a secret-shaped executable name or the account's agy paths. The real server stack,
// native Runner and ACPX sidecar run one wake of the assigned agent against a stand-in agy
// (helpers/agy-operator-run.fork.ts). The harness uses the machine's own account, so this runs only on a
// disposable hosted CI machine.
//
// Before this change (the pull request's base) no launch record exists: each case fails at its first
// expectation, one stored acpx_agy_launch event, with none found.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  onDisposableCiMachine, STAND_IN_AGY_REPLY, standInAgy, startAgyOperatorRun, type AgyOperatorRun,
} from "./helpers/agy-operator-run.fork.js";

interface StoredRunEvent { eventType: string; payload?: { prpEvent?: { eventType?: string; payload?: Record<string, unknown> } } | null }

/**
 * The launch records among a run's events as GET /api/heartbeat-runs/{runId}/events returns them. The control
 * plane stores each Runner event whole under payload.prpEvent, so the diagnostic's code and message are in
 * payload.prpEvent.payload.
 */
function launchRecords(body: unknown): Array<{ code: string; message: string }> {
  return ((Array.isArray(body) ? body : []) as StoredRunEvent[])
    .filter(event => event.eventType === "harness.diagnostic" && event.payload?.prpEvent?.eventType === "harness.diagnostic")
    .map(event => event.payload!.prpEvent!.payload ?? {})
    .filter((payload): payload is { code: string; message: string } => payload.code === "acpx_agy_launch" && typeof payload.message === "string");
}

/** The ACP launches the stand-in itself logged (one line per start, `--version` and `login --status` included). */
async function acpLaunches(run: AgyOperatorRun) {
  const lines = (await readFile(join(run.home, ".gemini", "launches"), "utf8")).trim().split("\n");
  return lines.map(line => JSON.parse(line) as Array<string | null>).filter(entry => entry[1] === "--settings");
}

/** The run's events and log over HTTP, both answered and not empty. */
async function readBack(run: AgyOperatorRun) {
  const events = await run.get(`/api/heartbeat-runs/${run.runId}/events?limit=1000`);
  const log = await run.get(`/api/heartbeat-runs/${run.runId}/log`);
  expect(events.status).toBe(200);
  expect(Array.isArray(events.body) && events.body.length > 0).toBe(true);
  expect(log.status).toBe(200);
  expect(log.text.length > 0).toBe(true);
  return { events, log };
}

describe.skipIf(!onDisposableCiMachine)("operator-managed agy launch record, read back over HTTP", () => {
  it("stores exactly one record for the one launch, with the fixed label, the update switch and the binary digest", async () => {
    const run = await startAgyOperatorRun();
    try {
      const { events } = await readBack(run);
      const records = launchRecords(events.body);
      expect(records).toHaveLength(1);
      const launches = await acpLaunches(run);
      expect(launches).toHaveLength(1);
      expect(launches[0]![0]).toBe("true");
      const facts = JSON.parse(records[0]!.message) as { argv: string[]; updateSwitch: unknown; binarySha256: string };
      expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
      expect(facts.argv[0]).toBe("agy");
      expect(facts.argv.slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
      expect(facts.argv.slice(facts.argv.indexOf("--gemini-dir"), facts.argv.indexOf("--gemini-dir") + 2)).toEqual(["--gemini-dir", ".gemini"]);
      expect(facts.updateSwitch).toEqual({ AGY_CLI_DISABLE_AUTO_UPDATE: "true" });
      expect(facts.binarySha256).toBe(createHash("sha256").update(standInAgy()).digest("hex"));
      expect(records[0]!.message.includes(`${run.home}/`)).toBe(false);
    } finally { await run.close(); }
  }, 300_000);

  it("never stores or prints the operator's executable name or the account's agy paths", async () => {
    const marker = "PCMARKER5b8e21f04c7d";
    const run = await startAgyOperatorRun({ executableName: `agy token=${marker}` });
    try {
      const { events, log } = await readBack(run);
      // The record is there first, so the absence checks below look at a run that has it.
      const records = launchRecords(events.body);
      expect(records).toHaveLength(1);
      expect((JSON.parse(records[0]!.message) as { argv: string[] }).argv[0]).toBe("agy");
      expect(await acpLaunches(run)).toHaveLength(1);
      // Positive controls: the same searches find the stand-in's reply in the events and the log, and the record
      // in the log.
      expect(events.text.includes(STAND_IN_AGY_REPLY)).toBe(true);
      expect(log.text.includes(STAND_IN_AGY_REPLY)).toBe(true);
      expect(log.text.includes("acpx_agy_launch")).toBe(true);
      // Booleans only. The marker (in the executable's file name) and the account's agy directory reach neither
      // the stored events, the run log nor the stack's own output (the Runner keeps a sidecar's stderr lines for
      // its failure reports, which reach these).
      const agyDirectory = join(run.home, ".gemini");
      for (const text of [events.text, log.text, run.stderr(), run.stdout()]) {
        expect(text.includes(marker)).toBe(false);
        expect(text.includes(agyDirectory)).toBe(false);
      }
    } finally { await run.close(); }
  }, 300_000);
});
