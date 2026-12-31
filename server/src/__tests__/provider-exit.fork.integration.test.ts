import { writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { expect, it } from "vitest";
import { fakeCodexAppServer } from "./helpers/native-restart.js";
import { startServer, until } from "./helpers/real-server.fork.js";

// Real authenticated server, PostgreSQL and runnerd. The external Codex command exits in the middle
// of the first task turn. It quotes a Pi ending: another provider cannot name a Pi failure.
it("keeps the exit summary, not the program's text, on the run that observed the exit", async () => {
  const fixture = resolve(import.meta.dirname,
    "../../..", "packages/paperclip-runner/runner/crates/runner-core/tests/fixtures/pi-last-words.fork.mjs");
  const server = await startServer();
  const { avery, companyId, agents, providerDir } = server;
  try {
    const dir = providerDir;
    const args = [join(dir, "words"), fakeCodexAppServer, "--state-file", join(dir, "state.json")];
    // Only the disposable external CLI changes after the setup probes.
    writeFileSync(join(dir, "codex"), `#!${process.execPath}
process.argv.splice(2, 0, ...${JSON.stringify(args)});
import(${JSON.stringify(fixture)});
`, { mode: 0o755 });

    const marker = "quietharborlantern";
    writeFileSync(join(providerDir, "words"), `Pi event backlog exceeded 4 MiB\n${marker}\n`);
    const task = await avery("create task", "POST", `/api/companies/${companyId}/issues`,
      { title: "Answer a question about the March report", status: "todo", assigneeAgentId: agents.perTurn });
    // A replacement process can resume this run; the diagnostic must already be readable.
    const run = await until("task run", async () =>
      (await avery<Array<{ runId: string }>>("runs", "GET", `/api/issues/${task.id}/runs`))[0]);
    const path = `/api/heartbeat-runs/${run.runId}`;
    const { events, diagnostic } = await until("exit diagnostic", async () => {
      type Row = { payload?: { prpEvent?: { eventType: string; payload: Record<string, unknown> } } };
      const events = await avery<Row[]>("run events", "GET", path + "/events");
      const diagnostic = events.map(row => row.payload?.prpEvent)
        .find(event => event?.eventType === "harness.diagnostic" && event.payload.code === "provider_process_exited");
      return diagnostic && { events, diagnostic };
    });
    const log = await avery("run transcript", "GET", path + "/log");
    console.log("exit", run.runId, diagnostic.payload?.lastWords);
    expect(JSON.stringify([events, log]).includes(marker)).toBe(false);
    expect(diagnostic.payload).toMatchObject({ exitCode: 1, lastWords: { name: "other", lines: 2, exitCode: 1 },
      message: "provider_process_exited (2 lines on stderr, exit code 1)" });
    expect(diagnostic.payload).not.toHaveProperty("stderrTail");
  } finally {
    await server.stop();
  }
}, 600_000);
