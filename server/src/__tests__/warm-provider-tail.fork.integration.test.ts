import { globSync, readFileSync, watch, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { expect } from "vitest";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until } from "./helpers/real-server.fork.js";

// Start the external provider's burst on the Runner's durable attach request, not a timer
// after the comment. Otherwise the idle Runner may have read the entire burst before attach.
realProcessIt("answers the next comment on the same provider through a late burst", async () => {
  const fixture = resolve(import.meta.dirname,
    "../../..", "packages/paperclip-runner/runner/crates/runner-core/tests/fixtures/talks-after-its-turn.fork.mjs");
  const server = await startServer();
  const { avery, companyId, agents, providerDir } = server;
  try {
    const dir = providerDir;
    const args = [dir, "burst", "", fakeCodexAppServer, "--state-file", join(dir, "state.json"), "--durable-turn-ids",
      "--record-process-start", "--call-log", join(dir, "calls")];
    // Only the disposable external CLI changes after the setup probes.
    writeFileSync(join(dir, "codex"), `#!${process.execPath}
process.argv.splice(2, 0, ...${JSON.stringify(args)});
import(${JSON.stringify(fixture)});
`, { mode: 0o755 });

    const task = await avery("create task", "POST", `/api/companies/${companyId}/issues`,
      { title: "The March figures", status: "backlog", assigneeAgentId: agents.warm });
    const ask = async (body: string, previous?: string) => {
      await avery("comment", "POST", `/api/issues/${task.id}/comments`, { body });
      return until("the comment's run to end", async () => {
        const runs = await avery<Array<{ runId: string; status: string }>>("runs", "GET", `/api/issues/${task.id}/runs`);
        return runs.find(row => row.runId !== previous && terminal.includes(row.status));
      });
    };
    const first = await ask("Please answer.");
    expect(first.status).toBe("succeeded");
    const calls = () => readFileSync(join(providerDir, "calls"), "utf8").split("\n");
    const starts = () => calls().filter(line => line.includes("process-start")).length;
    const turns = () => calls().filter(line => line.includes("turn/start")).length;
    const initial = { processes: starts(), turns: turns() };
    const home = join(providerDir, "../home");
    const state = globSync("**/control-plane/control-plane-state.json", { cwd: home })
      .map(file => join(home, file)).find(file => JSON.parse(readFileSync(file, "utf8")).identity.runId === first.runId);
    if (!state) throw new Error("no Runner control plane for the first run");
    const watcher = watch(dirname(state), () => {
      const command = JSON.parse(readFileSync(state, "utf8")).commands.at(-1);
      if (command?.type === "run.attach" && command.status === "pending") {
        watcher.close();
        writeFileSync(join(providerDir, "go"), "");
      }
    });
    const second = await ask("And for April?", first.runId).finally(() => watcher.close());
    const burst = readFileSync(join(providerDir, "sent"), "utf8");
    console.log("first", first.runId, first.status, "reply", second.runId, second.status,
      "burst pid", burst, "before", initial, "after", starts(), turns());
    expect(second.status).toBe("succeeded");
    expect(starts()).toBe(initial.processes);
    expect(turns()).toBe(initial.turns + 1);
  } finally {
    await server.stop();
  }
}, 600_000);
