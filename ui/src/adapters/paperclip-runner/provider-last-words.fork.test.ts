import { describe, expect, it } from "vitest";
import { paperclipRunnerUIAdapter } from "./index";

const drawn = (payload: Record<string, unknown>) => paperclipRunnerUIAdapter.createStdoutParser!().parseLine(JSON.stringify({
  type: "paperclip.prp.event", event: { runId: "run-1", turnId: "turn-1", eventType: "harness.diagnostic",
    payload: { provider: "pi_rpc", code: "provider_process_exited", exitCode: 1, ...payload } },
}), "2026-12-25T07:00:00.000Z").map(entry => "text" in entry ? entry.text : entry);

describe("a provider that ended itself in a turn", () => {
  it("shows the name of the ending beside the exit", () => {
    expect(drawn({ lastWords: { name: "event_backlog", lines: 1, exitCode: 1 } })).toEqual(["Runner: provider_process_exited (event_backlog)"]);
  });

  it("shows how much it wrote when the ending has no name", () => {
    expect(drawn({ lastWords: { name: "other", lines: 3, exitCode: 1 } }))
      .toEqual(["Runner: provider_process_exited (3 lines on stderr, exit code 1)"]);
    expect(drawn({ lastWords: { name: "other", lines: 0, exitCode: null } }))
      .toEqual(["Runner: provider_process_exited (0 lines on stderr, exit code none)"]);
  });

  it("draws an older Runner's exit as before, and nothing that isn't a name", () => {
    for (const lastWords of [undefined, null, "event_backlog", { name: "Bearer made-up" }, { name: "x".repeat(33) }, { name: 7 }]) {
      expect(drawn({ lastWords })).toEqual(["Runner: provider_process_exited"]);
    }
    expect(drawn({ code: "semantic_tool_denied", lastWords: { name: "event_backlog" } })).toEqual(["Runner: semantic_tool_denied"]);
  });
});
