import { describe, expect, it } from "vitest";
import { isToolCompletedEvent } from "./steering-retry-trigger.js";

// The tool boundary the steering retry waits for, on the event names the Runner really emits. Pi's Runner reports every tool call it ends (Bash, its builtins, Paperclip's dynamic tools and
// assigned MCP tools) as `tool.execution.completed` (packages/paperclip-runner/.../provider_events.rs, schema paperclip.tool.execution.v1), not as an `item.completed` of a tool kind.
describe("the tool boundary that retries a steer", () => {
  it("is a tool.execution.completed event, whatever the tool", () => {
    for (const payload of [{ toolKind: "bash" }, { toolKind: "builtin" }, { toolKind: "dynamic" }, { toolKind: "mcp" }, {}]) {
      expect(isToolCompletedEvent({ eventType: "tool.execution.completed", payload })).toBe(true);
    }
  });

  it("is not the start or the progress of a tool, nor a message", () => {
    expect(isToolCompletedEvent({ eventType: "tool.execution.started", payload: {} })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "tool.execution.progressed", payload: {} })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "agentMessage" } })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "userMessage" } })).toBe(false);
  });

  it("still counts a completed tool item of the item stream", () => {
    for (const kind of ["commandExecution", "builtinToolCall", "dynamicToolCall", "mcpToolCall", "fileChange"]) {
      expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind } })).toBe(true);
    }
  });
});
