// @vitest-environment jsdom

// Fork: a runner segment (TaskChatRunnerTurn, drawn through `renderTurn`) mounts its own run's plugin
// embeds. Upstream's owner resolution only skips the active tail's run, so a run drawn by a runner segment
// that also has an agent reply bubble must still end up with exactly one embed viewer.

import { act, type ComponentProps } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { PluginChatTurnEmbeds } from "@/components/plugin-chat-embed/PluginChatTurnEmbeds";
import { ThemeProvider } from "../../context/ThemeContext";
import { TaskChatThreadView, resolvePluginEmbedRunByItemId } from "./TaskChatThreadView";
import type { TaskChatItem, TaskChatTurnItem } from "./task-chat-model";

vi.mock("@/components/plugin-chat-embed/PluginChatTurnEmbeds", () => ({
  PluginChatTurnEmbeds: ({ runId }: { runId: string | null | undefined }) =>
    runId ? <div data-testid="mock-plugin-chat-embed" data-run-id={runId} /> : null,
}));

function makeTurn(overrides: Partial<TaskChatTurnItem> & { id: string }): TaskChatTurnItem {
  return {
    kind: "turn",
    items: [],
    settled: true,
    standaloneHeader: true,
    summary: { toolCount: 1, added: 0, removed: 0 },
    ...overrides,
  };
}

function reply(id: string, sourceRunId: string): TaskChatItem {
  // Plain text: an id such as "msg-1" in the text would be drawn as a task link, which needs the app's providers.
  return { id, kind: "message", author: "agent", authorName: "Coder", text: "The agent's reply.", sourceRunId };
}

describe("plugin embeds when a runner segment and a reply bubble share a run", () => {
  let container: HTMLDivElement | null = null;
  let root: ReturnType<typeof createRoot> | null = null;

  afterEach(() => {
    if (root) {
      act(() => root!.unmount());
      root = null;
    }
    container?.remove();
    container = null;
  });

  function renderView(props: Partial<ComponentProps<typeof TaskChatThreadView>> & { items: TaskChatItem[] }) {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
    act(() => {
      root!.render(
        <ThemeProvider>
          <TaskChatThreadView scroll={false} {...props} />
        </ThemeProvider>,
      );
    });
    return container;
  }

  // What TaskChatThread's renderRunnerSegment does for a segment: draw it and mount its run's embeds.
  const renderSegment = (runIds: Record<string, string>) => (item: TaskChatTurnItem) =>
    runIds[item.id]
      ? (
        <div data-testid="runner-segment">
          <PluginChatTurnEmbeds runId={runIds[item.id]} />
        </div>
      )
      : undefined;

  it("mounts exactly one embed viewer for a run with a runner-segment turn and a reply bubble", () => {
    const host = renderView({
      items: [makeTurn({ id: "run-1:turn:0", sourceRunId: "run-1" }), reply("msg-final", "run-1")],
      renderTurn: renderSegment({ "run-1:turn:0": "run-1" }),
      runnerSegmentRunIdByItemId: new Map([["run-1:turn:0", "run-1"]]),
    });

    expect(host.querySelectorAll('[data-testid="runner-segment"]')).toHaveLength(1);
    const embeds = host.querySelectorAll('[data-testid="mock-plugin-chat-embed"]');
    expect(embeds).toHaveLength(1);
    expect(embeds[0]?.getAttribute("data-run-id")).toBe("run-1");
  });

  it("still gives a run without a runner segment its reply bubble's embed", () => {
    const host = renderView({
      items: [
        makeTurn({ id: "run-1:turn:0", sourceRunId: "run-1" }),
        reply("msg-1", "run-1"),
        reply("msg-2", "run-2"),
      ],
      renderTurn: renderSegment({ "run-1:turn:0": "run-1" }),
      runnerSegmentRunIdByItemId: new Map([["run-1:turn:0", "run-1"]]),
    });

    const runIds = [...host.querySelectorAll('[data-testid="mock-plugin-chat-embed"]')].map((node) =>
      node.getAttribute("data-run-id"),
    );
    expect(runIds.sort()).toEqual(["run-1", "run-2"]);
  });

  it("leaves a settled turn that no runner segment draws to the resolver", () => {
    const items: TaskChatItem[] = [makeTurn({ id: "run-1:turn", sourceRunId: "run-1" })];
    expect([...resolvePluginEmbedRunByItemId(items, null, new Set()).entries()]).toEqual([["run-1:turn", "run-1"]]);
    expect([...resolvePluginEmbedRunByItemId(items, null, new Set(["run-1"])).entries()]).toEqual([]);
  });
});
