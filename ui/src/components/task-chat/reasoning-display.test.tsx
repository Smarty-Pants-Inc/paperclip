// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient } from "@tanstack/react-query";
import type { WorkspacePreference } from "@paperclipai/shared";
import { beforeEach, describe, expect, it, vi } from "vitest";

const state = vi.hoisted(() => ({ saved: undefined as unknown, client: undefined as unknown }));
vi.mock("@/hooks/useWorkspacePreferenceQuery", () => ({
  useWorkspacePreferenceQuery: () => ({ client: state.client, userId: "person", preference: { data: state.saved } }),
}));

import { FinishedReasoningDefault, ReasoningDisplayAgentContext, RunnerReasoningDisplay, useFinishedInlineReasoning, useInlineReasoning } from "./reasoning-display";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const Shown = () => <>{`${useInlineReasoning() ? "inline" : "folded"} while working, ${useFinishedInlineReasoning() ? "inline" : "folded"} after`}</>;

async function shown(saved: Partial<WorkspacePreference>) {
  state.saved = { userId: "person", coordinatorWorkspaceEnabled: true, timeZone: null, updatedAt: null, ...saved };
  const host = document.createElement("div");
  const root = createRoot(host);
  await act(async () => root.render(
    <FinishedReasoningDefault.Provider value="inline"><ReasoningDisplayAgentContext.Provider value="agent">
      <RunnerReasoningDisplay><Shown /></RunnerReasoningDisplay>
    </ReasoningDisplayAgentContext.Provider></FinishedReasoningDefault.Provider>));
  const text = host.textContent;
  await act(async () => root.unmount());
  return text;
}

describe("Show reasoning for a person who has not chosen", () => {
  beforeEach(() => { state.client = new QueryClient(); });

  it("is Inline unless the server's default says otherwise", async () => {
    expect(await shown({})).toBe("inline while working, inline after");
    expect(await shown({ reasoningDisplayDefault: "folded" })).toBe("folded while working, folded after");
  });

  it("never overrides the person's own choice for the agent", async () => {
    expect(await shown({ reasoningDisplayDefault: "folded", reasoningDisplay: { agent: "inline" } })).toBe("inline while working, inline after");
    expect(await shown({ reasoningDisplayDefault: "folded", reasoningDisplay: { other: "inline" } })).toBe("folded while working, folded after");
    expect(await shown({ reasoningDisplayDefault: "inline", reasoningDisplay: { agent: "folded" } })).toBe("folded while working, folded after");
  });
});
