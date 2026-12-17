import { describe, expect, it } from "vitest";
import type { Agent } from "@paperclipai/shared";
import { buildCoordinatorRecents } from "./coordinator-recents";

const agent = (id: string) => ({ id, companyId: "company-1", name: id }) as unknown as Agent;
const chat = (id: string, agentId: string) => ({ id, conversationAgentId: agentId, updatedAt: new Date("2026-12-17T06:00:00.000Z") });
const recents = (excludeAgentIds: string[] = []) => buildCoordinatorRecents({
  agents: [agent("own"), agent("stranger")], chats: [chat("c1", "own"), chat("c2", "stranger")],
  recentTasks: [], projects: [], projectVisits: { scope: "s", entries: {} }, scope: "s", excludeAgentIds,
});

/** Every chat has a row somewhere in the sidebar, so an unread one is never unmarked. */
describe("recents and unread chats", () => {
  it("lists a first digest's chat from an agent that was never visited and is nobody's main agent", () => {
    expect(recents(["own"]).flatMap(item => item.kind === "chat" ? [item.agent.id] : [])).toEqual(["stranger"]);
  });

  it("leaves the main agent's chat to the agents section", () => {
    expect(recents(["own"]).some(item => item.kind === "chat" && item.agent.id === "own")).toBe(false);
    expect(recents().filter(item => item.kind === "chat")).toHaveLength(2);
  });
});
