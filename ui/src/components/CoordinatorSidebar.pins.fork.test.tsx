// @vitest-environment jsdom

import { describe, expect, it } from "vitest";
import type { Agent } from "@paperclipai/shared";
import { Repeat } from "lucide-react";
import { agentChatPinKey } from "./AgentChatPin";
import { buildPinnedNavigationItems } from "./CoordinatorSidebar";

const agent = (id: string, name: string) => ({ id, companyId: "company-1", name, urlKey: name.toLowerCase().replace(/\W+/g, "-") }) as unknown as Agent;
const destinations = [{ to: "/routines", label: "Routines", icon: Repeat }];

/** An agent shown in the agents section is not repeated among the pins. */
describe("pinned navigation and the agents section", () => {
  const own = agent("a-own", "Own main"), other = agent("a-other", "Other main"), plain = agent("a-plain", "Plain agent");
  const pins = [agentChatPinKey("company-1", "a-own"), "/routines", agentChatPinKey("company-1", "a-other"), agentChatPinKey("company-1", "a-plain")];

  it("pins every agent when none is excluded", () => {
    expect(buildPinnedNavigationItems(pins, [own, other, plain], destinations).map(item => item.label))
      .toEqual(["Own main", "Routines", "Other main", "Plain agent"]);
  });

  it("leaves out a pinned agent that the agents section already shows, and keeps the rest in order", () => {
    const items = buildPinnedNavigationItems(pins, [own, other, plain], destinations, [], [], new Set(["a-own", "a-other"]));
    expect(items.map(item => item.label)).toEqual(["Routines", "Plain agent"]);
  });
});
