import { describe, expect, it } from "vitest";
import type { AgentSecretBindingPolicyMode, AgentSecretBindingPolicyView } from "@paperclipai/shared";
import { agentAccessPolicyChange } from "./agent-access-policy-change";

const saved: AgentSecretBindingPolicyView = {
  companyId: "company-1",
  mode: "approval",
  personApprovalSecrets: [{ id: "secret-a", name: "client/a", key: "a" }],
  revision: "rev-1",
};

/** The request body as the API client sends it (JSON drops undefined parts). */
const sent = (mode: AgentSecretBindingPolicyMode, markedIds: string[]) => {
  const change = agentAccessPolicyChange(saved, mode, markedIds);
  return change === null ? null : JSON.parse(JSON.stringify(change));
};

describe("agentAccessPolicyChange", () => {
  it("sends only a changed mode, never the marks the form read", () => {
    expect(sent("automatic", ["secret-a"])).toStrictEqual({ expectedRevision: "rev-1", mode: "automatic" });
  });

  it("sends changed marks with the revision they were read at", () => {
    expect(sent("approval", ["secret-a", "secret-b"])).toStrictEqual({
      expectedRevision: "rev-1",
      personApprovalSecretIds: ["secret-a", "secret-b"],
    });
  });

  it("sends both when both changed, and nothing when neither did", () => {
    expect(sent("automatic", [])).toStrictEqual({
      expectedRevision: "rev-1",
      mode: "automatic",
      personApprovalSecretIds: [],
    });
    expect(sent("approval", ["secret-a"])).toBeNull();
  });
});
