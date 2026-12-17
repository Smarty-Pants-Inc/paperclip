import { expect, it } from "vitest";
import type { ChatCatalogContext } from "../chat-catalog-contract.js";
import { findChatCatalogCase, loadChatCatalogImplementation } from "../chat-catalog-registry.js";

class StopAfterPolicy extends Error {}

it("the secret proposal scenario selects the approval policy through the policy route before its own setup", async () => {
  const descriptor = findChatCatalogCase("secrets.secret-proposal");
  expect(descriptor).toBeDefined();
  const implementation = await loadChatCatalogImplementation(descriptor!);
  const calls: Array<[string, string, unknown?]> = [];
  const route = "/api/companies/company-1/agent-secret-binding-policy";
  const api = {
    async get(path: string) {
      calls.push(["GET", path]);
      if (path === route) return { companyId: "company-1", mode: "automatic", personApprovalSecrets: [], revision: "rev-1" };
      throw new StopAfterPolicy();
    },
    async putSensitive(path: string, body: unknown) {
      calls.push(["PUT", path, body]);
      if (path === route) return { companyId: "company-1", mode: "approval", personApprovalSecrets: [], revision: "rev-2" };
      throw new StopAfterPolicy();
    },
  };
  const ctx = {
    input: { api, privateSecrets: [], fixtures: { company: { id: "company-1" }, agent: { id: "agent-1" } } },
  } as unknown as ChatCatalogContext;
  // The scenario's own setup goes on to read the lead; this fake stops it there.
  await expect(implementation.setup(ctx)).rejects.toBeInstanceOf(StopAfterPolicy);
  expect(calls.slice(0, 2)).toEqual([
    ["GET", route],
    ["PUT", route, { mode: "approval", expectedRevision: "rev-1" }],
  ]);
  expect(calls[2]).toEqual(["GET", "/api/agents/agent-1"]);
});
