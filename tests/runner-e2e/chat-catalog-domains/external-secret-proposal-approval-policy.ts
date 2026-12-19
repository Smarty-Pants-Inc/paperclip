// Fork-only setup for the secret proposal scenario. A company Paperclip creates
// takes the agent secret binding policy `automatic`, so the lead's binding of an
// existing company secret onto its report would apply with no person. This
// scenario checks a person's card and decisions, so its company first selects
// `approval` through the same policy route a company admin uses in Settings.
// The scenario's own setup, act and grade run unchanged.
import type { ChatCatalogCase, ChatCatalogContext } from "../chat-catalog-contract.js";
import type { AgentSecretBindingPolicyView } from "../../../packages/shared/src/types/secrets.js";
import { secretProposalExternalCases as scenarioCases } from "./external-secret-proposal.js";

export async function selectApprovalPolicy(ctx: ChatCatalogContext): Promise<void> {
  const route = `/api/companies/${ctx.input.fixtures.company.id}/agent-secret-binding-policy`;
  const read = await ctx.input.api.get<AgentSecretBindingPolicyView>(route);
  const saved = await ctx.input.api.putSensitive<AgentSecretBindingPolicyView>(route, {
    mode: "approval",
    expectedRevision: read.revision,
  });
  if (saved.mode !== "approval") throw new Error("Secret proposal scenario requires the company's approval policy");
}

export const secretProposalExternalCases: ChatCatalogCase[] = scenarioCases.map((row) => ({
  ...row,
  async setup(ctx: ChatCatalogContext) {
    await selectApprovalPolicy(ctx);
    return row.setup(ctx);
  },
}));
