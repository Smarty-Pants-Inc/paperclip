import {
  chatSlackManagerGrants, chatSlackRegistrations, companyObservability,
  companySecretBindingApprovalRequirements, companySecretBindingUnsortedSecrets,
  companySecretBindings, companySecretPolicyBindings, companySecretProposals, companySecretVersions,
  connectionGrants, googlePendingRevocations, grokBotRoutines, managedAgentProfiles,
  routineTriggers, secretAccessEvents, tailscaleConnections, toolConnections,
} from "@paperclipai/db";

/**
 * Inventory of company-secret references, checked against PostgreSQL in the
 * binding-policy integration suite. Only actual credential holders require a
 * person: history, policy marks and ordinary agent bindings are not holders.
 */
export const secretReferenceColumns = [
  { column: toolConnections.credentialSecretRefs, kind: "refs" },
  { column: toolConnections.credentialRefs, kind: "refs" },
  { column: connectionGrants.credentialSecretRefs, kind: "refs" },
  { column: companySecretBindings.secretId, kind: "connection_binding" },
  { column: chatSlackRegistrations.secretIds, kind: "map" },
  { column: chatSlackManagerGrants.accessSecretId, kind: "id" },
  { column: chatSlackManagerGrants.refreshSecretId, kind: "id" },
  { column: companyObservability.credentialsSecretId, kind: "id" },
  { column: googlePendingRevocations.sourceSecretId, kind: "id" },
  { column: grokBotRoutines.secretId, kind: "id" },
  { column: managedAgentProfiles.apiKeySecretId, kind: "id" },
  { column: routineTriggers.secretId, kind: "id" },
  { column: tailscaleConnections.secretId, kind: "id" },
  { column: companySecretBindingApprovalRequirements.secretId, kind: "metadata" },
  { column: companySecretBindingUnsortedSecrets.secretId, kind: "metadata" },
  { column: companySecretPolicyBindings.secretId, kind: "metadata" },
  { column: companySecretProposals.secretId, kind: "metadata" },
  { column: companySecretProposals.createdSecretId, kind: "metadata" },
  { column: companySecretVersions.secretId, kind: "metadata" },
  { column: secretAccessEvents.secretId, kind: "metadata" },
] as const;
