import { z } from "zod";

const repositoryPattern = /^[a-z0-9][a-z0-9-]*\/[a-z0-9_.-]+$/i;
const bindingsSchema = z.array(z.object({
  companyId: z.string().uuid(),
  agentId: z.string().uuid(),
  connectionId: z.string().uuid(),
  repository: z.string().regex(repositoryPattern),
}).strict());

/** Instance-operator consent, not request arguments or agent-editable settings. */
export function githubIssueReadBindingsFromEnv(value: string | undefined) {
  if (!value?.trim()) return [];
  try {
    return bindingsSchema.parse(JSON.parse(value)).map(binding => ({
      companyId: binding.companyId.toLowerCase(),
      agentId: binding.agentId.toLowerCase(),
      connectionId: binding.connectionId.toLowerCase(),
      repository: binding.repository.toLowerCase(),
    }));
  } catch {
    throw new Error("PAPERCLIP_GITHUB_ISSUE_READ_BINDINGS must be an array of company, agent, connection and repository bindings");
  }
}

/** Match the same explicit owner/repo arguments the GitHub MCP issue_read tool sends. */
export function githubIssueReadRepository(toolName: string | null | undefined, parameters: unknown) {
  if (toolName !== "issue_read" || !parameters || typeof parameters !== "object" || Array.isArray(parameters)) return;
  const { method, owner, repo } = parameters as Record<string, unknown>;
  if (method !== "get" || typeof owner !== "string" || typeof repo !== "string") return;
  const repository = `${owner}/${repo}`;
  if (repositoryPattern.test(repository)) return repository.toLowerCase();
}
