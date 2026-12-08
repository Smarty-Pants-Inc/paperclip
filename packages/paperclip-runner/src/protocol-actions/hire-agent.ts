// The hire route validates both choices together and tells the caller where to find them.
export const piHireChoices = {
  model: { description: "Required for Pi. Choose a provider/model string using the company skill hiring-models." },
  reasoningLevel: { description: "Required for Pi. Choose off, minimal, low, medium, high, xhigh, or max using the company skill hiring-models." },
} as const;

export const hireAgentDescription = "Create a persistent native Runner teammate who reports to you. For Pi, choose the teammate's model and reasoning level; other native hires inherit your runtime. Reuse a suitable teammate from list_agents when possible.";

/** Canonical definition and documentation for `hire_agent`. */
export const hireAgentAction = {
  id: "hire_agent",
  canonical: {
    operationId: "hire_agent",
    surfaces: ["live"],
    placement: "optional_agent_tool",
    optionalGroup: "delegation_dependencies",
    requiredClaims: ["delegation:agents:create"],
    taskModes: ["standard", "skill_test"],
    sideEffectClass: "company_write",
    idempotency: "required",
    disabledByDefault: false,
    realBindingStatus: "live_codex",
    realServiceBinding: "PaperclipRunnerToolAuthority",
    prpEvidence: "Authenticated PRP tool input/result and agent-hire state diff with activity record.",
    prpBindingStatus: "bound",
    legacyAliases: [],
  },
  documentation: {
    title: "Hire a native agent",
    description: hireAgentDescription,
    note: "Use list_agents first when a suitable teammate may already exist.",
  },
  examples: {
    call: {
      operationId: "hire_agent",
      input: { name: "Reviewer", role: "qa", model: "provider/model-id", reasoningLevel: "high" },
    },
    success: {
      ok: true,
      operationId: "hire_agent",
      result: {},
    },
  },
  live: {
    order: 15,
    descriptor: {
      schema: "paperclip.semantic-tool.v1",
      operationId: "hire_agent",
      version: 1,
      title: "Hire a native agent",
      description: hireAgentDescription,
      exposure: "optional",
      requiredClaims: ["delegation:agents:create"],
      allowedModes: ["standard", "skill_test"],
      inputSchema: {
        type: "object",
        properties: {
          name: { type: "string", minLength: 1, maxLength: 200 },
          ...piHireChoices,
          role: { type: "string", enum: ["ceo", "cto", "cmo", "cfo", "security", "engineer", "designer", "pm", "qa", "devops", "researcher", "general"] },
          title: { type: ["string", "null"], maxLength: 300 },
          capabilities: { type: ["string", "null"], maxLength: 2000 },
          instructions: { type: ["string", "null"], maxLength: 20000 },
        },
        required: ["name"],
        additionalProperties: false,
      },
      outputSchema: { type: "object", additionalProperties: true },
    },
  },
  scenario: null,
} as const;
