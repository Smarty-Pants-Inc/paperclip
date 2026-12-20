import { afterAll, describe, expect, it } from "vitest";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  assertModelPolicy,
  loadModelPolicy,
  modelPolicyDigest,
  type ModelPolicy,
} from "./model-policy.js";

type Pick = { model: string; thinking: string; provider_family: "openai" | "anthropic" };
type RowInput = {
  class: string;
  v1_roles?: string[];
  v2_roles?: string[];
  v2_agents?: string[];
  v2_points: string[];
  allowed: Pick[];
};
type PolicyInput = {
  rows: ReturnType<typeof row>[];
  exceptions?: Record<string, unknown>[];
  floors?: Record<string, string>;
};

const root = mkdtempSync(join(tmpdir(), "model-policy-test-"));
afterAll(() => rmSync(root, { recursive: true, force: true }));

function row(input: RowInput) {
  return {
    class: input.class,
    v1_roles: input.v1_roles ?? [],
    v2_roles: input.v2_roles ?? [],
    v2_agents: input.v2_agents ?? [],
    v2_points: input.v2_points,
    allowed: input.allowed,
    reviewer_provider_differs_from_writer: false,
    workload: { id: `${input.class}-work`, text: `Made-up workload for ${input.class}.` },
  };
}

function policyTable(input: PolicyInput) {
  const body = {
    version: 1 as const,
    rows: input.rows,
    exceptions: input.exceptions ?? [],
    floors: input.floors ?? { "*": "low" },
  };
  return { ...body, sha256: modelPolicyDigest(body) };
}

function writePolicyFile(name: string, table: unknown): string {
  const file = join(root, name);
  writeFileSync(file, JSON.stringify(table, null, 2));
  return file;
}

function loadPolicy(name: string, table: ReturnType<typeof policyTable>): ModelPolicy {
  const file = writePolicyFile(name, table);
  const policy = loadModelPolicy({
    PAPERCLIP_MODEL_POLICY_FILE: file,
    PAPERCLIP_MODEL_POLICY_SHA256: table.sha256,
  });
  expect(policy).not.toBeNull();
  return policy!;
}

function expectPolicyRefusal(fn: () => void, details: Record<string, unknown>) {
  expect(fn).toThrow(expect.objectContaining({
    status: 422,
    details: expect.objectContaining({ code: "model_policy_required", ...details }),
  }));
}

describe("model policy", () => {
  it("refuses a file whose digest is not the configured PAPERCLIP_MODEL_POLICY_SHA256", () => {
    const table = policyTable({
      rows: [row({
        class: "engineer-task",
        v2_roles: ["engineer"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
    });
    const file = writePolicyFile("digest-policy.json", table);

    expect(loadModelPolicy({
      PAPERCLIP_MODEL_POLICY_FILE: file,
      PAPERCLIP_MODEL_POLICY_SHA256: table.sha256,
    })).not.toBeNull();

    const wrongExpected = "0".repeat(64);
    expect(() => loadModelPolicy({
      PAPERCLIP_MODEL_POLICY_FILE: file,
      PAPERCLIP_MODEL_POLICY_SHA256: wrongExpected,
    })).toThrow(expect.objectContaining({
      status: 503,
      details: { code: "model_policy_unavailable" },
      message: expect.stringContaining(`its sha256 is ${table.sha256}, not the configured ${wrongExpected}`),
    }));

    const tampered = { ...table, floors: { "*": "high" } };
    const tamperedFile = writePolicyFile("tampered-digest-policy.json", tampered);
    expect(() => loadModelPolicy({
      PAPERCLIP_MODEL_POLICY_FILE: tamperedFile,
      PAPERCLIP_MODEL_POLICY_SHA256: table.sha256,
    })).toThrow(expect.objectContaining({
      status: 503,
      details: { code: "model_policy_unavailable" },
      message: expect.stringContaining("hash to"),
    }));

    const { sha256: _sha256, ...withoutDigest } = table;
    const noDigestFile = writePolicyFile("no-digest-policy.json", withoutDigest);
    expect(() => loadModelPolicy({
      PAPERCLIP_MODEL_POLICY_FILE: noDigestFile,
      PAPERCLIP_MODEL_POLICY_SHA256: table.sha256,
    })).toThrow(expect.objectContaining({
      status: 503,
      details: { code: "model_policy_unavailable" },
    }));
  });

  it("admits a provider-family row only on that provider family", () => {
    const policy = loadPolicy("provider-family.json", policyTable({
      rows: [row({
        class: "engineer-task-openai",
        v2_roles: ["engineer"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
    }));
    const request = {
      point: "task_create" as const,
      role: "engineer",
      model: "openai/gpt-5.4",
      thinking: "high",
    };

    expect(() => assertModelPolicy(policy, { ...request, providerFamily: "openai" })).not.toThrow();
    expectPolicyRefusal(
      () => assertModelPolicy(policy, { ...request, providerFamily: "anthropic" }),
      { row: "engineer-task-openai", providerFamily: "anthropic", allowed: [] },
    );
    expect(() => assertModelPolicy(policy, { ...request, providerFamily: "anthropic" }))
      .toThrow(/is for the openai provider; this assignee's AI connection is anthropic/);
  });

  it("applies a row keyed by agent id only to that agent, refusing another agent with the same role", () => {
    const policy = loadPolicy("per-agent.json", policyTable({
      rows: [row({
        class: "agent-alpha-task",
        v2_agents: ["agent-alpha"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
    }));
    const request = {
      point: "task_create" as const,
      role: "engineer",
      model: "openai/gpt-5.4",
      thinking: "high",
      providerFamily: "openai",
    };

    expect(() => assertModelPolicy(policy, { ...request, agentId: "agent-alpha" })).not.toThrow();
    expectPolicyRefusal(
      () => assertModelPolicy(policy, { ...request, agentId: "agent-beta" }),
      { role: "engineer", agentId: "agent-beta", row: null },
    );
  });

  it("admits a dated exception before its date and refuses it after", () => {
    const policy = loadPolicy("dated-exception.json", policyTable({
      rows: [row({
        class: "engineer-task",
        v2_roles: ["engineer"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
      exceptions: [{
        seat_or_role: "engineer",
        model: "anthropic/claude-opus-4.5",
        thinking: "max",
        reason: "made-up dated exception",
        recorded_by: "made-up-approver",
        until: "2026-06-30",
        link: "https://example.test/approvals/1",
      }],
    }));
    const request = {
      point: "task_create" as const,
      role: "engineer",
      model: "anthropic/claude-opus-4.5",
      thinking: "max",
      providerFamily: "anthropic",
    };

    expect(() => assertModelPolicy(policy, {
      ...request,
      now: new Date("2026-06-29T12:00:00Z"),
    })).not.toThrow();
    expectPolicyRefusal(
      () => assertModelPolicy(policy, { ...request, now: new Date("2026-07-01T12:00:00Z") }),
      { row: "engineer-task", point: "task_create", role: "engineer" },
    );
  });

  it("distinguishes the hire and task_create points", () => {
    const policy = loadPolicy("points.json", policyTable({
      rows: [
        row({
          class: "engineer-hire",
          v2_roles: ["engineer"],
          v2_points: ["hire"],
          allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
        }),
        row({
          class: "engineer-task",
          v2_roles: ["engineer"],
          v2_points: ["task_create"],
          allowed: [{ model: "anthropic/claude-sonnet-4.5", thinking: "high", provider_family: "anthropic" }],
        }),
      ],
    }));
    const hireRequest = {
      role: "engineer",
      model: "openai/gpt-5.4",
      thinking: "high",
      providerFamily: "openai",
    };
    const taskRequest = {
      role: "engineer",
      model: "anthropic/claude-sonnet-4.5",
      thinking: "high",
      providerFamily: "anthropic",
    };

    expect(() => assertModelPolicy(policy, { ...hireRequest, point: "hire" })).not.toThrow();
    expect(() => assertModelPolicy(policy, { ...taskRequest, point: "task_create" })).not.toThrow();
    expectPolicyRefusal(
      () => assertModelPolicy(policy, { ...hireRequest, point: "task_create" }),
      { row: "engineer-task", point: "task_create", role: "engineer" },
    );
    expectPolicyRefusal(
      () => assertModelPolicy(policy, { ...taskRequest, point: "hire" }),
      { row: "engineer-hire", point: "hire", role: "engineer" },
    );
  });

  it("refuses a thinking level outside the entry's level", () => {
    const policy = loadPolicy("thinking-level.json", policyTable({
      rows: [row({
        class: "engineer-task",
        v2_roles: ["engineer"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
    }));
    const request = {
      point: "task_create" as const,
      role: "engineer",
      model: "openai/gpt-5.4",
      providerFamily: "openai",
    };

    expectPolicyRefusal(
      () => assertModelPolicy(policy, { ...request, thinking: "low" }),
      { row: "engineer-task", allowed: [{ model: "openai/gpt-5.4", thinking: "high" }] },
    );
    expect(() => assertModelPolicy(policy, { ...request, thinking: "low" }))
      .toThrow(expect.objectContaining({
        message: expect.stringContaining("Allowed for role engineer (row engineer-task) on its openai connection: openai/gpt-5.4 at high"),
      }));
    expectPolicyRefusal(
      () => assertModelPolicy(policy, { ...request, thinking: "off" }),
      { row: "engineer-task" },
    );
  });
});
