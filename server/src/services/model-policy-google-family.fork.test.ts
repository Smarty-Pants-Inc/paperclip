import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assertModelPolicy, loadModelPolicy, modelPolicyDigest, type ModelPolicy } from "./model-policy.js";
import { assertAdapterHireModelPolicy } from "../adapters/adapter-hire-model-selection.js";

/**
 * Fork: a policy row may admit a Google (Gemini) connection's pick. Before, a 'google' pick made the whole pinned
 * policy invalid, so every hire and task assignment was refused, and a Google assignee was offered the other
 * providers' picks. Made-up policy files in a temporary directory; no server, no secret.
 */
const root = mkdtempSync(join(tmpdir(), "model-policy-google-"));
afterAll(() => rmSync(root, { recursive: true, force: true }));

type Pick = { model: string; thinking: string; provider_family: string };

function loadPolicy(name: string, allowed: Pick[]): ModelPolicy {
  const body = {
    version: 1 as const,
    rows: [{
      class: "designer",
      v1_roles: [],
      v2_roles: ["designer"],
      v2_agents: [],
      v2_points: ["hire", "task_create"],
      allowed,
      reviewer_provider_differs_from_writer: false,
      workload: { id: "designer-work", text: "Made-up design work." },
    }],
    exceptions: [],
    floors: { "*": "low" },
  };
  const table = { ...body, sha256: modelPolicyDigest(body) };
  const file = join(root, name);
  writeFileSync(file, JSON.stringify(table, null, 2));
  const policy = loadModelPolicy({ PAPERCLIP_MODEL_POLICY_FILE: file, PAPERCLIP_MODEL_POLICY_SHA256: table.sha256 });
  expect(policy).not.toBeNull();
  return policy!;
}

const googlePick = { model: "google/gemini-made-up-pro", thinking: "xhigh", provider_family: "google" };
const anthropicPick = { model: "anthropic/claude-made-up", thinking: "high", provider_family: "anthropic" };

describe("model policy with a Google pick", () => {
  it("loads a policy whose row admits a Google pick", () => {
    expect(loadPolicy("google-only.json", [googlePick]).rows[0]!.allowed).toEqual([googlePick]);
  });

  it("admits the Google pick on a Google connection and refuses the other provider's pick there", () => {
    const policy = loadPolicy("google-and-anthropic.json", [googlePick, anthropicPick]);
    const request = { point: "task_create" as const, role: "designer", providerFamily: "google" };
    expect(() => assertModelPolicy(policy, { ...request, model: googlePick.model, thinking: "xhigh" })).not.toThrow();
    expect(() => assertModelPolicy(policy, { ...request, model: anthropicPick.model, thinking: "high" })).toThrow(
      expect.objectContaining({
        status: 422,
        details: expect.objectContaining({ code: "model_policy_required", providerFamily: "google", allowed: [{ model: googlePick.model, thinking: "xhigh" }] }),
      }),
    );
  });

  it("does not admit the Google pick on an Anthropic connection", () => {
    const policy = loadPolicy("google-on-anthropic.json", [googlePick, anthropicPick]);
    expect(() => assertModelPolicy(policy, {
      point: "task_create", role: "designer", providerFamily: "anthropic", model: googlePick.model, thinking: "xhigh",
    })).toThrow(expect.objectContaining({ status: 422 }));
  });

  describe("an Antigravity hire, whose effort is in its model ID", () => {
    afterEach(() => vi.unstubAllEnvs());
    const pinBareGoogle = (name: string) => {
      const body = { version: 1 as const, rows: [{
        class: "designer", v1_roles: [], v2_roles: ["designer"], v2_agents: [], v2_points: ["hire"],
        allowed: [{ model: "gemini-made-up-xhigh", thinking: "xhigh", provider_family: "google" }, anthropicPick],
        reviewer_provider_differs_from_writer: false, workload: { id: "designer-work", text: "Made-up design work." },
      }], exceptions: [], floors: { "*": "low" } };
      const table = { ...body, sha256: modelPolicyDigest(body) };
      const file = join(root, name);
      writeFileSync(file, JSON.stringify(table));
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_FILE", file);
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_SHA256", table.sha256);
    };
    const hire = (model: string) => assertAdapterHireModelPolicy("designer", "paperclip_runner",
      { provider: "acpx", acpxAgent: "antigravity", model });

    it("admits the table's Google pick, reading xhigh from the model ID", () => {
      pinBareGoogle("antigravity-admit.json");
      expect(() => hire("gemini-made-up-xhigh")).not.toThrow();
    });

    it("refuses another effort of the same model, and another provider's pick", () => {
      pinBareGoogle("antigravity-refuse.json");
      expect(() => hire("gemini-made-up-high")).toThrow(expect.objectContaining({ status: 422 }));
      expect(() => hire(anthropicPick.model)).toThrow(expect.objectContaining({ status: 422 }));
    });
  });

  it("still refuses a pick naming a provider the table does not know", () => {
    const body = { version: 1 as const, rows: [{
      class: "designer", v1_roles: [], v2_roles: ["designer"], v2_agents: [], v2_points: ["hire"],
      allowed: [{ model: "other/made-up", thinking: "high", provider_family: "other" }],
      reviewer_provider_differs_from_writer: false, workload: { id: "designer-work", text: "Made-up design work." },
    }], exceptions: [], floors: { "*": "low" } };
    const table = { ...body, sha256: modelPolicyDigest(body) };
    const file = join(root, "unknown-family.json");
    writeFileSync(file, JSON.stringify(table));
    expect(() => loadModelPolicy({ PAPERCLIP_MODEL_POLICY_FILE: file, PAPERCLIP_MODEL_POLICY_SHA256: table.sha256 })).toThrow();
  });
});
