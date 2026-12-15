import { afterEach, describe, expect, it, vi } from "vitest";
import { companyRunLimit } from "./run-slot-admission.js";

describe("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", () => {
  afterEach(() => vi.unstubAllEnvs());

  it("is unset by default, which means no company limit", () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", undefined);
    expect(companyRunLimit()).toBeNull();
  });

  it("is validated like the server limit", () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
    for (const bad of ["", "0", "-1", "1.5", "3e2", " 3", "0x3"]) {
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", bad);
      expect(() => companyRunLimit()).toThrow(/positive safe decimal integer/);
    }
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", "3");
    expect(companyRunLimit()).toBe(3);
  });

  it("needs the server limit, and with it the heartbeat scheduler", () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY", "3");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
    expect(() => companyRunLimit()).toThrow(/requires PAPERCLIP_SERVER_MAX_RUNNING_RUNS/);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
    vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "false");
    expect(() => companyRunLimit()).toThrow(/requires the heartbeat scheduler/);
  });
});
