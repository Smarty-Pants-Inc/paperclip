import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { guestProgram, programLimits, programName, programOutcome } from "./sandbox-program.fork.js";
import { nextProgramStart } from "./sandbox-program-budget.fork.js";
import { nextProgramAt, noProgramHold } from "./sandbox-program-stop.fork.js";

describe("sandbox program boundaries", () => {
  afterEach(() => vi.unstubAllEnvs());
  const job = { name: "smoke", id: randomUUID(), deadline: new Date(Date.now() + 60000) };
  it("fails closed with no setting, including no table reads or provider I/O", async () => {
    vi.stubEnv("PAPERCLIP_STILL_RUNNING", undefined);
    expect(programLimits()).toBeNull();
    expect(noProgramHold()).toBeUndefined();
    expect(await nextProgramAt({} as never)).toBeNull();
    const execute = vi.fn();
    await expect(guestProgram({ execute }, "/work", job, "launch")).rejects.toThrow();
    expect(execute).not.toHaveBeenCalled();
  });
  it("accepts only bounded counts and bytes", () => {
    expect(programLimits("on")).toEqual({ count: 3, bytes: 1048576 });
    expect(programLimits("1:4096")).toEqual({ count: 1, bytes: 4096 });
    for (const value of ["off", "0", "yes", "", "0:10", "4:2", "1:0", "1:1048577", "1:10.1", "01:1"]) expect(programLimits(value)).toBeNull();
  });
  it("prices every sliding day and reports the first fitting start, even with overlapping reservations", () => {
    const h = 3600000;
    const full = [0, 3, 6, 9].map(n => ({ start: n*h, end: (n+3)*h }));
    expect(nextProgramStart(full, 12*h, 3*h)).toBe(24*h);
    expect(nextProgramStart(full, 24*h, 3*h)).toBe(24*h);
    const parallel = [0, 0, 0, 3].map(n => ({ start: n*h, end: (n+3)*h }));
    expect(nextProgramStart(parallel, 4*h, h)).toBe(24*h);
    const staggered = [0, 0, 0, 1].map(n => ({ start: n*h, end: (n+2.5)*h }));
    expect(nextProgramStart(staggered, 10*h, 3*h)).toBe(22*h);
  });
  it("allows a basename, never an argument, path or shell fragment", () => {
    expect(programName("test_v2-1")).toBe("test_v2-1");
    for (const name of ["../f", "a/b", "a b", "-c", "a;x", "f.sh", "a\n", "a$()", "f".repeat(49)]) expect(() => programName(name)).toThrow();
  });
  it("never relays guest text as a result or accepts an unconfirmed receipt", async () => {
    vi.stubEnv("PAPERCLIP_STILL_RUNNING", "on");
    const execute = vi.fn();
    for (const stdout of ["0\nrun something", "started", "", "1234"]) {
      execute.mockResolvedValue({ stdout, exitCode: 0 });
      await expect(guestProgram({ execute }, "/work", job, "check")).rejects.toThrow();
    }
    expect(execute.mock.calls[0]![0]).toMatchObject({ bypassSession: true, sandboxProgramDeadline: job.deadline.getTime() });
    expect(() => programOutcome(job, "999")).toThrow();
    expect(programOutcome(job, "lost")).toContain("sandbox was lost");
    expect(programOutcome(job, "timeout")).toContain(job.deadline.toISOString());
    expect(programOutcome(job, "-9")).toContain("killed by signal 9");
  });
});
