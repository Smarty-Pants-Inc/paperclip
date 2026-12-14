// Keep reason: never-OK guards and caught REDs for Hindsight Pages, black box. The real publisher program (the
// add-on's file, given by PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE; it is not part of this repository) runs as a real
// process against a real tree, and the controller keeps its record in a real Postgres. Nothing in the controller
// is stubbed.
// - Always: a program file whose digest differs from the deployment's pin is never used.
// - With the program file: a box where the publisher cannot run as root never yields an offer, a "success"
//   receipt or page bytes in the record.
// - With the program file, PAPERCLIP_TEST_HINDSIGHT_PAGES_ROOT=1 and passwordless sudo: the full lifecycle as real
//   root in a private mount namespace whose /opt is this test's own directory (cold offer, warm start with no
//   wait, an ordinary edit refused, a root tamper detected and repaired only from the next run, an owner boundary).
import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { appendFile, lstat, mkdtemp, readFile, readlink, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, environmentLeases, environments } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import {
  HINDSIGHT_PAGES_UNAVAILABLE_LINE, createLeasePagesBoxStore, startHindsightPagesRun, type PagesGuestRunner, type PagesSource,
} from "./hindsight-pages-controller.js";
import { loadHindsightPagesProgram } from "./hindsight-pages-publisher-program.js";

const PROGRAM = loadHindsightPagesProgram();

/** A real process runner: the command runs as given, optionally behind a wrapper (sudo + private /opt). */
function processRunner(wrapper: string[] = []): PagesGuestRunner & { calls: string[] } {
  const calls: string[] = [];
  return {
    calls,
    execute: ({ command, args, stdin }) => new Promise(resolve => {
      calls.push(args[4] ?? "?");
      const argv = [...wrapper, command, ...args];
      const child = spawn(argv[0]!, argv.slice(1), { stdio: ["pipe", "pipe", "pipe"], env: { PATH: "/usr/bin:/bin" } });
      let stdout = "", stderr = "";
      child.stdout.on("data", chunk => { stdout += chunk; });
      child.stderr.on("data", chunk => { stderr += chunk; });
      child.on("close", code => resolve({ exitCode: code, stdout, stderr }));
      child.stdin.end(stdin ?? "");
    }),
  };
}

const PAGE = "topic--kf-t1/kestrel-rules--kp-k1.md";
function source(tag: string): PagesSource {
  return { pages: { [PAGE]: `# Kestrel rules (${tag})\nA failed validation returns 422.\n`, "decisions--kp-d1.md": `# Decisions (${tag})\n` },
    stamps: { [PAGE]: `2026-12-14T08:00:00Z#${tag}`, "decisions--kp-d1.md": `2026-12-14T08:00:00Z#${tag}` },
    mentalModelIds: ["mm-k1"], derivedAt: Date.now() };
}

describe("Hindsight Pages controller", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let companyId: string, environmentId: string;
  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("hindsight-pages-");
    db = createDb(postgres.connectionString);
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pages company", issuePrefix: `P${companyId.slice(0, 6)}` });
    [{ id: environmentId }] = await db.insert(environments).values({ name: `Boat ${companyId}`, driver: "sandbox" }).returning();
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

  async function lease(box: string) {
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, provider: "boat", providerLeaseId: box,
      status: "active" }).returning();
    return row!.id;
  }
  const run = (runner: PagesGuestRunner, box: string, leaseId: string, agentId: string, derive: () => Promise<PagesSource>) =>
    startHindsightPagesRun({ runner, program: PROGRAM as Exclude<typeof PROGRAM, string>, box, leaseId, agentId, scope: "scope-a", runId: randomUUID(), deriveSource: derive,
      store: createLeasePagesBoxStore(db, { companyId, environmentId, leaseId, box }) });

  it("never uses a program file whose digest differs from the deployment's pin", async () => {
    const scratch = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), "hindsight-pages-program-"));
    try {
      const file = path.join(scratch, "publisher.py");
      await writeFile(file, "print(\"an edited program\")\n");
      expect(loadHindsightPagesProgram({ PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE: file,
        PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_SHA256: "0".repeat(64) })).toBe("program_digest_mismatch");
      expect(loadHindsightPagesProgram({ PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE: file })).toBe("program_digest_not_pinned");
      expect(loadHindsightPagesProgram({})).toBe("program_not_configured");
      expect(loadHindsightPagesProgram({ PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE: path.join(scratch, "absent.py") })).toBe("program_unreadable");
    } finally { await rm(scratch, { recursive: true, force: true }); }
  });

  it.skipIf(typeof PROGRAM === "string")("never counts a box where the publisher cannot act as root as a success", async () => {
    const box = `bx_${randomUUID().slice(0, 8)}`, leaseId = await lease(box), runner = processRunner();
    const first = await run(runner, box, leaseId, "agent-1", async () => source("first"));
    expect(first.turnInput).toBe(HINDSIGHT_PAGES_UNAVAILABLE_LINE);
    expect(first.receipt).toMatchObject({ offered: null, counts_as_7b_success: false, generation_id: null, generation_digest: null });
    expect(first.receipt.unavailable).toMatch(/not_root/);
    expect(first.receipt.start_wait_ms).toBeGreaterThanOrEqual(0);
    // The box is isolated, not retried into an offer, and the record holds no page bytes.
    const second = await run(runner, box, leaseId, "agent-1", async () => source("first"));
    expect(second.receipt).toMatchObject({ offered: null, counts_as_7b_success: false });
    expect(second.receipt.unavailable).toMatch(/^box_isolated/);
    const [row] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    expect(JSON.stringify(row!.metadata)).not.toContain("failed validation returns 422");
  }, 60_000);

  const rootOptIn = typeof PROGRAM !== "string" && process.env.PAPERCLIP_TEST_HINDSIGHT_PAGES_ROOT === "1" && spawnSync("sudo", ["-n", "true"]).status === 0;
  it.skipIf(!rootOptIn)("offers, refuses edits, detects a root tamper and repairs it only from the next run (real root)", async () => {
    const scratch = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), "hindsight-pages-root-"));
    const opt = path.join(scratch, "opt"), home = path.join(scratch, "home");
    expect(spawnSync("sudo", ["-n", "install", "-d", "-m", "755", "-o", "root", "-g", "root", opt]).status).toBe(0);
    expect(spawnSync("sudo", ["-n", "install", "-d", "-m", "755", path.join(home, "user")]).status).toBe(0);
    // Own pid namespace and /proc: a retire here can neither see nor kill a publisher elsewhere on a shared host.
    // /opt and /home are this test's own directories inside that namespace.
    const runner = processRunner(["sudo", "-n", "unshare", "--mount", "--pid", "--fork", "--mount-proc", "sh", "-c",
      'mount --bind "$0" /opt && mount --bind "$1" /home && shift && exec "$@"', opt, home]);
    try {
      const box = `bx_${randomUUID().slice(0, 8)}`, leaseId = await lease(box), lease8 = leaseId.replace(/-/g, "").slice(0, 8);
      // Run 1, cold: the first turn names generation 1 and the digest of every page.
      const one = await run(runner, box, leaseId, "agent-1", async () => source("first"));
      expect(one.receipt.unavailable).toBeNull();
      expect(one.receipt).toMatchObject({ offered: `gen-${lease8}-1`, unavailable: null, counts_as_7b_success: true, generation_id: `gen-${lease8}-1` });
      expect(one.receipt.generation_digest).toMatch(/^[0-9a-f]{64}$/);
      expect(one.turnInput).toContain(`/opt/hindsight-pages/gen-${lease8}-1/pages`);
      const pagePath = path.join(opt, "hindsight-pages", `gen-${lease8}-1`, "pages", PAGE);
      const digestLine = one.turnInput.split("\n").find(line => line.endsWith(`  ${PAGE}`))!;
      expect(digestLine.split("  ")[0]).toBe((await import("node:crypto")).createHash("sha256").update(await readFile(pagePath)).digest("hex"));
      await one.background;
      // The box user's ~/hindsight-pages is the publisher's root-owned link to the selector.
      expect((await lstat(path.join(home, "user", "hindsight-pages"))).uid).toBe(0);
      expect(await readlink(path.join(home, "user", "hindsight-pages"))).toBe("/opt/hindsight-pages/current");
      // An ordinary (non-root) edit is refused by the file modes.
      expect(((await stat(pagePath)).mode & 0o777)).toBe(0o444);
      await expect(appendFile(pagePath, "edited\n")).rejects.toMatchObject({ code: "EACCES" });
      // Run 2: an existing generation never waits on the source, even when the source hangs.
      const two = await run(runner, box, leaseId, "agent-1", () => new Promise(() => undefined));
      expect(two.receipt).toMatchObject({ offered: `gen-${lease8}-1`, counts_as_7b_success: true });
      expect(two.receipt.start_wait_ms).toBeLessThan(5_000);
      // A root tamper (only root can make one) is detected against the off-box record: unavailable, never offered.
      expect(spawnSync("sudo", ["-n", "sh", "-c", 'echo tampered >> "$0"', pagePath]).status).toBe(0);
      const three = await run(runner, box, leaseId, "agent-1", async () => source("first"));
      expect(three.turnInput).toBe(HINDSIGHT_PAGES_UNAVAILABLE_LINE);
      expect(three.receipt).toMatchObject({ offered: null, counts_as_7b_success: false });
      expect(three.receipt.unavailable).toContain("page:");
      expect(await three.background).toMatchObject({ async: "staged", pending: `gen-${lease8}-2` });
      // Run 4: the source-only rebuild is offered, after its own readback and acceptance.
      const four = await run(runner, box, leaseId, "agent-1", async () => source("first"));
      expect(four.receipt).toMatchObject({ offered: `gen-${lease8}-2`, counts_as_7b_success: true });
      await four.background;
      const listed = spawnSync("sudo", ["-n", "ls", path.join(opt, "hindsight-pages")], { encoding: "utf8" }).stdout.split("\n").filter(n => n.startsWith("gen-"));
      expect(listed.sort()).toEqual([`gen-${lease8}-1`, `gen-${lease8}-2`]); // current and previous only
      // A boundary (another lease on the same box) takes a new epoch and wipes every earlier generation first.
      const otherLease = await lease(box), other8 = otherLease.replace(/-/g, "").slice(0, 8);
      const five = await run(runner, box, otherLease, "agent-2", async () => source("other"));
      expect(five.receipt).toMatchObject({ offered: `gen-${other8}-1`, counts_as_7b_success: true });
      expect(five.receipt.epoch).toBeGreaterThan(four.receipt.epoch!);
      await expect(stat(path.join(opt, "hindsight-pages", `gen-${lease8}-2`))).rejects.toMatchObject({ code: "ENOENT" });
      // Retention after final acceptance on run 4: the current and the previous generation only.
      expect(four.receipt.cleanup).toBeUndefined();
      await five.background;
    } finally {
      spawnSync("sudo", ["-n", "rm", "-rf", "--one-file-system", opt, home]);
      await rm(scratch, { recursive: true, force: true });
    }
  }, 120_000);
});
