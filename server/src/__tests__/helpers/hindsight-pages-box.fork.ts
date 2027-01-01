import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { HINDSIGHT_PAGES_BASE, type PagesGuestRunner } from "../../services/native-runtime/hindsight-pages-controller.js";

/** Stands in an error's message only, as a provider's own text would: no log line and no event may carry it. */
export const SILENT_DETAIL = "sandbox-provider-diagnostic-text";
const sha = (text: string) => createHash("sha256").update(text).digest("hex");

/**
 * One sandbox box that answers the Pages publisher program in memory: retire, stage, switch, recover, cleanup and readback
 * as the program documents them. Every command the controller sends is kept, so a test can look for what must not be there.
 * A shell command that names the pages folder is really run, on a copy of the folder, and the box then holds what it left. That
 * command sees no process of this machine, only the reader a test puts on the box (hindsight-pages-removal has real ones).
 */
export function hindsightPagesBox(program: string) {
  let base = false, epoch = 0, homeLink = false, selected: string | null = null;
  const generations = new Map<string, Record<string, string>>();
  const commands: Array<Parameters<PagesGuestRunner["execute"]>[0]> = [], askedAt: number[] = [];
  const readback = () => {
    const tree: Record<string, object> = {};
    const entry = (type: string, mode: string, text?: string) =>
      ({ type, mode, uid: 0, gid: 0, nlink: 1, ...(text === undefined ? {} : { sha256: sha(text) }) });
    for (const [gen, pages] of generations) {
      const [dir, file] = gen === selected ? ["0o755", "0o444"] : ["0o700", "0o400"];
      tree[gen] = entry("d", dir);
      tree[`${gen}/pages`] = entry("d", dir);
      tree[`${gen}/STATUS`] = entry("f", file, "");
      for (const [path, text] of Object.entries(pages)) {
        path.split("/").slice(0, -1).forEach((_, i, parts) => { tree[`${gen}/pages/${parts.slice(0, i + 1).join("/")}`] = entry("d", dir); });
        tree[`${gen}/pages/${path}`] = entry("f", file, text);
      }
    }
    return { base: { mode: "0o711", uid: 0, gid: 0 }, epoch, selector: selected, selector_token: selected ?? "-", tree,
      reader_state_complete: true, home_link: homeLink ? "/opt/hindsight-pages/current" : "missing", home_link_ok: homeLink };
  };
  const run = (mode: string, args: string[], stdin?: string): object => {
    if (mode === "readback" && !base) return { ok: true, readback: { base: null } };
    if (mode === "retire") {
      if (epoch !== Number(args[0])) return { ok: false, error: "epoch_cas", epoch };
      base = true; epoch = Number(args[1]); homeLink = true; selected = null;
      generations.clear();
      return { ok: true, readback: readback() };
    }
    if (epoch !== Number(args[0])) return { ok: false, error: "epoch_mismatch" };
    if (mode === "stage") generations.set(args[1]!, (JSON.parse(stdin!) as { pages: Record<string, string> }).pages);
    if (mode === "switch") selected = args[1]!;
    if (mode === "recover") {
      if ((selected ?? "-") !== args[1]) return { ok: false, error: "stale_recover" };
      selected = args[2] === "-" ? null : args[2]!;
    }
    if (mode === "recover" || mode === "cleanup") {
      const keep = mode === "recover" ? args.slice(2) : args.slice(1);
      for (const gen of [...generations.keys()]) if (!keep.includes(gen)) generations.delete(gen);
    }
    return { ok: true, readback: readback() };
  };
  const shell = (command: string, args: string[]) => {
    const root = mkdtempSync(join(tmpdir(), "pages-box-")), folder = join(root, "pages"), processes = join(root, "processes");
    try {
      if (base) { mkdirSync(folder); writeFileSync(join(folder, ".epoch"), String(epoch)); }
      if (reader.reads) { // a number no process of this machine can have
        mkdirSync(join(processes, "99999999", "fd"), { recursive: true });
        symlinkSync(join(folder, reader.reads, "page.md"), join(processes, "99999999", "fd", "5"));
      }
      for (const gen of generations.keys()) { mkdirSync(join(folder, gen)); writeFileSync(join(folder, gen, "page.md"), "kept"); }
      if (selected) writeFileSync(join(folder, "current"), selected);
      let exitCode = 0;
      try { execFileSync(command, args.map(arg => arg.replaceAll(HINDSIGHT_PAGES_BASE, folder).replaceAll("p=/proc", `p=${processes}`)), { stdio: "ignore" }); }
      catch (error) { exitCode = (error as { status: number | null }).status ?? 1; }
      for (const gen of [...generations.keys()]) if (!existsSync(join(folder, gen, "page.md"))) generations.delete(gen);
      if (!existsSync(join(folder, "current"))) selected = null;
      if (base) epoch = Number(readFileSync(join(folder, ".epoch"), "utf8"));
      return exitCode;
    } finally { rmSync(root, { recursive: true, force: true }); }
  };
  const silence: { of: "none" | "publisher" | "folder"; answers?: number; looks?: number; held?: Promise<void>; says?: string } = { of: "none" };
  const reader: { reads: string | null } = { reads: null };
  const runner: PagesGuestRunner = {
    async execute(input) {
      commands.push(input);
      askedAt.push(performance.now());
      const at = (input.args ?? []).indexOf(program), pages = at < 0 && input.args.some(arg => arg.includes(HINDSIGHT_PAGES_BASE));
      const silent = silence.of !== "none" && (at >= 0 ? !silence.answers || silence.answers-- <= 0
        : pages && silence.of === "folder" && (silence.looks === undefined || silence.looks-- > 0));
      if (silent && at >= 0 && silence.says) return { exitCode: 1, stdout: JSON.stringify({ ok: false, error: silence.says }), stderr: "", timedOut: false };
      if (silent && !silence.held) throw new Error(`no answer to ${SILENT_DETAIL}`);
      if (silent) await silence.held;
      if (pages) return { exitCode: shell(input.command, input.args), stdout: "", stderr: "", timedOut: false };
      const stdout = at < 0 ? "" : `${JSON.stringify(run(input.args[at + 1]!, input.args.slice(at + 2), input.stdin))}\n`;
      return { exitCode: 0, stdout, stderr: "", timedOut: false };
    },
  };
  return {
    runner, commands,
    /** When each of the commands came. */
    askedAt,
    /** What of the box answers no more: the publisher program alone, or every command about the pages folder. `answers`: so many
     * publisher commands are answered before; `looks`: so many shell commands are not, and then they are again. A silent command
     * fails at once, or with `held` gets no reply at all until then, or the publisher `says` something else. */
    silence,
    /** A process on the box has a page of the selected set open, or closes it. */
    read(open: boolean) { reader.reads = open ? selected : null; },
    /** The box's disk as it is now, and a box put back to such a disk. */
    disk: () => ({ base, epoch, homeLink, selected, generations: new Map(generations) }),
    putBack(disk: { base: boolean; epoch: number; homeLink: boolean; selected: string | null; generations: Map<string, Record<string, string>> }) {
      ({ base, epoch, homeLink, selected } = disk);
      generations.clear();
      for (const [gen, pages] of disk.generations) generations.set(gen, pages);
    },
    /** What the box user can read at ~/hindsight-pages: path to text, or null when nothing is selected. */
    readable: () => selected === null ? null : generations.get(selected) ?? null,
    /** Every page text still on the box, selected or not. */
    held: () => [...generations.values()].flatMap(pages => Object.values(pages)),
  };
}
