import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { HINDSIGHT_PAGES_BASE, type PagesGuestRunner } from "../../services/native-runtime/hindsight-pages-controller.js";

/** Stands in an error's message only, as a provider's own text would: no log line and no event may carry it. */
export const SILENT_DETAIL = "sandbox-provider-diagnostic-text";
const sha = (text: string) => createHash("sha256").update(text).digest("hex");

/**
 * One sandbox box that answers the Pages publisher program in memory: retire, stage, switch, recover, cleanup and readback
 * as the program documents them. Every command the controller sends is kept, so a test can look for what must not be there.
 * A shell command that names the pages folder is really run, on a copy of the folder, and the box then holds what it left.
 */
export function hindsightPagesBox(program: string) {
  let base = false, epoch = 0, homeLink = false, selected: string | null = null;
  const generations = new Map<string, Record<string, string>>();
  const commands: Array<Parameters<PagesGuestRunner["execute"]>[0]> = [];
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
    const root = mkdtempSync(join(tmpdir(), "pages-box-")), folder = join(root, "pages");
    try {
      if (base) mkdirSync(folder);
      for (const gen of generations.keys()) { mkdirSync(join(folder, gen)); writeFileSync(join(folder, gen, "page.md"), "kept"); }
      if (selected) writeFileSync(join(folder, "current"), selected);
      execFileSync(command, args.map(arg => arg.replaceAll(HINDSIGHT_PAGES_BASE, folder)), { stdio: "ignore" });
      for (const gen of [...generations.keys()]) if (!existsSync(join(folder, gen, "page.md"))) generations.delete(gen);
      if (!existsSync(join(folder, "current"))) selected = null;
    } finally { rmSync(root, { recursive: true, force: true }); }
  };
  const silence: { of: "none" | "publisher" | "folder" } = { of: "none" };
  const runner: PagesGuestRunner = {
    async execute(input) {
      commands.push(input);
      const at = (input.args ?? []).indexOf(program), pages = at < 0 && input.args.some(arg => arg.includes(HINDSIGHT_PAGES_BASE));
      if (silence.of !== "none" && (at >= 0 || (pages && silence.of === "folder"))) throw new Error(`no answer to ${SILENT_DETAIL}`);
      if (pages) shell(input.command, input.args);
      const stdout = at < 0 ? "" : `${JSON.stringify(run(input.args[at + 1]!, input.args.slice(at + 2), input.stdin))}\n`;
      return { exitCode: 0, stdout, stderr: "", timedOut: false };
    },
  };
  return {
    runner, commands,
    /** What of the box answers no more: the publisher program alone, or every command about the pages folder. */
    silence,
    /** What the box user can read at ~/hindsight-pages: path to text, or null when nothing is selected. */
    readable: () => selected === null ? null : generations.get(selected) ?? null,
    /** Every page text still on the box, selected or not. */
    held: () => [...generations.values()].flatMap(pages => Object.values(pages)),
  };
}
