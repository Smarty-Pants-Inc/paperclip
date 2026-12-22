// Fork: an earlier save of a conversation that the session replaced is no prefix of the new one. Every other one is.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { idlePiHistory, savedPiHistory } from "./native-harness-session-export.js";

describe.each([["idle", idlePiHistory], ["saved", savedPiHistory]] as const)("the earlier saves of a Pi conversation: %s", (_name, history) => {
  const normalizedSessionId = randomUUID(), first = randomUUID(), second = randomUUID(), other = randomUUID();
  let root: string;
  const bytes = new Map<string, { bytes: number; sha256: string }>();
  beforeEach(async () => { root = await mkdtemp(join(tmpdir(), "pi-prefix-")); });
  afterEach(() => rm(root, { recursive: true, force: true }));
  async function save(name: string, conversation: string, turns: string[]) {
    const folder = join(root, name, "runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"));
    await mkdir(folder, { recursive: true });
    const text = [{ type: "session", id: conversation }, ...turns.map(turn => ({ type: "message", text: turn }))]
      .map(entry => `${JSON.stringify(entry)}\n`).join("");
    await writeFile(join(folder, "session.jsonl"), text);
    bytes.set(join(root, name), { bytes: Buffer.byteLength(text), sha256: createHash("sha256").update(text).digest("hex") });
    return join(root, name);
  }
  const check = async (roots: string[], replacedIn?: (root: string) => Promise<string | undefined>) =>
    history({ root: join(root, "live"), normalizedSessionId, providerSessionId: second, signal: new AbortController().signal, replacedIn }, roots);

  it("leaves out the replaced conversation in any place, and still requires the live one's own", async () => {
    await save("live", second, ["April", "May"]);
    const replaced = [await save("private-previous", first, ["March"]), await save("current", first, ["March"]), await save("previous", first, ["March"])];
    const own = await save("private-current", second, ["April"]);
    const replacedIn = async (copy: string) => replaced.includes(copy) ? first : undefined;
    await expect(check([own, ...replaced], replacedIn)).resolves.toMatchObject({ bytes: expect.any(Number) });
    for (const copy of replaced) await expect(check([copy])).rejects.toThrow("export_session_identity_conflict");
    await save("private-current", second, ["April", "June"]);
    await expect(check([...replaced, own], replacedIn)).rejects.toThrow("export_session_identity_conflict");
  });

  it("refuses a save whose header names neither the live conversation nor the replaced one", async () => {
    await save("live", second, ["April"]);
    const copy = await save("current", other, ["March"]);
    await expect(check([copy], async () => first)).rejects.toThrow("export_session_identity_conflict");
  });

  it("never names the replaced conversation among what the box must still have after a torn transfer", async () => {
    await save("live", second, ["April"]);
    const replaced = [await save("private-previous", first, ["March"]), await save("current", first, ["March"]), await save("previous", first, ["March"])];
    const own = await save("private-current", second, ["April", "May"]);
    const torn = await check([replaced[0]!, own, ...replaced.slice(1)], async copy => replaced.includes(copy) ? first : undefined).catch(error => error);
    // Only the idle save repeats a torn transfer, so only its refusal names them.
    expect({ code: torn.code, prefixes: torn.prefixes }).toEqual({ code: "export_session_identity_conflict",
      prefixes: history === idlePiHistory ? [bytes.get(own)] : undefined });
  });
});
