import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { assets, projects } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// An agent does what a call_api reply tells it. A reply that said only "page until null" made agents read a 2.7 MB file
// in 112 calls. Here the caller reads the reply, makes the call it names, and must end with the whole file.
type Reply = { artifact: { artifactId: string; byteSize: number; sha256: string }; guidance: string };

// test-budget:allow-standalone-db: Exercise the real asset route, storage and workspace installer.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => { server = await startRunnerApiTestServer(); }, 60_000);
afterAll(async () => { await server?.close(); });
beforeEach(() => { vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID()); });
afterEach(() => vi.unstubAllEnvs());

async function run(binding: Record<string, unknown> = {}) {
  const fixture = await server.fixture();
  const authority = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, workspaceRoot: fixture.workspace, ...binding });
  const call = (tool: string, args: object) => authority.execute({ tool, callId: randomUUID(), arguments: args });
  const saveText = async (body: Buffer) => {
    const stored = await server.storage.putFile({ companyId: fixture.companyId, namespace: "eval", originalFilename: "log.txt", contentType: "text/plain", body });
    const [asset] = await server.db.insert(assets).values({ ...stored, companyId: fixture.companyId, createdByAgentId: fixture.agentId }).returning();
    return asset;
  };
  const readAsset = async (assetId: string) => await call("call_api", {
    operationId: "GET /api/assets/{assetId}/content", pathParams: { assetId },
  }) as Reply;
  const readProject = async (description: string) => {
    await server.db.update(projects).set({ description }).where(eq(projects.id, fixture.projectId));
    return await call("call_api", { operationId: "GET /api/projects/{id}", pathParams: { id: fixture.projectId } }) as Reply;
  };
  const offered = authority.definitions().some(tool => tool.name === "download_artifact");
  return { fixture, call, saveText, readAsset, readProject, offered };
}

it.runIf(process.platform === "linux")("sends the caller to one download that yields the whole saved file", async () => {
  const { fixture, call, saveText, readAsset, readProject, offered } = await run();
  expect(offered).toBe(true);
  const text = Buffer.from("line of a long log\n".repeat(150_000));
  const description = "x".repeat(64 * 1024);

  const file = await readAsset((await saveText(text)).id);
  const response = await readProject(description);
  // Pages carry text only, so the reply for a binary file must not offer them.
  const binary = await readAsset(fixture.binaryArtifactId);
  expect(binary.guidance).not.toContain("responseText");
  for (const [reply, destination] of [[file, "log.txt"], [response, "project.json"], [binary, "large.bin"]] as const) {
    const named = /\b(download_artifact|GET \/api\/assets\/\{assetId\}\/content|responseText)\b/.exec(reply.guidance)?.[1];
    expect(named).toBe("download_artifact");
    const { artifactId, byteSize, sha256 } = reply.artifact;
    expect(await call(named!, { artifactId, byteSize, sha256, destination })).toMatchObject({ outcome: "completed" });
  }
  expect((await readFile(join(fixture.workspace, "log.txt"))).equals(text)).toBe(true);
  expect(JSON.parse(await readFile(join(fixture.workspace, "project.json"), "utf8"))).toMatchObject({ description });
  expect((await readFile(join(fixture.workspace, "large.bin"))).equals(Buffer.alloc(32_000, 65))).toBe(true);
}, 60_000);

it("names only pages when the file is over the download limit or the run has no download tool", async () => {
  const large = await run();
  const tooLarge = await large.readAsset((await large.saveText(Buffer.alloc(10 * 1024 * 1024 + 1, 65))).id);
  const noWorkspace = await run({ workspaceRoot: undefined });
  expect(noWorkspace.offered).toBe(false);
  const replies = [tooLarge, await noWorkspace.readAsset((await noWorkspace.saveText(Buffer.alloc(64 * 1024, 65))).id),
    await noWorkspace.readProject("x".repeat(64 * 1024))];
  for (const { guidance } of replies) {
    expect(guidance).toContain("nextOffsetBytes");
    expect(guidance).not.toContain("download_artifact");
  }
  const binary = await noWorkspace.readAsset(noWorkspace.fixture.binaryArtifactId);
  expect(binary.guidance).not.toMatch(/download_artifact|nextOffsetBytes/);
}, 60_000);
