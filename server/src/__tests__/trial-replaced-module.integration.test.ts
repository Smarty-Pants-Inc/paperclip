import { createServer } from "node:http";
import { expect, it, vi } from "vitest";

// Trial of the check for new integration tests. It changes one part of a module of ours and keeps the rest,
// so the check names it for the reviewer and doesn't refuse it.
vi.mock("../services/issues.js", async (importOriginal) => {
  const original = await importOriginal<typeof import("../services/issues.js")>();
  return { ...original, trialClock: () => 0 };
});

it("answers with the real service", async () => {
  const { issueService } = await import("../services/issues.js");
  const server = createServer((_request, response) => response.end(typeof issueService));
  await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));
  const { port } = server.address() as { port: number };
  expect(await (await fetch(`http://127.0.0.1:${port}`)).text()).toBe("function");
  server.close();
});
