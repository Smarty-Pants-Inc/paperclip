import { createServer } from "node:http";
import { expect, it, vi } from "vitest";

// Trial of the check for new integration tests. It replaces a module of ours, so the check has to refuse it.
vi.mock("../services/issues.js", () => ({ issueService: () => ({}) }));

it("answers with a replaced service", async () => {
  const { issueService } = await import("../services/issues.js");
  const server = createServer((_request, response) => response.end(typeof issueService));
  await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));
  const { port } = server.address() as { port: number };
  expect(await (await fetch(`http://127.0.0.1:${port}`)).text()).toBe("function");
  server.close();
});
