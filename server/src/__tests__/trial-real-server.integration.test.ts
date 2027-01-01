import { createServer } from "node:http";
import { expect, it } from "vitest";

// Trial of the check for new integration tests. It uses a real server and replaces nothing, so the check has to pass it.
it("answers on a real port", async () => {
  const server = createServer((_request, response) => response.end("ok"));
  await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));
  const { port } = server.address() as { port: number };
  expect(await (await fetch(`http://127.0.0.1:${port}`)).text()).toBe("ok");
  server.close();
});
