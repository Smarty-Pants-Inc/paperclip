// Fork test fixture, loaded with --import into a server process that a fork integration test starts. Saving an API-key AI
// connection, and agent setup, ask the provider whether the key is valid. For the made-up keys of those tests only
// (prefix "made-up-openai-key-"), that one check is answered here, so no request leaves the machine; every other request
// goes out unchanged. Nothing else in the server is replaced.
if (process.env.NODE_ENV === "test") {
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (input, init) => {
    const url = new URL(typeof input === "string" || input instanceof URL ? input : input.url);
    const headers = new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined));
    if (url.hostname === "api.openai.com" && (headers.get("authorization") ?? "").startsWith("Bearer made-up-openai-key-")) {
      return url.pathname === "/v1/models"
        ? Response.json({ object: "list", data: [] })
        : Response.json({ error: { message: "Unsupported fixture request" } }, { status: 422 });
    }
    return realFetch(input, init);
  };
}
