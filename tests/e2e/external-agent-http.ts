type Json = Record<string, any>;

/** A request's route without its ids and query, such as /companies/:id/issues. */
const route = (path: string) => path.split("?")[0]!.split("/")
  .map(part => !part || /^[a-z][a-z-]{0,31}$/.test(part) ? part : ":id").join("/");

/**
 * Reads a JSON answer. Playwright keeps assertion titles and error texts in its
 * report and trace, and an address or an answer can hold a session, a pairing
 * ticket or a code. So a failure names only the route and the status.
 */
export async function readAnswer(method: string, path: string, response: Response): Promise<Json> {
  const answered = `${method} ${route(path)} answered ${response.status}`;
  const text = await response.text();
  if (response.status >= 400) throw new Error(answered);
  // A redirect's answer is its location header.
  if (response.status >= 300 || !text) return {};
  try {
    return JSON.parse(text) as Json;
  } catch {
    throw new Error(`${answered} without JSON`);
  }
}
