import { once } from "node:events";
import type { Response } from "express";
import type { GetObjectResult } from "../storage/types.js";

/** One uncached object read belongs to one response. A GET request's own
 * `close` can mean its input is complete, not that the client has left. */
export async function streamStoredContent(
  res: Response,
  open: () => Promise<GetObjectResult>,
  setHeaders: (object: GetObjectResult) => void,
) {
  if (res.destroyed || res.writableEnded) return;
  const controller = new AbortController();
  const { signal } = controller;
  let body: GetObjectResult["stream"] | undefined;
  const onClose = () => {
    if (res.writableFinished) return;
    controller.abort();
    body?.destroy();
  };
  res.once("close", onClose);
  try {
    const object = await open();
    body = object.stream;
    if (signal.aborted || res.destroyed || res.writableEnded) {
      // The client left during open. Finally destroys the unread body;
      // a late source error has no response left to report it to.
      body.once("error", () => {});
      return;
    }
    // Opening the object does not guarantee a first byte. A pipeline into res
    // would tear down the HTTP connection before Express could send a 500/503.
    for await (const chunk of body) {
      if (signal.aborted) return;
      if (!res.headersSent) setHeaders(object);
      if (!res.write(chunk)) await once(res, "drain", { signal });
    }
    if (signal.aborted) return;
    if (!res.headersSent) setHeaders(object); // empty object
    res.end();
  } catch (err) {
    if (signal.aborted) return;
    if (!res.headersSent) throw err;
    res.destroy(); // never append an error document to a partial download
  } finally {
    res.off("close", onClose);
    if (body && !body.destroyed) body.destroy();
  }
}
