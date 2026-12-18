import { pipeline } from "node:stream/promises";
import type { Response } from "express";
import type { GetObjectResult } from "../storage/types.js";

/** One uncached object read belongs to one response. A GET request's own
 * `close` can mean its input is complete, not that the client has left. */
export async function streamStoredContent(
  res: Response,
  open: (signal: AbortSignal) => Promise<GetObjectResult>,
  setHeaders: (object: GetObjectResult) => void,
) {
  if (res.destroyed || res.writableEnded) return;
  const controller = new AbortController();
  const onClose = () => {
    if (!res.writableFinished) controller.abort();
  };
  res.once("close", onClose);
  try {
    const object = await open(controller.signal);
    try {
      if (controller.signal.aborted || res.destroyed || res.writableEnded) {
        // An open racing cancellation can return a stream with an AbortError
        // still pending, before pipeline has attached its error listener.
        object.stream.once("error", () => {});
        return;
      }
      setHeaders(object);
      await pipeline(object.stream, res);
    } finally {
      if (!object.stream.destroyed) object.stream.destroy();
    }
  } catch (err) {
    if (!controller.signal.aborted) throw err;
  } finally {
    res.off("close", onClose);
  }
}
