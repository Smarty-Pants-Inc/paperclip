import type { Request, Response } from "express";

export async function cancellableRequest<T>(req: Request, res: Response, work: (signal: AbortSignal) => Promise<T>) {
  const controller = new AbortController();
  const aborted = () => controller.abort();
  const closed = () => { if (!res.writableEnded) controller.abort(); };
  req.once("aborted", aborted);
  res.once("close", closed);
  if (req.aborted || res.destroyed) controller.abort();
  try {
    return await work(controller.signal);
  } finally {
    req.removeListener("aborted", aborted);
    res.removeListener("close", closed);
  }
}
