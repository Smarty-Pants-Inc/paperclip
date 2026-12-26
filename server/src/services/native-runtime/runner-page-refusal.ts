import { STATUS_CODES } from "node:http";
import { HttpError } from "../../errors.js";

type Call = { tool: string; arguments: unknown };
type Page = { ok?: boolean; status?: number | null; error?: string; byteSize?: number; retryAfter?: string; timedOut?: boolean };

// Only change delivery. The authority, retry guard and telemetry consume the original HTTP result.
export function pageRefusal(call: Call, value: unknown): string | undefined {
  if (call.tool !== "read_tool_result" && call.tool !== "call_api") return;
  const result = value as Page | null;
  if (result?.ok !== false) return;
  const args = call.arguments as { operationId?: string; responseText?: { offsetBytes?: number }; offsetBytes?: number };
  const offset = call.tool === "read_tool_result" ? args.offsetBytes ?? 0 : args.responseText?.offsetBytes ?? 0;
  if (call.tool === "call_api" && !(args.responseText
    && args.operationId?.startsWith("GET ") && (offset > 0 || args.operationId === "GET /api/assets/{assetId}/content"))) return;

  const { status, error, byteSize, retryAfter } = result;
  const http = status ? `HTTP ${status} ${STATUS_CODES[status] ?? ""}` : "no HTTP status";
  let cause = "";
  if (status === 416 || (error === "response_text_invalid_offset" && byteSize !== undefined && offset > byteSize)) {
    cause = "offset past the end" + (byteSize === undefined ? "" : ` (file size: ${byteSize} bytes)`);
  } else if (error === "response_text_invalid_offset") cause = "offset inside a UTF-8 character";
  else if (error === "response_text_invalid_range") cause = "invalid byte range in the response";
  else if (error === "response_text_invalid_utf8") cause = "invalid UTF-8";
  else if (result.timedOut || error === "api_response_timeout") cause = "read timed out";
  else if (error && /^[a-z_]{1,80}$/.test(error)) cause = error.replaceAll("_", " ");

  // Never forward a response body or arbitrary header text.
  let retry = "";
  if (retryAfter && /^\d{1,16}$/.test(retryAfter)) retry = ` after ${retryAfter} seconds`;
  else if (retryAfter && retryAfter.length <= 64 && Number.isFinite(Date.parse(retryAfter))) {
    retry = ` at ${new Date(retryAfter).toUTCString()}`;
  }
  return `Page read failed (${http})${cause ? ": " + cause : ""}. No data from this page was received. Retry the read${retry}.`;
}

// A saved result can disappear before the HTTP request. Do not turn a revoked run or bridge into a tool answer.
export function unavailablePage(call: Call, error: unknown) {
  if (call.tool !== "read_tool_result" || !(error instanceof HttpError) || error.status !== 403
    || error.message !== "Saved tool result is not available to this task") throw error;
  return { ok: false, status: error.status };
}

export async function deliverPage(call: Call, pending: Promise<unknown>) {
  const result = await pending.catch(error => unavailablePage(call, error));
  const message = pageRefusal(call, result);
  if (message) throw new Error(message);
  return result;
}
