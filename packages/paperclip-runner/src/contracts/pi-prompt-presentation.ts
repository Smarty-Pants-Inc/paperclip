import { createHash } from "node:crypto";

export interface PiPromptSpan {
  kind: "static" | "user" | "metadata";
  start: number;
  end: number;
}

/** Authenticated Pi turn/start metadata, never a model-envelope field. */
export interface PiPromptPresentation {
  version: 1;
  sourceSha256: string;
  spans: PiPromptSpan[];
}

export function buildPiPromptPresentation(input: {
  text: string;
  prompt: string;
  source: { prompt: string; spans: PiPromptSpan[] };
  prefix: string;
}): PiPromptPresentation | undefined {
  const { text, prompt, source, prefix } = input;
  if (prompt !== prefix + source.prompt || !source.spans.some(({ kind }) => kind === "user")) return;
  const spans: PiPromptSpan[] = [];
  const append = (kind: PiPromptSpan["kind"], start: number, end: number) => {
    if (start === end) return;
    const last = spans.at(-1);
    if (last?.kind === kind) last.end = end;
    else spans.push({ kind, start, end });
  };
  const splitsSurrogatePair = (i: number) => prompt.charCodeAt(i - 1) >= 0xd800 && prompt.charCodeAt(i - 1) <= 0xdbff &&
    prompt.charCodeAt(i) >= 0xdc00 && prompt.charCodeAt(i) <= 0xdfff;
  let cursor = 0;
  for (const span of source.spans) {
    const start = span.start + prefix.length;
    const end = span.end + prefix.length;
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < prefix.length || start < cursor ||
      end <= start || end > prompt.length || splitsSurrogatePair(start) || splitsSurrogatePair(end)) return;
    append("metadata", cursor, start);
    append(span.kind, start, end);
    cursor = end;
  }
  append("metadata", cursor, prompt.length);
  if (spans.length > 2048) return;
  const plan: PiPromptPresentation = { version: 1, sourceSha256: createHash("sha256").update(text, "utf8").digest("hex"), spans };
  // Same optional payload budget as the clipped-Chat addendum; a large turn
  // still goes out unchanged without projection and keeps its PRP reserve.
  return Buffer.byteLength(JSON.stringify({ text, paperclipPromptPresentation: plan }), "utf8") <= 400_000 ? plan : undefined;
}
