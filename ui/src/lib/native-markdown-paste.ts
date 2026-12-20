import { fromMarkdown } from "mdast-util-from-markdown";

// Clipboard access expires at the end of the paste event. Keep a private
// copy of just the text flavors until the rich editor can import them.
export interface NativePaste {
  start: number;
  text: string;
  data: DataTransfer;
}

export function snapshotPaste(data: DataTransfer, start: number): NativePaste | null {
  if (data.files.length) return null;
  const text = data.getData("text/plain").replace(/\r\n?/g, "\n");
  if (!text) return null;
  const copy = new DataTransfer();
  copy.setData("text/plain", text);
  const html = data.getData("text/html");
  if (html) copy.setData("text/html", html);
  return { start, text, data: copy };
}

/** Track edits wholly inside a pending paste. Never replay stale text
 * across an overlapping replacement or a second clipboard operation. */
export function trackNativePastes(pastes: NativePaste[], before: string, after: string, newPaste = false) {
  let left = 0;
  while (left < before.length && before[left] === after[left]) left++;
  let right = before.length;
  const delta = after.length - before.length;
  while (right > left && right + delta > left && before[right - 1] === after[right + delta - 1]) right--;
  return pastes.filter((paste) => {
    const end = paste.start + paste.text.length;
    if (before.slice(paste.start, end) !== paste.text) return false;
    if (end <= left) return true;
    if (!newPaste && left >= paste.start && right <= end && end + delta > paste.start) {
      paste.text = after.slice(paste.start, end + delta);
      return true;
    }
    if (paste.start < right) return false;
    paste.start += delta;
    return true;
  });
}

export function literalMarkdown(text: string): string {
  return text
    .replace(/[\\`*_[\]<>~|]/g, "\\$&")
    .replace(/^([ \t]*)([#=+-])/gm, "$1\\$2")
    .replace(/^([ \t]*\d+)([.)])(?=\s)/gm, "$1\\$2");
}

/** Map visible UTF-16 offsets to source positions, skipping formatting,
 * destinations and escapes. Match in document order, never by searching
 * for a substring that could just as well occur in a link URL. */
function pastedOffsets(text: string, markdown: string) {
  const offsets: number[] = [];
  let visible = 0;
  type Root = ReturnType<typeof fromMarkdown>;
  function visit(node: Root | Root["children"][number]): boolean {
    if ("children" in node) return node.children.every(visit);
    if (node.type === "break") return true;
    if (node.type !== "text" && node.type !== "inlineCode") return false;
    let start = node.position?.start.offset;
    const end = node.position?.end.offset;
    if (start === undefined || end === undefined) return false;
    if (node.type === "inlineCode") {
      const inside = markdown.slice(start, end).indexOf(node.value);
      if (inside < 0) return false;
      start += inside;
    }
    // Clipboard text separates list items and paragraphs with newlines.
    while (text[visible] === "\n" && !node.value.startsWith("\n")) visible++;
    if (!text.startsWith(node.value, visible)) return false;
    for (let i = 0; i < node.value.length; i++) {
      if (markdown[start] === "\\" && node.type === "text" && start + 1 < end) start++;
      if (start >= end || markdown[start] !== text[visible]) return false;
      offsets[visible] ??= start;
      offsets[++visible] = ++start;
    }
    return true;
  }
  try {
    return visit(fromMarkdown(markdown)) && /^\n*$/.test(text.slice(visible)) ? offsets : null;
  } catch {
    return null; // The focused source must stay usable even if Markdown cannot be parsed.
  }
}

/** Replace from right to left so each unconverted range keeps its offsets. */
export function finishNativePastes(
  field: HTMLTextAreaElement,
  pastes: NativePaste[],
  format: ((data: DataTransfer, visible: string) => ((following: string) => string) | null) | undefined,
  preserveSelection: boolean,
) {
  const deferred: NativePaste[] = [];
  const replace = (start: number, end: number, converted: string) => {
    // Two individually valid endpoints may straddle a formatting delimiter.
    // Replacing that source range could leave half a link or a bold opener.
    // Keep an intersecting selection in visible coordinates until it is edited.
    if (preserveSelection && field.selectionStart < field.selectionEnd
      && field.selectionStart < end && field.selectionEnd > start) return false;
    const inside = (pos: number) => pos >= start && pos < end;
    const offsets = preserveSelection && (inside(field.selectionStart) || inside(field.selectionEnd))
      ? pastedOffsets(field.value.slice(start, end), converted) : null;
    const move = (pos: number) => {
      if (pos < start) return pos;
      if (pos >= end) return pos + converted.length - (end - start);
      if (!preserveSelection) return start + converted.length;
      const offset = offsets?.[pos - start];
      return offset === undefined ? null : start + offset;
    };
    const from = move(field.selectionStart), to = move(field.selectionEnd), direction = field.selectionDirection;
    if (from === null || to === null) return false;
    for (const paste of deferred) {
      if (paste.start >= end) paste.start += converted.length - (end - start);
    }
    field.setRangeText(converted, start, end);
    field.setSelectionRange(from, to, direction);
    return true;
  };
  for (const paste of pastes.sort((a, b) => b.start - a.start)) {
    const end = paste.start + paste.text.length;
    if (field.value.slice(paste.start, end) !== paste.text) continue;
    const render = format?.(paste.data, paste.text);
    const converted = render?.(field.value.slice(end)) ?? literalMarkdown(paste.text);
    if (converted === paste.text) continue;
    // If the clipboard flavors disagree, keep the visible text and range
    // until blur or submit instead of guessing where to put the next key.
    if (!replace(paste.start, end, converted)) {
      deferred.push(paste);
      continue;
    }
    // If the staged editor was already ready, a following letter can arrive
    // *after* conversion. Recheck only that intact paste's trailing escape.
    if (render && converted.endsWith("\\_")) {
      const start = paste.start, tail = start + converted.length;
      field.addEventListener("input", () => {
        if (field.value.slice(start, tail) !== converted) return;
        const next = render(field.value.slice(tail));
        if (next !== converted) replace(start, tail, next);
      }, { once: true });
    }
  }
  return { text: field.value, deferred };
}
