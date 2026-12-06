# Board-editor Markdown in agent context

`MarkdownEditor` serializes literal Markdown punctuation with backslashes so the
board can render it as the person typed it. Human authorship alone is **not**
evidence of this encoding: channel messages, API and CLI bodies also have human
authors and may contain meaningful backslashes.

## Write contract and history

Issue/chat composer requests can explicitly send `bodyFormat: "board_markdown"`
(or `commentBodyFormat` with an issue update). Document editor saves use the same
`bodyFormat` field. The issue routes accept that declaration only for board
browser/session, cloud-tenant and local-board actors, never board API keys,
agent keys or MCP OAuth. Services additionally require a human writer without
an agent/run. The nullable database `body_format` records it on comments,
documents and immutable document revisions. An ordinary document update clears
the declaration unless the new write supplies it. Restore copies the selected
revision's encoding with its unchanged bytes. Raw queued-comment edits clear it.
File imports and generated/plain-text UI actions do not declare editor encoding.

**No history is backfilled.** Old/unflagged bodies remain stored Markdown in
agent context, even when their author is a person. They can only acquire the
marker through a new explicit editor save. This deliberately favors preserving
commands and paths over guessing how old text was composed.

## Read boundaries

Only known-human, explicitly marked bodies are projected into prompts, wake
comments, comment-history tools, steering, continuation and handoff context.
CommonMark punctuation escapes are decoded once using the server's existing
`chat.parseMarkdown`; code, raw HTML (including paired inline elements), link
resources/titles/definitions and entity-suppressing escapes stay literal.
The parser's conservative GFM protections can leave adjacent escapes unchanged.

Document APIs (single, batch, core/bootstrap and historical revisions) and
native/semantic document-reading tools always return stored bytes. Those are
editing surfaces: reading a document and saving that body back must not strip
its escapes. Prompt-only plan and handoff context may use a projected copy;
no decoded document is written back to document storage.

Bodies above 4,096 UTF-16 code units are returned unchanged, without parsing.
The overlapping-quantifier HTML regex is not used. Parser failure returns the
stored body and emits one content-free warning per process. Handoff projection
runs only after excerpt selection; truncated fragments stay unchanged because
cutting can remove a code delimiter or half an escape.

Projection runs outside the queued-input claim, steering and current-wake
receipt transactions. Steering/current-wake reads precompute a bounded
projection before taking locks and use it only when the locked body and writer
provenance still match. A changed row falls back to its stored bytes, never a
stale decoded value or another parse under a lock. Queued input reuses its
request-local exact-value redactor after decoding, and handoff entries are
redacted after decoding but before JSON escaping, so projection cannot
reconstruct a registered secret. No additional database read occurs after the
queued-input receipt commits. Existing authorization, queue identities, receipt
ordering and snapshot checks stay in force.

Task descriptions have no reliable last-description-editor/encoding field and
remain raw. Separate annotation, approval and skill-discussion models are not
part of this issue-comment/document reader. Typed interaction answers and
machine-generated receipts are not editor Markdown and remain raw.
