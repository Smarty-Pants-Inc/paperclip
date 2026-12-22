import { NativePullRequestCompletionError, nativePullRequestCompletionKey, nativePullRequestCompletionReferences, verifyNativePullRequestCompletion } from "./native-pull-request-completion.js";
import { and, eq } from "drizzle-orm";
import { createHash } from "node:crypto";
import type { SchemaBlock } from "@paperclipai/shared";
import { assets, companies, completionContracts, documents, documentRevisions, heartbeatRuns, issueDocuments, issueAttachments, issues, issueThreadInteractions, issueWorkProducts, mcpAttachmentUploads, dotRunnerAssignments, type Db } from "@paperclipai/db";
import { projectHumanInteractionResponse } from "../execution-continuation.js";
import { isCommittedToolReceiptResult } from "../heartbeat-run-summary.js";
import { workProductReferenceForms } from "../work-product-references.js";
import { assertNativeResultSchemaSatisfied } from "./native-task-metadata.js";

export class NativeDeliverableEvidenceError extends Error {}

function evidenceRefs(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.flatMap((entry) => {
    if (typeof entry === "string") return [entry];
    if (entry && typeof entry === "object" && typeof entry.ref === "string") return [entry.ref];
    return [];
  });
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}

type NativePublicationEvidence = {
  disposition: unknown;
  artifacts: string[];
  refs: string[];
};

function publicationEvidence(value: unknown): NativePublicationEvidence {
  const result = record(value);
  const artifacts = evidenceRefs(result.artifacts);
  const criteria = record(result.completionClaim).criteria;
  return { disposition: result.reportedWorkDisposition, artifacts,
    refs: [...evidenceRefs(result.evidence), ...artifacts,
      ...(Array.isArray(criteria) ? criteria.flatMap(entry => evidenceRefs(record(entry).evidenceRefs)) : [])] };
}

async function hasCurrentPublicationReceipt(db: Db, companyId: string, receipts: unknown, attachment: {
  id: string; originatingRunId: string | null; filename: string | null; byteSize: number; sha256: string;
}, lockSources = false): Promise<boolean> {
  for (const value of Object.values(record(receipts))) {
    const receipt = record(value);
    const input = record(receipt.input);
    const result = record(receipt.result);
    if (!isCommittedToolReceiptResult(result) ||
        !Array.isArray(result.entityRefs) || result.entityRefs[0] !== attachment.id) continue;
    if (receipt.operationId === "publish_external_deliverable" && result.source === "authenticated_upload"
      && result.commandId === `deliverable-uploaded:${attachment.id}` && typeof input.uploadId === "string"
      && typeof input.workSessionId === "string" && attachment.originatingRunId && attachment.filename
      && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu.test(input.uploadId)
      && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu.test(input.workSessionId)
      && input.filename === attachment.filename
      && input.byteSize === attachment.byteSize && input.sha256 === attachment.sha256) {
      const query = db.select({ id: mcpAttachmentUploads.id }).from(mcpAttachmentUploads)
        .innerJoin(dotRunnerAssignments, and(eq(dotRunnerAssignments.id, mcpAttachmentUploads.workSessionId),
          eq(dotRunnerAssignments.companyId, companyId)))
        .where(and(eq(mcpAttachmentUploads.id, input.uploadId), eq(mcpAttachmentUploads.companyId, companyId),
          eq(mcpAttachmentUploads.workSessionId, input.workSessionId), eq(mcpAttachmentUploads.attachmentId, attachment.id),
          eq(dotRunnerAssignments.runId, attachment.originatingRunId), eq(mcpAttachmentUploads.originalFilename, attachment.filename),
          eq(mcpAttachmentUploads.byteSize, attachment.byteSize), eq(mcpAttachmentUploads.sha256, attachment.sha256))).limit(1);
      const [upload] = await (lockSources ? query.for("share", { of: [mcpAttachmentUploads, dotRunnerAssignments], noWait: true }) : query);
      if (upload) return true;
    }
    if (receipt.operationId === "register_deliverable" &&
        result.commandId === `deliverable-prepared:${attachment.id}` &&
        typeof input.filename === "string" && input.filename.trim() === attachment.filename &&
        input.byteSize === attachment.byteSize &&
        typeof input.sha256 === "string" && input.sha256.trim().toLowerCase() === attachment.sha256.toLowerCase()) return true;
    if (receipt.operationId !== "reuse_chat_attachment" ||
        result.commandId !== `chat-attachment-reused:${attachment.id}`) continue;
    const prepared = record(result.prepared);
    const source = record(result.source);
    if (prepared.attachmentId !== attachment.id ||
        source.attachmentId !== input.attachmentId || source.commentId !== input.sourceCommentId ||
        typeof prepared.sha256 !== "string" || prepared.sha256.toLowerCase() !== attachment.sha256.toLowerCase() ||
        typeof source.sha256 !== "string" || source.sha256.toLowerCase() !== attachment.sha256.toLowerCase()) continue;
    if ("filename" in prepared || "byteSize" in prepared) {
      if (prepared.filename === attachment.filename && prepared.byteSize === attachment.byteSize) return true;
      continue;
    }
    // Older committed reuse receipts contain the authenticated source and hash,
    // but not its filename/size. Only an intact, matching source can supply those
    // missing facts; this does not authorize a new reuse or bypass its tool gate.
    const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu;
    if (typeof source.attachmentId !== "string" || !uuid.test(source.attachmentId) ||
        typeof source.commentId !== "string" || !uuid.test(source.commentId)) continue;
    const query = db.select({ filename: assets.originalFilename, byteSize: assets.byteSize, sha256: assets.sha256 })
      .from(issueAttachments).innerJoin(assets, and(eq(assets.id, issueAttachments.assetId), eq(assets.companyId, companyId)))
      .where(and(eq(issueAttachments.id, source.attachmentId), eq(issueAttachments.companyId, companyId),
        eq(issueAttachments.issueCommentId, source.commentId))).limit(1);
    const [original] = await (lockSources ? query.for("share", { of: [issueAttachments, assets], noWait: true }) : query);
    if (original?.filename === attachment.filename && original.byteSize === attachment.byteSize &&
        original.sha256.toLowerCase() === attachment.sha256.toLowerCase()) return true;
  }
  return false;
}

/** Recognize explicit output requests, not incidental mentions of source files.
 * The current server-bound objective is authoritative; summaries cannot invent
 * an output requirement or erase a user's request for a file.
 */
export function explicitlyRequestsFileOutput(objective: string): boolean {
  return deliverableLabelNamesFile(objective) || explicitlyRequestsFileOutputBySentence(objective);
}

function deliverableLabelNamesFile(objective: string): boolean {
  const lines = objective.replaceAll("\\_", "_").split(/\r?\n/u);
  const named = /(?:^|[\s(`'"*:])((?:\.{0,2}\/)?(?:[\w.-]+\/)*[^\s/()`'"*:,;]+\.(?:html?|css|md|txt|json|pdf|docx?|xlsx?|csv|pptx?|png|jpe?g|svg|zip))\b/giu;
  const repositoryChange = /\b(?:[Rr]epo(?:sitory)?|[Pp]ull [Rr]equest|PR|[Cc]ommit|[Bb]ranch)\b/u;
  const inputReference = /\b(?:of|about|from|using|reading|comparing|between|no|without)\s+(?:(?:the|a|an|this|that)\s+)?[`'"*]*(?:[^\s,;]+[`'"*]*(?:\s*,\s*(?:(?:and|or)\s+)?|\s+(?:and|or|vs\.?|versus)\s+)(?:(?:the|a|an|this|that)\s+)?[`'"*]*)*$/iu;
  const inlineDestination = /\b(?:inline|(?:in|within|inside|as|into)\s+(?:(?:a|an|the|my|your|our|final|plain|markdown|chat|fenced)\s+)*(?:chat|response|reply|message|comment|text|code block))\b/iu;
  const noFiles = /\b(?:(?:do not|don['’]t|never)\s+(?:create|make|write|save|produce)\s+(?:any\s+)?(?:new\s+)?files?|(?:no|without(?:\s+(?:any|creating(?:\s+any)?))?)\s+(?:new\s+)?files?)\b/iu;
  const negated = /\b(?:do not|don['’]t|never|no need to)\s+(?:\w+\s+)?$/iu;
  const forbiddenFile = /\b(?:do not|don['’]t|never|no need to)\s+(?:create|make|write|save|produce|generate|build|export|prepare|attach|upload|publish)\s+(?:(?:a|an|the|any|new|separate|extra|additional)\s+)*[`'"*]*$/iu;
  const editedFile = /\b(?:update|edit|modify|fix|change|refactor|patch)\s+(?:(?:the|existing|current)\s+)*[`'"*]*$/iu;
  const publicationVerb = /\b(?:publish|attach|export|upload|send|share|deliver|register)\b/giu;
  const conjunction = /\b(?:and|plus|then|alongside|as well as|with)\b/giu;
  const sameOutput = /^\s*(?:(?:its|their|the)\s+(?:full\s+)?(?:contents?|source|code|markup|text)|it|them)\s*$/iu;
  const namesFile = (text: string) => {
    const matches = [...text.matchAll(named)];
    if (matches.length === 0 || noFiles.test(text) || repositoryChange.test(text.replace(named, " "))) return false;
    const publishes = (name: string) => {
      const object = new RegExp(`^\\s+(?:(?:it|them|both)\\b|(?:(?:the|a|an|updated|edited|new|final)\\s+)*(?:files?\\b|[\`'"*]*${name.replace(/[.*+?^${}()|[\]\\/]/gu, "\\$&")}))`, "iu");
      return [...text.matchAll(publicationVerb)].some(verb => !negated.test(text.slice(0, verb.index))
        && object.test(text.slice(verb.index! + verb[0].length)));
    };
    const ownsInline = (between: string) => {
      const last = [...between.matchAll(conjunction)].at(-1);
      const rest = between.slice(last ? last.index! + last[0].length : 0);
      return !last || sameOutput.test(rest) || [...rest.matchAll(named)].length > 0;
    };
    return matches.some(match => {
      const start = match.index! + match[0].indexOf(match[1]!);
      const before = text.slice(0, start);
      if (inputReference.test(before) || forbiddenFile.test(before)) return false;
      if (editedFile.test(before) && !publishes(match[1]!)) return false;
      const end = start + match[1]!.length;
      const clauseStart = Math.max(text.lastIndexOf(",", start), text.lastIndexOf(";", start)) + 1;
      const next = text.slice(end).search(/[,;]/u);
      const clauseEnd = next < 0 ? text.length : end + next;
      const after = inlineDestination.exec(text.slice(end, clauseEnd));
      if (after && ownsInline(text.slice(end, end + after.index))) return false;
      const lead = text.slice(clauseStart, start);
      const leading = [...lead.matchAll(new RegExp(inlineDestination.source, "giu"))].at(-1);
      return !(leading && ownsInline(lead.slice(leading.index! + leading[0].length)));
    });
  };
  for (let index = 0; index < lines.length; index += 1) {
    const label = /^\s*(?:#{1,6}\s*)?(?:\*\*|__)?(?:requested\s+)?deliverables?(?:\*\*|__)?\s*(?::(?:\*\*|__)?\s*(.*)|(?:\*\*|__)?\s*)$/iu.exec(lines[index]!);
    if (!label) continue;
    if (namesFile(label[1] ?? "")) return true;
    for (let item = index + 1; item < lines.length; item += 1) {
      if (!lines[item]!.trim()) continue;
      const bullet = /^\s*(?:[-*+]|\d+[.)])\s+(.*)$/u.exec(lines[item]!);
      if (!bullet) break;
      if (namesFile(bullet[1]!)) return true;
    }
  }
  return false;
}

const REPORTS = /\b(?:is|are|was|were|has|had|can|cannot|could|did|does|ran|passed|failed|checked|reviewed|compared|inspected|verified|confirmed|took|wrote|gave|came|went|\d+ of \d+)\b/iu;
// Words that end a noun phrase: "the build commit | is not compiled into the hashed files".
const ENDS_NOUN_PHRASE = /\s(?:and|or|but|is|are|was|were|has|had|can|cannot|could|did|does|that|which|whose|when|while|already|with|without|in|into|on|onto|to|for|from|of|by|at|as|than|because)\s/iu;
// A named file or a format is an output. Only plain "files", "attachments" or "download" can be a mere mention.
const NAMES_OUTPUT = /\b(?:pdf|spreadsheets?|workbooks?|slide decks?|powerpoints?|docx|xlsx|csv)\b|\.(?:md|txt|json|pdf|docx?|xlsx?|csv|pptx?|png|jpe?g|svg|zip)\b/iu;
// Somebody is addressed, asks, waits or lacks something, or something is due or is the task.
const DUTY = new RegExp([
  "\\b(?:i|we|you|me|us|my|our|your|please|let|what(?:ever)?|whichever|where|must|should|shall|will|would|ought|due|owe[sd]?|need(?:s|ed)?|want(?:s|ed)?|expect(?:s|ed)?|requires?|required|requested|ask(?:s|ed)?|wait(?:s|ing)?|miss(?:es|ing)|lack(?:s|ing)?|deliver(?:s|ed|ables?)?|gets?|nobody|better|now|then|next step)\\b",
  "\\b(?:has|have|had|is|are|was|were) to\\b|\\b(?:can|may) (?:be|have|get|see|go)\\b|\\b(?:output|result|outcome)s? (?:is|are)\\b|\\b(?:task|job|goal|aim)(?: now)? is\\b|\\bas (?:[\\w-]+ )?(?:files|attachments|downloads)\\b|\\b(?:done|complete|finished|ready|passed) when\\b",
].join("|"), "iu");
// A question, a condition, or where the file has to be.
const MAY_ASK = new RegExp([DUTY.source,
  "^\\W*(?:is|are|was|were|has|have|had|can|could|did|does|do)\\b|\\b(?:if|once|until|unless|before|(?<!-)only|as soon as|without|for (?:upload|delivery|sending|\\w+ to))\\b",
  "\\b(?:here|attached|uploaded|on (?:this|the) (?:task|issue)|(?:an?|one|separate) (?:[\\w-]+ ){0,2}(?:file|attachment|download))\\b",
].join("|"), "iu");
const REFERS_TO_FILE = new RegExp(`${NAMES_OUTPUT.source}|\\b(?:files?|attachments?|downloads?|copies|archives?|zips?|it|them)\\b|^\\W*(?:this|that|these|those|they)\\b`
  + "|\\b(?:this|that|these|those|both|ones?|some|all(?: \\w+)?)(?=\\s*(?:$|[.,;:)!]|(?:to|on|into|as|for|and|up|back|again|\\w+ed)\\b))", "iu");
// An order by its shape ("repair the files", "sort it out"; not "writes it" or "compiled the files") or by a common verb ("upload results").
const BEFORE_VERB = "^\\W*(?:\\d+[.)]\\s*)?(?:@[\\w-]+\\s+)?(?:(?:please|also|then|now|next|first|finally|kindly|just|and|\\w+ly)\\s+){0,4}(?:re-)?";
const ORDER = new RegExp(`${BEFORE_VERB}(?:`
  + "(?:get|put|add|drop|include|copy|leave|upload|share|submit|register|hand|post|e-?mail|mail|place|store|keep|move|zip|compress|archive|package|bundle|collect|convert|turn|merge|bring|fetch|download|show|link|finish|reply|respond|report|send|give|return|provide|publish|attach"
  + "|create|make|write|save|export|generate|produce|prepare|build|fix|repair|correct|restore|redo|update|replace|translate|rename)(?![-\\w])"
  + "|(?!(?:the|that|which|what|how|why|because|when|while|if|unless|until|before|whether|ran|read|in|on|at|of|for|from|with|after|once|by|as|per|since|during|than|is|are|was|were|has|had|can|not|both|all|\\w+ed|\\w*[^s\\W]s)\\b)[a-z]+\\s+"
  + "(?:(?:over|back|up|in|out|off|down|with)\\s+)?(?:me|us|him|her|it|them|this|that(?!\\s+(?:the|an?|no|every|its|their)\\b)|these|those|the|an?|my|your|our|its|their|all|both|every(?:thing)?|each|any|one|two)\\b)", "iu");
const STARTS_LIKE_ORDER = /^\W*(?!(?:the|an?|its|their|no|not|nothing|nobody|every|each|all|both|he|she|it|they|there|once|until|when|while|because|in|on|at|of|for|from|with|into|by|after|since|during)\b)[a-z]+(?![-\w])/iu;
const PARTS = /[,;:()|→]|[-=]>|\s[-–—]\s|\b(?:and|but|or|so|to)\b/iu;
// "The write cap", "75 related files", "in the usual files": a piece of a longer report.
const PIECE_OF_REPORT = /^\W*(?:the|an?|its|their|no|not|every|each|\d\S*|in|on|at|of|for|from|with|into|by|read|files?|attachments?|downloads?|th(?:is|at|ese|ose)\s+\w+|\w+[^e\W]ed)\b/iu;
// "Repair the files that are broken" reports nothing: the report is in a side clause.
const mainClause = (text: string) => text.replace(/(?<=[\w)"'`*”’])\s+(?:that|which|who|whose|when|while|where|because|as|than)\b(?!\s*(?:$|[.!)]|(?:to|on|into|for|and|up|back|again|by|now|today|first)\b))[^,;:()]*/giu, "");
const reports = (text: string) => REPORTS.test(mainClause(text));
const partAsks = (part: string) => ORDER.test(part) || (REFERS_TO_FILE.test(part) && !reports(part) && !PIECE_OF_REPORT.test(part));

const NAMES_FILE = new RegExp(`${NAMES_OUTPUT.source}|\\b(?:files?|attachments?|downloads?|them|copies|archives?|zips?|deliverables?)\\b`, "iu");
const HANDS_OVER = /\b(?:re-?)?(?:upload|send|share|submit|attach|deliver|publish|e-?mail|hand|forward|transfer|ship|circulate?|distribute?|dispatch)(?:s|ed|d|ted|ting|ing)?\b/iu;
const STARTS_WITH_GIVING = new RegExp(`${BEFORE_VERB}(?:put|add|drop|include|copy|leave|register|post|mail|place|store|move|zip|pack|package|bundle|bring|give|return|provide|push|pass|release|insert|append|enclose|present|supply|back[- ]?up|check[- ]?in|load|import|deposit)(?![-\\w])`, "iu");
const STARTS_WITH_MAKING = new RegExp(`${BEFORE_VERB}(?:get|collect|compress|archive|convert|turn|merge|join|combine|split|sign|encrypt|print|scan|fetch|download|create|make|write|save|export|generate|produce|prepare|fix|repair|correct|restore|redo|recreate|rebuild|rework|resize|translate|rename)(?![-\\w])`, "iu");
const STARTS_LIKE_REPORT = /^\W*(?:the|an?|its|their|no|nothing|nobody|every|each|all|both|it|they|this|that|these|those|there|he|she|\d\S*|in|on|at|after|since|during|files?|attachments?|downloads?)\b/iu;
const POINTS_AT_FILE = /\b(?:the (?:two|parts|pieces|results?|outputs?|package|bundle)|both|everything)(?=\s*(?:$|[.,;:)!]|(?:to|on|into|as|for|and|up|back|again)\b))/iu;
// In another paragraph an order can be about the file whatever its verb: "Finalize the report.", "Install on the server." Only a verb that
// looks, answers or waits is about something else ("Check the size.", "Say yes or no."), and a heading with a number ("Round 2") is no order.
const LOOKS_OR_ANSWERS = /^\W*(?:(?:please|also|then|next|first|finally|kindly|just|never|\w+ly)\s+)*(?:check|say|tell|reply|answer|report|approve|refuse|decide|confirm|explain|compare|measure|start|stop|find|run|call|wait|test|review|read|note|see|look|ask|choose|do|be|repeat|remember|think|describe|judge|rate|try|(?:you|we|i)\s+(?:\w+\s+)?(?:nothing|no|not|only)|thanks?|hi|hello|yes|ok|exactly|(?:any|every|some)thing|one|two|three)(?![-\w])|^\W*(?:[\w-]+\s+)?\S+ v?\d+\W*$|^\W*\w+ly\W*$/iu;
const NO_VERB = /^\W*(?:\d+\W+)?(?:the|an?|its|their|no|not|nothing|nobody|every|each|all|both|he|she|it|they|this|that|these|those|there|once|until|when|while|if|because|in|on|at|of|for|from|with|without|into|by|after|before|since|during|as|than|\w+(?<!\b(?:emb|sh|shr|fe|se|spe|ne|proce))ed)\b/iu;
const mayOrder = (part: string) => /^\W*(?:\d+\W+)?[a-z]+(?:-[a-z]+)*(?![-\w])/iu.test(part) && !NO_VERB.test(part) && !LOOKS_OR_ANSWERS.test(part) && !reports(part);
/** The parts of a line that may be an order. A line that holds a data object, such as `Settings {"retries": 2}`, is data. */
const orderParts = (text: string) => /\{[^{}]*:[^{}]*\}/u.test(text) ? [] : mainClause(text).split(PARTS);
const FENCE = /^\s*(`{3,}|~{3,})\s*(\S?)/u;
/** The paragraph of every sentence, and the paragraphs that hold a line that starts like an order, outside code blocks and tables. */
function paragraphsWithOrders(sentences: string[]) {
  const orders = new Set<number>();
  let paragraph = 0;
  let fenced = false;
  const paragraphs = sentences.map(text => {
    if (!text.trim()) paragraph += 1;
    if (FENCE.test(text)) fenced = !fenced;
    else if (!fenced && !/^\s*\|/u.test(text) && !/^\W*(?:then\s+)?(?:replace|update)\b/iu.test(text) && orderParts(text).slice(0, 1).some(mayOrder)) orders.add(paragraph);
    return paragraph;
  });
  return { paragraphs, orders };
}
const EMPHASIS = /(?<!`)`(?!`)|\*+|(?<![\p{L}\p{N}])_+|_+(?![\p{L}\p{N}])/gu;
const plainlyReports = (text: string) => STARTS_LIKE_REPORT.test(text) && reports(text) && !MAY_ASK.test(text)
  && !text.split(PARTS).some(partAsks);
/** Whether a line anywhere else in the text may ask for the file: it names a file or an output, or speaks of making or handing
 * over something, and does not plainly report. "Upload:", "- results.pdf" and "Securely upload both files." all do.
 */
const mayAskElsewhere = (text: string) => (NAMES_FILE.test(text) || HANDS_OVER.test(text) || STARTS_WITH_MAKING.test(text)
  || text.split(PARTS).some(part => STARTS_WITH_GIVING.test(part))) && !plainlyReports(text);
/** The same for every sentence. In a fenced block of code or data only a clear order counts: "Upload: results.pdf". */
function mayAskBySentence(sentences: string[]): boolean[] {
  let fence: string | undefined;
  return sentences.map(text => {
    const [, mark, info] = FENCE.exec(text) ?? [];
    if (mark && (!fence || (mark.startsWith(fence) && !info))) {
      fence = fence ? undefined : mark;
      return false;
    }
    return fence ? mainClause(text).split(PARTS).some(part => ORDER.test(part) && (NAMES_FILE.test(part) || HANDS_OVER.test(part))) : mayAskElsewhere(text);
  });
}

/** Whether the sentence, or another one in the text, may ask for the file. An unclear one near it does. */
function mayAskForFile(sentences: string[], index: number): boolean {
  const sentence = sentences[index]!;
  if (NAMES_OUTPUT.test(sentence) || MAY_ASK.test(sentence) || sentence.split(PARTS).some(partAsks)) return true;
  // Up to five sentences before or after: of the same paragraph, or of the next one, past blank lines and headings.
  const near = (step: number, nextParagraph = false) => {
    const found: string[] = [];
    let at = index + step;
    if (nextParagraph) {
      // No more than 100 sentences or blank lines away, so that a long text stays quick to read.
      const last = at + 100 * step;
      while (at !== last && sentences[at]?.trim()) at += step;
      while (at !== last && /^\s*(?:#.*)?$/u.test(sentences[at] ?? "end")) at += step;
      if (at === last) return found;
    }
    for (; found.length < 5 && sentences[at]?.trim(); at += step) found.push(sentences[at]!);
    return found;
  };
  const wanted = (text: string) => /\b(?:please|wants?|wanted|needs?|needed|(?:task|job|goal|aim)(?: is|(?=:))|your (?:job|task|part|turn))\b/iu.test(text);
  const wants = (text: string) => wanted(text) || (REFERS_TO_FILE.test(text) && (!reports(text) || MAY_ASK.test(text)));
  // An order that comes first can be about something else: "Say that the check is done." After the report every order counts,
  // and so does a sentence that may be one: "Sort by month."
  return near(-1).some(text => wants(text) || mainClause(text).split(PARTS).some(part => REFERS_TO_FILE.test(part) && partAsks(part)))
    || near(1).some(text => wants(text) || DUTY.test(text) || text.split(PARTS).some(partAsks) || (STARTS_LIKE_ORDER.test(text) && !reports(text)))
    || [near(-1, true), near(1, true)].some(texts => texts.slice(0, texts.findIndex(text => FENCE.test(text)) >>> 0).some(text => orderParts(text).some(mayOrder)))
    || [...near(-1, true), ...near(1, true)].some(text => /\b(?:due|belongs?|wait(?:s|ing)|expect(?:s|ed)|wants?|wanted|needs?|needed|yours|promised|owed)\b/iu.test(text))
    // In the next paragraph "it" or "that" can be the file: "Fix that.", "Please look at it."
    || [...near(-1, true), ...near(1, true)].some(text => mainClause(text).split(PARTS).some(part => ORDER.test(part) && (REFERS_TO_FILE.test(part) || POINTS_AT_FILE.test(part)))
      || (REFERS_TO_FILE.test(text) && ((STARTS_LIKE_ORDER.test(text) && !reports(text)) || wanted(text) || /\b(?:must|should|(?:has|have) to|(?:can|could|would) (?:you|someone|somebody)|look at)\b/iu.test(text))));
}

/** In "the write cap and the files" or "a later build stage can replace that file" the verb is part of a
 * noun. Such a verb is skipped only when its noun phrase ends before the file is named, only a report
 * comes before it, and nothing else in the text may ask for the file. Every other sentence keeps counting.
 * "Export" always counts: as a noun it is an output itself.
 */
function verbOnlyNamesThing(verb: string, before: string, after: string, file: RegExp, sentence: string): boolean {
  if (/^export$/iu.test(verb) || !ENDS_NOUN_PHRASE.test(after.slice(0, Math.max(0, after.search(file))))) return false;
  // "Step A create a file" gives the verb an object of its own; "the build-16 lines" and "the build's files" are left as they were.
  if (!/^["'`*”’]*\s+(?!(?:the|an?|it|them|this|that|these|those|my|your|our|its|their|me|us)\b)/iu.test(after)) return false;
  const phrase = /\b(?:the|an?|every|no|its|their)(?:\s+(?:new|old|first|last|next|later|latest|current|previous|whole|full|failed|per-\w+))?\s+["'`*“‘]*$/iu.exec(before);
  if (!phrase) return false;
  // "Archive the build" and "Ensure that the build" are orders. After a heading ("cut 4:") nothing comes before the noun.
  const lead = before.slice(0, phrase.index).replace(/^[\s\S]*[:(]/u, "").replace(/\b(?:so|and|but|that|because|while|then)\s*$/iu, "");
  return /\w/u.test(lead) ? reports(lead) : REPORTS.test(sentence);
}

function explicitlyRequestsFileOutputBySentence(objective: string): boolean {
  const sentences = objective.replaceAll("\\_", "_").split(/(?:[.!?](?:\s|$)|\n)/iu);
  let precedingFileOutput = false;
  const plain = sentences.map(text => text.replace(EMPHASIS, " "));
  let elsewhere: boolean[] | undefined;
  let found: ReturnType<typeof paragraphsWithOrders> | undefined;
  const orderedElsewhere = (index: number) => {
    found ??= paragraphsWithOrders(plain);
    return found.orders.size > (found.orders.has(found.paragraphs[index]!) ? 1 : 0);
  };
  return sentences.some((sentence, index) => {
    const file = /\b(?:files?|attachments?|downloads?|pdf|spreadsheets?|workbooks?|slide decks?|powerpoints?|docx|xlsx|csv)\b|\b[^\s/]+\.(?:md|txt|json|pdf|docx?|xlsx?|csv|pptx?|png|jpe?g|svg|zip)\b/giu;
    const negationPattern = /\b(?:do not|don['’]t|never|no need to)\b/iu;
    let asks: boolean | undefined;
    const mayAsk = () => asks ??= mayAskForFile(plain, index) || orderedElsewhere(index) || (elsewhere ??= mayAskBySentence(plain)).some((may, at) => may && at !== index);
    const outputsForClause = (clause: string, prohibitionOpen: boolean) => {
      const creates = [...clause.matchAll(/\b(?:create|make|write|save|export|attach|send|generate|produce|prepare|provide|give|return|build|publish)\b/giu)]
        .filter(verb => mayAsk() || !verbOnlyNamesThing(verb[0], clause.slice(0, verb.index), clause.slice(verb.index + verb[0].length), file, sentence));
      return creates.flatMap((create, createIndex) => {
        const before = clause.slice(0, create.index);
        if (/\b(?:do not|don['’]t|never|no need to)\s*$/iu.test(before)) return [];
        const negation = negationPattern.exec(before);
        if (negation) {
          const rest = before.slice(negation.index + negation[0].length);
          if (!/\binstead\b/iu.test(rest) && /^(?:\s*|[\s\S]*\b(?:and|or|nor)\s*)$/iu.test(rest)) return [];
        }
        // In "Do not run tools, change task status or write files", only or/nor carries the prohibition.
        if (!negation && prohibitionOpen && /\b(?:or|nor)\s*$/iu.test(before) && !/\binstead\b/iu.test(before)) return [];
        // Bind each object to its own verb. A denied write or "create no files"
        // cannot suppress a separate requested report in this same clause.
        const output = clause.slice(create.index + create[0].length, creates[createIndex + 1]?.index);
        // An explicit attachment/export request can refer to the file by
        // pronoun. It still requires publication when its name is omitted.
        const referencesOutput = /^(?:attach|export|send|provide|give|return|publish)$/iu.test(create[0])
          && /^\s+(?:me\s+)?(?:it|them|this|that)\b/iu.test(output);
        const referencedAttachment = referencesOutput && /^(?:attach|export)$/iu.test(create[0]);
        const inlineDestination = /\b(?:inline|(?:in|within|inside|as|into)\s+(?:(?:a|an|the|my|your|our|final|plain|markdown|chat|fenced)\s+)*(?:chat|response|reply|message|comment|text|code block))\b/iu;
        const inline = inlineDestination.test(output) || /\b(?:its|the) contents\b/iu.test(output);
        const downloadable = referencedAttachment || (!/\b(?:no|without)\s+(?:downloadable|attached)/iu.test(output)
          && /\b(?:downloadable|attached)\s+(?:file|report|document|checklist|draft)\b/iu.test(output));
        const inlineOnly = inlineDestination.test(output.split(/\s+(?:and|then)\s+/iu, 1)[0]) && !downloadable && !/^(?:attach|export|publish)$/iu.test(create[0])
          && !/\bas (?:an? )?attachment\b/iu.test(output);
        const objects = [...output.matchAll(file)].filter(match => {
          const prefix = output.slice(0, match.index);
          const suffix = output.slice(match.index + match[0].length);
          // "Create no files" is a prohibition, even though it contains a creation
          // verb. Negate this object only; another explicit output can still count.
          if (/\b(?:no|zero|without(?:\s+(?:any|a|an))?)\s+(?:(?:new|temporary|downloadable|attached|additional)\s+)*$/iu.test(prefix)) return false;
          // "Write a summary of this PDF" names input, not a requested file.
          // Explicit export destinations still count after such input references.
          const json = /\.json$/iu.test(match[0]);
          const inputReference = /\b(?:of|about|on|from|using|for|with)\b/iu;
          const destinationMatch = (json
            ? /\b(as|into|to|named|called)\s+(?:(?:a|an|the|new|separate|markdown|word|excel)\s+)*["'`*]*(?:[^\s]*\/)?$/iu
            : /\b(?:as|into|to)\s+(?:(?:a|an|the|new|separate|markdown|word|excel)\s+)*$/iu).exec(prefix);
          const beforeDestination = prefix.slice(0, destinationMatch?.index ?? 0);
          const adverb = "(?:(?:actually|really|still|previously|currently|now|already)\\s+)?";
          const namedDestination = new RegExp(`^\\s+(?:is|was)\\s+${adverb}(?:named|called|titled)\\b`, "iu").test(suffix);
          const comparison = !namedDestination && /^(?:files?|documents?)$/iu.test(match[0]) && /\bas\s+the\s+$/iu.test(prefix)
            && new RegExp(`^\\s+${adverb}(?:reads|read(?!\\s+(?:by|from|into)\\b)|is|are|was|were|appears|looks|stands|says|shows|exists)\\b`, "iu").test(suffix);
          if (comparison) return false;
          const destination = destinationMatch !== null && (!json || !/^(?:to|named|called)$/iu.test(destinationMatch[1])
            || !inputReference.test(beforeDestination));
          if (json) {
            const directObject = /^\s*(?:(?:a|an|the|my|your|our|their|his|her|its|this|that)\s+(?:(?:new|separate|downloadable|attached)\s+)*([\p{L}\p{N}_-]+\s+)?|(?:(?:new|separate|downloadable|attached)\s+)*)["'`*]*(?:[^\s]*\/)?$/iu.exec(prefix);
            if (!destination && (!directObject || inputReference.test(directObject[1] ?? ""))) return false;
          } else if (!destination && inputReference.test(prefix)) return false;
          if (/^files?$/iu.test(match[0]) && /^\s+(?:tools?|permissions?|systems?|formats?|names?|paths?|types?|sizes?|descriptors?)\b/iu.test(suffix)) return false;
          return true;
        });
        const publication = /\b(?:downloadable|attached|attach|export|send|provide|return|give|publish)\b/iu.test(create[0] + output);
        const deniedAttempt = create[0].toLowerCase() === "write" && objects.length === 1
          && /\b(?:attempt|try)\s+(?:the\s+)?native\s*$/iu.test(before)
          && /\b(?:must be denied|denial is (?:the )?expected|(?:this|the) negative test)\b/iu.test(objective);
        if (objects.length === 0 && !downloadable && /^\s+(?:no|zero|without)\b/iu.test(output)) return [];
        return [{ namesFile: objects.length > 0, objects: objects.filter(match => !inlineOnly || !/\.json$/iu.test(match[0])).length, downloadable, publication, deniedAttempt,
          referencesOutput, publicationReference: referencesOutput && !inline }];
      });
    };
    const outputs = sentence.split(/;|\bbut\b/iu).flatMap(part => {
      // Carry the first prohibition until "instead" without rebuilding the prefix at every comma.
      let prohibition: "none" | "open" | "closed" = "none";
      return part.split(",").flatMap(clause => {
        const inherited = prohibition === "open";
        if (prohibition !== "closed") {
          const start = inherited ? 0 : clause.search(negationPattern);
          if (start >= 0) prohibition = /\binstead\b/iu.test(clause.slice(start)) ? "closed" : "open";
        }
        return outputsForClause(clause, inherited);
      });
    });
    // "This ..." qualifies a single requested file in the preceding sentence,
    // even when a later clause checks it. Multiple files cannot share this
    // exception and separate report requests still require publication.
    const internal = outputs.reduce((count, output) => count + output.objects + Number(output.downloadable && output.objects === 0), 0) === 1
      && /^\s*This is (?:an? )?(?:personal memory|internal (?:assertion|verification) file)\b[^.!?]*\bnot a (?:task )?deliverable\b/iu.test(sentences[index + 1] ?? "");
    return outputs.some(output => {
      const publicationReference = output.publicationReference && precedingFileOutput;
      if (!output.referencesOutput) precedingFileOutput = output.namesFile;
      return (output.objects > 0 || output.downloadable || publicationReference)
        && (output.publication || (!internal && !output.deniedAttempt));
    });
  });
}

/** An explicitly requested document on the task must be published there. */
export function explicitlyRequestsTaskDocumentOutput(objective: string): boolean {
  // Keep comma-separated conditions with their imperative. This is a narrow
  // unconditional-output guard, not an interpreter of whether a condition held.
  return objective.split(/(?:[.!?](?:\s|$)|\n|;)/iu).some(statement => {
    // Check conditions before separating contrastive instructions: "create a
    // document, but only if ..." must not become an unconditional requirement.
    if (/\b(?:if|unless|when|once|otherwise|provided that|in case)\b/iu.test(statement)) return false;
    return statement.split(/\bbut\b/iu).some(clause => {
      if (/\boptionally\b/iu.test(clause)) return false;
      const create = /\b(?:create|make|write|save|publish|prepare|provide|attach)\b/iu.exec(clause);
      if (!create) return false;
      const before = clause.slice(0, create.index);
      if (/\b(?:do not|don['’]t|never|no need to|may|could|can)\b/iu.test(before)) return false;
      if (/\b(?:explain|describe|discuss|review)\b/iu.test(before)) return false;
      const output = clause.slice(create.index + create[0].length);
      return [...output.matchAll(/\b(?:document|doc)\b/giu)].some(match => {
        const prefix = output.slice(0, match.index);
        if (/\b(?:of|about|from|using|for|with|without|no|zero)\b/iu.test(prefix)) return false;
        return /^\s+(?:on|to|in|attached to)\s+(?:this|the|current)\s+(?:task|issue)\b/iu.test(output.slice(match.index + match[0].length));
      });
    });
  });
}

async function declinedTaskDocumentNotRequired(db: Db, binding: {
  companyId: string; issueId: string; runId: string; objective: string; lockSources?: boolean;
}): Promise<boolean> {
  if (!/\bif I (?:decline|reject) the action\b/iu.test(binding.objective) ||
      !/\bno (?:briefing|document|doc)(?: document)? is required after a (?:decline|rejection)\b/iu.test(binding.objective)) return false;
  const runQuery = db.select({ context: heartbeatRuns.contextSnapshot, description: issues.description }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.id, binding.issueId), eq(issues.companyId, binding.companyId))).where(and(
    eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
  )).limit(1);
  const [run] = await (binding.lockSources ? runQuery.for("share", { of: [heartbeatRuns, issues], noWait: true }) : runQuery);
  const continuation = record(run?.context?.executionContinuation);
  const trigger = record(continuation.trigger);
  const objectiveSource = record(continuation.objectiveSource);
  const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu;
  if (run?.description?.trim() !== binding.objective.trim() || continuation.objective !== binding.objective || typeof trigger.interactionId !== "string" ||
      !uuid.test(trigger.interactionId) || typeof trigger.sourceRunId !== "string" || !uuid.test(trigger.sourceRunId) ||
      objectiveSource.kind !== "description" || objectiveSource.id !== binding.issueId ||
      objectiveSource.revision !== createHash("sha256").update(binding.objective.trim()).digest("hex")) return false;
  const query = db.select({ interaction: issueThreadInteractions, sourceContext: heartbeatRuns.contextSnapshot,
    sourceContract: completionContracts.contractJson }).from(issueThreadInteractions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, issueThreadInteractions.sourceRunId),
      eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.runtimeMode, "native")))
    .innerJoin(completionContracts, and(eq(completionContracts.id, heartbeatRuns.completionContractId),
      eq(completionContracts.companyId, binding.companyId), eq(completionContracts.issueId, binding.issueId)))
    .where(and(eq(issueThreadInteractions.id, trigger.interactionId), eq(issueThreadInteractions.companyId, binding.companyId),
      eq(issueThreadInteractions.issueId, binding.issueId), eq(issueThreadInteractions.sourceRunId, trigger.sourceRunId))).limit(1);
  const [saved] = await (binding.lockSources ? query.for("share", { of: [issueThreadInteractions, heartbeatRuns, completionContracts], noWait: true }) : query);
  if (!saved || saved.interaction.kind !== "request_confirmation" || saved.interaction.dismissedAt ||
      projectHumanInteractionResponse(saved.interaction)?.status !== "rejected" ||
      Object.keys(record(record(saved.interaction.payload).toolAction)).length === 0) return false;
  const source = record(saved.sourceContext?.executionContinuation);
  const originalSource = record(source.objectiveSource);
  const originalCriteria = record(saved.sourceContract).criteria;
  return source.objective === binding.objective &&
    originalSource.kind === objectiveSource.kind && originalSource.id === objectiveSource.id &&
    originalSource.revision === objectiveSource.revision &&
    Array.isArray(originalCriteria) && originalCriteria.some(value => record(value).requirement === binding.objective);
}

/** Current attached revisions with server-owned publication proof. Joining the
 * revision to its originating run preserves completed work across continuations
 * without accepting stale, foreign-task, or provider-invented document refs.
 */
export async function publishedTaskDocuments(db: Db, binding: { companyId: string; issueId: string; lockSources?: boolean }) {
  const query = db.select({ id: documents.id, revisionId: documents.latestRevisionId,
    key: issueDocuments.key, resultJson: heartbeatRuns.resultJson,
    issuePrefix: companies.issuePrefix, issueIdentifier: issues.identifier })
    .from(issueDocuments)
    .innerJoin(issues, and(eq(issues.id, issueDocuments.issueId), eq(issues.companyId, binding.companyId)))
    .innerJoin(companies, eq(companies.id, issues.companyId))
    .innerJoin(documents, and(eq(documents.id, issueDocuments.documentId), eq(documents.companyId, binding.companyId)))
    .innerJoin(documentRevisions, and(eq(documentRevisions.id, documents.latestRevisionId),
      eq(documentRevisions.documentId, documents.id), eq(documentRevisions.companyId, binding.companyId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, documentRevisions.createdByRunId),
      eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
      eq(heartbeatRuns.runtimeMode, "native")))
    .where(and(eq(issueDocuments.companyId, binding.companyId), eq(issueDocuments.issueId, binding.issueId)));
  const saved = await (binding.lockSources ? query.for("share", { of: [issueDocuments, documents, documentRevisions, heartbeatRuns], noWait: true }) : query);
  return saved.filter(document => Object.values(record(document.resultJson?.semanticToolReceipts)).some(value => {
    const receipt = record(value), result = record(receipt.result), published = record(result.document);
    return receipt.operationId === "write_document" && isCommittedToolReceiptResult(result)
      && published.id === document.id && published.latestRevisionId === document.revisionId;
  })).map(({ id, revisionId, key, issuePrefix, issueIdentifier }) => ({ id, revisionId, key,
    href: `/${encodeURIComponent(issuePrefix)}/issues/${encodeURIComponent(issueIdentifier ?? binding.issueId)}#document-${encodeURIComponent(key)}` }));
}

/** A parent that delegated a file to a child links the child's delivered file
 * instead of publishing a copy, because native register_deliverable is bound to
 * its current task. A completed direct child's attachment is a valid citation,
 * but not this run's publication of a file that the parent itself requests.
 */
async function completedChildAttachment(db: Db, binding: { companyId: string; issueId: string; lockSources?: boolean }, id: string): Promise<boolean> {
  const query = db.select({ id: issueAttachments.id }).from(issueAttachments)
    .innerJoin(issues, and(eq(issues.id, issueAttachments.issueId), eq(issues.companyId, binding.companyId),
      eq(issues.parentId, binding.issueId), eq(issues.status, "done")))
    .where(and(eq(issueAttachments.id, id), eq(issueAttachments.companyId, binding.companyId))).limit(1);
  const [attachment] = await (binding.lockSources ? query.for("share", { of: [issueAttachments, issues], noWait: true }) : query);
  return attachment !== undefined;
}

/** Files cited as completed output must be reachable outside the agent workspace. */
export async function validateNativeDeliverableEvidence(
  db: Db,
  binding: {
    companyId: string;
    issueId: string;
    runId: string;
    objective: string;
    semanticToolReceipts: unknown;
    lockSources?: boolean;
    authoritativeDone?: true;
    enteringConfiguredReview?: boolean;
    verifiedMergedPullRequests?: ReadonlySet<string>;
    onResultSchemaBlock?: (block: SchemaBlock | null) => void;
  },
  result: unknown,
): Promise<void> {
  const evidence = publicationEvidence(result);
  if (!binding.authoritativeDone && evidence.disposition !== "done") return;
  if (!binding.enteringConfiguredReview) {
    try {
      if (binding.lockSources) {
        const references = await nativePullRequestCompletionReferences(db, binding, result);
        if (references.some(reference => !binding.verifiedMergedPullRequests?.has(nativePullRequestCompletionKey(reference)))) {
          throw new NativePullRequestCompletionError("Pull request deliverables changed before completion. Recheck their merge state.");
        }
      } else {
        await verifyNativePullRequestCompletion(db, binding, result);
      }
    } catch (error) {
      if (!(error instanceof NativePullRequestCompletionError)) throw error;
      throw new NativeDeliverableEvidenceError(error.message);
    }
  }
  const fileRequested = explicitlyRequestsFileOutput(binding.objective);
  const taskDocumentRequested = explicitlyRequestsTaskDocumentOutput(binding.objective) &&
    !await declinedTaskDocumentNotRequired(db, binding);
  const artifactRefs = new Set(evidence.artifacts);
  const refs = new Set(evidence.refs);
  const citesTaskDocument = [...refs].some(ref => /^\/[^/?#]+\/issues\/[^/?#]+#document-[^/?#]+$/u.test(ref.trim()));
  const publishedDocuments = taskDocumentRequested || citesTaskDocument ? await publishedTaskDocuments(db, binding) : [];
  const publishedTaskDocument = taskDocumentRequested && publishedDocuments.length > 0;
  const documentHrefs = new Set(publishedDocuments.map(document => document.href));
  let registeredAttachment = false;
  for (const value of refs) {
    if (typeof value !== "string") continue;
    const ref = value.trim();
    if (documentHrefs.has(ref)) continue;
    const attachmentPath = /^\/api\/attachments\/([^/?#]+)\/content(?:[?#].*)?$/u.exec(ref);
    if (ref.startsWith("deliverable:") || attachmentPath) {
      const id = attachmentPath?.[1] ?? ref.slice("deliverable:".length);
      const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu;
      const query = db.select({ id: issueAttachments.id, originatingRunId: issueAttachments.originatingRunId,
            filename: assets.originalFilename, byteSize: assets.byteSize, sha256: assets.sha256 }).from(issueAttachments)
            .innerJoin(assets, and(eq(assets.id, issueAttachments.assetId), eq(assets.companyId, binding.companyId)))
            .where(and(eq(issueAttachments.id, id), eq(issueAttachments.companyId, binding.companyId), eq(issueAttachments.issueId, binding.issueId)))
            .limit(1);
      const [attachment] = uuid.test(id)
        ? await (binding.lockSources ? query.for("share", { of: [issueAttachments, assets], noWait: true }) : query) : [];
      if (!attachment) {
        if (uuid.test(id) && await completedChildAttachment(db, binding, id)) continue;
        throw new NativeDeliverableEvidenceError("Completion cites no registered attachment on this task or its completed child tasks. Use register_deliverable for the requested file and cite deliverable:<attachmentId> from its receipt. No human completion approval was created.");
      }
      // A prior output (or user input) can be useful context, but does not prove
      // this run published the newly requested output. The receipt survives a
      // controller restart of this run; a replacement can re-register preserved
      // workspace bytes internally rather than asking the user to confirm them.
      if ((fileRequested || taskDocumentRequested) && attachment.originatingRunId !== binding.runId) continue;
      if ((fileRequested || taskDocumentRequested) && !await hasCurrentPublicationReceipt(db, binding.companyId, binding.semanticToolReceipts, attachment, binding.lockSources)) {
        throw new NativeDeliverableEvidenceError("This attachment has no matching verified publication receipt for this run's requested output. Inspect any preserved file and use register_deliverable to verify its current filename, size, and SHA-256, then cite the new receipt. No human completion approval was created.");
      }
      registeredAttachment = true;
      continue;
    }
    // URLs and typed durable refs are not workspace paths. Verification commands
    // belong in verification; do not scan prose or upload files named by a model.
    const localFile = /^(?:file:|\.{0,2}\/|[a-z]:[\\/])/iu.test(ref)
      || (!/^[a-z][a-z0-9+.-]*:/iu.test(ref) && /^[^\r\n]+\.[a-z0-9]{1,16}(?::\d+(?::\d+)?)?$/iu.test(ref));
    if (localFile && taskDocumentRequested && !publishedTaskDocument) {
      throw new NativeDeliverableEvidenceError("The requested task document is only a workspace file. Publish it on this task with write_document, or attach the verified file with register_deliverable and cite deliverable:<attachmentId>. Reuse completed work; do not request a new completion approval.");
    }
    if (localFile && (fileRequested || artifactRefs.has(value))) {
      throw new NativeDeliverableEvidenceError("Completion cites a workspace-only file that the user cannot download. Before finishing, use register_deliverable for requested file outputs and cite deliverable:<attachmentId> from the receipt, with /api/attachments/<attachmentId>/content as the download link. For repository changes, cite an accessible PR or registered work product instead. No human completion approval was created.");
    }
  }
  if (taskDocumentRequested && !publishedTaskDocument && !registeredAttachment) {
    throw new NativeDeliverableEvidenceError("The requested document has not been published on this task. Use write_document, or register_deliverable with its verified attachment receipt. A workspace path or final message alone is not the requested task document. Reuse completed work without requesting a new completion approval.");
  }
  if (fileRequested && !registeredAttachment) {
    const query = db.select().from(issueWorkProducts).where(and(
      eq(issueWorkProducts.companyId, binding.companyId), eq(issueWorkProducts.issueId, binding.issueId),
      eq(issueWorkProducts.createdByRunId, binding.runId),
    ));
    const products = refs.size ? await (binding.lockSources ? query.for("share", { noWait: true }) : query) : [];
    const accessibleProduct = products.some(product => {
      if (product.createdByRunId !== binding.runId) return false;
      if (["failed", "cancelled", "archived"].includes(product.status)) return false;
      // A workspace_file resource is only a locator: registration neither checks
      // its current bytes nor keeps them alive after workspace cleanup. Requested
      // files need a published URL or the verified attachment receipt above.
      const accessible = typeof product.url === "string" && /^https?:\/\//iu.test(product.url);
      return accessible && [product.url, ...workProductReferenceForms(product.id)]
        .some(ref => typeof ref === "string" && refs.has(ref));
    });
    if (!accessibleProduct) throw new NativeDeliverableEvidenceError("The requested file has no accessible delivery evidence. Use register_deliverable and cite deliverable:<attachmentId>, or cite an accessible work product registered by this run for this task. Empty evidence, prior-run output, and a verification result cannot substitute for the requested file. Continue publishing or report a concrete blocker; no human completion approval was created.");
  }
  const validatedResultSchemaBlock = await assertNativeResultSchemaSatisfied(
    db,
    binding,
    result,
    (message) => new NativeDeliverableEvidenceError(message),
  );
  binding.onResultSchemaBlock?.(validatedResultSchemaBlock);
}
