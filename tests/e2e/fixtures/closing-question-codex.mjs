// Scripted Codex app-server. Only the provider is substituted; card, run and reply are saved by the server.
import { randomUUID } from "node:crypto";
import { existsSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0"); process.exit(0); }
let threadId = `cq-${randomUUID()}`;
let calls = 0;
const waiting = new Map();
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const message = (turnId, text, phase = "final_answer") => {
  const id = `answer-${turnId}`;
  send({ method: "item/started", params: { threadId, turnId, item: { id, type: "agentMessage", ...(phase && { phase }), text: "" } } });
  send({ method: "item/completed", params: { threadId, turnId, item: { id, type: "agentMessage", ...(phase && { phase }), text } } });
};

function call(turnId, tool, args) {
  const id = `cq-call-${++calls}-${turnId}`;
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool, arguments: args } });
  return new Promise((resolve) => waiting.set(id, resolve));
}

function completion(input, turnId) {
  // The input is a JSON string inside a JSON string, so quotes may carry backslashes.
  const plain = input.replace(/\\+"/g, '"');
  const contract = [...plain.matchAll(/Current completion context: \{"revision":"([^"]+)","criterionIds":\[([^\]]*)\]/g)].at(-1);
  // A resumed session's continuation names it as "completion"; the first turn's task as "completionContract".
  const revision = contract?.[1] ?? plain.match(/"completion":\{"revision":"([^"]+)"/)?.[1]
    ?? plain.match(/"completionContract":\{"revision":"([^"]+)"/)?.[1] ?? "1";
  const ids = contract ? [...contract[2].matchAll(/"([^"]+)"/g)].map((match) => match[1])
    : plain.includes('"human_response"') ? ["objective", "human_response"] : ["objective"];
  return { contractRevision: revision, objectiveSatisfied: true, remainingWork: [],
    criteria: ids.map((criterionId) => ({ criterionId, status: "satisfied", evidenceRefs: [`turn:${turnId}`] })) };
}

function report(input, turnId, disposition, summary) {
  return { reportedWorkDisposition: disposition, summary, completionClaim: completion(input, turnId), evidence: [],
    verification: [], attentionRequests: [], artifacts: [],
    ...(disposition === "yielded" ? { continuation: { kind: "response_wake", summary: "Wait for the next reply.",
      idempotencyKey: `cq-reply-${turnId}` } } : {}) };
}

// The browser releases the turn after submitting the answer or second comment.
function atBoundary(tag) {
  const dir = process.env.CQ_DIR;
  return new Promise(resolve => {
    const watcher = watch(dir, () => {
      if (existsSync(join(dir, tag + ".resume"))) { watcher.close(); resolve(); }
    });
    writeFileSync(join(dir, tag + ".ready"), "");
  });
}

async function ask(turnId) {
  await call(turnId, "request_human_input", {
    idempotencyKey: `title-${turnId}`, interactionKind: "questions", title: "Report title",
    prompt: "Which title should the report have?", continuationPolicy: "wake_assignee",
    payload: { version: 1, questions: [{ id: "title", prompt: "Which title should the report have?",
      selectionMode: "single", required: true,
      options: [{ id: "short", label: "Short" }, { id: "long", label: "Long" }] }] },
  });
}

let busyTurn;
async function turn(input, turnId) {
  const tag = input.match(/FOLLOWUP-([A-Z]+-\d+)/g)?.at(-1)?.slice(9);
  const kind = tag?.split("-")[0];
  const finish = (status, summary) => call(turnId, "paperclip_finish", report(input, turnId, status, summary));
  const previous = tag && join(process.env.CQ_DIR, tag + ".started");
  const plain = input.replace(/\\+"/g, '"');
  const responded = plain.includes('"questionId":"title"') || plain.includes('"interactionStatus":"answered"');
  if (responded || input.includes("ADD-CHART") || (previous && existsSync(previous))) {
    await finish("done", "Updated the report.");
    message(turnId, "Updated the report.");
  } else if (tag) {
    writeFileSync(previous, "");
    const answer = `Report ready: ${tag}.`;
    const taskId = input.match(/task=([a-f0-9-]{36})/)?.[1];
    const note = () => call(turnId, "comment_on_task", { taskId, body: "The charts are attached." });
    if (kind === "OWN" || kind === "OWNNOTE") {
      if (kind === "OWNNOTE") await note();
      // A question may park the run at the tool call. Complete the message before it.
      message(turnId, answer);
      await ask(turnId);
      await finish("yielded", answer);
    } else {
      const question = `PDF or spreadsheet? (${tag})`;
      const inline = answer + " " + question;
      const linked = answer + " [report](https://paperclip.local/api/attachments/29ddbfd9-3dfc-4798-87d4-84fb99e68764/content)";
      const comment = body => call(turnId, "comment_on_task", { taskId, body });
      if (kind === "BUSY") {
        const current = { turnId, chart: false };
        busyTurn = current;
        await atBoundary(tag);
        busyTurn = null;
        if (current.chart) await comment("Updated the report.");
      }
      const bullets = "- Sales rose.\n- Costs fell.";
      const report = "The report is ready:\n" + bullets;
      const paragraph = "The chart is attached. Send a PDF?";
      const publicAnswer = "Is the draft public? No.";
      const share = "May I share it?";
      const permission = share + " No.";
      const quoted = [null, publicAnswer + "\n\n> " + share, "No."];
      const listEdge = [null, report, bullets + "\n\nSend a PDF?"];
      const extended = [null, report + "\n\n" + paragraph, paragraph + " Or a spreadsheet?"];
      const direct = [["No. It still needs review.", "> " + share], null, "No."];
      const reportTail = [bullets, report, bullets + "\n\nSend a PDF?"];
      const paraTail = ["The chart is attached.", "Sales rose.\n\nThe chart is attached.", "The chart is attached.\n\nSend a PDF?"];
      const subjects = [["> This is the draft. " + share, "No.", "> This is the budget. " + share], null, "No."];
      const chart = "The chart is attached.";
      const recap = [chart, chart + "\n\nSend a PDF?", chart];
      const recapList = [bullets, bullets + "\n\nSend a PDF?", bullets];
      const draft = "This is the draft. " + share;
      const budget = "This is the budget. " + share;
      const newSubject = [null, draft + " No.", budget + " No."];
      const blankLine = [publicAnswer, share + "\n\nNo.", "No."];
      const quoteRecap = [chart, chart + "\n\n> Send a PDF?", chart];
      const explained = permission + " It still needs review.";
      const identical = [null, explained, explained];
      const saved = [explained, explained, explained];
      const quotedLead = [["> " + share, "No."], "This is the budget.\n\n> " + share, "No."];
      const second = [["This is the draft. Confidential. " + permission, "This is the budget."], "Confidential.", permission];
      const separated = ["No.", share + "\n\nNo.", "No. Send a PDF?"];
      const multi = [["> " + draft, "No."], draft, "No."];
      const withBudget = draft + " No.\n\nThis is the budget.";
      const splitCopy = [share, "No.", "It still needs review."];
      const short = ["Not yet.", share + "\n\nNot yet.", "Not yet. Send a PDF?"];
      const longAnswer = ["It needs another review.", share + "\n\nIt needs another review.", "It needs another review. Send a PDF?"];
      const tail = "No.\n\nThis is the budget.";
      const carry = [[draft, "No."], tail, permission];
      const qualifier = [["This is the draft. Confidential.", share, "No.", "This is the budget. Confidential."], permission, "No."];
      const newExplanation = [["This is the draft.", ...splitCopy, "This is the budget."], explained, "No."];
      const echo = [["Is the draft public? Not yet.", share], "Not yet.", share];
      const copyNote = [[...splitCopy, chart], chart, explained];
      const copyNew = [[...splitCopy, chart], "The invoice is attached.", explained];
      const splitNote = [[share, "No.", "It still needs review.\n\n" + chart], explained, explained];
      const namedPair = [null, "May I share the draft? No. It still needs review.", "May I share the budget? No. It still needs review."];
      const open = [draft, "This is the budget.", share];
      const openPost = [[draft, "This is the budget."], "This is the budget.", share];
      const both = [["This is the draft.", ...splitCopy, "This is the budget."], explained, explained];
      const early = [[draft + " No. It still needs review.", budget + " No."], budget + " No.", "It still needs review."];
      const fullDraft = draft + " No. It still needs review.";
      const labelled = (reply, first = "Draft:") =>
        [[first + " " + explained, "**Budget:** " + reply], permission, explained];
      const draftLine = "**Draft:** " + explained;
      const linkedBudget = "[Budget](https://example.test): ";
      const inside = "[Budget:](https://example.test) ";
      const hard = "- [Budget](https://example.test):  \n  ";
      const linkedPrompt = "May I share [it](https://example.test)? No.";
      const linkedAnswer = share + " [No](https://example.test).";
      const linkedDetail = permission + " Read [the policy](https://example.test).";
      const boldDetail = permission + " Read **the policy**.";
      const changedPrompt = "May I share [it](https://example.test/other)? No.";
      const expand = pair => pair + " It still needs review.";
      const postedPolicy = "Budget: " + linkedDetail;
      const legal = "Legal has not approved it.";
      const budgetPair = "Budget: " + permission;
      const withPolicy = [budgetPair, "Read [the policy](https://example.test)."];
      const exchanges = {
        PLAINRECAP: [budgetPair + " Read the policy.", permission, expand(budgetPair + " Read the policy.")],
        LABELRECAP: [postedPolicy, permission, postedPolicy + " " + legal],
        LABELCORRECTION: [postedPolicy, permission, budgetPair + " Read [the policy](https://example.test/other)."],
        SPLITRECAP: [withPolicy, share, postedPolicy + " " + legal],
        REFERENCE: [withPolicy, permission, legal],
        CHANGETOPIC: [[budgetPair, "Draft:"], permission, legal],
        EXTEND: [postedPolicy, permission, expand(linkedDetail)],
        EXTENDBOLD: ["Budget: " + boldDetail, permission, expand(boldDetail)],
        EXTENDPROMPT: ["Budget: " + linkedPrompt + " Read the policy.", linkedPrompt, expand(linkedPrompt + " Read the policy.")],
        SPLITDETAIL: [["Budget: " + permission, "Read [the policy](https://example.test)."], share, expand(linkedDetail)],
        CHANGEDETAIL: [postedPolicy, permission, permission + " Read [the policy](https://example.test/other)."],
        ADDFOLLOWUP: [postedPolicy, permission, linkedDetail + " Send a PDF?"],
        HARDDETAILALL: [hard + linkedDetail, permission, linkedDetail],
        HARDPROMPTALL: [hard + expand(linkedPrompt), linkedPrompt, expand(linkedPrompt)],
        HARDANSWERPART: [hard + linkedAnswer, linkedAnswer, expand(linkedAnswer)],
        MOVEPROMPTPART: [linkedBudget + linkedPrompt, inside + linkedPrompt, expand(linkedPrompt)],
        MOVEDETAILALL: [linkedBudget + linkedDetail, inside + permission, linkedDetail],
        BOLDDETAILALL: [hard + boldDetail, permission, boldDetail],
        NEWTARGET: ["Budget: " + expand(linkedPrompt), changedPrompt, expand(changedPrompt)],
        HARDBULLETSALL: ["- " + draftLine + "\n" + hard + explained, permission, explained],
        HARDITEMSPAIR: [["- " + draftLine, hard + permission], permission, explained],
        GAPITEMSPAIR: [["- " + draftLine, "- **Budget:**\n\n  " + permission], permission, explained],
        MOVEOUTTOINSPLITALL: [[draftLine, linkedBudget + explained], inside + permission, explained],
        MOVEINTOOUTGROUPALL: [draftLine + "\n\n" + inside + explained, linkedBudget + permission, explained],
        MOVEOUTTOINGROUPPAIR: [draftLine + "\n\n" + linkedBudget + permission, inside + permission, explained],
        LINKQUESTION: [[draftLine, linkedBudget + share], permission, explained],
        LINKPAIR: [[draftLine, linkedBudget + permission], permission, explained],
        LINKALL: [[draftLine, linkedBudget + explained], permission, explained],
        DASHPAIR: [[draftLine, "**Budget —** " + permission], permission, explained],
        PAIRPAIR: [draftLine + "\n\n**Budget:** " + permission, permission, explained],
        BULLETSALL: ["- " + draftLine + "\n- **Budget:** " + explained, permission, explained],
        MULTIBOLDPAIR: ["**Draft: " + explained + "**\n\n**Budget: " + permission + "**", permission, explained],
        STRONG: labelled(share),
        STRONGPAIR: labelled(permission),
        STRONGALL: labelled(explained),
        BOTHLABEL: labelled(share, "**Draft:**"),
        STRONGINLINE: [["Draft: " + explained, "**Budget: " + permission + "**"], permission, explained],
        NEXTCLOSE: [fullDraft, "Here is the budget.", explained],
        NEXT: [["This is the draft.", ...splitCopy, "Here is the budget."], explained, explained],
        REPEATED: [[fullDraft, budget], permission, explained],
        CLOSEPAIR: [[fullDraft, budget + " No."], permission, explained],
        LABELLED: [[fullDraft, "Next quarter's budget: " + permission], share, "No. It still needs review."],
      };
      const exchange = exchanges[kind.replace(/^CHAT/, "")];
      const context = exchange ?? {
        NAMEDPAIR: namedPair, CHATNAMEDPAIR: namedPair,
        OPEN: open, CHATOPEN: open, OPENPOST: openPost, CHATOPENPOST: openPost,
        BOTH: both, CHATBOTH: both, EARLYPOST: early, CHATEARLYPOST: early,
        CHATCARDPOST: [answer, null, question],
        TAILANSWER: carry,
        CHATTAILANSWER: carry,
        INLINETAIL: [draft + " No.", tail, permission],
        OLDREPLY: [[draft, "No."], tail, share],
        QUALIFIER: qualifier,
        CHATQUALIFIER: qualifier,
        NEWEXPLAIN: newExplanation,
        CHATNEWEXPLAIN: newExplanation,
        ANSWERECHO: echo,
        CHATANSWERECHO: echo,
        COPYNOTE: copyNote,
        CHATCOPYNOTE: copyNote,
        COPYNEW: copyNew,
        CHATCOPYNEW: copyNew,
        SPLITNOTE: splitNote,
        CHATSPLITNOTE: splitNote,
        FIELDINTRO: [null, withBudget, permission],
        CHATFIELDINTRO: [null, withBudget, permission],
        JOININTRO: [withBudget, share, "No."],
        CHATJOININTRO: [withBudget, share, "No."],
        MERGED: [withBudget, "Confidential.", permission],
        SHORT: short,
        CHATSHORT: short,
        LONGANSWER: longAnswer,
        CHATLONGANSWER: longAnswer,
        COPY: [splitCopy, "It still needs review.", explained],
        CHATCOPY: [splitCopy, "It still needs review.", explained],
        SPLITCOPY: [[...splitCopy, chart], explained, explained],
        CHATSPLITCOPY: [[...splitCopy, chart], explained, explained],
        WHOLECOPY: [[...splitCopy, chart], "It still needs review.", explained],
        IDENTICAL: identical,
        CHATIDENTICAL: identical,
        SAVED: saved,
        CHATSAVED: saved,
        TAILRECAP: [explained, share, "No."],
        SPLITFULL: [[share, "No.", "It still needs review."], explained, explained],
        NOTEIDENTICAL: [[explained, "The charts are attached."], explained, explained],
        QUOTEDLEAD: quotedLead,
        CHATQUOTEDLEAD: quotedLead,
        SECOND: second,
        CHATSECOND: second,
        FOLLOW: [permission, "This is the budget.", share],
        BREAK: separated,
        CHATBREAK: separated,
        MULTI: multi,
        CHATMULTI: multi,
        REVERSE: [[draft, "No."], "> " + draft, "No."],
        MIXEDPOST: [[draft + " No.", "This is the budget."], share, "No."],
        MIXEDFIELD: [draft + " No.", "This is the budget.", permission],
        CHATMIXEDFIELD: [draft + " No.", "This is the budget.", permission],
        MIXEDQUOTE: [["> " + draft, "No."], budget, "No."],
        NEWLAST: newSubject,
        CHATNEWLAST: newSubject,
        SAMELAST: [draft + " No.", budget + " No.", budget + " No."],
        SPLITLAST: [[draft, "No."], budget, "No."],
        SUMQUESTION: [["No.", "> " + share], "No.", share],
        PARANO: blankLine,
        CHATPARANO: blankLine,
        PARAYES: ["Is the draft public? Yes.", share + "\n\nYes.", "Yes."],
        QUOTERECAP: quoteRecap,
        CHATQUOTERECAP: quoteRecap,
        FULLRECAP: [null, chart + "\n\n> Send a PDF?", chart],
        CHATPOSTQUOTED: [["No.", "> " + share], null, "No."],
        CHATFINALQUOTED: [["No.", "> " + share], "No.", "No."],
        SUBJECTS: subjects,
        CHATSUBJECTS: subjects,
        DIVIDER: [["No.", "> " + share + "\n\n---"], null, "No."],
        RECAP: recap,
        CHATRECAP: recap,
        RECAPLIST: recapList,
        CHATRECAPLIST: recapList,
        LISTTITLE: [bullets, "What changed?\n" + bullets, bullets + "\n\nSend a PDF?"],
        SUMMARYFIRST: [null, chart + "\n\nSend a PDF?", chart],
        PARATITLE: [chart, "Where is the chart?\n\n" + chart, chart + "\n\nSend a PDF?"],
        DIRECTQUOTED: direct,
        CHATDIRECTQUOTED: direct,
        POSTQUOTED: [["No.", "> " + share], null, "No."],
        FINALQUOTED: [["No.", "> " + share], "No.", "No."],
        ONEQUOTED: ["No.\n\n> " + share, null, "No."],
        REPORTTAIL: reportTail,
        CHATREPORTTAIL: reportTail,
        PARATAIL: paraTail,
        CHATPARATAIL: paraTail,
        EXTENDLIST: [null, report, bullets + "\n- Revenue doubled.\n\nSend a PDF?"],
        QUOTED: quoted,
        CHATQUOTED: quoted,
        QUOTEDPOST: [[publicAnswer, "> " + share], null, "No."],
        LISTEDGE: listEdge,
        CHATLISTEDGE: listEdge,
        REPORTPOST: [report, null, bullets + "\n\nSend a PDF?"],
        PARAGRAPH: extended,
        CHATPARAGRAPH: extended,
        SPLIT: [publicAnswer, share, permission],
        JOINED: [null, publicAnswer + " " + share, permission],
        CHATJOINED: [null, publicAnswer + " " + share, permission],
        PREPOSTED: [["Is the draft public?", "No.", share], share, permission],
        POSTANSWER: [[publicAnswer, share], null, "No."],
        LIST: [null, report + "\n\nSend a PDF?", "Send a PDF?"],
        LISTPLUS: [null, report, report + "\n\nSend a PDF?"],
        CHATLIST: [null, report, report + "\n\nSend a PDF?"],
        WRAP: ["No", "No\nchanges needed.", "No"],
        CONTEXT: [null, "Is the draft public? No.", "Can I share it? No."],
        CHATCONTEXT: [null, "Is the draft public? No.", "Can I share it? No."],
        ABBREV: [null, "The reviewer is Dr. Smith.", "Please send it to Dr. Smith."],
        PREVIEW: [null, "Unphased preview.", "Send a PDF?"],
        CHATPREVIEW: [null, "Unphased preview.", "Send a PDF?"],
        MARKDOWN: ["The report is ready. **Send a PDF?** The charts are attached.", "The report is ready.", "**Send a PDF?**"],
      }[kind];
      if (context) {
        const [post, final, summary] = context;
        for (const body of Array.isArray(post) ? post : post ? [post] : []) await comment(body);
        if (exchange) await atBoundary(tag);
        await finish("yielded", summary);
        if (final) message(turnId, final, kind.endsWith("PREVIEW") ? null : "final_answer");
        send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
        return;
      }
      if (kind === "LINK") await comment(linked);
      if (["POSTINLINE", "INLINEONLY", "CHATONLY"].includes(kind)) await comment(inline);
      if (kind === "ONELINE") await comment(inline + " The charts are attached.");
      if (kind === "QUESTIONFIRST") await comment(question + " The charts are attached.");
      const overlap = kind === "JOIN" || kind === "CHATOFFSET";
      if (overlap) await comment(answer);
      if (kind === "TRAIL") await comment(inline + "\n\nThe charts are attached.");
      const joined = ["REPEAT", "TWO", "PAIR", "CHATREPEAT"].includes(kind);
      const noFinal = ["COMMENT", "CHATCOMMENT", "SUMMARYONLY", "INLINEONLY", "CHATONLY", "QUESTIONFIRST"].includes(kind);
      if (joined || kind === "COMMENT" || kind === "CHATCOMMENT") await comment(answer);
      if (kind === "TWO" || kind === "PAIR") await comment(question);
      if (["PROGRESS", "CHATPROGRESS", "ANSWERINLINE", "BOTHINLINE", "CHATINLINE"].includes(kind)) {
        await call(turnId, "report_progress", { body: answer, idempotencyKey: tag });
      }
      if (kind === "EARLIER" || kind === "SEPARATE") await comment(answer);
      if (kind === "SEPARATE" || kind === "BOTHINLINE") await comment(question);
      if (kind === "EARLIER" || kind === "NOTE") await note();
      const summary = overlap ? question + "\n\nThe charts are attached."
        : kind === "SAME" || kind === "NOTE" ? answer
        : kind === "SUMMARY" || kind === "PAIR" ? answer + "\n\n" + question : joined ? inline : question;
      await finish("yielded", summary);
      if (!noFinal) message(turnId, kind === "LINK" ? linked
        : overlap || joined || ["INLINE", "ANSWERINLINE", "BOTHINLINE", "CHATINLINE"].includes(kind) ? inline : answer);
      if (kind === "RACE" || kind === "CHATRACE") await atBoundary(tag);
    }
  } else if (input.includes("SETUP-CARD")) {
    await ask(turnId);
    await finish("yielded", "I asked for the title.");
    message(turnId, "I asked for the title.");
  } else {
    const status = input.includes("SETUP-APPROVAL") ? "yielded" : "done";
    await finish(status, "First pass is done.");
    message(turnId, "First pass is done.");
  }
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
}

createInterface({ input: process.stdin }).on("line", (line) => {
  const request = JSON.parse(line);
  const { id, method } = request;
  if (!method) {
    waiting.get(id)?.(request.result ?? request.error);
    waiting.delete(id);
    return;
  }
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && request.params?.threadId) threadId = request.params.threadId;
    send({ id, result: { model: request.params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, status: { type: "idle" }, turns: [] } } });
  else if (method === "turn/start") {
    const input = JSON.stringify(request.params?.input ?? "");
    const turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    if (input.includes("Respond only with hello")) {
      message(turnId, "hello");
      send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
      return;
    }
    void turn(input, turnId);
  } else if (method === "turn/steer") {
    if (busyTurn && request.params?.expectedTurnId === busyTurn.turnId && JSON.stringify(request.params.input).includes("ADD-CHART")) {
      busyTurn.chart = true;
      send({ id, result: { accepted: true } });
    } else {
      send({ id, error: { code: -32600, message: "no active turn to steer" } });
    }
  } else if (method === "turn/interrupt") {
    send({ id, result: {} });
  } else if (id != null) send({ id, result: {} });
});
