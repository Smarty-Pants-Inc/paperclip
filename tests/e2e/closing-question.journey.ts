import fs from "node:fs";
import path from "node:path";
import { expect, test, type APIRequestContext } from "@playwright/test";
import { json } from "./agent-chat.shared";

const out = process.env.CQ_OUT!;
const post = async (r: APIRequestContext, url: string, data: unknown) => json(await r.post(url, { data }));
const get = async (r: APIRequestContext, url: string) => json(await r.get(url));

const subjectCases = ["NEXTCLOSE", "NEXT", "REPEATED", "CLOSEPAIR", "LABELLED",
  "STRONG", "STRONGPAIR", "STRONGALL", "BOTHLABEL", "STRONGINLINE",
  "LINKQUESTION", "LINKPAIR", "LINKALL", "DASHPAIR", "PAIRPAIR", "BULLETSALL", "MULTIBOLDPAIR",
  "HARDBULLETSALL", "HARDITEMSPAIR", "GAPITEMSPAIR", "MOVEOUTTOINSPLITALL", "MOVEINTOOUTGROUPALL", "MOVEOUTTOINGROUPPAIR",
  "HARDDETAILALL", "HARDPROMPTALL", "HARDANSWERPART", "MOVEPROMPTPART", "MOVEDETAILALL", "BOLDDETAILALL", "NEWTARGET",
  "EXTEND", "EXTENDBOLD", "EXTENDPROMPT", "SPLITDETAIL", "CHANGEDETAIL", "ADDFOLLOWUP",
  "PLAINRECAP", "LABELRECAP", "LABELCORRECTION", "SPLITRECAP", "REFERENCE", "CHANGETOPIC"];
const cases = [
  ...subjectCases.flatMap(name => [name, "CHAT" + name]),
  "CARD", "APPROVAL", "NONE", "SAME", "OWN", "CHAT", "RACE", "BUSY", "PROGRESS", "EARLIER", "INLINE", "NOTE",
  "SEPARATE", "CHATPROGRESS", "OWNNOTE", "BOTHINLINE", "ANSWERINLINE", "POSTINLINE", "LINK", "SUMMARY", "CHATINLINE",
  "COMMENT", "SUMMARYONLY", "REPEAT", "TWO", "PAIR", "TRAIL", "CHATREPEAT", "CHATCOMMENT",
  "INLINEONLY", "CHATONLY", "QUESTIONFIRST", "ONELINE", "JOIN", "CHATOFFSET",
  "WRAP", "CONTEXT", "CHATCONTEXT", "ABBREV", "MARKDOWN", "PREVIEW", "CHATPREVIEW",
  "SPLIT", "JOINED", "CHATJOINED", "PREPOSTED", "POSTANSWER", "LIST", "LISTPLUS", "CHATLIST",
  "QUOTED", "CHATQUOTED", "QUOTEDPOST", "LISTEDGE", "CHATLISTEDGE", "PARAGRAPH", "CHATPARAGRAPH", "REPORTPOST",
  "DIRECTQUOTED", "CHATDIRECTQUOTED", "POSTQUOTED", "FINALQUOTED", "ONEQUOTED",
  "REPORTTAIL", "CHATREPORTTAIL", "PARATAIL", "CHATPARATAIL", "EXTENDLIST",
  "CHATPOSTQUOTED", "CHATFINALQUOTED", "SUBJECTS", "CHATSUBJECTS", "DIVIDER",
  "RECAP", "CHATRECAP", "RECAPLIST", "CHATRECAPLIST", "LISTTITLE", "SUMMARYFIRST", "PARATITLE",
  "NEWLAST", "CHATNEWLAST", "SAMELAST", "SPLITLAST", "SUMQUESTION",
  "MIXEDPOST", "MIXEDFIELD", "CHATMIXEDFIELD", "MIXEDQUOTE",
  "IDENTICAL", "CHATIDENTICAL", "SAVED", "CHATSAVED", "TAILRECAP", "SPLITFULL", "NOTEIDENTICAL",
  "QUOTEDLEAD", "CHATQUOTEDLEAD", "SECOND", "CHATSECOND", "FOLLOW",
  "BREAK", "CHATBREAK", "MULTI", "CHATMULTI", "REVERSE",
  "FIELDINTRO", "CHATFIELDINTRO", "JOININTRO", "CHATJOININTRO", "MERGED",
  "SHORT", "CHATSHORT", "LONGANSWER", "CHATLONGANSWER",
  "COPY", "CHATCOPY", "SPLITCOPY", "CHATSPLITCOPY", "WHOLECOPY",
  "CHATCARD", "CHATRACE", "CHATFREE", "CHATCARDPOST",
  "NAMEDPAIR", "CHATNAMEDPAIR", "OPEN", "CHATOPEN", "OPENPOST", "CHATOPENPOST",
  "BOTH", "CHATBOTH", "EARLYPOST", "CHATEARLYPOST",
  "TAILANSWER", "CHATTAILANSWER", "INLINETAIL", "OLDREPLY",
  "QUALIFIER", "CHATQUALIFIER", "NEWEXPLAIN", "CHATNEWEXPLAIN",
  "ANSWERECHO", "CHATANSWERECHO", "COPYNOTE", "CHATCOPYNOTE",
  "COPYNEW", "CHATCOPYNEW", "SPLITNOTE", "CHATSPLITNOTE",
  "PARANO", "CHATPARANO", "PARAYES", "QUOTERECAP", "CHATQUOTERECAP", "FULLRECAP",
];
for (const kind of cases) {
  test(`closing reply: ${kind}`, async ({ request, page }) => {
    await json(await request.patch("/api/instance/settings/experimental", {
      data: { enableNativeRunner: true, enableAgentChat: true, enableClassicTaskInterface: false },
    }));
    const tag = `${kind}-${Date.now()}`;
    const company = await post(request, "/api/companies", { name: `Reports ${tag}` });
    const root = `/api/companies/${company.id}`;
    const agent = await post(request, `${root}/agents`, {
      name: "Report writer", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    const chat = kind.startsWith("CHAT");
    const race = kind === "RACE" || kind === "CHATRACE";
    const subjectCase = kind.replace(/^CHAT/, "");
    const checkExchange = subjectCases.includes(subjectCase);
    const priorCard = chat ? checkExchange || ["CHATCARD", "CHATRACE", "CHATCARDPOST"].includes(kind)
      : !["APPROVAL", "NONE", "OWN", "OWNNOTE", "BUSY"].includes(kind);
    const approval = kind === "APPROVAL" || (chat && !priorCard && kind !== "CHATFREE");
    const issue = chat ? await post(request, `${root}/chats/${agent.id}`, {}) :
      await post(request, `${root}/issues`, {
        title: "Prepare a report", status: "todo", description: `SETUP-${priorCard ? "CARD" : kind}`,
        ...(!approval && { assigneeAgentId: agent.id }),
      });
    const url = `/api/issues/${issue.id}`;
    const cards = () => get(request, `${url}/interactions`);
    const approvals = () => get(request, `${url}/approvals`);
    const runs = async (): Promise<{ id: string; status: string }[]> => {
      const rows = await get(request, `${root}/heartbeat-runs?agentId=${agent.id}`);
      return (rows.items ?? rows).slice().reverse();
    };
    const ended = async (count: number) => {
      await expect.poll(async () => {
        const current = await runs();
        const failed = current.find(run => run.status === "failed");
        if (failed) {
          const detail = await get(request, `/api/heartbeat-runs/${failed.id}`);
          throw new Error(`Run ${failed.id}: ${detail.errorCode}`);
        }
        return current.map(run => run.status);
      }, { timeout: 60_000 }).toEqual(Array(count).fill("succeeded"));
    };
    if (approval) {
      await post(request, `${root}/approvals`, {
        type: "request_board_approval", requestedByAgentId: agent.id, issueIds: [issue.id],
        payload: { title: "Buy the data set", summary: "The report needs it." },
      });
      if (!chat) await json(await request.patch(url, { data: { assigneeAgentId: agent.id } }));
    }
    if (chat && priorCard) {
      await post(request, `${url}/comments`, { body: "Ask me for a title. SETUP-CARD", clientRequestId: crypto.randomUUID() });
    }
    if (!chat || priorCard) await ended(1);
    const before = await runs();
    const [card] = await cards();
    if (priorCard) expect(card?.status).toBe("pending");
    if (approval) expect((await approvals())[0]?.status).toBe("pending");
    const answers = [{ questionId: "title", optionIds: ["short"] }];
    const answerCard = (id: string) => post(request, `${url}/interactions/${id}/respond`, { answers });

    await post(request, `${url}/comments`, { body: `Is it ready? FOLLOWUP-${tag} task=${issue.id}`, clientRequestId: crypto.randomUUID() });
    let beforeClosing: string[] = [];
    if (checkExchange || race || kind === "BUSY") {
      await expect.poll(() => fs.existsSync(path.join(out, tag + ".ready")), { timeout: 45_000 }).toBe(true);
      try {
        const current = (await runs()).at(-1)!;
        expect(current.status).toBe("running");
        if (checkExchange) {
          const rows = await get(request, `${url}/comments?order=asc`);
          beforeClosing = rows.filter((row: { createdByRunId: string }) => row.createdByRunId === current.id)
            .map((row: { id: string }) => row.id);
          expect(beforeClosing.length).toBeGreaterThan(0);
        } else if (race) await answerCard(card.id);
        else await post(request, `${url}/comments`, { body: "Please add a chart. ADD-CHART" });
      } finally {
        fs.writeFileSync(path.join(out, tag + ".resume"), "");
      }
    }
    const chart = "Updated the report.";
    let chartInReply = false;
    if (kind === "BUSY") {
      // A comment can reach the running turn or a successor. Require an
      // actual answer to it in either case, not just a steering ACK.
      const answering = (await runs())[before.length]!;
      await expect.poll(async () => {
        const rows = await get(request, `${url}/comments?order=asc`);
        const update = rows.find((row: { body: string }) => row.body === chart);
        chartInReply = update?.createdByRunId === answering.id;
        return update?.createdByRunId;
      }, { timeout: 60_000 }).toBeTruthy();
    }
    await ended(before.length + (race || (kind === "BUSY" && !chartInReply) ? 2 : 1));
    const all = await runs();
    // Success is recorded before the reply transaction. Wait for its receipt,
    // then read the comments once, including when the reply reuses a post.
    const runUrl = `/api/heartbeat-runs/${all[before.length]!.id}`;
    await expect.poll(async () => (await get(request, runUrl)).resultJson?.presentationDecision?.commentId,
      { timeout: 15_000 }).toBeTruthy();
    const run = await get(request, runUrl);
    const comments = await get(request, `${url}/comments?order=asc`);
    const runRows = (rows: { createdByRunId: string; id: string; body: string }[]) =>
      rows.filter(row => row.createdByRunId === run.id).map(({ id, body }) => ({ id, body }));
    const saved = runRows(comments);
    const replies = saved.map(row => row.body);
    const [after] = await cards();
    console.log(JSON.stringify({ kind, reason: run.resultJson.finalizationReasonCode, summary: run.resultJson.nativeResult?.summary, replies,
      runs: all.length, card: after?.status, approval: (await approvals())[0]?.status }));
    if (approval) expect((await approvals())[0]?.status).toBe("pending");
    if (priorCard || kind === "OWN" || kind === "OWNNOTE") {
      expect(after).toMatchObject({ status: race ? "answered" : "pending",
        ...(priorCard ? { id: card.id } : { sourceRunId: run.id }) });
    }
    if (race) expect(after.result.answers).toEqual(answers);
    if (kind === "BUSY") {
      const updates = comments.filter((row: { body: string }) => row.body === chart);
      expect(updates).toMatchObject([{ createdByRunId: all.at(-1)!.id }]);
    }
    const bullets = "The report is ready:\n- Sales rose.\n- Costs fell.";
    const report = bullets + "\n\nSend a PDF?";
    const extended = bullets + "\n\nThe chart is attached. Send a PDF?\n\nOr a spreadsheet?";
    const quoted = "Is the draft public? No.\n\n> May I share it?\n\nNo.";
    const joined = "Is the draft public? No. May I share it?\n\nNo.";
    const direct = ["No. It still needs review.", "> May I share it?", "No."];
    const reportTail = ["- Sales rose.\n- Costs fell.", "The report is ready:\n\nSend a PDF?"];
    const paraTail = ["The chart is attached.", "Sales rose.\n\nSend a PDF?"];
    const subjects = ["> This is the draft. May I share it?", "No.", "> This is the budget. May I share it?", "No."];
    const chartText = "The chart is attached.";
    const list = "- Sales rose.\n- Costs fell.";
    const draft = "This is the draft. May I share it?";
    const budget = "This is the budget. May I share it?";
    const newSubject = [draft + " No.\n\n" + budget + " No."];
    const blankLine = ["Is the draft public? No.", "May I share it?\n\nNo."];
    const explained = ["May I share it? No. It still needs review."];
    const quotedLead = ["> May I share it?", "No.", "This is the budget.\n\n> May I share it?\n\nNo."];
    const second = ["This is the draft. Confidential. May I share it? No.", "This is the budget.",
      "Confidential.\n\nMay I share it? No."];
    const separated = ["No.", "May I share it?\n\nNo.\n\nSend a PDF?"];
    const withBudget = draft + " No.\n\nThis is the budget.";
    const short = ["Not yet.", "May I share it?\n\nNot yet.\n\nSend a PDF?"];
    const longAnswer = ["It needs another review.", "May I share it?\n\nIt needs another review.\n\nSend a PDF?"];
    const splitCopy = ["May I share it?", "No.", "It still needs review."];
    const budgetReply = "This is the budget.\n\nMay I share it? No.";
    const carry = [draft, "No.", budgetReply];
    const qualifier = ["This is the draft. Confidential.", "May I share it?", "No.",
      "This is the budget. Confidential.", "May I share it? No."];
    const newExplanation = ["This is the draft.", ...splitCopy, "This is the budget.", ...explained];
    const echo = ["Is the draft public? Not yet.", "May I share it?", "Not yet."];
    const splitNote = ["May I share it?", "No.", "It still needs review.\n\n" + chartText];
    const copyNew = [...splitCopy, chartText, "The invoice is attached."];
    const namedPair = ["May I share the draft? No. It still needs review.\n\nMay I share the budget? No. It still needs review."];
    const open = [draft, "This is the budget.\n\nMay I share it?"];
    const openPost = [draft, "This is the budget.", "May I share it?"];
    const early = [draft + " No. It still needs review.", budget + " No.", "It still needs review."];
    const fullDraft = draft + " No. It still needs review.";
    const draftLine = "Draft: May I share it? No. It still needs review.";
    const prompt = "**Budget:** May I share it?";
    const postedDraft = "**Draft:** May I share it? No. It still needs review.";
    const linkedQuestion = "[Budget](https://example.test): May I share it?";
    const detail = "It still needs review.";
    const hardQuestion = "- [Budget](https://example.test):  \n  May I share it? No.";
    const hardPrefix = "- [Budget](https://example.test):  \n  ";
    const linkedPrompt = "May I share [it](https://example.test)? No.";
    const policy = "Read [the policy](https://example.test).";
    const postedPolicy = "Budget: May I share it? No. " + policy;
    const legal = "Legal has not approved it.";
    const budgetPair = "Budget: May I share it? No.";
    const context = new Map([
      ["PLAINRECAP", [budgetPair + " Read the policy.", detail]],
      ["LABELRECAP", [postedPolicy, legal]],
      ["LABELCORRECTION", [postedPolicy, "Read [the policy](https://example.test/other)."]],
      ["SPLITRECAP", [budgetPair, policy, legal]],
      ["REFERENCE", [budgetPair, policy, legal]],
      ["CHANGETOPIC", [budgetPair, "Draft:", "May I share it? No.\n\n" + legal]],
      ["EXTEND", [postedPolicy, detail]],
      ["EXTENDBOLD", ["Budget: May I share it? No. Read **the policy**.", detail]],
      ["EXTENDPROMPT", ["Budget: " + linkedPrompt + " Read the policy.", detail]],
      ["SPLITDETAIL", ["Budget: May I share it? No.", policy, detail]],
      ["CHANGEDETAIL", [postedPolicy, "Read [the policy](https://example.test/other)."]],
      ["ADDFOLLOWUP", [postedPolicy, "Send a PDF?"]],
      ["HARDDETAILALL", [hardQuestion + " " + policy]],
      ["HARDPROMPTALL", [hardPrefix + linkedPrompt + " " + detail]],
      ["HARDANSWERPART", [hardPrefix + "May I share it? [No](https://example.test).", detail]],
      ["MOVEPROMPTPART", ["[Budget](https://example.test): " + linkedPrompt, detail]],
      ["MOVEDETAILALL", [linkedQuestion + " No. " + policy]],
      ["BOLDDETAILALL", [hardQuestion + " Read **the policy**."]],
      ["NEWTARGET", ["Budget: " + linkedPrompt + " " + detail, "May I share [it](https://example.test/other)? No.\n\n" + detail]],
      ["HARDBULLETSALL", ["- " + postedDraft + "\n" + hardQuestion + " " + detail]],
      ["HARDITEMSPAIR", ["- " + postedDraft, hardQuestion, detail]],
      ["GAPITEMSPAIR", ["- " + postedDraft, "- **Budget:**\n\n  May I share it? No.", detail]],
      ["MOVEOUTTOINSPLITALL", [postedDraft, linkedQuestion + " No. " + detail]],
      ["MOVEINTOOUTGROUPALL", [postedDraft + "\n\n[Budget:](https://example.test) May I share it? No. " + detail]],
      ["MOVEOUTTOINGROUPPAIR", [postedDraft + "\n\n" + linkedQuestion + " No.", detail]],
      ["LINKQUESTION", [postedDraft, linkedQuestion, "No.\n\n" + detail]],
      ["LINKPAIR", [postedDraft, linkedQuestion + " No.", detail]],
      ["LINKALL", [postedDraft, linkedQuestion + " No. " + detail]],
      ["DASHPAIR", [postedDraft, "**Budget —** May I share it? No.", detail]],
      ["PAIRPAIR", [postedDraft + "\n\n" + prompt + " No.", detail]],
      ["BULLETSALL", ["- " + postedDraft + "\n- " + prompt + " No. " + detail]],
      ["MULTIBOLDPAIR", ["**" + draftLine + "**\n\n**Budget: May I share it? No.**", detail]],
      ["STRONG", [draftLine, prompt, "No.\n\nIt still needs review."]],
      ["STRONGPAIR", [draftLine, prompt + " No.", "It still needs review."]],
      ["STRONGALL", [draftLine, prompt + " No. It still needs review."]],
      ["BOTHLABEL", ["**Draft:** May I share it? No. It still needs review.", prompt, "No.\n\nIt still needs review."]],
      ["STRONGINLINE", [draftLine, "**Budget: May I share it? No.**", "It still needs review."]],
      ["NEXTCLOSE", [fullDraft, "Here is the budget.\n\n" + explained[0]]],
      ["NEXT", ["This is the draft.", ...splitCopy, "Here is the budget.", ...explained]],
      ["REPEATED", [fullDraft, budget, "No.\n\nIt still needs review."]],
      ["CLOSEPAIR", early],
      ["LABELLED", [fullDraft, "Next quarter's budget: May I share it? No.", "It still needs review."]],
      ["NAMEDPAIR", namedPair], ["CHATNAMEDPAIR", namedPair],
      ["OPEN", open], ["CHATOPEN", open], ["OPENPOST", openPost], ["CHATOPENPOST", openPost],
      ["BOTH", newExplanation], ["CHATBOTH", newExplanation],
      ["EARLYPOST", early], ["CHATEARLYPOST", early],
      ["TAILANSWER", carry],
      ["CHATTAILANSWER", carry],
      ["INLINETAIL", [draft + " No.", budgetReply]],
      ["OLDREPLY", [draft, "No.", "This is the budget.\n\nMay I share it?"]],
      ["QUALIFIER", qualifier],
      ["CHATQUALIFIER", qualifier],
      ["NEWEXPLAIN", newExplanation],
      ["CHATNEWEXPLAIN", newExplanation],
      ["ANSWERECHO", echo],
      ["CHATANSWERECHO", echo],
      ["COPYNOTE", [...splitCopy, chartText]],
      ["CHATCOPYNOTE", [...splitCopy, chartText]],
      ["COPYNEW", copyNew],
      ["CHATCOPYNEW", copyNew],
      ["SPLITNOTE", splitNote],
      ["CHATSPLITNOTE", splitNote],
      ["FIELDINTRO", [withBudget + "\n\nMay I share it? No."]],
      ["CHATFIELDINTRO", [withBudget + "\n\nMay I share it? No."]],
      ["JOININTRO", [withBudget, "May I share it?\n\nNo."]],
      ["CHATJOININTRO", [withBudget, "May I share it?\n\nNo."]],
      ["MERGED", [withBudget, "Confidential.\n\nMay I share it? No."]],
      ["SHORT", short],
      ["CHATSHORT", short],
      ["LONGANSWER", longAnswer],
      ["CHATLONGANSWER", longAnswer],
      ["COPY", splitCopy],
      ["CHATCOPY", splitCopy],
      ["SPLITCOPY", [...splitCopy, chartText]],
      ["CHATSPLITCOPY", [...splitCopy, chartText]],
      ["WHOLECOPY", [...splitCopy, chartText]],
      ["IDENTICAL", explained],
      ["CHATIDENTICAL", explained],
      ["SAVED", explained],
      ["CHATSAVED", explained],
      ["TAILRECAP", explained],
      ["SPLITFULL", ["May I share it?", "No.", "It still needs review."]],
      ["NOTEIDENTICAL", [...explained, "The charts are attached."]],
      ["QUOTEDLEAD", quotedLead],
      ["CHATQUOTEDLEAD", quotedLead],
      ["SECOND", second],
      ["CHATSECOND", second],
      ["FOLLOW", ["May I share it? No.", "This is the budget.\n\nMay I share it?"]],
      ["BREAK", separated],
      ["CHATBREAK", separated],
      ["MULTI", ["> " + draft, "No."]],
      ["CHATMULTI", ["> " + draft, "No."]],
      ["REVERSE", [draft, "No."]],
      ["MIXEDPOST", [draft + " No.", "This is the budget.", "May I share it?\n\nNo."]],
      ["MIXEDFIELD", [draft + " No.", "This is the budget.\n\nMay I share it? No."]],
      ["CHATMIXEDFIELD", [draft + " No.", "This is the budget.\n\nMay I share it? No."]],
      ["MIXEDQUOTE", ["> " + draft, "No.", budget + "\n\nNo."]],
      ["NEWLAST", newSubject],
      ["CHATNEWLAST", newSubject],
      ["SAMELAST", [draft + " No.", budget + " No."]],
      ["SPLITLAST", [draft, "No.", budget + "\n\nNo."]],
      ["SUMQUESTION", ["No.", "> May I share it?", "No."]],
      ["PARANO", blankLine],
      ["CHATPARANO", blankLine],
      ["PARAYES", ["Is the draft public? Yes.", "May I share it?\n\nYes."]],
      ["QUOTERECAP", [chartText, "> Send a PDF?"]],
      ["CHATQUOTERECAP", [chartText, "> Send a PDF?"]],
      ["FULLRECAP", [chartText + "\n\n> Send a PDF?"]],
      ["CHATPOSTQUOTED", ["No.", "> May I share it?", "No."]],
      ["CHATFINALQUOTED", ["No.", "> May I share it?", "No."]],
      ["SUBJECTS", subjects],
      ["CHATSUBJECTS", subjects],
      ["DIVIDER", ["No.", "> May I share it?\n\n---", "No."]],
      ["RECAP", [chartText, "Send a PDF?"]],
      ["CHATRECAP", [chartText, "Send a PDF?"]],
      ["RECAPLIST", [list, "Send a PDF?"]],
      ["CHATRECAPLIST", [list, "Send a PDF?"]],
      ["LISTTITLE", [list, "What changed?\n\nSend a PDF?"]],
      ["SUMMARYFIRST", [chartText + "\n\nSend a PDF?"]],
      ["PARATITLE", [chartText, "Where is the chart?\n\nSend a PDF?"]],
      ["DIRECTQUOTED", direct],
      ["CHATDIRECTQUOTED", direct],
      ["POSTQUOTED", ["No.", "> May I share it?", "No."]],
      ["FINALQUOTED", ["No.", "> May I share it?", "No."]],
      ["ONEQUOTED", ["No.\n\n> May I share it?", "No."]],
      ["REPORTTAIL", reportTail],
      ["CHATREPORTTAIL", reportTail],
      ["PARATAIL", paraTail],
      ["CHATPARATAIL", paraTail],
      ["EXTENDLIST", [bullets + "\n- Revenue doubled.\n\nSend a PDF?"]],
      ["QUOTED", [quoted]],
      ["CHATQUOTED", [quoted]],
      ["QUOTEDPOST", ["Is the draft public? No.", "> May I share it?", "No."]],
      ["LISTEDGE", [report]],
      ["CHATLISTEDGE", [report]],
      ["REPORTPOST", [bullets, "Send a PDF?"]],
      ["PARAGRAPH", [extended]],
      ["CHATPARAGRAPH", [extended]],
      ["SPLIT", ["Is the draft public? No.", "May I share it?\n\nNo."]],
      ["JOINED", [joined]],
      ["CHATJOINED", [joined]],
      ["PREPOSTED", ["Is the draft public?", "No.", "May I share it?", "No."]],
      ["POSTANSWER", ["Is the draft public? No.", "May I share it?", "No."]],
      ["LIST", [report]],
      ["LISTPLUS", [report]],
      ["CHATLIST", [report]],
      ["WRAP", ["No", "No\nchanges needed."]],
      ["CONTEXT", ["Is the draft public? No.\n\nCan I share it? No."]],
      ["CHATCONTEXT", ["Is the draft public? No.\n\nCan I share it? No."]],
      ["ABBREV", ["The reviewer is Dr. Smith.\n\nPlease send it to Dr. Smith."]],
      ["PREVIEW", ["Send a PDF?"]],
      ["CHATPREVIEW", ["Send a PDF?"]],
      ["MARKDOWN", ["The report is ready. **Send a PDF?** The charts are attached."]],
    ]).get(checkExchange ? subjectCase : kind);
    const answer = `Report ready: ${tag}.`;
    const question = `PDF or spreadsheet? (${tag})`;
    const note = "The charts are attached.";
    const same = ["SAME", "OWN", "NOTE", "OWNNOTE", "CHATFREE"].includes(kind);
    const expected = ["PROGRESS", "CHATPROGRESS", "SEPARATE", "BOTHINLINE", "ANSWERINLINE", "CHATINLINE",
      "COMMENT", "CHATCOMMENT", "CHATCARDPOST", "REPEAT", "CHATREPEAT", "TWO", "PAIR"].includes(kind)
      ? [answer, question]
      : kind === "LINK" ? [answer + " [report](/api/attachments/29ddbfd9-3dfc-4798-87d4-84fb99e68764/content)", question]
      : kind === "SUMMARYONLY" ? [question]
      : kind === "QUESTIONFIRST" ? [question + " " + note]
      : kind === "ONELINE" ? [answer + " " + question + " " + note]
      : kind === "JOIN" || kind === "CHATOFFSET" ? [answer, question + "\n\n" + note]
      : kind === "TRAIL" ? [answer + " " + question + "\n\n" + note]
      : kind === "EARLIER" ? [answer, note, question]
      : kind === "NOTE" || kind === "OWNNOTE" ? [note, answer]
      : ["INLINE", "POSTINLINE", "INLINEONLY", "CHATONLY"].includes(kind) ? [answer + " " + question]
      : [same ? answer : answer + "\n\n" + question];
    expect.soft(replies).toEqual(context ?? (chartInReply ? [chart, ...expected] : expected));
    if (!chat && replies.length > 4) {
      const recent = await get(request, `${url}/recent-comments`);
      const tail = recent.comments.filter((comment: { createdByRunId?: string }) => comment.createdByRunId === run.id);
      expect(tail.map((comment: { body: string }) => comment.body)).toEqual(replies.slice(-7).reverse());
    }
    const receipt = comments.find((row: { id: string }) => row.id === run.resultJson.presentationDecision.commentId);
    expect(receipt?.createdByRunId).toBe(run.id);
    const lastExpected = context?.at(-1);
    if (checkExchange || lastExpected === "No." || lastExpected === "Not yet." || /^(CHAT)?(EARLYPOST|BOTH|OPENPOST)$/.test(kind)) {
      expect(receipt.body).toBe(lastExpected);
      expect(receipt.id).toBe(comments.at(-1)?.id);
      if (checkExchange) {
        // The live presenter and recovery can each find the other's new
        // row and report "reuse". Check the actual ID transition across
        // completion, not which presenter last recorded the receipt.
        const { commentAction: action, reasonCodes } = run.resultJson.presentationDecision;
        const ids = saved.map(row => row.id);
        if (subjectCase.endsWith("ALL")) {
          expect(action).toBe("reuse");
          expect(ids).toEqual(beforeClosing);
        } else {
          expect(beforeClosing).not.toContain(receipt.id);
          expect(ids).toEqual([...beforeClosing, receipt.id]);
          if (action === "reuse") expect(reasonCodes).toContain("final_agent_message_with_closing_summary");
          else expect(action).toBe("create");
        }
        console.log("RECEIPT", kind, JSON.stringify({ action, beforeClosing, ids, receipt: receipt.id, body: receipt.body }));
      }
    }
    const hasAnswer = kind !== "SUMMARYONLY" && kind !== "QUESTIONFIRST";

    // Check the persisted reply in both layouts, not a transient streaming item.
    const route = chat ? `chats/${agent.id}` : `issues/${issue.identifier}`;
    await page.goto(`/${company.issuePrefix}/${route}`);
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 850 });
      const feed = page.locator("main").first();
      if (context) {
        const displayed = context.map(body => body.replaceAll("**", "").replace(/^[->] |^---$/gm, "")
          .replace(/\[([^\]]+)\]\(https:\/\/example\.test(?:\/other)?\)/g, "$1").trim());
        const checkBodies = async () => {
          for (const body of displayed) {
            await expect(feed).toContainText(body, { useInnerText: true });
          }
          const text = await feed.innerText();
          const expectedText = displayed.join("\n");
          const targets = context.flatMap(body => [...body.matchAll(/\]\((https:\/\/example\.test[^)]*)\)/g)]
            .map(match => new URL(match[1]!).href));
          if (targets.length) {
            const links = feed.locator('a[href^="https://example.test"]');
            expect(await links.evaluateAll(nodes => nodes.map(node => (node as HTMLAnchorElement).href))).toEqual(targets);
          }
          if (checkExchange) {
            const decision = (await get(request, runUrl)).resultJson.presentationDecision;
            expect(decision.commentId).toBe(receipt.id);
            const current = runRows(await get(request, `${url}/comments?order=asc`));
            expect(current).toEqual(saved);
            const visible = text.replace(/\s+/g, " ");
            let offset = visible.indexOf("Is it ready?");
            expect(offset).toBeGreaterThanOrEqual(0);
            for (const body of displayed) {
              const line = body.replace(/\s+/g, " ");
              const start = visible.indexOf(line, offset);
              expect(start, line).toBeGreaterThanOrEqual(offset);
              offset = start + line.length;
            }
          }
          for (const term of ["Send a PDF?", "Sales rose.", "Costs fell.", "The chart is attached.", "Revenue doubled.",
            "May I share it?", "Read the policy.", legal, "This is the draft.", "This is the budget.", "Here is the budget.", "Confidential.", "It still needs review.", "Not yet.", "It needs another review.", "No.", "Yes."]) {
            if (expectedText.includes(term)) expect(text.split(term), term).toHaveLength(expectedText.split(term).length);
          }
        };
        await checkBodies();
        if (checkExchange || /(NAMEDPAIR|EARLYPOST|OPEN|OPENPOST|BOTH|LAST|PARANO|PARAYES|QUOTERECAP|FULLRECAP|MIXED(POST|FIELD|QUOTE)|IDENTICAL|SAVED|TAILRECAP|SPLITFULL|QUOTEDLEAD|SECOND|FOLLOW|BREAK|MULTI|REVERSE|INTRO|MERGED|SHORT|LONGANSWER|COPY|TAILANSWER|INLINETAIL|OLDREPLY|QUALIFIER|NEWEXPLAIN|COPYNOTE|COPYNEW|SPLITNOTE)$/.test(kind)) {
          await page.reload();
          await checkBodies();
        }
        // Two identical answers can both be present but sorted before the
        // question. Check their painted positions, also on a cold read.
        if (/((POST|FINAL)QUOTED|SUBJECTS|DIVIDER|SUMQUESTION|ANSWERECHO)$/.test(kind)) {
          const expectedOrder = context.map(body => body.replace(/^> |^---$/gm, "").trim());
          for (const stage of ["first", "reload"]) {
            if (stage === "reload") {
              await page.reload();
              for (const label of expectedOrder) await expect(feed).toContainText(label, { useInnerText: true });
            }
            const rows = await feed.evaluate((element, labels) => {
              const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
              const result = [];
              for (let node = walker.nextNode(); node; node = walker.nextNode()) {
                const label = node.textContent?.trim() ?? "";
                if (!labels.includes(label)) continue;
                const range = document.createRange();
                range.selectNodeContents(node);
                const box = range.getBoundingClientRect();
                if (box.height) result.push({ label, y: Math.round(box.top) });
              }
              return result.sort((a, b) => a.y - b.y);
            }, expectedOrder);
            console.log("ORDER", kind, width, stage, JSON.stringify(rows));
            expect(rows.map(row => row.label)).toEqual(expectedOrder);
          }
        }
        continue;
      }
      if (hasAnswer) await expect(feed).toContainText(answer, { useInnerText: true });
      if (!same) await expect(feed).toContainText(question, { useInnerText: true });
      const visible = await feed.innerText();
      expect.soft(visible.split(answer).length - 1, `answer at ${width}px`).toBe(hasAnswer ? 1 : 0);
      expect.soft(visible.split(question).length - 1, `question at ${width}px`).toBe(same ? 0 : 1);
      if (chat && priorCard) {
        await page.reload();
        await expect(feed).toContainText(question, { useInnerText: true });
        const reloaded = await feed.innerText();
        expect(reloaded.split(answer)).toHaveLength(2);
        expect(reloaded.split(question)).toHaveLength(2);
        expect(reloaded.indexOf(answer)).toBeLessThan(reloaded.indexOf(question));
      }
    }
    if (kind === "APPROVAL") {
      const [pending] = await approvals();
      await post(request, `/api/approvals/${pending.id}/approve`, { decisionNote: "The report may proceed." });
      expect((await approvals())[0]).toMatchObject({ id: pending.id, status: "approved" });
    }
    if (kind === "CARD" || kind === "OWN" || (chat && priorCard && !race)) {
      await answerCard(after.id);
      await ended(before.length + 2);
      expect((await cards())[0]).toMatchObject({ id: after.id, status: "answered", result: { answers } });
    }
  });
}
