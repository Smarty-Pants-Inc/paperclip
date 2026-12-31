// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { expect, it } from "vitest";
import { CompanyProvider } from "../context/CompanyContext";
import { ThemeProvider } from "../context/ThemeContext";
import { pendingAskUserQuestionsInteraction } from "../fixtures/issueThreadInteractionFixtures";
import { questionSetForInteraction } from "../lib/question-card";
import { IssueThreadInteractionCard } from "./IssueThreadInteractionCard";
import { TooltipProvider } from "./ui/tooltip";

function renderDecision(title: string, prompt: string, summary: string | null = null, legacy = false) {
  const interaction = structuredClone(pendingAskUserQuestionsInteraction);
  interaction.title = interaction.payload.title = title;
  interaction.summary = summary;
  interaction.payload.questions = [{ ...interaction.payload.questions[0]!, prompt }];
  if (!legacy) interaction.payload.questionSet = questionSetForInteraction(interaction);
  const html = renderToStaticMarkup(
    <MemoryRouter><QueryClientProvider client={new QueryClient()}><CompanyProvider><ThemeProvider><TooltipProvider>
      <IssueThreadInteractionCard interaction={interaction} presentationVariant="coordinator-decision" />
    </TooltipProvider></ThemeProvider></CompanyProvider></QueryClientProvider></MemoryRouter>,
  );
  const card = document.createElement("div");
  card.innerHTML = html;
  expect(card.querySelector(".sr-only :is(img, a, button)")).toBeNull();
  const label = card.querySelector('[role="radiogroup"]')?.getAttribute("aria-labelledby");
  expect(card.querySelectorAll(`[id="${label}"]`)).toHaveLength(1);
  card.querySelectorAll(".sr-only").forEach(node => node.remove());
  return card;
}

it("keeps the question's image visible when its heading restates it", () => {
  const card = renderDecision("Decision: inspect ![design](/api/assets/test/content)?", "Inspect ![design](/api/assets/test/content)?");
  expect(card.querySelector('img[alt="design"]')?.getAttribute("src")).toBe("/api/assets/test/content");
  expect(card.textContent?.match(/inspect/gi)).toHaveLength(1);
});

it.each([false, true])("keeps distinct link destinations in the title, question and note (legacy: %s)", legacy => {
  const card = renderDecision("[Open](https://example.org/CaseA)", "[Open](https://example.org/casea)", "[Open](https://example.org/CASEA)", legacy);
  expect(Array.from(card.querySelectorAll("a"), link => link.getAttribute("href")).sort()).toEqual([
    "https://example.org/CASEA", "https://example.org/CaseA", "https://example.org/casea",
  ]);
});

it.each([false, true])("still shows a plain question once with its requirement (legacy: %s)", legacy => {
  const card = renderDecision("Decision: APPROVE   this!", "Approve this?", "Q: approve this.", legacy);
  expect(card.textContent?.match(/approve\s+this/gi)).toHaveLength(1);
  expect(card.textContent).toContain("Required");
});
