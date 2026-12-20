import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import { ThemeProvider } from "@/context/ThemeContext";
import { TaskMessageScroller } from "@/components/task-chat/TaskMessageScroller";
import {
  TaskChatInitialOverflow,
  TaskChatScrollNavigation,
  TaskChatScrollReady,
} from "@/components/task-chat/scroll-navigation";
import "@/index.css";

const params = new URLSearchParams(location.search);
const messageCount = Number(params.get("messages") ?? "260");
const nestedScroller = params.get("nested") !== "0";
const messages = Array.from({ length: messageCount }, (_, index) => {
  const human = index % 2 === 0;
  return (
    <article
      key={index}
      data-testid="chat-message"
      className={human ? "flex flex-col gap-1 rounded-md px-1 py-2" : "flex flex-col gap-1 rounded-md bg-muted/20 px-1 py-2"}
    >
      <span className="text-xs text-muted-foreground">{human ? "You" : "Engineer"}</span>
      <p className="m-0 text-sm">
        Message {index} checks the <strong>boundary case</strong> and records the result.
      </p>
    </article>
  );
});
const nestedRows = Array.from({ length: 24 }, (_, index) => (
  <p key={index} className="m-0 h-8 border-b border-border px-2 text-xs leading-8">Nested row {index}</p>
));
const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });

function Harness() {
  return (
    <div className="flex h-dvh min-h-0 flex-col px-6">
      <header className="flex shrink-0 items-center gap-4 py-3">
        <h1 className="text-sm">Task chat: {messageCount} messages</h1>
      </header>
      <TaskMessageScroller contentKey={messageCount} transcriptKind="task">
        <div className="mx-auto flex w-full max-w-3xl flex-col gap-2 py-4">
          {messages}
          {nestedScroller ? (
            <div
              id="nested-scroller"
              data-testid="nested-scroller"
              className="scrollbar-while-scrolling h-40 w-64 overflow-y-auto border border-border"
              tabIndex={0}
            >
              {nestedRows}
            </div>
          ) : null}
        </div>
      </TaskMessageScroller>
      <textarea className="shrink-0 border p-3" aria-label="Reply" placeholder="Reply to the task" />
    </div>
  );
}

createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={client}>
    <MemoryRouter>
      <ThemeProvider>
        <TaskChatScrollNavigation.Provider value={{ key: "open", hash: "", restore: false, pathname: "/" }}>
          <TaskChatScrollReady.Provider value={true}>
            <TaskChatInitialOverflow.Provider value={true}>
              <Harness />
            </TaskChatInitialOverflow.Provider>
          </TaskChatScrollReady.Provider>
        </TaskChatScrollNavigation.Provider>
      </ThemeProvider>
    </MemoryRouter>
  </QueryClientProvider>,
);
