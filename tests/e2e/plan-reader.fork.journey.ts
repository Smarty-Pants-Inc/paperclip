import path from "node:path";
import { expect, test } from "@playwright/test";
import { createServer, type ViteDevServer } from "../../ui/node_modules/vite/dist/node/index.js";

test("a mounted plan reader sees a new plan when a stale document list refreshes", async ({ page, request, baseURL }) => {
  const company = await request.post("/api/companies", { data: { name: "Plan reader" } });
  expect(company.ok()).toBe(true);
  const issue = await request.post(`/api/companies/${(await company.json()).id}/issues`, { data: { title: "Read a plan", status: "backlog" } });
  expect(issue.ok()).toBe(true);
  const { id } = await issue.json();
  // Mount independent subscribers, without the page's socket or a shared parent
  // render masking a missed change. Both read from the throwaway API server.
  const root = path.resolve(import.meta.dirname, "../../ui");
  const server = await createServer({
    root, configFile: false, resolve: { alias: { "@": path.join(root, "src") } },
    server: { host: "127.0.0.1", port: 0, hmr: false, proxy: { "/api": baseURL! } },
    plugins: [{
      name: "plan-reader",
      configureServer(vite: ViteDevServer) {
        vite.middlewares.use((req, res, next) => {
          if (req.url !== "/") return next();
          res.setHeader("Content-Type", "text/html");
          res.end('<div id="root"></div><script type="module" src="/src/plan-reader.tsx"></script>');
        });
      },
      resolveId(source: string) { if (source === "/src/plan-reader.tsx") return path.join(root, "src/plan-reader.tsx"); },
      load(file: string) {
        if (file !== path.join(root, "src/plan-reader.tsx")) return;
        return `
          import React from 'react';
          import { createRoot } from 'react-dom/client';
          import { QueryClientProvider } from '@tanstack/react-query';
          import { createAppQueryClient } from '@/lib/query-client';
          import { connectivity } from '@/lib/connectivity';
          import { useIssuePlanDocument } from '@/hooks/useIssuePlanDocument';
          import { useIssueDocuments } from '@/hooks/useIssueDocuments';
          const client = createAppQueryClient({ connectivity }, { defaultOptions: { queries: { staleTime: 30_000 } } });
          function Reader() {
            const {data} = useIssuePlanDocument(${JSON.stringify(id)});
            return <output>{data === null ? 'No plan' : data?.body}</output>;
          }
          function List() {
            const {data, refetch} = useIssueDocuments(${JSON.stringify(id)});
            return <button onClick={() => refetch()}>{data?.length} documents</button>;
          }
          createRoot(document.getElementById('root')).render(<QueryClientProvider client={client}><Reader /><List /></QueryClientProvider>);
        `;
      },
    }],
  });
  try {
    await server.listen();
    const start = Date.now();
    await page.clock.setFixedTime(start);
    await page.goto(server.resolvedUrls!.local[0]!);
    await expect(page.locator("output")).toHaveText("No plan");
    const list = page.getByRole("button");
    await expect(list).toHaveText("0 documents");
    const saved = await request.put(`/api/issues/${id}/documents/plan`, { data: {
      title: "New plan", format: "markdown", body: "Review the results",
    } });
    expect(saved.ok()).toBe(true);
    await page.clock.setFixedTime(start + 31_000);
    await list.click();
    await expect(list).toHaveText("1 documents");
    await expect(page.locator("output")).toHaveText("Review the results");
  } finally {
    await server.close();
  }
});
