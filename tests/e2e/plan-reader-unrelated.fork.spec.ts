import path from "node:path";
import { expect, test } from "@playwright/test";
import { createServer, type ViteDevServer } from "../../ui/node_modules/vite/dist/node/index.js";

test("a mounted plan reader ignores other tasks' metadata updates and still wakes for its own", async ({ page, request, baseURL }) => {
  const companyResponse = await request.post("/api/companies", { data: { name: "Plan reader isolation" } });
  expect(companyResponse.ok()).toBe(true);
  const company = await companyResponse.json();
  const issueA = await (await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Read a plan", status: "backlog" },
  })).json();
  const issueB = await (await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Unrelated task", status: "backlog" },
  })).json();
  expect(typeof issueA.id).toBe("string");
  expect(typeof issueA.identifier).toBe("string");
  expect(typeof issueB.id).toBe("string");
  expect(typeof issueB.identifier).toBe("string");

  const root = path.resolve(import.meta.dirname, "../../ui");
  const server = await createServer({
    root,
    configFile: false,
    resolve: { alias: { "@": path.join(root, "src") } },
    server: { host: "127.0.0.1", port: 0, hmr: false, proxy: { "/api": baseURL! } },
    plugins: [{
      name: "plan-reader-isolation",
      configureServer(vite: ViteDevServer) {
        vite.middlewares.use((req, res, next) => {
          if (req.url !== "/") return next();
          res.setHeader("Content-Type", "text/html");
          res.end('<div id="root"></div><script type="module" src="/src/plan-reader-isolation.tsx"></script>');
        });
      },
      resolveId(source: string) {
        if (source === "/src/plan-reader-isolation.tsx") return path.join(root, "src/plan-reader-isolation.tsx");
      },
      load(file: string) {
        if (file !== path.join(root, "src/plan-reader-isolation.tsx")) return;
        return `
          import React, { useEffect } from 'react';
          import { createRoot } from 'react-dom/client';
          import { QueryClientProvider } from '@tanstack/react-query';
          import { createAppQueryClient } from '@/lib/query-client';
          import { connectivity } from '@/lib/connectivity';
          import { queryKeys } from '@/lib/queryKeys';
          import { useIssuePlanDocument } from '@/hooks/useIssuePlanDocument';

          const issueAId = ${JSON.stringify(issueA.id)};
          const issueAIdentifier = ${JSON.stringify(issueA.identifier)};
          const issueBId = ${JSON.stringify(issueB.id)};
          const issueBIdentifier = ${JSON.stringify(issueB.identifier)};
          const client = createAppQueryClient(
            { connectivity },
            { defaultOptions: { queries: { staleTime: 30_000 } } },
          );

          client.setQueryData([...queryKeys.issues.documents(issueAId), 'plan'], null);
          client.setQueryData(queryKeys.issues.detail(issueAId), {
            id: issueAId,
            identifier: issueAIdentifier,
            title: 'Read a plan',
          });
          client.setQueryData([...queryKeys.issues.documents(issueBId), 'list'], []);
          client.setQueryData([...queryKeys.issues.detail(issueBId), 'core'], {
            id: issueBId,
            identifier: issueBIdentifier,
            title: 'Unrelated task',
            documentSummaries: [],
          });

          function isTaskAMetadataKey(key) {
            if (!Array.isArray(key)) return false;
            const [scope, kind, ref, view] = key;
            if (scope !== 'issues') return false;
            if (ref !== issueAId && ref !== issueAIdentifier) return false;
            if (kind === 'documents') return view === undefined || view === 'list';
            if (kind === 'detail') return view === undefined || view === 'core';
            return false;
          }

          let metadataReads = 0;
          const getQueryState = client.getQueryState.bind(client);
          client.getQueryState = (key) => {
            if (isTaskAMetadataKey(key)) metadataReads += 1;
            return getQueryState(key);
          };

          function Reader() {
            const { data } = useIssuePlanDocument(issueAId);
            return <output>{data === null ? 'No plan' : data?.body ?? 'Unknown'}</output>;
          }
          function Mounted() {
            useEffect(() => { window.__planReaderIsolation.mounted = true; }, []);
            return <Reader />;
          }

          window.__planReaderIsolation = {
            mounted: false,
            metadataReads: () => metadataReads,
            resetReads: () => { metadataReads = 0; },
            updateOtherTask: (count) => {
              for (let index = 0; index < count; index += 1) {
                client.setQueryData([...queryKeys.issues.documents(issueBId), 'list'], [
                  { key: 'notes', title: 'Other task notes ' + index },
                ]);
                client.setQueryData([...queryKeys.issues.detail(issueBId), 'core'], {
                  id: issueBId,
                  identifier: issueBIdentifier,
                  title: 'Unrelated task ' + index,
                  documentSummaries: [],
                });
              }
            },
            updateOwnList: (ref) => {
              client.setQueryData([...queryKeys.issues.documents(ref), 'list'], [
                { key: 'notes', title: 'Own notes' },
              ]);
            },
          };

          createRoot(document.getElementById('root')).render(
            <QueryClientProvider client={client}><Mounted /></QueryClientProvider>,
          );
        `;
      },
    }],
  });

  try {
    await server.listen();
    await page.goto(server.resolvedUrls!.local[0]!);
    await expect(page.locator("output")).toHaveText("No plan");
    await page.waitForFunction(() => (window as any).__planReaderIsolation?.mounted === true);
    const settle = () => page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => resolve())));
    const reads = () => page.evaluate(() => (window as any).__planReaderIsolation.metadataReads() as number);
    const resetReads = () => page.evaluate(() => (window as any).__planReaderIsolation.resetReads());

    await resetReads();
    await page.evaluate(() => (window as any).__planReaderIsolation.updateOtherTask(100));
    await settle();
    const readsFromOtherTask = await reads();
    console.log(`metadata reads for task A from 100 updates to task B: ${readsFromOtherTask}`);
    expect(readsFromOtherTask, "task A metadata reads caused by task B document-list and core-detail updates").toBe(0);

    await resetReads();
    await page.evaluate((ref) => (window as any).__planReaderIsolation.updateOwnList(ref), issueA.id);
    await settle();
    const readsFromOwnList = await reads();
    console.log(`metadata reads for task A from task A's own list update: ${readsFromOwnList}`);
    expect(readsFromOwnList, "task A metadata reads from its own documents-list update").toBeGreaterThan(0);

    await resetReads();
    await page.evaluate((ref) => (window as any).__planReaderIsolation.updateOwnList(ref), issueA.identifier);
    await settle();
    const readsFromAliasList = await reads();
    console.log(`metadata reads for task A from task A identifier's list update: ${readsFromAliasList}`);
    expect(readsFromAliasList, "task A metadata reads from its alias documents-list update").toBeGreaterThan(0);
  } finally {
    await server.close();
  }
});
