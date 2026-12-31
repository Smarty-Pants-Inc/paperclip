import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test } from "@playwright/test";

test("Start reports a missing service folder and the server keeps answering", async ({ request }) => {
  const company = await request.post("/api/companies", {
    data: { name: `Missing service folder ${randomUUID()}` },
  });
  await expect(company).toBeOK();
  const { id: companyId } = await company.json();
  const project = await request.post(`/api/companies/${companyId}/projects`, {
    data: {
      name: "Preview",
      workspace: {
        name: "Folder",
        cwd: path.join(tmpdir(), `missing-${randomUUID()}`),
        runtimeConfig: {
          workspaceRuntime: { services: [{ name: "web", command: "node --version" }] },
        },
      },
    },
  });
  await expect(project).toBeOK();
  const { id, workspaces: [workspace] } = await project.json();

  // A quick failure can settle on either side of the start transaction's commit.
  for (let press = 0; press < 3; press++) {
    const start = await request.post(`/api/projects/${id}/workspaces/${workspace.id}/runtime-commands/start`, {
      data: { workspaceCommandId: "service:web" },
    });
    expect(start.status()).toBe(422);
    expect((await start.json()).error).toMatch(/web.*working directory.*not found/i);

    const health = await request.get("/api/health");
    await expect(health).toBeOK();
    expect((await health.json()).status).toBe("ok");
  }
});
