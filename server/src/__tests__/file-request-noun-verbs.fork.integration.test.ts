import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { completionContracts, issues, statusDecisions } from "@paperclipai/db";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// A done report that cites no file closes the task, unless the task asks for a file. A verb inside a noun
// ("the write cap") asks for nothing. The first group is real task wording that kept finished tasks open.
describeEmbeddedPostgres("a done report with no file", () => {
  const fixture = nativeRestartFixture();

  async function finish(description: string) {
    const { companyId, agentId } = fixture.current;
    const { db, issueId, runId, native } = await fixture.seedRun(randomUUID());
    await db.update(issues).set({ description }).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const identity = { companyId, agentId, runId, issueId, sessionId: native.normalizedSessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256, sourceInstanceId: native.runnerInstanceId,
      controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId: native.runnerInstanceId });
    await port.completeRun({ turnId: native.turnId, callerResultId: randomUUID(), terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
        contractRevision: native.completionContract.revision } } });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    return { status: task!.status, refusal: JSON.stringify(decision!.decisionJson).includes("no accessible delivery evidence") };
  }

  it.each([
    "Checked on the exact head: the write cap and primary agent files 20 of 20.",
    "A save already uploading when the check is switched off can still skip the download.",
    "Cut 4: the build commit is not compiled into the hashed files.",
    "Every controller can read a whole save whose ordinary files are compressed one by one.",
    "A later build stage can replace that file.",
    "Tests: the write cap and the agent files 20 of 20.",
    "The branch was reviewed. The write cap and the agent files passed 20 of 20. The logs are clean.",
    "The write cap and the agent files passed 20 of 20.\n\nThe files are unchanged.",
    "The write cap and the agent files passed 20 of 20.\n\nYou are the reviewer. Reply with yes or no.",
    "The write cap and the agent files passed 20 of 20.\n\nRun the script below.\n\n```js\nread(\"rev.json\");\n```",
    "The write cap and the agent files passed 20 of 20.\n\nCheck the size. Say yes or no.",
    "The write cap and the agent files passed 20 of 20.\n\nSettings {\"retries\": 2}",
  ])("closes a task that asks for none: %s", async description => {
    expect(await finish(description)).toEqual({ status: "done", refusal: false });
  });

  it.each([
    "Write the results to files.",
    "The write cap is fine; attach the log file.",
    "Send me the build files.",
    "Save the export file.",
    "I need an export of the ledger as CSV.",
    "Share the export file with me.",
    "Create-or-update report.pdf.",
    "In the workspace create report.pdf.",
    "Have the agent write files with the results.",
    "The report you create must be a PDF file.",
    // The verb is part of a noun here too, and the noun or another word asks for the file.
    "I need a write-up as a PDF.",
    "The export must be a CSV.",
    "The export should be a CSV file.",
    "Get me the export CSV.",
    "Put the export file in the task.",
    "Add the export file to this task.",
    "I expect the export file here.",
    "I need a build-report.pdf.",
    "Give me a build-report.pdf.",
    "Run the export and leave the CSV on the task.",
    "Check that the build report PDF is attached.",
    "Read the build log and answer in notes.md.",
    "Review the return and correct the PDF.",
    "The build is only done when the log file is on the task.",
    "The build is in the usual files. Upload them.",
    // A report or a check, and then an order. A bare or quoted file name, a format or plain "files" is enough.
    "Review the build and upload results.pdf.",
    "Check the build and upload `results.pdf` to this task.",
    "Review the build and share results.csv with me.",
    "Check the build and update CHANGELOG.md.",
    "Review the build and fill in the spreadsheet.",
    "Review the build and upload files.",
    "The build is broken in two files; fix those files.",
    "The build has a bug in three files. Fix all three.",
    "Ensure that the build is split into two files.",
    "The build is ready and the files should reach the client today.",
    // A report, and an order in the next part or in another sentence of the paragraph, with any verb.
    "The build is out and the download is broken. Repair the download.",
    "The write path is documented in files. Translate the files into German.",
    "The build is broken in two files. Fix that.",
    "The build was slow and files are big; shrink files.",
    "The build is broken in two files. Repair the files that are broken.",
    "The build is broken in two files. It is late. Please repair them.",
    "The build was run twice and its files clash. Can you merge them?",
    "The return was scanned into files. Sort by month.",
    "Upload the files. The build is split into two files.",
    // A report, and the order in another paragraph, or after an arrow.
    "The build is broken in two files.\n\nFix both files.",
    "The build is broken in two files.\n\n- Fix them.",
    "The build is broken in two files.\n\n## Task\n\nRepair the files.",
    "The build is broken in two files.\n\nFix that.",
    "The build is broken in two files.\n\nPlease take care of it.",
    "The build is broken in two files.\n\nIt started on Monday.\n\nRepair the files.",
    "The build passed and the files are ready.\n\nSend them to Anna.",
    "Fix both files.\n\nThe build is broken in two files.",
    "The build is broken in two files -> fix them.",
    // In another paragraph a line that names a file, or speaks of handing over, asks unless it plainly reports.
    "The build is split into two files.\n\nUpload results.pdf and results.csv.",
    "The build is split into two files.\n\nUpload: results.pdf and results.csv.",
    "The build is split into two files.\n\nUpload:\n- results.pdf\n- results.csv",
    "The build is split into two files.\n\nUpload (both files).",
    "The build is split into two files.\n\nUpload to the shared folder.",
    "The build is split into two files.\n\nSecurely upload both files.",
    "The build is split into two files.\n\nRe-upload both files.",
    "The build is split into two files.\n\nBackground: none.\n\nSigned copies by Friday.",
    "The build is split into two files.\n\n```\nUpload: results.pdf\n```",
    "Upload:\n- results.pdf\n\nThe build is split into two files.",
    // There an order counts whatever its verb is, with or without marks around it.
    "The build is split into two files.\n\n__Upload both files__",
    "The build is split into two files.\n\n_Upload both files_",
    "The build is split into two files.\n\n- _Securely upload both files_",
    "The build is split into two files.\n\nPass the results to Anna.",
    "The build is split into two files.\n\nPush to the portal.",
    "The build is split into two files.\n\nCombine the parts.",
    "The build is split into two files.\n\nStep 2: encrypt the parts.",
    "The build is split into two files.\n\nPassword-protect both.",
    "The build is split into two files.\n\nEnsure both reach the client.",
    "The build is split into two files.\n\nFinalize the report.",
    "The build is split into two files.\n\nA copy is due on Friday.",
    "The build is split into two files.\n\nThe limit is 10 MB.\n\nInstall on the server.",
  ])("keeps a task that asks for one open: %s", async description => {
    expect(await finish(description)).toEqual({ status: "in_progress", refusal: true });
  });
});
