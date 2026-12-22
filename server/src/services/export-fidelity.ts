import { and, count, eq, isNull, ne, or, sql } from "drizzle-orm";
// Fork: export respects task visibility.
import { approvalReadSqlCondition } from "./authorization.js";
import {
  companyExportReader, exportsWholeCompany, inIdList, UNREADABLE_TASKS_EXPORT_WARNING, type CompanyExportRequester,
} from "./company-export-visibility.fork.js";
import {
  EXPORT_FIDELITY_REPORT_SCHEMA,
  buildExportFidelityWarnings,
  type ExportFidelityCounts,
  type ExportFidelityReport,
} from "@paperclipai/shared/portability-fidelity";
import type { Db } from "@paperclipai/db";
import type { AnyPgColumn } from "drizzle-orm/pg-core";
import {
  activityLog,
  approvals,
  costEvents,
  issueAttachments,
  issueDocuments,
  issueLabels,
  issueRelations,
  issueWorkProducts,
  issues,
  labels,
  projects,
} from "@paperclipai/db";

export async function collectExportFidelityCounts(
  db: Db,
  companyId: string,
  requester: CompanyExportRequester, // Fork: required
): Promise<ExportFidelityCounts> {
  // Fork: for a requester who may not read everything, count only rows of what they may read.
  const reader = companyExportReader(db, companyId, requester);
  const ids = async (table: typeof issues | typeof projects) =>
    (await db.select({ id: table.id }).from(table).where(eq(table.companyId, companyId))).map((row) => row.id);
  const readable = reader ? [...await reader.issues(await ids(issues))] : null;
  const readableProjects = reader ? [...await reader.projects(await ids(projects))] : null;
  const ofTask = (column: AnyPgColumn) => (readable ? inIdList(column, readable) : undefined);
  const approvalConditions = reader
    ? await Promise.all(reader.readers.map((actor) => approvalReadSqlCondition(db, actor))) : [];
  const [
    labelDefinitions,
    issueLabelReferences,
    issueBlockerRelations,
    issueDocumentCount,
    issueWorkProductCount,
    issueAttachmentCount,
    approvalCount,
    costEventCount,
    activityLogEntries,
    issueMonitors,
  ] = await Promise.all([
    db.select({ count: count() }).from(labels).where(eq(labels.companyId, companyId)).then(firstCount),
    db.select({ count: count() }).from(issueLabels).where(and(eq(issueLabels.companyId, companyId), ofTask(issueLabels.issueId))).then(firstCount),
    db
      .select({ count: count() })
      .from(issueRelations)
      .where(and(eq(issueRelations.companyId, companyId), eq(issueRelations.type, "blocks"),
        ofTask(issueRelations.issueId), ofTask(issueRelations.relatedIssueId)))
      .then(firstCount),
    db.select({ count: count() }).from(issueDocuments).where(and(eq(issueDocuments.companyId, companyId), ofTask(issueDocuments.issueId))).then(firstCount),
    db.select({ count: count() }).from(issueWorkProducts).where(and(eq(issueWorkProducts.companyId, companyId), ofTask(issueWorkProducts.issueId))).then(firstCount),
    db.select({ count: count() }).from(issueAttachments).where(and(eq(issueAttachments.companyId, companyId), ofTask(issueAttachments.issueId))).then(firstCount),
    db.select({ count: count() }).from(approvals).where(and(eq(approvals.companyId, companyId), ...approvalConditions)).then(firstCount),
    db.select({ count: count() }).from(costEvents).where(and(eq(costEvents.companyId, companyId),
      readable ? or(isNull(costEvents.issueId), inIdList(costEvents.issueId, readable)) : undefined,
      readableProjects ? or(isNull(costEvents.projectId), inIdList(costEvents.projectId, readableProjects)) : undefined)).then(firstCount),
    db.select({ count: count() }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
      readable ? or(ne(activityLog.entityType, "issue"), inIdList(activityLog.entityId, readable, "text")) : undefined,
      readableProjects ? or(ne(activityLog.entityType, "project"), inIdList(activityLog.entityId, readableProjects, "text")) : undefined)).then(firstCount),
    db
      .select({ count: count() })
      .from(issues)
      .where(and(
        eq(issues.companyId, companyId),
        readable ? inIdList(issues.id, readable) : undefined,
        sql`(${issues.monitorNextCheckAt} is not null or ${issues.monitorScheduledBy} is not null)`,
      ))
      .then(firstCount),
  ]);
  return {
    labelDefinitions,
    issueLabelReferences,
    issueBlockerRelations,
    issueDocuments: issueDocumentCount,
    issueWorkProducts: issueWorkProductCount,
    issueAttachments: issueAttachmentCount,
    approvals: approvalCount,
    costEvents: costEventCount,
    activityLogEntries,
    issueMonitors,
  };
}

export function buildExportFidelityReport(
  companyId: string,
  counts: ExportFidelityCounts,
  requester: CompanyExportRequester, // Fork: required
): ExportFidelityReport {
  const warnings = buildExportFidelityWarnings(counts);
  // Fork: said to every requester who is not exporting the whole company.
  if (!exportsWholeCompany(requester)) {
    warnings.push({ code: "tasks_not_visible", severity: "info", message: UNREADABLE_TASKS_EXPORT_WARNING });
  }
  return {
    schema: EXPORT_FIDELITY_REPORT_SCHEMA,
    companyId,
    counts,
    warnings,
    generatedAt: new Date().toISOString(),
  };
}

function firstCount(rows: Array<{ count: number }>): number {
  return rows[0]?.count ?? 0;
}
