// The diagnostics page.
//
// It owns the diagnostic counts and the ingestion-issue evidence: what the
// gateway could not classify, and how far behind the indexer is.

import {
  $, applyRows, cell, count, emptyRow, state, text, time,
} from "./state.js";
import { api, commonFilters, freshness, query } from "./api.js";

export async function loadDiagnostics() {
  const result = await api(`/api/diagnostics?${query(commonFilters())}`);
  const counts = result.counts || {};
  const cards = [
    ["Denied before dispatch", counts.denied], ["Retried attempts", counts.retried],
    ["Uncertain outcomes", counts.uncertain], ["Incomplete responses", counts.incomplete],
  ];
  const root = $("diagnostic-cards"); root.replaceChildren();
  cards.forEach(([label, value]) => {
    const card = document.createElement("article"); card.className = "diagnostic-card";
    const small = document.createElement("span"); small.textContent = label;
    const strong = document.createElement("strong"); strong.textContent = value == null ? "—" : count(value);
    card.append(small, strong); root.append(card);
  });
  const completeness = result.completeness || {};
  const issueRows = completeness.recent_ingestion_issues || [];
  const issueCounts = completeness.ingestion_issue_counts || {};
  const totalIssues = Number(completeness.historical_integrity_issues || 0);
  const unknownIssues = Number(completeness.unclassified_legacy_issues || 0);
  const issueKinds = Object.entries(issueCounts).map(([reason, value]) => `${reason.replaceAll("_", " ")} ${count(value)}`).join(" · ");
  $("ingestion-issue-summary").textContent = `${count(totalIssues)} indexed issue(s)${issueKinds ? ` · ${issueKinds}` : ""} · ${count(unknownIssues)} legacy reason(s) unavailable${completeness.backlog ? " · indexing backlog present" : " · no indexing backlog"}`;
  const issueBody = $("ingestion-issue-rows");
  const diagnosticIssues = issueRows.slice();
  if (unknownIssues) diagnosticIssues.push({ reason: "unclassified_legacy", encountered_at: null, record_timestamp: null, time_range_known: false, count: unknownIssues });
  if (!diagnosticIssues.length) emptyRow(issueBody, 4, "No ingestion diagnostics.");
  else {
    issueBody.replaceChildren();
    diagnosticIssues.forEach((issue) => {
      const row = document.createElement("tr");
      cell(row, issue.encountered_at ? time(issue.encountered_at) : "Not retained");
      const labels = { invalid_json: "Invalid JSON", invalid_schema: "Invalid request schema", oversized_record: "Oversized record", incomplete_line: "Incomplete or truncated line", unclassified_legacy: "Legacy issue; reason unavailable" };
      cell(row, `${labels[issue.reason] || "Other ingestion issue"}${issue.count ? ` · ${count(issue.count)}` : ""}`);
      cell(row, issue.record_timestamp ? time(issue.record_timestamp) : "Unknown");
      cell(row, issue.time_range_known ? "Record time known" : "Could affect current window");
      issueBody.append(row);
    });
  }
  applyRows(result.diagnostics, $("diagnostic-rows"), 6, (item) => {
    const row = document.createElement("tr");
    cell(row, time(item.timestamp_completed)); cell(row, item.environment); cell(row, item.provider);
    cell(row, item.diagnostic_category || item.gateway_error_code || item.final_gateway_outcome);
    cell(row, item.retry_count ? `${count(item.retry_count)} retry${item.retry_count === 1 ? "" : "ies"}` : "not retried");
    cell(row, item.settlement_state || "Unavailable"); return row;
  });
  freshness(result.completeness);
}
