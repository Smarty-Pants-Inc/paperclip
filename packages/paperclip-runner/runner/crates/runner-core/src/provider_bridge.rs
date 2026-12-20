use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const TOOL_SET_SCHEMA: &str = "paperclip.runner.authorized-tools.v1";
pub const TOOL_CALL_SCHEMA: &str = "paperclip.prp.semantic_tool.v1";
pub const TOOL_RESULT_COMMAND: &str = "semantic_tool.result";
pub(crate) const MAX_AUTHORIZED_TOOLS: usize = 256;
const MAX_DESCRIPTION_BYTES: usize = 16 * 1024;
const MAX_SCHEMA_BYTES: usize = 512 * 1024;
// Leave room for the authenticated PRP command or event envelope inside the
// default 1 MiB transport frame.
const MAX_TOOL_SET_BYTES: usize = 768 * 1024;
const MAX_TOOL_VALUE_BYTES: usize = 768 * 1024;
const MAX_ACCEPTED_TOOL_VALUE_BYTES: usize = 4 * 1024 * 1024;
const MAX_RETAINED_TOOL_VALUE_BYTES: usize = 8 * 1024 * 1024;
// Exact settled receipts are authoritative for the durable run. Bound their
// complete encoded representation independently of the raw-value budget so a
// long sequence of tiny results cannot accumulate unbounded identity and JSON
// envelope overhead.
const MAX_SETTLED_RESULT_BYTES: usize = 8 * 1024 * 1024;
// With a result store attached, the exact body of a finished call moves to
// one durable file per call ID and the in-memory receipt keeps only its size
// and digest. The encoded and raw budgets above then count the receipt index
// and every pending result reserve, not bodies the store already holds. A
// body below the minimum stays inline: a file and two syncs buy nothing for a
// tiny result, and 4,096 such bodies total under 4.2 MiB.
const MIN_STORED_RESULT_BYTES: usize = 1024;
// Whole-store bound for one durable run: 4,096 receipts (the receipt bound
// below) of one full inline API page each fit. Past it, or when a file cannot
// be written, a body stays in memory under the unchanged budgets above.
const MAX_RESULT_STORE_BYTES: usize = 128 * 1024 * 1024;
// Unacknowledged bodies are never pruned. Warn once when they pass this bound
// so operators can see the retained storage; the bodies stay available.
pub const RESULT_STORE_UNACKNOWLEDGED_WARNING_BYTES: usize = 512 * 1024 * 1024;
pub const RESULT_STORE_UNACKNOWLEDGED_WARNING_CODE: &str = "tool_result_store_unacknowledged";
pub const RESULT_STORE_DIRECTORY: &str = "tool-result-bodies";
const RESULT_BODY_UNAVAILABLE_MESSAGE: &str =
    "durable provider tool result body is missing or does not match its receipt";
pub(crate) const MAX_PENDING_CALLS: usize = 4_096;
// Active-turn inputs and results are separately bounded. Settled identities
// remain exact for a complete provider-process epoch so a delayed request
// cannot replay an old call ID after crossing a turn boundary. At the bound,
// the backend must reap the idle process before it rotates this ledger.
const MAX_DURABLE_CALL_RECEIPTS: usize = 4_096;
pub(crate) const MAX_COMPLETION_SUMMARY_CHARS: usize = 12_000;
const MAX_SETTLED_CALL_IDS: usize = 65_536;
// Retain the legacy serialized filter shape for recovery compatibility. New
// state never inserts probabilistic identities. A recovered non-empty filter
// makes the durable run fail closed until attach_run because its identities
// cannot safely be distinguished from fresh calls.
const REPLAY_FILTER_WORDS: usize = 32_768;
const ACTIVE_TURN_RECEIPT_LIMIT_MESSAGE: &str =
    "durable provider tool receipt limit reached for the active turn";
const TOOL_CALLS_IN_FLIGHT_MESSAGE: &str =
    "too many provider tool calls are in flight for the retained result reserve";
const TOOL_CALLS_IN_FLIGHT_HINT: &str = "Too many tool calls are in flight. This call was not executed. Wait for the pending tool results, then retry it.";
const COMPLETION_INPUT_SCHEMA_HINT: &str = "Invalid paperclip_finish arguments. Required fields: reportedWorkDisposition, summary, completionClaim, evidence, and verification. When reportedWorkDisposition is yielded, continuation must include kind=response_wake or monitor, summary, and idempotencyKey.";
const HUMAN_INPUT_SCHEMA_HINT: &str = "Invalid request_human_input arguments. Put version and supersedeOnUserComment at payload.version and payload.supersedeOnUserComment, never at the root. For questions, use payload.version=1 and a complete payload.questionSet. Preserve question and option IDs. Correct the arguments and retry.";
const APPROVAL_INPUT_SCHEMA_HINT: &str = "Invalid request_human_input arguments. Put version and supersedeOnUserComment at payload.version and payload.supersedeOnUserComment, never at the root. Keep approval requests in their confirmation or checkbox interactionKind; do not replace them with questions. Correct the arguments and retry.";
const BLOCK_INPUT_SCHEMA_HINT: &str = "Invalid paperclip_block arguments. Required fields: reportedWorkDisposition=blocked, summary, completionClaim, evidence, verification, and blocker. blocker must include reasonCode, owner, unblockAction, and scope.";
const MONITOR_INPUT_SCHEMA_HINT: &str = "Invalid set_task_monitor arguments. Supply idempotencyKey and monitor: {nextCheckAt: <future UTC timestamp>, notes: <next check>}. Put all scheduling fields inside monitor, or use monitor: null to clear. Omit taskId for the current task. Correct the arguments and retry.";
const API_INPUT_SCHEMA_HINT: &str = "Invalid call_api arguments. For responseText, use GET with offsetBytes >= 0 and responseText.limitBytes from 4 through 24576 bytes (default 24576). Follow nextOffsetBytes; null means complete. Correct the arguments and retry.";
const TOOL_INPUT_SCHEMA_HINT: &str = "Invalid tool arguments. The tool was not executed. Match its authorized input schema. Correct the arguments and retry.";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizedTool {
    pub operation_id: String,
    pub version: u64,
    pub description: String,
    pub input_schema: Value,
    pub response_schema: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizedToolSet {
    pub schema: String,
    pub schema_version: u64,
    pub catalog_digest: String,
    pub operations: Vec<AuthorizedTool>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PendingToolCall {
    pub call_id: String,
    pub operation_id: String,
    pub input: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ToolResult {
    pub call_id: String,
    pub operation_id: String,
    pub result: Value,
    #[serde(default)]
    pub is_error: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct CompletedToolCall {
    call: PendingToolCall,
    // `result.result` is null when `stored_result` names the durable file
    // that holds the exact body.
    result: ToolResult,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stored_result: Option<StoredResultBody>,
    #[serde(skip)]
    checked_catalog: CheckedCatalog,
}

/// The digest of the catalog this process already checked a finished call
/// against. A finished call never changes after it is recorded, and the
/// digest names the catalog's exact content, so the same check gives the same
/// answer and is not run again on every save. It is runtime bookkeeping,
/// never serialized: a loaded state carries no mark, so recovery checks every
/// call. It never makes two calls differ.
#[derive(Clone, Debug, Default)]
struct CheckedCatalog(std::sync::OnceLock<String>);

impl PartialEq for CheckedCatalog {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl CheckedCatalog {
    fn is(&self, catalog_digest: &str) -> bool {
        self.0
            .get()
            .is_some_and(|checked| checked == catalog_digest)
    }

    fn record(&self, catalog_digest: &str) {
        // A call checked against an earlier catalog keeps that mark and is
        // checked again on each save, as before.
        let _ = self.0.set(catalog_digest.to_owned());
    }
}

/// The in-memory reference to a result body held by the result store: the
/// byte length and SHA-256 of the exact file content.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct StoredResultBody {
    sha256: String,
    bytes: usize,
}

/// The server's acknowledgement that a result body was saved durably. The
/// runner prunes a body file only when this digest matches the file's bytes.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResultStoreAcknowledgement {
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
}

/// Where this bridge keeps result bodies. It is runtime wiring, not durable
/// state: it is never serialized and never makes two bridges differ.
#[derive(Clone, Debug, Default)]
struct ResultStore(Option<PathBuf>);

impl PartialEq for ResultStore {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
struct SettledCallIds {
    order: VecDeque<String>,
    members: BTreeSet<String>,
}

// Preserve the existing on-disk array shape so durable state written before
// this bounded ordering was introduced remains readable. New state records IDs
// from oldest to newest, which makes pruning deterministic across recovery.
impl Serialize for SettledCallIds {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.order.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SettledCallIds {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let values = VecDeque::<String>::deserialize(deserializer)?;
        let mut settled = Self::default();
        for value in values {
            if settled.members.insert(value.clone()) {
                settled.order.push_back(value);
            }
        }
        Ok(settled)
    }
}

impl SettledCallIds {
    fn clear(&mut self) {
        self.order.clear();
        self.members.clear();
    }

    fn contains(&self, call_id: &str) -> bool {
        self.members.contains(call_id)
    }

    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    fn len(&self) -> usize {
        self.order.len()
    }

    fn iter(&self) -> impl Iterator<Item = &String> {
        self.order.iter()
    }

    fn extend_recent(
        &mut self,
        call_ids: impl IntoIterator<Item = String>,
        limit: usize,
    ) -> Vec<String> {
        for call_id in call_ids {
            if self.members.insert(call_id.clone()) {
                self.order.push_back(call_id);
            }
        }
        let mut evicted = Vec::new();
        while self.order.len() > limit {
            if let Some(call_id) = self.order.pop_front() {
                self.members.remove(&call_id);
                evicted.push(call_id);
            }
        }
        evicted
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub(crate) struct DurableReplayFilter {
    words: Vec<u64>,
}

impl DurableReplayFilter {
    pub(crate) fn is_empty(&self) -> bool {
        self.words.is_empty()
    }

    pub(crate) fn validate(&self) -> Result<(), ProviderBridgeError> {
        if self.words.is_empty() || self.words.len() == REPLAY_FILTER_WORDS {
            Ok(())
        } else {
            Err(ProviderBridgeError::invalid(
                "durable replay filter has an invalid size",
            ))
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderToolBridge {
    authorized: BTreeMap<String, AuthorizedTool>,
    #[serde(default)]
    catalog_operations: Vec<AuthorizedTool>,
    catalog_digest: Option<String>,
    pending: BTreeMap<String, PendingToolCall>,
    // A provider stopping is not evidence that a dispatched server operation
    // failed. Keep its input and identity pending until the authority replies.
    #[serde(default)]
    turn_closed: bool,
    #[serde(deserialize_with = "deserialize_retained_results")]
    completed: BTreeMap<String, CompletedToolCall>,
    // Keep authoritative result bodies through the provider's replay window;
    // prepare_turn releases them after settlement.
    #[serde(default, deserialize_with = "deserialize_retained_results")]
    settled_results: BTreeMap<String, CompletedToolCall>,
    // Derived from completed + settled results. It is intentionally omitted
    // from durable JSON and recomputed by attach_existing_run so old state and
    // tampered counters cannot bypass the byte envelope.
    #[serde(skip)]
    retained_result_bytes: usize,
    // Exact replay tombstones span every provider turn in the durable run.
    #[serde(default)]
    settled_call_ids: SettledCallIds,
    #[serde(default)]
    settled_call_filter: DurableReplayFilter,
    // Server acknowledgements for stored result bodies, keyed by call ID.
    // Kept after receipts are released so an acknowledged orphan can be
    // pruned on a later save, while an unacknowledged body is never deleted.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    result_store_acknowledgements: BTreeMap<String, ResultStoreAcknowledgement>,
    // Resource exhaustion stops the active turn. prepare_turn releases bulky
    // result payloads and recomputes this marker, but replay ambiguity remains
    // fail-closed until attach_run or a verified idle provider-process restart
    // establishes fresh replay authority.
    #[serde(
        default,
        alias = "settledHistoryResetPending",
        skip_serializing_if = "is_false"
    )]
    durable_run_receipt_limit_reached: bool,
    #[serde(skip)]
    result_store: ResultStore,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderBridgeError {
    message: String,
    safe_provider_message: Option<String>,
}

impl ProviderBridgeError {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            safe_provider_message: None,
        }
    }

    fn input_schema_validation(operation_id: &str, input: &Value) -> Self {
        let safe_provider_message = match operation_id {
            "paperclip_finish" => Some(COMPLETION_INPUT_SCHEMA_HINT),
            "paperclip_block" => Some(BLOCK_INPUT_SCHEMA_HINT),
            "request_human_input" => {
                Some(match input.get("interactionKind").and_then(Value::as_str) {
                    Some("confirmation" | "checkbox") => APPROVAL_INPUT_SCHEMA_HINT,
                    _ => HUMAN_INPUT_SCHEMA_HINT,
                })
            }
            "set_task_monitor" => Some(MONITOR_INPUT_SCHEMA_HINT),
            "call_api" => Some(API_INPUT_SCHEMA_HINT),
            _ => Some(TOOL_INPUT_SCHEMA_HINT),
        };
        Self {
            message: format!("provider arguments for {operation_id} failed JSON Schema validation"),
            safe_provider_message: safe_provider_message.map(str::to_owned),
        }
    }

    fn with_schema_locations(mut self, validator: &jsonschema::Validator, input: &Value) -> Self {
        if let Some(message) = self.safe_provider_message.as_mut() {
            let locations = validator
                .iter_errors(input)
                .take(3)
                .map(|error| {
                    let location = error
                        .schema_path()
                        .to_string()
                        .chars()
                        .filter(|c| c.is_ascii_alphanumeric() || "/_~.-".contains(*c))
                        .take(128)
                        .collect::<String>();
                    match error.kind() {
                        jsonschema::error::ValidationErrorKind::Required { property } => {
                            // Required property names come from the authorized schema.
                            let name = property
                                .to_string()
                                .chars()
                                .filter(|c| c.is_ascii_graphic() || *c == ' ')
                                .take(64)
                                .collect::<String>();
                            format!("{location} (missing {name})")
                        }
                        jsonschema::error::ValidationErrorKind::MaxLength { limit } => {
                            format!("{location} (maximum {limit} characters)")
                        }
                        jsonschema::error::ValidationErrorKind::Maximum { limit }
                            if limit.is_number() =>
                        {
                            format!("{location} (maximum {limit})")
                        }
                        jsonschema::error::ValidationErrorKind::Minimum { limit }
                            if limit.is_number() =>
                        {
                            format!("{location} (minimum {limit})")
                        }
                        _ => location,
                    }
                })
                .collect::<Vec<_>>();
            message.push_str(" Check these input schema locations: ");
            message.push_str(&locations.join(", "));
            message.push('.');
            message.truncate(message.len().min(512));
        }
        self
    }

    fn active_turn_receipt_limit() -> Self {
        Self::invalid(ACTIVE_TURN_RECEIPT_LIMIT_MESSAGE)
    }

    pub fn is_active_turn_receipt_limit(&self) -> bool {
        self.message == ACTIVE_TURN_RECEIPT_LIMIT_MESSAGE
    }

    fn tool_calls_in_flight() -> Self {
        Self {
            message: TOOL_CALLS_IN_FLIGHT_MESSAGE.to_owned(),
            safe_provider_message: Some(TOOL_CALLS_IN_FLIGHT_HINT.to_owned()),
        }
    }

    pub fn is_retryable(&self) -> bool {
        self.message == TOOL_CALLS_IN_FLIGHT_MESSAGE
    }

    pub fn safe_provider_message(&self) -> Option<&str> {
        self.safe_provider_message.as_deref()
    }
}

impl Display for ProviderBridgeError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl Error for ProviderBridgeError {}

fn is_false(value: &bool) -> bool {
    !*value
}

impl ProviderToolBridge {
    pub fn prepare(&mut self, tool_set: AuthorizedToolSet) -> Result<(), ProviderBridgeError> {
        self.prepare_internal(tool_set, false)
    }

    pub fn attach_run(&mut self, tool_set: AuthorizedToolSet) -> Result<(), ProviderBridgeError> {
        if !self.pending.is_empty() {
            return Err(ProviderBridgeError::invalid(
                "cannot attach a new run while provider tool calls are pending",
            ));
        }
        self.prepare_internal(tool_set, true)?;
        self.turn_closed = false;
        self.completed.clear();
        self.settled_results.clear();
        self.retained_result_bytes = 0;
        self.settled_call_ids.clear();
        self.settled_call_filter = DurableReplayFilter::default();
        self.durable_run_receipt_limit_reached = false;
        Ok(())
    }

    pub fn attach_existing_run(&mut self) -> Result<(), ProviderBridgeError> {
        // Pending calls are durable run state. Re-attaching the same run must
        // preserve them so an interrupted dispatcher can resume or replay the
        // authoritative result. `attach_run` remains the boundary that rejects
        // carrying pending calls into a different run.
        self.validate_recovered()?;
        self.retained_result_bytes =
            retained_result_bytes(self.settled_results.iter().chain(self.completed.iter()))?;
        Ok(())
    }

    fn prepare_internal(
        &mut self,
        tool_set: AuthorizedToolSet,
        allow_catalog_change: bool,
    ) -> Result<(), ProviderBridgeError> {
        if !self.pending.is_empty() {
            return Err(ProviderBridgeError::invalid(
                "cannot change authorized tools while provider calls are pending",
            ));
        }
        validate_authorized_tool_set(&tool_set)?;
        if !allow_catalog_change {
            if let Some(existing) = &self.catalog_digest {
                if existing != &tool_set.catalog_digest {
                    return Err(ProviderBridgeError::invalid(
                        "authorized tool set changed across a durable session",
                    ));
                }
            }
        }
        self.catalog_digest = Some(tool_set.catalog_digest);
        self.catalog_operations = tool_set.operations.clone();
        self.authorized = tool_set
            .operations
            .into_iter()
            .map(|tool| (tool.operation_id.clone(), tool))
            .collect();
        Ok(())
    }

    pub fn authorized_tools(&self) -> impl Iterator<Item = &AuthorizedTool> {
        self.catalog_operations.iter()
    }

    pub fn validate_recovered(&self) -> Result<(), ProviderBridgeError> {
        let Some(catalog_digest) = self.catalog_digest.clone() else {
            return if self.authorized.is_empty()
                && self.catalog_operations.is_empty()
                && self.pending.is_empty()
                && self.completed.is_empty()
                && self.settled_results.is_empty()
                && self.settled_call_ids.is_empty()
                && self.settled_call_filter.is_empty()
                && !self.durable_run_receipt_limit_reached
            {
                Ok(())
            } else {
                Err(ProviderBridgeError::invalid(
                    "recovered provider tool bridge omitted its catalog identity",
                ))
            };
        };
        let mut expected = ProviderToolBridge::default();
        expected.prepare(AuthorizedToolSet {
            schema: TOOL_SET_SCHEMA.to_owned(),
            schema_version: 1,
            catalog_digest: catalog_digest.clone(),
            operations: self.catalog_operations.clone(),
        })?;
        if self.authorized != expected.authorized {
            return Err(ProviderBridgeError::invalid(
                "recovered provider tool bridge changed its authorized catalog",
            ));
        }
        let retained_receipts = self.pending.len().saturating_add(self.completed.len());
        if self.pending.len() > MAX_PENDING_CALLS || retained_receipts > MAX_DURABLE_CALL_RECEIPTS {
            return Err(ProviderBridgeError::invalid(
                "recovered provider tool bridge exceeds its call limit",
            ));
        }
        self.validate_retained_value_bytes()?;
        self.settled_call_filter.validate()?;
        for (call_id, acknowledgement) in &self.result_store_acknowledgements {
            validate_stable_id(call_id, "acknowledged result body call id")?;
            if !is_sha256_digest(&acknowledgement.sha256) {
                return Err(ProviderBridgeError::invalid(
                    "acknowledged provider tool result body digest is invalid",
                ));
            }
            if acknowledgement
                .bytes
                .is_some_and(|bytes| bytes > MAX_TOOL_VALUE_BYTES)
            {
                return Err(ProviderBridgeError::invalid(
                    "acknowledged provider tool result body size is invalid",
                ));
            }
        }
        if self.settled_call_ids.len() > MAX_SETTLED_CALL_IDS {
            return Err(ProviderBridgeError::invalid(
                "recovered provider tool bridge exceeds its settled call identity limit",
            ));
        }
        if !self.settled_identity_capacity_allows(0) {
            return Err(ProviderBridgeError::invalid(
                "recovered provider tool bridge cannot settle its active call identities",
            ));
        }
        for call_id in self.settled_call_ids.iter() {
            validate_stable_id(call_id, "settled tool call id")?;
            if self.pending.contains_key(call_id) || self.completed.contains_key(call_id) {
                return Err(ProviderBridgeError::invalid(
                    "recovered settled provider tool call identity is inconsistent",
                ));
            }
        }
        let mut pending_validator = expected.clone();
        for (call_id, call) in &self.pending {
            if call_id != &call.call_id
                || self.completed.contains_key(call_id)
                || self.settled_results.contains_key(call_id)
                || self.has_settled_call_id(call_id)
            {
                return Err(ProviderBridgeError::invalid(
                    "recovered provider tool call identity is inconsistent",
                ));
            }
            pending_validator.begin_call(
                call.call_id.clone(),
                call.operation_id.clone(),
                call.input.clone(),
            )?;
        }
        for (call_id, completed) in &self.completed {
            if call_id != &completed.call.call_id
                || call_id != &completed.result.call_id
                || completed.call.operation_id != completed.result.operation_id
                || self.settled_results.contains_key(call_id)
                || self.has_settled_call_id(call_id)
            {
                return Err(ProviderBridgeError::invalid(
                    "recovered completed tool call identity is inconsistent",
                ));
            }
            // The catalog above was just rebuilt and matched, so this digest
            // names it. Checking one finished call against it copies the
            // whole catalog and compiles the call's schemas; with hundreds of
            // finished calls that was most of the cost of every save.
            if !completed.checked_catalog.is(&catalog_digest) {
                let mut completed_validator = expected.clone();
                completed_validator.begin_call(
                    completed.call.call_id.clone(),
                    completed.call.operation_id.clone(),
                    completed.call.input.clone(),
                )?;
                if completed.stored_result.is_none() {
                    completed_validator.apply_result(completed.result.clone())?;
                }
                completed.checked_catalog.record(&catalog_digest);
            }
        }
        for (call_id, settled) in &self.settled_results {
            if call_id != &settled.call.call_id
                || call_id != &settled.result.call_id
                || settled.call.operation_id != settled.result.operation_id
                || !self.settled_call_ids.contains(call_id)
                || self.pending.contains_key(call_id)
                || self.completed.contains_key(call_id)
            {
                return Err(ProviderBridgeError::invalid(
                    "recovered settled tool result identity is inconsistent",
                ));
            }
            if !settled.checked_catalog.is(&catalog_digest) {
                let mut settled_validator = expected.clone();
                settled_validator.begin_call(
                    settled.call.call_id.clone(),
                    settled.call.operation_id.clone(),
                    settled.call.input.clone(),
                )?;
                if settled.stored_result.is_none() {
                    settled_validator.apply_result(settled.result.clone())?;
                }
                settled.checked_catalog.record(&catalog_digest);
            }
        }
        if self.stored_result_bytes() > MAX_RESULT_STORE_BYTES {
            return Err(ProviderBridgeError::invalid(
                "recovered provider tool result store exceeds its byte limit",
            ));
        }
        let retained_bytes =
            retained_result_bytes(self.settled_results.iter().chain(self.completed.iter()))?;
        ensure_settled_result_capacity(retained_bytes, self.pending.values()).map_err(|_| {
            ProviderBridgeError::invalid(
                "recovered provider tool results exceed the durable byte limit",
            )
        })?;
        Ok(())
    }

    pub fn verify_tool_set(&self, tool_set: &AuthorizedToolSet) -> Result<(), ProviderBridgeError> {
        let mut expected = ProviderToolBridge::default();
        expected.prepare(tool_set.clone())?;
        if self.catalog_digest != expected.catalog_digest
            || self.catalog_operations != expected.catalog_operations
            || self.authorized != expected.authorized
        {
            return Err(ProviderBridgeError::invalid(
                "authorized tool set changed across a durable session",
            ));
        }
        Ok(())
    }

    pub fn has_catalog(&self) -> bool {
        self.catalog_digest.is_some()
    }

    pub fn durable_run_receipt_limit_reached(&self) -> bool {
        self.durable_run_receipt_limit_reached
    }

    fn has_settled_call_id(&self, call_id: &str) -> bool {
        self.settled_call_ids.contains(call_id)
    }

    pub(crate) fn replay_history_blocks_admission(&self) -> bool {
        self.settled_call_ids.len() >= MAX_SETTLED_CALL_IDS || !self.settled_call_filter.is_empty()
    }

    pub(crate) fn has_active_receipts(&self) -> bool {
        !self.pending.is_empty() || !self.completed.is_empty()
    }

    /// Forget an exact replay epoch only after its provider process has been
    /// reaped and an idle replacement generation has been established. The
    /// process boundary is what prevents an old provider request from being
    /// admitted after its tombstone is released; callers must not use this as
    /// ordinary capacity eviction.
    pub(crate) fn rollover_replay_epoch_after_provider_restart(
        &mut self,
    ) -> Result<(), ProviderBridgeError> {
        if !self.replay_history_blocks_admission() {
            return Err(ProviderBridgeError::invalid(
                "cannot rotate provider tool replay authority before its exact capacity boundary",
            ));
        }
        if !self.pending.is_empty()
            || !self.completed.is_empty()
            || !self.settled_results.is_empty()
            || self.retained_result_bytes != 0
        {
            return Err(ProviderBridgeError::invalid(
                "cannot rotate provider tool replay authority while receipts are retained",
            ));
        }
        self.settled_call_ids.clear();
        self.settled_call_filter = DurableReplayFilter::default();
        self.durable_run_receipt_limit_reached = false;
        Ok(())
    }

    fn settled_identity_capacity_allows(&self, additional_calls: usize) -> bool {
        self.settled_call_ids
            .len()
            .checked_add(self.total_call_receipts())
            .and_then(|total| total.checked_add(additional_calls))
            .is_some_and(|total| total <= MAX_SETTLED_CALL_IDS)
    }

    pub fn prepare_turn(&mut self) -> Result<(), ProviderBridgeError> {
        if !self.pending.is_empty() || !self.completed.is_empty() {
            // Name the blocking receipts so a recovery that can never start a
            // turn identifies the stuck call. IDs and operation names only; no
            // tool input or result content leaves the bridge.
            return Err(ProviderBridgeError::invalid(format!(
                "cannot prepare the next provider turn while tool calls are active \
                 (pending: {}; completed: {})",
                describe_active_receipts(self.pending.values()),
                describe_active_receipts(self.completed.values().map(|entry| &entry.call)),
            )));
        }
        // The authoritative result bodies are needed only while the provider
        // can replay the just-settled turn. Release that bulky data at the
        // verified turn boundary, but retain every call-ID tombstone and any
        // recovered legacy filter until the owning provider process is reaped.
        self.turn_closed = false;
        self.settled_results.clear();
        self.retained_result_bytes = 0;
        self.durable_run_receipt_limit_reached = self.replay_history_blocks_admission();
        Ok(())
    }

    /// Start a receipt epoch after the process that owned the previous epoch
    /// has been reaped and a replacement provider generation is established.
    /// Providers that continue in the same process must retain their durable
    /// call-ID tombstones through ordinary `prepare_turn` transitions.
    pub(crate) fn prepare_turn_after_provider_restart(
        &mut self,
    ) -> Result<(), ProviderBridgeError> {
        self.prepare_turn()?;
        self.settled_call_ids.clear();
        self.settled_call_filter = DurableReplayFilter::default();
        self.durable_run_receipt_limit_reached = false;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn retained_result_bytes_for_test(&self) -> usize {
        self.retained_result_bytes
    }

    pub fn replay_result(
        &self,
        call_id: &str,
        operation_id: &str,
        input: &Value,
    ) -> Result<Option<ToolResult>, ProviderBridgeError> {
        if let Some(completed) = self
            .completed
            .get(call_id)
            .or_else(|| self.settled_results.get(call_id))
        {
            if completed.call.operation_id != operation_id || &completed.call.input != input {
                return Err(ProviderBridgeError::invalid(
                    "provider replayed a completed tool call with different input",
                ));
            }
            return Ok(Some(self.retained_result(completed)?));
        }
        Ok(None)
    }

    /// Keep finished result bodies in `directory`, one durable file per call
    /// ID. The owner of the bridge's durable state calls this before using a
    /// new or recovered bridge, and `prune_result_store` after each save.
    pub fn attach_result_store(&mut self, directory: impl Into<PathBuf>) {
        self.result_store = ResultStore(Some(directory.into()));
    }

    /// Remove every unreferenced stored file whose body the server has
    /// acknowledged with the same SHA-256 digest. Call it only after the state
    /// that dropped the references is durable: until then the saved state may
    /// still need those bodies for replay. Unacknowledged or changed bodies
    /// deliberately stay on disk as the only full copy.
    pub fn prune_result_store(&self) {
        let Some(directory) = self.result_store.0.as_deref() else {
            return;
        };
        let Ok(entries) = fs::read_dir(directory) else {
            return;
        };
        let referenced = self
            .completed
            .values()
            .chain(self.settled_results.values())
            .filter(|entry| entry.stored_result.is_some())
            .map(|entry| stored_result_file_name(&entry.call.call_id))
            .collect::<BTreeSet<_>>();
        let acknowledged = self
            .result_store_acknowledgements
            .iter()
            .map(|(call_id, acknowledgement)| {
                (
                    stored_result_file_name(call_id),
                    acknowledgement.sha256.as_str(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if referenced.contains(name) || !entry.file_type().is_ok_and(|kind| !kind.is_dir()) {
                continue;
            }
            let Some(expected_sha256) = acknowledged.get(name) else {
                continue;
            };
            let Ok(bytes) = fs::read(entry.path()) else {
                continue;
            };
            if sha256_digest(&bytes) == *expected_sha256 {
                let _ = fs::remove_file(entry.path());
            }
        }
    }

    /// Record the server's acknowledgement for a stored body only when its
    /// digest matches the body this bridge stored (or the body file it still
    /// has). Returns whether the durable state changed.
    pub(crate) fn acknowledge_result_store_body(
        &mut self,
        call_id: &str,
        mut acknowledgement: ResultStoreAcknowledgement,
    ) -> bool {
        if validate_stable_id(call_id, "acknowledged result body call id").is_err()
            || !is_sha256_digest(&acknowledgement.sha256)
        {
            return false;
        }
        let stored = self
            .completed
            .get(call_id)
            .or_else(|| self.settled_results.get(call_id))
            .and_then(|entry| entry.stored_result.as_ref())
            .map(|stored| (stored.sha256.clone(), stored.bytes));
        if let Some((sha256, bytes)) = stored {
            if sha256 != acknowledgement.sha256 {
                return false;
            }
            acknowledgement.bytes = Some(bytes);
        } else {
            let Some(directory) = self.result_store.0.as_deref() else {
                return false;
            };
            let Ok(bytes) = fs::read(directory.join(stored_result_file_name(call_id))) else {
                return false;
            };
            if sha256_digest(&bytes) != acknowledgement.sha256 {
                return false;
            }
            acknowledgement.bytes = Some(bytes.len());
        }
        if self.result_store_acknowledgements.get(call_id) == Some(&acknowledgement) {
            return false;
        }
        self.result_store_acknowledgements
            .insert(call_id.to_owned(), acknowledgement);
        true
    }

    /// Count and byte total of result-store files whose bytes are not
    /// acknowledged by the server. Active bodies the server has acknowledged
    /// are excluded even while they remain referenced for replay.
    pub(crate) fn unacknowledged_result_store(&self) -> (usize, usize) {
        let Some(directory) = self.result_store.0.as_deref() else {
            return (0, 0);
        };
        let Ok(entries) = fs::read_dir(directory) else {
            return (0, 0);
        };
        let acknowledged_referenced = self
            .completed
            .values()
            .chain(self.settled_results.values())
            .filter_map(|entry| {
                let stored = entry.stored_result.as_ref()?;
                let acknowledgement = self
                    .result_store_acknowledgements
                    .get(&entry.call.call_id)?;
                (acknowledgement.sha256 == stored.sha256)
                    .then(|| stored_result_file_name(&entry.call.call_id))
            })
            .collect::<BTreeSet<_>>();
        let acknowledged_by_name = self
            .result_store_acknowledgements
            .iter()
            .map(|(call_id, acknowledgement)| {
                (
                    stored_result_file_name(call_id),
                    acknowledgement.sha256.as_str(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut count = 0usize;
        let mut bytes = 0usize;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() || acknowledged_referenced.contains(name) {
                continue;
            }
            if let Some(expected) = acknowledged_by_name.get(name) {
                if fs::read(entry.path())
                    .ok()
                    .is_some_and(|body| sha256_digest(&body) == *expected)
                {
                    continue;
                }
            }
            let Ok(metadata) = entry.metadata() else {
                continue;
            };
            count = count.saturating_add(1);
            bytes = bytes.saturating_add(usize::try_from(metadata.len()).unwrap_or(usize::MAX));
        }
        (count, bytes)
    }

    /// The exact retained result: the inline value, or the stored body after
    /// its length and digest were checked. A missing, changed or unreadable
    /// body is an error, never an empty or re-executed result.
    fn retained_result(
        &self,
        entry: &CompletedToolCall,
    ) -> Result<ToolResult, ProviderBridgeError> {
        let Some(stored) = &entry.stored_result else {
            return Ok(entry.result.clone());
        };
        let body = self
            .result_store
            .0
            .as_deref()
            .and_then(|directory| read_stored_result(directory, &entry.call.call_id, stored))
            .ok_or_else(|| ProviderBridgeError::invalid(RESULT_BODY_UNAVAILABLE_MESSAGE))?;
        Ok(ToolResult {
            result: body,
            ..entry.result.clone()
        })
    }

    fn duplicate_result(
        &self,
        existing: &CompletedToolCall,
        incoming: &ToolResult,
    ) -> Result<Value, ProviderBridgeError> {
        if let Some(stored) = &existing.stored_result {
            // The digest in memory proves an exact duplicate without the file.
            if existing.result.operation_id == incoming.operation_id
                && existing.result.is_error == incoming.is_error
                && serde_json::to_vec(&incoming.result).is_ok_and(|bytes| {
                    bytes.len() == stored.bytes && sha256_digest(&bytes) == stored.sha256
                })
            {
                return Ok(incoming.result.clone());
            }
        }
        let existing = self.retained_result(existing)?;
        if &existing == incoming {
            Ok(existing.result)
        } else {
            Err(conflicting_tool_result(&existing, incoming))
        }
    }

    fn stored_result_bytes(&self) -> usize {
        self.completed
            .values()
            .chain(self.settled_results.values())
            .filter_map(|entry| entry.stored_result.as_ref())
            .fold(0usize, |total, stored| total.saturating_add(stored.bytes))
    }

    /// Write this result body to the store and return its reference, or None
    /// when the body stays inline (no store, a small body, a full store, a
    /// value that does not read back exactly, or a failed write).
    fn store_result_body(&self, result: &ToolResult) -> Option<StoredResultBody> {
        let directory = self.result_store.0.as_deref()?;
        let bytes = serde_json::to_vec(&result.result).ok()?;
        if bytes.len() < MIN_STORED_RESULT_BYTES
            || self
                .stored_result_bytes()
                .checked_add(bytes.len())
                .is_none_or(|total| total > MAX_RESULT_STORE_BYTES)
            || serde_json::from_slice::<Value>(&bytes).ok().as_ref() != Some(&result.result)
        {
            return None;
        }
        if let Err(error) = write_stored_result(directory, &result.call_id, &bytes) {
            eprintln!(
                "paperclip-runnerd: tool result body kept in memory, store write failed: {error}"
            );
            return None;
        }
        Some(StoredResultBody {
            sha256: sha256_digest(&bytes),
            bytes: bytes.len(),
        })
    }

    pub fn has_completed_call(&self, call_id: &str) -> bool {
        self.completed.contains_key(call_id) || self.has_settled_call_id(call_id)
    }

    pub(crate) fn has_call_receipt(&self, call_id: &str) -> bool {
        self.pending.contains_key(call_id) || self.has_completed_call(call_id)
    }

    pub fn begin_call(
        &mut self,
        call_id: String,
        operation_id: String,
        input: Value,
    ) -> Result<PendingToolCall, ProviderBridgeError> {
        validate_stable_id(&call_id, "tool call id")?;
        validate_operation_id(&operation_id)?;
        let authorized = self.authorized.get(&operation_id).ok_or_else(|| {
            ProviderBridgeError::invalid(format!(
                "provider requested unauthorized tool {operation_id}"
            ))
        })?;
        let validator = jsonschema::validator_for(&authorized.input_schema).map_err(|_| {
            ProviderBridgeError::invalid(format!(
                "tool {operation_id} has an invalid durable input JSON Schema"
            ))
        })?;
        if !validator.is_valid(&input) {
            return Err(
                ProviderBridgeError::input_schema_validation(&operation_id, &input)
                    .with_schema_locations(&validator, &input),
            );
        }
        if matches!(
            operation_id.as_str(),
            "paperclip_finish" | "paperclip_block"
        ) && input
            .get("summary")
            .and_then(Value::as_str)
            .is_some_and(|summary| summary.chars().count() > MAX_COMPLETION_SUMMARY_CHARS)
        {
            return Err(ProviderBridgeError::input_schema_validation(
                &operation_id,
                &input,
            ));
        }
        bounded_json(&input, MAX_TOOL_VALUE_BYTES, "provider tool input")?;
        let call = PendingToolCall {
            call_id: call_id.clone(),
            operation_id,
            input,
        };
        validate_pending_tool_call(&self.authorized, &call)?;
        if let Some(existing) = self.pending.get(&call_id) {
            return if existing == &call {
                Ok(existing.clone())
            } else {
                Err(ProviderBridgeError::invalid(
                    "conflicting duplicate provider tool call",
                ))
            };
        }
        if self.completed.contains_key(&call_id)
            || self.settled_results.contains_key(&call_id)
            || self.has_settled_call_id(&call_id)
        {
            return Err(ProviderBridgeError::invalid(
                "provider reused a completed tool call id",
            ));
        }
        if self.turn_closed {
            return Err(ProviderBridgeError::invalid(
                "cannot admit a new tool call after the provider turn stopped",
            ));
        }
        // A durable receipt ledger may be exactly full or legacy state may
        // contain only a probabilistic summary of evicted identities. Neither
        // state can admit more work safely in this provider-process epoch. The
        // backend reaps an idle process before establishing a fresh epoch.
        if self.replay_history_blocks_admission() {
            self.durable_run_receipt_limit_reached = true;
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        if self.durable_run_receipt_limit_reached {
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        // Pending and completed calls become exact settled identities when the
        // turn terminates. Reserve that identity capacity before dispatch so
        // every admitted call can be settled without stranding active state.
        if !self.settled_identity_capacity_allows(1) {
            self.durable_run_receipt_limit_reached = true;
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        if self.pending.len() >= MAX_PENDING_CALLS {
            return Err(ProviderBridgeError::invalid(
                "concurrent provider tool call limit reached",
            ));
        }
        if self.total_call_receipts() >= MAX_DURABLE_CALL_RECEIPTS {
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        let input_bytes = json_size(&call.input, "provider tool input")?;
        let pending_bytes = self.pending_value_bytes()?;
        if pending_bytes
            .checked_add(input_bytes)
            .is_none_or(|total| total > MAX_ACCEPTED_TOOL_VALUE_BYTES)
        {
            return Err(ProviderBridgeError::invalid(
                "retained provider tool values exceed the 4 MiB acceptance limit",
            ));
        }
        let result_reserve = self
            .pending
            .len()
            .saturating_add(1)
            .checked_mul(MAX_TOOL_VALUE_BYTES)
            .ok_or_else(|| ProviderBridgeError::invalid("provider tool result reserve overflow"))?;
        let retained_value_bytes = self.retained_value_bytes()?;
        if retained_value_bytes
            .checked_add(input_bytes)
            .and_then(|total| total.checked_add(MAX_TOOL_VALUE_BYTES))
            .is_none_or(|total| total > MAX_RETAINED_TOOL_VALUE_BYTES)
        {
            self.durable_run_receipt_limit_reached = true;
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        if retained_value_bytes
            .checked_add(input_bytes)
            .and_then(|total| total.checked_add(result_reserve))
            .is_none_or(|total| total > MAX_RETAINED_TOOL_VALUE_BYTES)
        {
            return Err(ProviderBridgeError::tool_calls_in_flight());
        }
        // Reserve the complete encoded receipt, including this exact input and
        // a maximum-sized result, before accepting work. An admitted call can
        // therefore always retain its authoritative result at settlement.
        if ensure_settled_result_capacity(self.retained_result_bytes, std::iter::once(&call))
            .is_err()
        {
            self.durable_run_receipt_limit_reached = true;
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        if self.ensure_settled_result_capacity(Some(&call)).is_err() {
            return Err(ProviderBridgeError::tool_calls_in_flight());
        }
        self.pending.insert(call_id, call.clone());
        Ok(call)
    }

    pub fn apply_result(&mut self, result: ToolResult) -> Result<Value, ProviderBridgeError> {
        validate_stable_id(&result.call_id, "tool result call id")?;
        validate_operation_id(&result.operation_id)?;
        bounded_json(&result.result, MAX_TOOL_VALUE_BYTES, "provider tool result")?;
        if let Some(existing) = self.completed.get(&result.call_id) {
            return self.duplicate_result(existing, &result);
        }
        if let Some(existing) = self.settled_results.get(&result.call_id) {
            return self.duplicate_result(existing, &result);
        }
        if self.has_settled_call_id(&result.call_id) {
            return Err(ProviderBridgeError::invalid(
                "legacy settled tool result cannot be replayed",
            ));
        }
        let pending = self.pending.get(&result.call_id).cloned().ok_or_else(|| {
            ProviderBridgeError::invalid("tool result does not match a pending provider call")
        })?;
        if pending.operation_id != result.operation_id {
            return Err(ProviderBridgeError::invalid(
                "tool result operation does not match its call",
            ));
        }
        let authorized = self.authorized.get(&result.operation_id).ok_or_else(|| {
            ProviderBridgeError::invalid("tool result operation is no longer authorized")
        })?;
        let validator = jsonschema::validator_for(&authorized.response_schema).map_err(|_| {
            ProviderBridgeError::invalid(format!(
                "tool {} has an invalid durable response JSON Schema",
                result.operation_id
            ))
        })?;
        let response = semantic_response_value(&result)?;
        if !result.is_error {
            // Paperclip semantic dispatchers return an authoritative envelope;
            // provider contracts describe the operation-specific value inside
            // `result`. Direct values remain valid for compatibility with v1
            // peers that do not wrap their semantic result.
            if let Some(response) = response {
                if !validator.is_valid(response) {
                    return Err(ProviderBridgeError::invalid(format!(
                        "tool result for {} failed JSON Schema validation",
                        result.operation_id
                    )));
                }
            }
        }
        let result_bytes = json_size(&result.result, "provider tool result")?;
        let retained_bytes = self.retained_value_bytes()?;
        if retained_bytes
            .checked_add(result_bytes)
            .is_none_or(|total| total > MAX_RETAINED_TOOL_VALUE_BYTES)
        {
            return Err(ProviderBridgeError::invalid(
                "retained provider tool values exceed the 8 MiB aggregate limit",
            ));
        }
        let mut completed = CompletedToolCall {
            call: pending,
            result: result.clone(),
            stored_result: None,
            checked_catalog: CheckedCatalog::default(),
        };
        let receipt_bytes = retained_result_entry_bytes(&result.call_id, &completed)?;
        let mut next_retained_bytes = self
            .retained_result_bytes
            .checked_add(receipt_bytes)
            .ok_or_else(|| ProviderBridgeError::invalid("durable provider result size overflow"))?;
        ensure_settled_result_capacity(
            next_retained_bytes,
            self.pending
                .iter()
                .filter(|(call_id, _)| *call_id != &result.call_id)
                .map(|(_, call)| call),
        )?;
        // The inline receipt fits, so keeping the body in memory is always a
        // valid outcome. Move it to the store when one can take it: the file
        // and its directory are synced before the receipt below exists, and
        // the receipt then counts only its reference.
        if let Some(stored) = self.store_result_body(&result) {
            completed.result.result = Value::Null;
            completed.stored_result = Some(stored);
            next_retained_bytes = self
                .retained_result_bytes
                .checked_add(retained_result_entry_bytes(&result.call_id, &completed)?)
                .ok_or_else(|| {
                    ProviderBridgeError::invalid("durable provider result size overflow")
                })?;
        }
        self.pending.remove(&result.call_id);
        self.retained_result_bytes = next_retained_bytes;
        if self.turn_closed {
            self.settled_call_ids.extend_recent(
                std::iter::once(result.call_id.clone()),
                MAX_SETTLED_CALL_IDS,
            );
            self.settled_results
                .insert(result.call_id.clone(), completed);
        } else {
            self.completed.insert(result.call_id.clone(), completed);
        }
        Ok(result.result)
    }

    pub fn pending_calls(&self) -> impl Iterator<Item = &PendingToolCall> {
        self.pending.values()
    }

    /// Settle a pending call whose recorded result this bridge rejected, such
    /// as a malformed envelope or an oversized value. The provider then gets a
    /// bounded error now instead of waiting on a call nothing can answer, and
    /// the call stops blocking later turns. Returns None when the call is not
    /// pending, so a conflicting or unknown result still fails as before.
    pub fn settle_undeliverable_result(
        &mut self,
        rejected: &ToolResult,
    ) -> Result<Option<ToolResult>, ProviderBridgeError> {
        let Some(pending) = self.pending.get(&rejected.call_id) else {
            return Ok(None);
        };
        let mut settlement = runner_tool_failure(
            pending,
            UNDELIVERABLE_RESULT_CODE,
            "Paperclip ran this tool, but its result could not be returned to you. The action may already have completed; do not repeat it. Check the current state with a read tool instead.",
        );
        // Bind the settlement to the exact rejected result, so a replay of the
        // same delivery after a crash is recognized as a duplicate.
        settlement.result["error"]["rejectedResultDigest"] =
            Value::String(rejected_result_digest(rejected));
        self.apply_result(settlement.clone())?;
        Ok(Some(settlement))
    }

    /// True when this exact result was already rejected and its call settled
    /// by `settle_undeliverable_result`.
    pub fn is_settled_undeliverable_replay(&self, result: &ToolResult) -> bool {
        self.completed
            .get(&result.call_id)
            .or_else(|| self.settled_results.get(&result.call_id))
            .is_some_and(|entry| {
                let Ok(retained) = self.retained_result(entry) else {
                    return false;
                };
                let error = &retained.result["error"];
                entry.result.is_error
                    && entry.result.operation_id == result.operation_id
                    && error["code"] == UNDELIVERABLE_RESULT_CODE
                    && error["rejectedResultDigest"]
                        == Value::String(rejected_result_digest(result))
            })
    }

    /// Settle the calls a closed provider turn left pending. Their provider
    /// turn ended without them, and a new run's authority can never deliver
    /// the old run's result, so they would block every later run. Each is
    /// recorded as a timed-out failure with an unknown outcome.
    pub fn expire_closed_turn_calls(&mut self) -> Result<Vec<ToolResult>, ProviderBridgeError> {
        if !self.turn_closed {
            return Ok(Vec::new());
        }
        let expired = self
            .pending
            .values()
            .map(|pending| {
                runner_tool_failure(
                    pending,
                    EXPIRED_RESULT_CODE,
                    "This Paperclip tool call timed out before its result reached you. Its outcome is unknown: check the current state before repeating any change.",
                )
            })
            .collect::<Vec<_>>();
        for settlement in &expired {
            self.apply_result(settlement.clone())?;
        }
        Ok(expired)
    }

    /// Close provider admission/delivery, without inventing an operation outcome.
    /// This marker is durable, including when interruption beats result delivery.
    pub fn cancel_pending_calls(
        &mut self,
        code: &str,
    ) -> Result<Vec<ToolResult>, ProviderBridgeError> {
        self.settle_turn(code)
    }

    pub fn turn_closed(&self) -> bool {
        self.turn_closed
    }

    pub fn settle_turn(&mut self, code: &str) -> Result<Vec<ToolResult>, ProviderBridgeError> {
        validate_stable_id(code, "tool cancellation code")?;
        if !self.settled_identity_capacity_allows(0) {
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        let next_retained_bytes =
            retained_result_bytes(self.settled_results.iter().chain(self.completed.iter()))?;
        ensure_settled_result_capacity(next_retained_bytes, self.pending.values())?;
        let new_identity_count = self
            .completed
            .keys()
            .filter(|call_id| !self.settled_call_ids.contains(call_id))
            .count();
        if self
            .settled_call_ids
            .len()
            .checked_add(new_identity_count)
            .is_none_or(|total| total > MAX_SETTLED_CALL_IDS)
        {
            return Err(ProviderBridgeError::active_turn_receipt_limit());
        }
        let evicted = self
            .settled_call_ids
            .extend_recent(self.completed.keys().cloned(), MAX_SETTLED_CALL_IDS);
        debug_assert!(evicted.is_empty());
        self.settled_results.append(&mut self.completed);
        self.retained_result_bytes = next_retained_bytes;
        self.turn_closed = true;
        // Pending effects survive both normal turn termination and process
        // loss. They block the next turn/checkpoint, but accept a late result.
        Ok(Vec::new())
    }

    fn retained_value_bytes(&self) -> Result<usize, ProviderBridgeError> {
        let pending = self
            .pending
            .values()
            .map(|call| json_size(&call.input, "retained provider tool input"));
        let completed = self.completed.values().flat_map(|entry| {
            [
                json_size(&entry.call.input, "retained provider tool input"),
                json_size(&entry.result.result, "retained provider tool result"),
            ]
        });
        let settled = self.settled_results.values().flat_map(|entry| {
            [
                json_size(&entry.call.input, "retained provider tool input"),
                json_size(&entry.result.result, "retained provider tool result"),
            ]
        });
        pending
            .chain(completed)
            .chain(settled)
            .try_fold(0usize, |total, bytes| {
                total.checked_add(bytes?).ok_or_else(|| {
                    ProviderBridgeError::invalid("retained provider tool values overflow")
                })
            })
    }

    fn pending_value_bytes(&self) -> Result<usize, ProviderBridgeError> {
        self.pending.values().try_fold(0usize, |total, call| {
            total
                .checked_add(json_size(&call.input, "retained provider tool input")?)
                .ok_or_else(|| {
                    ProviderBridgeError::invalid("retained provider tool values overflow")
                })
        })
    }

    fn total_call_receipts(&self) -> usize {
        self.pending.len().saturating_add(self.completed.len())
    }

    fn validate_retained_value_bytes(&self) -> Result<(), ProviderBridgeError> {
        if self.retained_value_bytes()? > MAX_RETAINED_TOOL_VALUE_BYTES {
            return Err(ProviderBridgeError::invalid(
                "retained provider tool values exceed the 8 MiB aggregate limit",
            ));
        }
        Ok(())
    }

    fn ensure_settled_result_capacity(
        &self,
        additional_pending: Option<&PendingToolCall>,
    ) -> Result<(), ProviderBridgeError> {
        ensure_settled_result_capacity(
            self.retained_result_bytes,
            self.pending.values().chain(additional_pending.into_iter()),
        )
    }
}

const MAX_DESCRIBED_ACTIVE_RECEIPTS: usize = 4;

fn describe_active_receipts<'a>(
    calls: impl ExactSizeIterator<Item = &'a PendingToolCall>,
) -> String {
    let total = calls.len();
    if total == 0 {
        return "0".to_owned();
    }
    let described = calls
        .take(MAX_DESCRIBED_ACTIVE_RECEIPTS)
        .map(|call| format!("{}:{}", call.operation_id, call.call_id))
        .collect::<Vec<_>>()
        .join(", ");
    if total > MAX_DESCRIBED_ACTIVE_RECEIPTS {
        format!("{total} [{described}, ...]")
    } else {
        format!("{total} [{described}]")
    }
}

fn validate_retained_result(entry: &CompletedToolCall) -> Result<(), ProviderBridgeError> {
    validate_stable_id(&entry.call.call_id, "retained tool call id")?;
    validate_stable_id(&entry.result.call_id, "retained tool result call id")?;
    validate_operation_id(&entry.call.operation_id)?;
    validate_operation_id(&entry.result.operation_id)?;
    if entry.call.call_id != entry.result.call_id
        || entry.call.operation_id != entry.result.operation_id
    {
        return Err(ProviderBridgeError::invalid(
            "retained provider tool receipt identity is inconsistent",
        ));
    }
    bounded_json(
        &entry.call.input,
        MAX_TOOL_VALUE_BYTES,
        "retained provider tool input",
    )?;
    if let Some(stored) = &entry.stored_result {
        if !entry.result.result.is_null()
            || !is_sha256_digest(&stored.sha256)
            || stored.bytes < MIN_STORED_RESULT_BYTES
            || stored.bytes > MAX_TOOL_VALUE_BYTES
        {
            return Err(ProviderBridgeError::invalid(
                "retained provider tool result store reference is invalid",
            ));
        }
    }
    bounded_json(
        &entry.result.result,
        MAX_TOOL_VALUE_BYTES,
        "retained provider tool result",
    )
}

pub(crate) fn sha256_digest(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}

// Call IDs are validated stable IDs, but two may differ only by letter case.
// A digest name is one file per call ID on every filesystem.
fn stored_result_file_name(call_id: &str) -> String {
    format!("{:x}.json", Sha256::digest(call_id.as_bytes()))
}

fn write_stored_result(directory: &Path, call_id: &str, bytes: &[u8]) -> io::Result<()> {
    let invalid = |error: crate::durable::DurableRunnerError| io::Error::other(error.to_string());
    if !directory.is_dir() {
        fs::create_dir_all(directory)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(directory, fs::Permissions::from_mode(0o700))?;
            if let Some(parent) = directory.parent() {
                fs::File::open(parent)?.sync_all()?;
            }
        }
    }
    crate::durable::verify_private_directory(directory).map_err(invalid)?;
    let path = directory.join(stored_result_file_name(call_id));
    let (temporary, mut file) =
        crate::durable::create_private_temporary_file(&path).map_err(invalid)?;
    let result = (|| -> io::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        crate::atomic_replace::rename_replace_retrying_exdev(&temporary, &path)?;
        #[cfg(unix)]
        fs::File::open(directory)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn read_stored_result(directory: &Path, call_id: &str, stored: &StoredResultBody) -> Option<Value> {
    let file = crate::durable::open_private_regular_file(
        &directory.join(stored_result_file_name(call_id)),
    )
    .ok()?;
    let mut bytes = Vec::with_capacity(stored.bytes.min(MAX_TOOL_VALUE_BYTES));
    file.take(MAX_TOOL_VALUE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() != stored.bytes || sha256_digest(&bytes) != stored.sha256 {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

fn validate_pending_tool_call(
    authorized: &BTreeMap<String, AuthorizedTool>,
    call: &PendingToolCall,
) -> Result<(), ProviderBridgeError> {
    validate_stable_id(&call.call_id, "tool call id")?;
    validate_operation_id(&call.operation_id)?;
    let tool = authorized.get(&call.operation_id).ok_or_else(|| {
        ProviderBridgeError::invalid(format!(
            "provider requested unauthorized tool {}",
            call.operation_id
        ))
    })?;
    let validator = jsonschema::validator_for(&tool.input_schema).map_err(|_| {
        ProviderBridgeError::invalid(format!(
            "tool {} has an invalid durable input JSON Schema",
            call.operation_id
        ))
    })?;
    if !validator.is_valid(&call.input) {
        return Err(ProviderBridgeError::invalid(format!(
            "provider arguments for {} failed JSON Schema validation",
            call.operation_id
        )));
    }
    bounded_json(&call.input, MAX_TOOL_VALUE_BYTES, "provider tool input")
}

fn validate_tool_result_contract(
    authorized: &BTreeMap<String, AuthorizedTool>,
    result: &ToolResult,
) -> Result<(), ProviderBridgeError> {
    let tool = authorized.get(&result.operation_id).ok_or_else(|| {
        ProviderBridgeError::invalid("tool result operation is no longer authorized")
    })?;
    let validator = jsonschema::validator_for(&tool.response_schema).map_err(|_| {
        ProviderBridgeError::invalid(format!(
            "tool {} has an invalid durable response JSON Schema",
            result.operation_id
        ))
    })?;
    let response = semantic_response_value(result)?;
    if !result.is_error {
        // Paperclip semantic dispatchers return an authoritative envelope;
        // provider contracts describe the operation-specific value inside
        // `result`. Direct values remain valid for compatibility with v1
        // peers that do not wrap their semantic result.
        if let Some(response) = response {
            if !validator.is_valid(response) {
                return Err(ProviderBridgeError::invalid(format!(
                    "tool result for {} failed JSON Schema validation",
                    result.operation_id
                )));
            }
        }
    }
    Ok(())
}

fn validate_authorized_tool_set(tool_set: &AuthorizedToolSet) -> Result<(), ProviderBridgeError> {
    if tool_set.schema != TOOL_SET_SCHEMA || tool_set.schema_version != 1 {
        return Err(ProviderBridgeError::invalid(
            "unsupported authorized tool-set contract",
        ));
    }
    if !is_sha256_digest(&tool_set.catalog_digest) {
        return Err(ProviderBridgeError::invalid(
            "authorized tool set requires a canonical sha256 catalog digest",
        ));
    }
    if tool_set.operations.len() > MAX_AUTHORIZED_TOOLS {
        return Err(ProviderBridgeError::invalid(
            "authorized tool set exceeds the operation limit",
        ));
    }
    bounded_json(tool_set, MAX_TOOL_SET_BYTES, "authorized tool set")?;
    let mut names = BTreeSet::new();
    for tool in &tool_set.operations {
        validate_operation_id(&tool.operation_id)?;
        if tool.version != 1 {
            return Err(ProviderBridgeError::invalid(format!(
                "unsupported tool version for {}",
                tool.operation_id
            )));
        }
        if tool.description.trim().is_empty()
            || tool.description.len() > MAX_DESCRIPTION_BYTES
            || tool.description.contains('\0')
            || !tool.input_schema.is_object()
            || !tool.response_schema.is_object()
        {
            return Err(ProviderBridgeError::invalid(format!(
                "tool {} has an incomplete provider contract",
                tool.operation_id
            )));
        }
        bounded_json(
            &tool.input_schema,
            MAX_SCHEMA_BYTES,
            "tool input JSON Schema",
        )?;
        bounded_json(
            &tool.response_schema,
            MAX_SCHEMA_BYTES,
            "tool response JSON Schema",
        )?;
        jsonschema::validator_for(&tool.input_schema).map_err(|_| {
            ProviderBridgeError::invalid(format!(
                "tool {} has an invalid input JSON Schema",
                tool.operation_id
            ))
        })?;
        jsonschema::validator_for(&tool.response_schema).map_err(|_| {
            ProviderBridgeError::invalid(format!(
                "tool {} has an invalid response JSON Schema",
                tool.operation_id
            ))
        })?;
        if !names.insert(tool.operation_id.clone()) {
            return Err(ProviderBridgeError::invalid(
                "authorized tool names must be unique",
            ));
        }
    }
    let computed_digest = authorized_tool_catalog_digest(&tool_set.operations)?;
    if tool_set.catalog_digest != computed_digest {
        return Err(ProviderBridgeError::invalid(
            "authorized tool catalog digest does not match its operations",
        ));
    }
    Ok(())
}

fn retained_result_entry_bytes(
    call_id: &str,
    result: &CompletedToolCall,
) -> Result<usize, ProviderBridgeError> {
    // A two-item tuple has the same delimiter cost as a one-entry JSON map.
    // Summing tuples therefore equals one entry exactly and conservatively
    // overcounts a multi-entry map by one byte per additional receipt.
    json_size(&(call_id, result), "retained provider tool result")
}

fn retained_result_bytes<'a>(
    results: impl IntoIterator<Item = (&'a String, &'a CompletedToolCall)>,
) -> Result<usize, ProviderBridgeError> {
    results
        .into_iter()
        .try_fold(0usize, |total, (call_id, result)| {
            total
                .checked_add(retained_result_entry_bytes(call_id, result)?)
                .ok_or_else(|| {
                    ProviderBridgeError::invalid("durable provider result size overflow")
                })
        })
}

fn pending_result_reserve_bytes(call: &PendingToolCall) -> Result<usize, ProviderBridgeError> {
    let placeholder = CompletedToolCall {
        call: call.clone(),
        result: ToolResult {
            call_id: call.call_id.clone(),
            operation_id: call.operation_id.clone(),
            result: Value::Null,
            is_error: false,
        },
        stored_result: None,
        checked_catalog: CheckedCatalog::default(),
    };
    retained_result_entry_bytes(&call.call_id, &placeholder)?
        .checked_sub(json_size(&Value::Null, "provider tool result reserve")?)
        .and_then(|bytes| bytes.checked_add(MAX_TOOL_VALUE_BYTES))
        .ok_or_else(|| ProviderBridgeError::invalid("durable provider result size overflow"))
}

fn ensure_settled_result_capacity<'a>(
    retained_bytes: usize,
    pending: impl IntoIterator<Item = &'a PendingToolCall>,
) -> Result<(), ProviderBridgeError> {
    let reserved_bytes = pending
        .into_iter()
        .try_fold(retained_bytes, |total, call| {
            total
                .checked_add(pending_result_reserve_bytes(call)?)
                .ok_or_else(|| {
                    ProviderBridgeError::invalid("durable provider result size overflow")
                })
        })?;
    if reserved_bytes > MAX_SETTLED_RESULT_BYTES {
        return Err(ProviderBridgeError::invalid(
            "durable provider tool result byte limit reached",
        ));
    }
    Ok(())
}

fn deserialize_retained_results<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<String, CompletedToolCall>, D::Error>
where
    D: Deserializer<'de>,
{
    struct RetainedResultsVisitor;

    impl<'de> Visitor<'de> for RetainedResultsVisitor {
        type Value = BTreeMap<String, CompletedToolCall>;

        fn expecting(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
            formatter.write_str("a bounded map of retained provider tool results")
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            if map
                .size_hint()
                .is_some_and(|entries| entries > MAX_SETTLED_CALL_IDS)
            {
                return Err(de::Error::custom(
                    "retained provider tool result count exceeds the durable limit",
                ));
            }
            let mut results = BTreeMap::new();
            let mut retained_bytes = 0usize;
            while let Some((call_id, result)) = map.next_entry::<String, CompletedToolCall>()? {
                if results.len() >= MAX_SETTLED_CALL_IDS {
                    return Err(de::Error::custom(
                        "retained provider tool result count exceeds the durable limit",
                    ));
                }
                validate_retained_result(&result).map_err(de::Error::custom)?;
                if call_id != result.call.call_id || call_id != result.result.call_id {
                    return Err(de::Error::custom(
                        "retained provider tool result identity is inconsistent",
                    ));
                }
                retained_bytes = retained_bytes
                    .checked_add(
                        retained_result_entry_bytes(&call_id, &result)
                            .map_err(de::Error::custom)?,
                    )
                    .ok_or_else(|| de::Error::custom("durable provider result size overflow"))?;
                if retained_bytes > MAX_SETTLED_RESULT_BYTES {
                    return Err(de::Error::custom(
                        "retained provider tool results exceed the durable byte limit",
                    ));
                }
                if results.insert(call_id, result).is_some() {
                    return Err(de::Error::custom(
                        "retained provider tool result identities must be unique",
                    ));
                }
            }
            Ok(results)
        }
    }

    deserializer.deserialize_map(RetainedResultsVisitor)
}

pub const UNDELIVERABLE_RESULT_CODE: &str = "semantic_tool_result_undeliverable";
pub const EXPIRED_RESULT_CODE: &str = "semantic_tool_result_expired";

fn rejected_result_digest(result: &ToolResult) -> String {
    semantic_value_digest(&serde_json::json!({
        "operationId": result.operation_id, "isError": result.is_error, "result": result.result,
    }))
}

fn runner_tool_failure(pending: &PendingToolCall, code: &str, message: &str) -> ToolResult {
    ToolResult {
        call_id: pending.call_id.clone(),
        operation_id: pending.operation_id.clone(),
        result: serde_json::json!({
            "error": { "code": code, "retryable": false, "message": message },
        }),
        is_error: true,
    }
}

fn conflicting_tool_result(existing: &ToolResult, incoming: &ToolResult) -> ProviderBridgeError {
    // Correlate both receipts without leaking arguments or result content into
    // a user-visible error or diagnostic stream.
    let digest = |result: &ToolResult| {
        semantic_value_digest(&serde_json::json!({
            "operationId": result.operation_id, "isError": result.is_error, "result": result.result,
        }))
    };
    ProviderBridgeError::invalid(format!(
        "conflicting duplicate tool result: callId={} operationId={} existingDigest={} incomingDigest={}",
        incoming.call_id, incoming.operation_id, digest(existing), digest(incoming),
    ))
}

pub fn authorized_tool_catalog_digest(
    operations: &[AuthorizedTool],
) -> Result<String, ProviderBridgeError> {
    // Catalog identity is independent of projection order. Durable bridge
    // state stores tools in a BTreeMap, so hashing operation-id order here
    // keeps an accepted catalog byte-stable when it is serialized and
    // recovered.
    let mut canonical_operations = operations.iter().collect::<Vec<_>>();
    canonical_operations.sort_by(|left, right| left.operation_id.cmp(&right.operation_id));
    let value = serde_json::to_value(canonical_operations)
        .map_err(|_| ProviderBridgeError::invalid("authorized tool catalog is not serializable"))?;
    let canonical = canonical_json(&value);
    let digest = Sha256::digest(canonical.as_bytes());
    Ok(format!("sha256:{digest:x}"))
}

pub fn semantic_value_digest(value: &Value) -> String {
    let digest = Sha256::digest(canonical_json(value).as_bytes());
    format!("sha256:{digest:x}")
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => canonical_json_number(value),
        Value::String(value) => {
            serde_json::to_string(value).expect("serializing an in-memory JSON string cannot fail")
        }
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(canonical_json)
                .collect::<Vec<_>>()
                .join(",")
        ),
        Value::Object(object) => {
            let mut entries = object.iter().collect::<Vec<_>>();
            entries.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
            format!(
                "{{{}}}",
                entries
                    .into_iter()
                    .map(|(key, value)| format!(
                        "{}:{}",
                        serde_json::to_string(key)
                            .expect("serializing an in-memory JSON key cannot fail"),
                        canonical_json(value)
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }
    }
}

fn canonical_json_number(value: &serde_json::Number) -> String {
    if value.is_i64() || value.is_u64() {
        return value.to_string();
    }
    let Some(float) = value.as_f64() else {
        return value.to_string();
    };
    if float == 0.0 {
        return "0".to_owned();
    }

    // serde_json preserves valid lexical spellings such as `1.0`, whereas
    // JSON.stringify canonicalizes JavaScript numbers. Normalize the shortest
    // serde representation to the ECMAScript decimal/exponent thresholds so
    // the server and runner hash the same schema value.
    let encoded = value.to_string().to_ascii_lowercase();
    let (negative, unsigned) = encoded
        .strip_prefix('-')
        .map_or((false, encoded.as_str()), |rest| (true, rest));
    let (coefficient, explicit_exponent) = unsigned
        .split_once('e')
        .map_or((unsigned, 0_i32), |(coefficient, exponent)| {
            (coefficient, exponent.parse::<i32>().unwrap_or(0))
        });
    let fraction_digits = coefficient
        .split_once('.')
        .map_or(0_i32, |(_, fraction)| fraction.len() as i32);
    let mut digits = coefficient
        .bytes()
        .filter(|byte| *byte != b'.')
        .map(char::from)
        .collect::<String>();
    let mut decimal_position = digits.len() as i32 + explicit_exponent - fraction_digits;

    let leading_zeros = digits.bytes().take_while(|byte| *byte == b'0').count();
    digits.drain(..leading_zeros);
    decimal_position -= leading_zeros as i32;
    while digits.ends_with('0') {
        digits.pop();
    }
    if digits.is_empty() {
        return "0".to_owned();
    }

    let magnitude = float.abs();
    // The lower ECMAScript threshold is inclusive: JSON.stringify(1e-6)
    // produces decimal notation, while values below it use an exponent.
    // Spell both comparisons out so that the wire-digest boundary is explicit.
    let uses_decimal_notation = magnitude >= 1e-6 && magnitude < 1e21;
    let body = if uses_decimal_notation {
        if decimal_position <= 0 {
            format!("0.{}{}", "0".repeat((-decimal_position) as usize), digits)
        } else if decimal_position >= digits.len() as i32 {
            format!(
                "{}{}",
                digits,
                "0".repeat((decimal_position - digits.len() as i32) as usize)
            )
        } else {
            let split = decimal_position as usize;
            format!("{}.{}", &digits[..split], &digits[split..])
        }
    } else {
        let exponent = decimal_position - 1;
        let coefficient = if digits.len() == 1 {
            digits
        } else {
            format!("{}.{}", &digits[..1], &digits[1..])
        };
        format!(
            "{coefficient}e{}{exponent}",
            if exponent >= 0 { "+" } else { "" }
        )
    };
    if negative {
        format!("-{body}")
    } else {
        body
    }
}

fn semantic_response_value(result: &ToolResult) -> Result<Option<&Value>, ProviderBridgeError> {
    let Some(envelope) = result.result.as_object() else {
        return Ok(Some(&result.result));
    };
    let Some(ok) = envelope.get("ok").and_then(Value::as_bool) else {
        return Ok(Some(&result.result));
    };
    if !envelope.contains_key("operationId") && !envelope.contains_key("callId") {
        return Ok(Some(&result.result));
    }
    if envelope.get("operationId").and_then(Value::as_str) != Some(&result.operation_id)
        || envelope.get("callId").and_then(Value::as_str) != Some(&result.call_id)
    {
        return Err(ProviderBridgeError::invalid(
            "semantic result envelope does not match its provider call",
        ));
    }
    if ok {
        envelope
            .get("result")
            .or_else(|| envelope.get("value"))
            .map(Some)
            .ok_or_else(|| ProviderBridgeError::invalid("successful semantic result omitted value"))
    } else if envelope.get("denial").is_some() || envelope.get("error").is_some() {
        Ok(None)
    } else {
        Err(ProviderBridgeError::invalid(
            "failed semantic result omitted denial or error",
        ))
    }
}

fn validate_operation_id(value: &str) -> Result<(), ProviderBridgeError> {
    validate_stable_id(value, "tool operation id")
}

fn validate_stable_id(value: &str, label: &str) -> Result<(), ProviderBridgeError> {
    let mut chars = value.chars();
    let first = chars
        .next()
        .is_some_and(|character| character.is_ascii_alphanumeric());
    let rest = chars.all(|character| {
        character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | '.' | ':')
    });
    if first && rest && value.len() <= 160 {
        Ok(())
    } else {
        Err(ProviderBridgeError::invalid(format!("{label} is invalid")))
    }
}

fn is_sha256_digest(value: &str) -> bool {
    let Some(hex) = value.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64
        && hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn normalize_sha256_digest(value: &str) -> Option<String> {
    let trimmed = value.trim();
    let hex = trimmed.strip_prefix("sha256:").unwrap_or(trimmed);
    if hex.len() != 64 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some(format!("sha256:{}", hex.to_ascii_lowercase()))
}

/// Read the server's custody acknowledgement from a semantic_tool.result
/// command payload. Unknown or malformed fields mean no acknowledgement, so
/// the runner keeps the body instead of pruning it.
pub(crate) fn result_store_acknowledgement_from_payload(
    payload: &Value,
) -> Option<ResultStoreAcknowledgement> {
    let object = payload.as_object()?;
    let from_value = |value: &Value| -> Option<ResultStoreAcknowledgement> {
        match value {
            Value::String(sha256) => Some(ResultStoreAcknowledgement {
                sha256: normalize_sha256_digest(sha256)?,
                bytes: None,
                artifact_id: None,
            }),
            Value::Object(fields) => {
                let sha256 = fields
                    .get("sha256")
                    .or_else(|| fields.get("digest"))
                    .and_then(Value::as_str)?;
                let bytes = fields
                    .get("bytes")
                    .or_else(|| fields.get("byteSize"))
                    .and_then(Value::as_u64)
                    .and_then(|value| usize::try_from(value).ok());
                let artifact_id = fields
                    .get("artifactId")
                    .or_else(|| fields.get("id"))
                    .and_then(Value::as_str)
                    .map(|value| value.to_owned());
                Some(ResultStoreAcknowledgement {
                    sha256: normalize_sha256_digest(sha256)?,
                    bytes,
                    artifact_id,
                })
            }
            _ => None,
        }
    };
    for field in [
        "resultStoreAcknowledgement",
        "storedResultAcknowledgement",
        "savedResultAcknowledgement",
        "resultBodyAcknowledgement",
        "bodyAcknowledgement",
        "resultStoreAck",
        "storedResult",
        "savedResult",
        "acknowledgement",
    ] {
        if let Some(value) = object.get(field) {
            if let Some(acknowledgement) = from_value(value) {
                return Some(acknowledgement);
            }
        }
    }
    // Also accept an object under any non-result top-level key that carries a
    // result-store digest, so the ack field name is not a brittle coupling.
    for (field, value) in object {
        if matches!(field.as_str(), "result" | "input" | "correlation") {
            continue;
        }
        if value.is_object() {
            if let Some(acknowledgement) = from_value(value) {
                return Some(acknowledgement);
            }
        }
    }
    for (sha_field, bytes_field, artifact_field) in [
        (
            "resultStoreSha256",
            "resultStoreBytes",
            "resultStoreArtifactId",
        ),
        (
            "storedResultSha256",
            "storedResultBytes",
            "storedResultArtifactId",
        ),
        (
            "resultBodySha256",
            "resultBodyBytes",
            "resultBodyArtifactId",
        ),
        ("bodySha256", "bodyBytes", "bodyArtifactId"),
        ("resultSha256", "resultBytes", "resultArtifactId"),
    ] {
        let Some(sha256) = object.get(sha_field).and_then(Value::as_str) else {
            continue;
        };
        let Some(sha256) = normalize_sha256_digest(sha256) else {
            continue;
        };
        let bytes = object
            .get(bytes_field)
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok());
        let artifact_id = object
            .get(artifact_field)
            .and_then(Value::as_str)
            .map(|value| value.to_owned());
        return Some(ResultStoreAcknowledgement {
            sha256,
            bytes,
            artifact_id,
        });
    }
    None
}

fn bounded_json(
    value: &impl Serialize,
    max_bytes: usize,
    label: &str,
) -> Result<(), ProviderBridgeError> {
    let bytes = json_size(value, label)?;
    if bytes > max_bytes {
        return Err(ProviderBridgeError::invalid(format!(
            "{label} exceeds the {max_bytes} byte limit"
        )));
    }
    Ok(())
}

fn json_size(value: &impl Serialize, label: &str) -> Result<usize, ProviderBridgeError> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| ProviderBridgeError::invalid(format!("{label} is not serializable")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn completion_bridge() -> ProviderToolBridge {
        let operation = AuthorizedTool {
            operation_id: "paperclip_finish".to_owned(),
            version: 1,
            description: "Report the completed turn.".to_owned(),
            input_schema: json!({
                "type": "object",
                "required": ["summary"],
                "properties": {"summary": {"type": "string"}},
            }),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation],
            })
            .unwrap();
        bridge
    }

    fn get_task_bridge() -> ProviderToolBridge {
        let operation = AuthorizedTool {
            operation_id: "get_task".to_owned(),
            version: 1,
            description: "Read a task.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation],
            })
            .unwrap();
        bridge
    }

    fn settle_get_task(bridge: &mut ProviderToolBridge, call_id: &str, result_bytes: usize) {
        bridge
            .begin_call(call_id.to_owned(), "get_task".to_owned(), json!({}))
            .unwrap();
        bridge
            .apply_result(ToolResult {
                call_id: call_id.to_owned(),
                operation_id: "get_task".to_owned(),
                result: json!({"body": "x".repeat(result_bytes)}),
                is_error: false,
            })
            .unwrap();
    }

    #[test]
    fn parallel_calls_over_the_result_reserve_reject_only_the_overflow_call() {
        let mut bridge = get_task_bridge();
        settle_get_task(&mut bridge, "settled", 600 * 1024);
        for index in 0..9 {
            bridge
                .begin_call(
                    format!("parallel-{index}"),
                    "get_task".to_owned(),
                    json!({}),
                )
                .expect("calls within the result reserve are admitted");
        }
        let error = bridge
            .begin_call("parallel-9".to_owned(), "get_task".to_owned(), json!({}))
            .expect_err("the call that overflows the reserve is rejected");
        assert!(!error.is_active_turn_receipt_limit());
        assert!(error.is_retryable());
        assert_eq!(
            error.safe_provider_message(),
            Some(TOOL_CALLS_IN_FLIGHT_HINT)
        );
        assert!(!bridge.durable_run_receipt_limit_reached());
        assert!(!bridge.has_call_receipt("parallel-9"));
        assert_eq!(bridge.pending_calls().count(), 9);

        bridge
            .apply_result(ToolResult {
                call_id: "parallel-0".to_owned(),
                operation_id: "get_task".to_owned(),
                result: json!({"ok": true}),
                is_error: false,
            })
            .unwrap();
        bridge
            .begin_call("parallel-9".to_owned(), "get_task".to_owned(), json!({}))
            .expect("the rejected call is admitted once a pending result settles");
        assert!(!bridge.durable_run_receipt_limit_reached());
    }

    #[test]
    fn held_result_bytes_over_the_limit_still_stop_the_turn() {
        let mut bridge = get_task_bridge();
        let mut settled = 0;
        let error = loop {
            match bridge.begin_call(format!("held-{settled}"), "get_task".to_owned(), json!({})) {
                Ok(_) => {
                    bridge
                        .apply_result(ToolResult {
                            call_id: format!("held-{settled}"),
                            operation_id: "get_task".to_owned(),
                            result: json!({"body": "x".repeat(760 * 1024)}),
                            is_error: false,
                        })
                        .unwrap();
                    settled += 1;
                }
                Err(error) => break error,
            }
        };
        assert!(settled >= 9);
        assert_eq!(bridge.pending_calls().count(), 0);
        assert!(error.is_active_turn_receipt_limit());
        assert!(!error.is_retryable());
        assert!(bridge.durable_run_receipt_limit_reached());
    }

    #[test]
    fn completion_summary_enforces_the_canonical_unicode_character_limit() {
        let mut within_limit = completion_bridge();
        within_limit
            .begin_call(
                "call-within-limit".to_owned(),
                "paperclip_finish".to_owned(),
                json!({"summary": "🛰".repeat(MAX_COMPLETION_SUMMARY_CHARS)}),
            )
            .unwrap();

        let mut over_limit = completion_bridge();
        let error = over_limit
            .begin_call(
                "call-over-limit".to_owned(),
                "paperclip_finish".to_owned(),
                json!({"summary": "🛰".repeat(MAX_COMPLETION_SUMMARY_CHARS + 1)}),
            )
            .expect_err("an over-limit completion summary must fail before durable emission");
        assert_eq!(
            error.safe_provider_message(),
            Some(COMPLETION_INPUT_SCHEMA_HINT)
        );
        assert!(!over_limit.has_call_receipt("call-over-limit"));
    }

    #[test]
    fn completion_validation_identifies_schema_location_without_echoing_input() {
        let mut bridge = completion_bridge();
        let error = bridge
            .begin_call(
                "bad-summary".to_owned(),
                "paperclip_finish".to_owned(),
                json!({"summary": {"PRIVATE_FIELD": "PRIVATE_VALUE"}}),
            )
            .unwrap_err();
        let message = error.safe_provider_message().unwrap();
        assert!(message.contains("/properties/summary/type"), "{message}");
        assert!(!message.contains("PRIVATE_FIELD"));
        assert!(!message.contains("PRIVATE_VALUE"));
        assert!(!bridge.has_call_receipt("bad-summary"));
        bridge
            .begin_call(
                "corrected-summary".to_owned(),
                "paperclip_finish".to_owned(),
                json!({"summary": "Saved the requested output."}),
            )
            .unwrap();
    }

    #[test]
    fn completion_validation_names_missing_fields_and_bounds_feedback() {
        let mut bridge = completion_bridge();
        let error = bridge
            .begin_call(
                "missing-summary".to_owned(),
                "paperclip_finish".to_owned(),
                json!({}),
            )
            .unwrap_err();
        assert!(error
            .safe_provider_message()
            .unwrap()
            .contains("/required (missing \"summary\")"));

        let schema = json!({"type": "object", "properties": {
            "a": {"type": "string"}, "b": {"type": "string"},
            "c": {"type": "string"}, "d": {"type": "string"},
        }});
        let validator = jsonschema::validator_for(&schema).unwrap();
        let error = ProviderBridgeError::input_schema_validation("paperclip_finish", &json!({}))
            .with_schema_locations(&validator, &json!({"a": 1, "b": 2, "c": 3, "d": 4}));
        assert_eq!(
            error
                .safe_provider_message()
                .unwrap()
                .matches("/properties/")
                .count(),
            3
        );
        let other = ProviderBridgeError::input_schema_validation("some_other_tool", &json!({}))
            .with_schema_locations(&validator, &json!({"a": 1}));
        let message = other.safe_provider_message().unwrap();
        assert!(message.starts_with(TOOL_INPUT_SCHEMA_HINT));
        assert!(message.contains("/properties/a/type"));
    }

    #[test]
    fn monitor_validation_reports_nested_schema_paths_without_submitted_values() {
        let schema = json!({
            "type": "object", "required": ["idempotencyKey", "monitor"],
            "additionalProperties": false,
            "properties": {
                "idempotencyKey": {"type": "string"},
                "monitor": {
                    "type": ["object", "null"], "required": ["nextCheckAt", "notes"],
                    "properties": {"nextCheckAt": {"type": "string"}, "notes": {"type": "string", "maxLength": 500}},
                    "additionalProperties": false
                }
            }
        });
        let validator = jsonschema::validator_for(&schema).unwrap();
        for input in [
            json!({"idempotencyKey": "check-ci", "nextCheckAt": "PRIVATE_TIMESTAMP", "notes": "PRIVATE_VALUE"}),
            json!({"idempotencyKey": "check-ci", "monitor": {"nextCheckAt": "PRIVATE_TIMESTAMP", "notes": "PRIVATE_VALUE".repeat(100), "PRIVATE_FIELD": "PRIVATE_VALUE"}}),
        ] {
            let error =
                ProviderBridgeError::input_schema_validation("set_task_monitor", &json!({}))
                    .with_schema_locations(&validator, &input);
            let message = error.safe_provider_message().unwrap();
            assert!(message.contains("Put all scheduling fields inside monitor"));
            assert!(message.contains("/required") || message.contains("/properties/monitor/"));
            for private in ["PRIVATE_TIMESTAMP", "PRIVATE_FIELD", "PRIVATE_VALUE"] {
                assert!(!message.contains(private));
            }
            assert!(message.len() <= 512);
            assert!(!message.chars().any(char::is_control));
        }
    }

    #[test]
    fn monitor_notes_length_error_reports_the_authorized_numeric_limit() {
        let contract = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../../generated/capability/semantic-tool-contracts.json"),
        )
        .unwrap();
        let tools: Value = serde_json::from_str(&contract).unwrap();
        let tool = tools
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "set_task_monitor")
            .unwrap();
        let schema = &tool["inputSchema"];
        let limit = schema["properties"]["monitor"]["properties"]["notes"]["maxLength"]
            .as_u64()
            .unwrap() as usize;
        let validator = jsonschema::validator_for(schema).unwrap();
        let valid = json!({"idempotencyKey": "check-ci", "monitor": {
            "nextCheckAt": "2030-01-01T12:00:00Z", "notes": "x".repeat(limit)
        }});
        assert!(validator.is_valid(&valid));
        let mut invalid = valid.clone();
        invalid["monitor"]["notes"] = json!("x".repeat(limit + 1));
        assert!(!validator.is_valid(&invalid));
        let operation = AuthorizedTool {
            operation_id: "set_task_monitor".to_owned(),
            version: 1,
            description: tool["description"].as_str().unwrap().to_owned(),
            input_schema: schema.clone(),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation],
            })
            .unwrap();
        bridge
            .begin_call("maximum".to_owned(), "set_task_monitor".to_owned(), valid)
            .unwrap();
        let error = bridge
            .begin_call(
                "oversized".to_owned(),
                "set_task_monitor".to_owned(),
                invalid,
            )
            .unwrap_err();
        assert!(!bridge.has_call_receipt("oversized"));
        let message = error.safe_provider_message().unwrap();
        assert!(
            message.contains("/properties/monitor/properties/notes/maxLength"),
            "{message}"
        );
        assert!(
            message.contains(&format!("maximum {limit} characters")),
            "{message}"
        );
        assert!(!message.contains(&"x".repeat(20)));
        assert!(message.len() <= 512);
    }

    #[test]
    fn canonical_number_uses_decimal_notation_at_javascript_lower_boundary() {
        for encoded in ["1e-6", "0.000001"] {
            let value: Value = serde_json::from_str(encoded).unwrap();
            assert_eq!(canonical_json(&value), "0.000001");
        }

        for encoded in ["-1e-6", "-0.000001"] {
            let value: Value = serde_json::from_str(encoded).unwrap();
            assert_eq!(canonical_json(&value), "-0.000001");
        }

        let below_boundary: Value = serde_json::from_str("9.99999e-7").unwrap();
        assert_eq!(canonical_json(&below_boundary), "9.99999e-7");
    }

    #[test]
    fn worst_case_result_identity_overhead_fits_the_admission_reserve() {
        let call_id = "x".repeat(160);
        let call = PendingToolCall {
            call_id: call_id.clone(),
            operation_id: "x".repeat(160),
            input: Value::String("x".repeat(MAX_TOOL_VALUE_BYTES - 2)),
        };
        let completed = CompletedToolCall {
            call: call.clone(),
            result: ToolResult {
                call_id: call_id.clone(),
                operation_id: call.operation_id.clone(),
                result: Value::String("x".repeat(MAX_TOOL_VALUE_BYTES - 2)),
                is_error: false,
            },
            stored_result: None,
            checked_catalog: CheckedCatalog::default(),
        };

        assert_eq!(
            json_size(&completed.result.result, "test result").unwrap(),
            MAX_TOOL_VALUE_BYTES
        );
        assert!(
            retained_result_entry_bytes(&call_id, &completed).unwrap()
                <= pending_result_reserve_bytes(&call).unwrap()
        );
    }

    #[test]
    fn cross_bridge_receipt_lookup_reserves_pending_call_ids() {
        let operation = AuthorizedTool {
            operation_id: "get_task_context".to_owned(),
            version: 1,
            description: "Read the active task context.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation],
            })
            .unwrap();

        assert!(!bridge.has_call_receipt("shared-call"));
        bridge
            .begin_call(
                "shared-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .unwrap();
        assert!(bridge.has_call_receipt("shared-call"));
    }

    #[test]
    fn exact_completed_results_are_bounded_without_changing_replay() {
        let operation = AuthorizedTool {
            operation_id: "get_task_context".to_owned(),
            version: 1,
            description: "Read the active task context.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation.clone()],
            })
            .unwrap();
        bridge
            .begin_call(
                "call-0".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("begin the first exact call");
        bridge
            .apply_result(ToolResult {
                call_id: "call-0".to_owned(),
                operation_id: "get_task_context".to_owned(),
                result: json!({"ok": true}),
                is_error: false,
            })
            .expect("complete the first exact call");
        assert_eq!(
            bridge
                .replay_result("call-0", "get_task_context", &json!({}))
                .unwrap()
                .unwrap()
                .result,
            json!({"ok": true})
        );
        for index in 1..MAX_DURABLE_CALL_RECEIPTS {
            let call_id = format!("call-{index}");
            bridge.completed.insert(
                call_id.clone(),
                CompletedToolCall {
                    call: PendingToolCall {
                        call_id: call_id.clone(),
                        operation_id: "get_task_context".to_owned(),
                        input: json!({}),
                    },
                    result: ToolResult {
                        call_id,
                        operation_id: "get_task_context".to_owned(),
                        result: json!({"ok": true}),
                        is_error: false,
                    },
                    stored_result: None,
                    checked_catalog: CheckedCatalog::default(),
                },
            );
        }
        let error = bridge
            .begin_call(
                "call-new".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("the exact receipt limit must stop active-turn growth");
        assert!(error.is_active_turn_receipt_limit());

        assert_eq!(
            bridge
                .replay_result("call-0", "get_task_context", &json!({}))
                .unwrap()
                .unwrap()
                .result,
            json!({"ok": true})
        );
        assert!(bridge
            .apply_result(ToolResult {
                call_id: "call-0".to_owned(),
                operation_id: "get_task_context".to_owned(),
                result: json!({"ok": false}),
                is_error: false,
            })
            .is_err());
        bridge.validate_retained_value_bytes().unwrap();
        assert!(serde_json::to_vec_pretty(&bridge).unwrap().len() < 4 * 1024 * 1024);
        let recovered: ProviderToolBridge =
            serde_json::from_str(&serde_json::to_string(&bridge).unwrap()).unwrap();
        recovered.validate_recovered().unwrap();
        assert_eq!(
            recovered
                .replay_result("call-0", "get_task_context", &json!({}))
                .unwrap()
                .unwrap()
                .result,
            json!({"ok": true})
        );

        bridge.settle_turn("provider_turn_terminated").unwrap();
        assert!(bridge
            .begin_call(
                "call-0".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .is_err());
        bridge.prepare_turn().unwrap();
        assert!(bridge
            .replay_result("call-0", "get_task_context", &json!({}))
            .unwrap()
            .is_none());
        assert!(bridge
            .begin_call(
                "call-0".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .is_err());
        bridge
            .begin_call(
                "next-turn-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("a new identity remains admissible after bulky results are released");

        let recovered: ProviderToolBridge =
            serde_json::from_str(&serde_json::to_string(&bridge).unwrap()).unwrap();
        recovered.validate_recovered().unwrap();
        assert!(recovered.has_completed_call("call-0"));
    }

    #[test]
    fn admission_reserves_exact_identity_capacity_for_settlement() {
        let operation = AuthorizedTool {
            operation_id: "get_task_context".to_owned(),
            version: 1,
            description: "Read the active task context.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation.clone()],
            })
            .unwrap();
        for index in 0..MAX_SETTLED_CALL_IDS - 1 {
            let call_id = format!("settled-call-{index}");
            bridge.settled_call_ids.order.push_back(call_id.clone());
            bridge.settled_call_ids.members.insert(call_id);
        }

        bridge
            .begin_call(
                "final-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("the final exact identity slot remains usable");
        let mut pending_at_capacity = bridge.clone();
        let error = pending_at_capacity
            .begin_call(
                "rejected-while-pending".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("a pending call must reserve its eventual settled identity");
        assert!(error.is_active_turn_receipt_limit());
        assert!(pending_at_capacity.durable_run_receipt_limit_reached);
        assert_eq!(pending_at_capacity.pending.len(), 1);
        assert!(pending_at_capacity.pending.contains_key("final-call"));
        assert!(!pending_at_capacity
            .pending
            .contains_key("rejected-while-pending"));
        pending_at_capacity
            .begin_call(
                "final-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("an idempotent retry remains valid at capacity");
        let cancelled = pending_at_capacity
            .settle_turn("semantic_tool_turn_receipt_limit")
            .unwrap();
        assert!(cancelled.is_empty());
        assert_eq!(pending_at_capacity.pending_calls().count(), 1);
        assert_eq!(
            pending_at_capacity.settled_call_ids.len(),
            MAX_SETTLED_CALL_IDS - 1
        );
        assert!(pending_at_capacity.prepare_turn().is_err());

        bridge
            .apply_result(ToolResult {
                call_id: "final-call".to_owned(),
                operation_id: "get_task_context".to_owned(),
                result: json!({"ok": true}),
                is_error: false,
            })
            .expect("complete the call admitted into the final identity slot");

        let mut overcommitted = bridge.clone();
        overcommitted.pending.insert(
            "unsettleable-call".to_owned(),
            PendingToolCall {
                call_id: "unsettleable-call".to_owned(),
                operation_id: "get_task_context".to_owned(),
                input: json!({}),
            },
        );
        assert_eq!(
            overcommitted.validate_recovered().unwrap_err().to_string(),
            "recovered provider tool bridge cannot settle its active call identities"
        );
        let overcommitted_snapshot = overcommitted.clone();
        let error = overcommitted
            .settle_turn("semantic_tool_turn_receipt_limit")
            .expect_err("defensive settlement must reject an overcommitted recovered state");
        assert!(error.is_active_turn_receipt_limit());
        assert_eq!(overcommitted, overcommitted_snapshot);

        let error = bridge
            .begin_call(
                "rejected-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("admission must reserve space for every active identity");
        assert!(error.is_active_turn_receipt_limit());
        assert!(bridge.durable_run_receipt_limit_reached);
        assert!(!bridge.pending.contains_key("rejected-call"));
        assert!(bridge.completed.contains_key("final-call"));

        assert!(bridge
            .settle_turn("semantic_tool_turn_receipt_limit")
            .unwrap()
            .is_empty());
        assert!(bridge.pending.is_empty());
        assert!(bridge.completed.is_empty());
        assert_eq!(bridge.settled_call_ids.len(), MAX_SETTLED_CALL_IDS);
        assert!(bridge.settled_results.contains_key("final-call"));

        bridge.prepare_turn().unwrap();
        assert_eq!(bridge.settled_call_ids.len(), MAX_SETTLED_CALL_IDS);
        assert!(bridge.settled_results.is_empty());
        assert!(bridge.durable_run_receipt_limit_reached);
        let error = bridge
            .begin_call(
                "next-turn-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("a turn boundary must not reopen a saturated durable run");
        assert!(error.is_active_turn_receipt_limit());

        let encoded = serde_json::to_string(&bridge).unwrap();
        let mut recovered: ProviderToolBridge = serde_json::from_str(&encoded).unwrap();
        recovered.attach_existing_run().unwrap();
        assert_eq!(recovered.settled_call_ids.len(), MAX_SETTLED_CALL_IDS);
        assert!(recovered.durable_run_receipt_limit_reached);
        let error = recovered
            .begin_call(
                "recovered-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("recovery must preserve saturated replay authority");
        assert!(error.is_active_turn_receipt_limit());

        recovered
            .attach_run(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation.clone()],
            })
            .unwrap();
        assert!(recovered.settled_call_ids.is_empty());
        assert!(!recovered.durable_run_receipt_limit_reached);
        recovered
            .begin_call(
                "settled-call-0".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("a new durable run receives fresh replay authority");
    }

    #[test]
    fn legacy_replay_filter_quarantines_the_durable_run() {
        let operation = AuthorizedTool {
            operation_id: "get_task_context".to_owned(),
            version: 1,
            description: "Read the active task context.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation.clone()],
            })
            .unwrap();
        bridge.settled_call_filter.words = vec![0; REPLAY_FILTER_WORDS];
        bridge.settled_call_filter.words[0] = 1;

        let error = bridge
            .begin_call(
                "legacy-evicted-or-fresh".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("a legacy probabilistic epoch cannot dispatch more work");
        assert!(error.is_active_turn_receipt_limit());
        assert!(bridge.pending.is_empty());
        assert!(bridge.durable_run_receipt_limit_reached);

        bridge.prepare_turn().unwrap();
        assert!(!bridge.settled_call_filter.is_empty());
        assert!(bridge.durable_run_receipt_limit_reached);
        let error = bridge
            .begin_call(
                "legacy-evicted-or-fresh".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("a turn boundary cannot make legacy ambiguity safe");
        assert!(error.is_active_turn_receipt_limit());

        let encoded = serde_json::to_string(&bridge).unwrap();
        let mut recovered: ProviderToolBridge = serde_json::from_str(&encoded).unwrap();
        recovered.attach_existing_run().unwrap();
        assert!(!recovered.settled_call_filter.is_empty());
        assert!(recovered.durable_run_receipt_limit_reached);

        recovered
            .attach_run(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation],
            })
            .unwrap();
        assert!(recovered.settled_call_filter.is_empty());
        assert!(!recovered.durable_run_receipt_limit_reached);
        recovered
            .begin_call(
                "legacy-evicted-or-fresh".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("a new durable run starts a fresh exact receipt ledger");
    }

    #[test]
    fn legacy_full_exact_receipt_epoch_is_quarantined_before_dispatch() {
        let operation = AuthorizedTool {
            operation_id: "get_task_context".to_owned(),
            version: 1,
            description: "Read the active task context.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation.clone()],
            })
            .unwrap();
        for index in 0..MAX_SETTLED_CALL_IDS {
            let call_id = format!("legacy-call-{index}");
            bridge.settled_call_ids.order.push_back(call_id.clone());
            bridge.settled_call_ids.members.insert(call_id);
        }

        let error = bridge
            .begin_call(
                "fresh-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("a full legacy exact epoch cannot dispatch more work");
        assert!(error.is_active_turn_receipt_limit());
        assert!(bridge.pending.is_empty());

        bridge.prepare_turn().unwrap();
        let error = bridge
            .begin_call(
                "fresh-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect_err("a turn boundary must preserve the full durable ledger");
        assert!(error.is_active_turn_receipt_limit());

        bridge
            .attach_run(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation],
            })
            .unwrap();
        bridge
            .begin_call(
                "fresh-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("a new durable run resets the full legacy ledger");
    }

    fn parallel_read_bridge() -> ProviderToolBridge {
        let operations = ["list_documents", "list_agents"]
            .map(|operation_id| AuthorizedTool {
                operation_id: operation_id.to_owned(),
                version: 1,
                description: "Read company records.".to_owned(),
                input_schema: json!({"type": "object"}),
                response_schema: json!({"type": "object", "additionalProperties": true}),
            })
            .to_vec();
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(&operations).unwrap(),
                operations,
            })
            .unwrap();
        for (call_id, operation_id) in [("4", "list_documents"), ("5", "list_agents")] {
            bridge
                .begin_call(call_id.to_owned(), operation_id.to_owned(), json!({}))
                .unwrap();
        }
        bridge
    }

    #[test]
    fn a_rejected_result_in_a_parallel_pair_still_settles_its_own_call() {
        // When a parallel read result names its REST route as `operationId`,
        // the bridge reads it as a mismatched semantic envelope and settles that call.
        let mut bridge = parallel_read_bridge();
        bridge
            .apply_result(ToolResult {
                call_id: "4".to_owned(),
                operation_id: "list_documents".to_owned(),
                result: json!({"documents": []}),
                is_error: false,
            })
            .unwrap();
        let rejected = ToolResult {
            call_id: "5".to_owned(),
            operation_id: "list_agents".to_owned(),
            result: json!({"ok": true, "status": 200,
                "operationId": "GET /api/companies/{companyId}/agents", "data": []}),
            is_error: false,
        };
        let error = bridge.apply_result(rejected.clone()).unwrap_err();
        assert!(error.to_string().contains("envelope does not match"));
        assert_eq!(bridge.pending_calls().count(), 1);

        let settlement = bridge
            .settle_undeliverable_result(&rejected)
            .unwrap()
            .expect("the pending call settles");
        assert!(settlement.is_error);
        assert_eq!(settlement.operation_id, "list_agents");
        assert_eq!(
            settlement.result["error"]["code"],
            UNDELIVERABLE_RESULT_CODE
        );
        assert_eq!(bridge.pending_calls().count(), 0);
        // Its sibling keeps its own result, and a settled call is not settled twice.
        assert_eq!(
            bridge
                .replay_result("4", "list_documents", &json!({}))
                .unwrap()
                .unwrap()
                .result,
            json!({"documents": []})
        );
        assert!(bridge
            .settle_undeliverable_result(&rejected)
            .unwrap()
            .is_none());
        assert!(bridge.is_settled_undeliverable_replay(&rejected));
        let mut different = rejected.clone();
        different.result["data"] = json!(["other"]);
        assert!(!bridge.is_settled_undeliverable_replay(&different));
        bridge.settle_turn("provider_turn_terminated").unwrap();
        assert!(bridge.is_settled_undeliverable_replay(&rejected));
        bridge.prepare_turn().expect("the next turn starts");
    }

    #[test]
    fn only_a_closed_turn_expires_its_pending_calls() {
        let mut bridge = parallel_read_bridge();
        assert!(bridge.expire_closed_turn_calls().unwrap().is_empty());
        assert_eq!(bridge.pending_calls().count(), 2);

        bridge.settle_turn("provider_turn_terminated").unwrap();
        let expired = bridge.expire_closed_turn_calls().unwrap();
        assert_eq!(
            expired
                .iter()
                .map(|call| call.call_id.as_str())
                .collect::<Vec<_>>(),
            ["4", "5"]
        );
        assert!(expired
            .iter()
            .all(|call| call.is_error && call.result["error"]["code"] == EXPIRED_RESULT_CODE));
        assert_eq!(bridge.pending_calls().count(), 0);
        let operations = bridge.authorized_tools().cloned().collect::<Vec<_>>();
        bridge
            .attach_run(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(&operations).unwrap(),
                operations,
            })
            .expect("the next run attaches");
    }

    #[test]
    fn active_receipts_that_block_the_next_turn_are_named() {
        let mut bridge = completion_bridge();
        bridge
            .begin_call(
                "stuck-call".to_owned(),
                "paperclip_finish".to_owned(),
                json!({"summary": "private summary text"}),
            )
            .unwrap();

        let message = bridge
            .prepare_turn()
            .expect_err("a pending call blocks the next turn")
            .to_string();
        assert!(message.contains("tool calls are active"));
        assert!(message.contains("pending: 1 [paperclip_finish:stuck-call]"));
        assert!(message.contains("completed: 0"));
        assert!(!message.contains("private summary text"));

        bridge
            .apply_result(ToolResult {
                call_id: "stuck-call".to_owned(),
                operation_id: "paperclip_finish".to_owned(),
                result: json!({"ok": true}),
                is_error: false,
            })
            .unwrap();
        let message = bridge
            .prepare_turn()
            .expect_err("an unsettled completed call blocks the next turn")
            .to_string();
        assert!(message.contains("pending: 0;"));
        assert!(message.contains("completed: 1 [paperclip_finish:stuck-call]"));

        bridge.settle_turn("provider_turn_terminated").unwrap();
        bridge
            .prepare_turn()
            .expect("settled receipts no longer block the turn");
    }

    #[test]
    fn provider_restart_rotates_only_an_idle_replay_epoch() {
        let operation = AuthorizedTool {
            operation_id: "get_task_context".to_owned(),
            version: 1,
            description: "Read the active task context.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let mut bridge = ProviderToolBridge::default();
        bridge
            .prepare(AuthorizedToolSet {
                schema: TOOL_SET_SCHEMA.to_owned(),
                schema_version: 1,
                catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                    .unwrap(),
                operations: vec![operation],
            })
            .unwrap();
        bridge
            .begin_call(
                "old-epoch-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .unwrap();
        bridge
            .apply_result(ToolResult {
                call_id: "old-epoch-call".to_owned(),
                operation_id: "get_task_context".to_owned(),
                result: json!({"ok": true}),
                is_error: false,
            })
            .unwrap();
        bridge.settle_turn("provider_turn_terminated").unwrap();
        bridge.settled_call_filter.words = vec![0; REPLAY_FILTER_WORDS];
        bridge.settled_call_filter.words[0] = 1;

        let error = bridge
            .rollover_replay_epoch_after_provider_restart()
            .expect_err("retained replay results keep the current epoch authoritative");
        assert!(error.to_string().contains("receipts are retained"));
        assert!(bridge
            .begin_call(
                "old-epoch-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .is_err());

        bridge.prepare_turn().unwrap();
        bridge
            .rollover_replay_epoch_after_provider_restart()
            .expect("an idle replacement process establishes fresh replay authority");
        bridge
            .begin_call(
                "old-epoch-call".to_owned(),
                "get_task_context".to_owned(),
                json!({}),
            )
            .expect("the fresh process generation remains live after bounded rotation");
    }

    fn result_store_directory(label: &str) -> PathBuf {
        let directory = std::env::temp_dir().join(format!(
            "paperclip-result-store-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&directory).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
        }
        directory.join(RESULT_STORE_DIRECTORY)
    }

    fn get_task_result(call_id: &str, result_bytes: usize) -> ToolResult {
        ToolResult {
            call_id: call_id.to_owned(),
            operation_id: "get_task".to_owned(),
            result: json!({"body": "x".repeat(result_bytes), "callId": call_id}),
            is_error: false,
        }
    }

    // One provider turn of sequential reads, each answered before the next.
    fn admitted_reads_in_one_turn(
        bridge: &mut ProviderToolBridge,
        reads: usize,
        result_bytes: usize,
    ) -> usize {
        for index in 0..reads {
            let call_id = format!("read-{index}");
            match bridge.begin_call(call_id.clone(), "get_task".to_owned(), json!({"n": index})) {
                Ok(_) => {}
                Err(error) => {
                    assert!(error.is_active_turn_receipt_limit(), "{error}");
                    return index;
                }
            }
            bridge
                .apply_result(get_task_result(&call_id, result_bytes))
                .unwrap();
        }
        reads
    }

    #[test]
    fn stored_result_bodies_let_one_turn_take_400_large_reads() {
        // Unchanged without a store: about 9.2 MB of results in one turn is
        // stopped by the receipt budget (40 reads of 230 KB keep this fast).
        let mut inline = get_task_bridge();
        let refused_at = admitted_reads_in_one_turn(&mut inline, 40, 230_000);
        assert!((30..40).contains(&refused_at), "{refused_at}");
        assert!(inline.durable_run_receipt_limit_reached());
        let directory = result_store_directory("b147-large");
        let mut bridge = get_task_bridge();
        bridge.attach_result_store(&directory);
        assert_eq!(admitted_reads_in_one_turn(&mut bridge, 40, 230_000), 40);
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();

        // B147: 400 sequential reads of about 23 KB each in one turn.
        let directory = result_store_directory("b147");
        let mut bridge = get_task_bridge();
        bridge.attach_result_store(&directory);
        assert_eq!(admitted_reads_in_one_turn(&mut bridge, 400, 23_000), 400);
        assert!(!bridge.durable_run_receipt_limit_reached());
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 400);
        // The budgets count the receipt index, not the 9 MB the store holds.
        assert!(bridge.retained_result_bytes < 256 * 1024);
        assert!(bridge.retained_value_bytes().unwrap() < 64 * 1024);
        assert!(bridge.stored_result_bytes() > 9_000_000);
        bridge.validate_recovered().unwrap();
        // The saved bridge carries references only.
        assert!(serde_json::to_vec(&bridge).unwrap().len() < 512 * 1024);
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    // runner-b147's T1 as the bridge saw it: sequential `call_api` reads with a
    // 97-byte input and a 23,626-byte result (smarty-dev#4605).
    fn b147_t1_reads_in_one_turn(bridge: &mut ProviderToolBridge) -> usize {
        let input = json!({"path": "p".repeat(86)});
        let result = json!({"body": "x".repeat(23_615)});
        assert_eq!(serde_json::to_vec(&input).unwrap().len(), 97);
        assert_eq!(serde_json::to_vec(&result).unwrap().len(), 23_626);
        for read in 1..=400 {
            let call_id = (read + 2).to_string();
            match bridge.begin_call(call_id.clone(), "get_task".to_owned(), input.clone()) {
                Ok(_) => {}
                Err(error) => {
                    assert!(error.is_active_turn_receipt_limit(), "{error}");
                    return read - 1;
                }
            }
            bridge
                .apply_result(ToolResult {
                    call_id,
                    operation_id: "get_task".to_owned(),
                    result: result.clone(),
                    is_error: false,
                })
                .unwrap();
        }
        400
    }

    #[test]
    fn b147_t1_completes_400_reads_in_one_turn_with_a_result_store() {
        let directory = result_store_directory("b147-t1");
        let mut bridge = get_task_bridge_with_store(&directory);
        assert_eq!(b147_t1_reads_in_one_turn(&mut bridge), 400);
        assert!(!bridge.durable_run_receipt_limit_reached());
        assert_eq!(bridge.stored_result_bytes(), 400 * 23_626);
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    // The same turn without a store, as on the unchanged build: T1 was refused
    // at read 319. Slow in a debug build, because every call re-measures every
    // retained body.
    #[test]
    #[ignore = "about a minute in a debug build"]
    fn b147_t1_is_refused_near_read_320_without_a_result_store() {
        let mut bridge = get_task_bridge();
        let completed = b147_t1_reads_in_one_turn(&mut bridge);
        println!(
            "b147 t1 without a result store: {completed} reads completed, read {} refused",
            completed + 1
        );
        assert!((315..=325).contains(&completed), "{completed}");
        assert!(bridge.durable_run_receipt_limit_reached());
    }

    #[test]
    fn a_stored_result_is_durable_before_its_receipt_and_replays_exactly_after_restart() {
        let directory = result_store_directory("replay");
        let mut bridge = get_task_bridge();
        bridge.attach_result_store(&directory);
        let input = json!({"taskId": "task-1"});
        bridge
            .begin_call("call-1".to_owned(), "get_task".to_owned(), input.clone())
            .unwrap();
        let result = get_task_result("call-1", 20_000);
        bridge.apply_result(result.clone()).unwrap();
        // The file holds the exact serialized value; the receipt holds its
        // length and digest and no body.
        let file = directory.join(stored_result_file_name("call-1"));
        let stored = fs::read(&file).unwrap();
        assert_eq!(stored, serde_json::to_vec(&result.result).unwrap());
        let receipt = bridge.completed.get("call-1").unwrap();
        assert!(receipt.result.result.is_null());
        assert_eq!(
            receipt.stored_result,
            Some(StoredResultBody {
                sha256: sha256_digest(&stored),
                bytes: stored.len(),
            })
        );
        // A small result stays inline and is not written.
        bridge
            .begin_call("call-2".to_owned(), "get_task".to_owned(), json!({}))
            .unwrap();
        bridge.apply_result(get_task_result("call-2", 16)).unwrap();
        assert!(bridge.completed["call-2"].stored_result.is_none());
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 1);

        // Restart: the durable JSON plus the store directory.
        for settle_first in [false, true] {
            let mut saved = bridge.clone();
            if settle_first {
                saved.settle_turn("provider_turn_terminated").unwrap();
            }
            let encoded = serde_json::to_string(&saved).unwrap();
            assert!(encoded.len() < 4_096, "{}", encoded.len());
            let mut recovered: ProviderToolBridge = serde_json::from_str(&encoded).unwrap();
            recovered.attach_result_store(&directory);
            recovered.attach_existing_run().unwrap();
            assert_eq!(recovered.retained_result_bytes, saved.retained_result_bytes);
            assert_eq!(
                recovered
                    .replay_result("call-1", "get_task", &input)
                    .unwrap(),
                Some(result.clone())
            );
            // Never reissued, and a different input or result is a conflict.
            assert!(recovered
                .begin_call("call-1".to_owned(), "get_task".to_owned(), input.clone())
                .unwrap_err()
                .to_string()
                .contains("reused a completed tool call id"));
            assert!(recovered
                .replay_result("call-1", "get_task", &json!({"taskId": "task-2"}))
                .unwrap_err()
                .to_string()
                .contains("different input"));
            assert_eq!(
                recovered.apply_result(result.clone()).unwrap(),
                result.result
            );
            assert!(recovered
                .apply_result(get_task_result("call-1", 20_001))
                .unwrap_err()
                .to_string()
                .contains("conflicting duplicate tool result"));
        }
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    #[test]
    fn a_missing_or_changed_stored_result_fails_closed() {
        let directory = result_store_directory("closed");
        let mut bridge = get_task_bridge();
        bridge.attach_result_store(&directory);
        let result = get_task_result("call-1", 20_000);
        bridge
            .begin_call("call-1".to_owned(), "get_task".to_owned(), json!({}))
            .unwrap();
        bridge.apply_result(result.clone()).unwrap();
        let file = directory.join(stored_result_file_name("call-1"));
        let original = fs::read(&file).unwrap();
        let unavailable = |bridge: &ProviderToolBridge| {
            let error = bridge
                .replay_result("call-1", "get_task", &json!({}))
                .unwrap_err();
            assert_eq!(error.to_string(), RESULT_BODY_UNAVAILABLE_MESSAGE);
            // The receipt still blocks a second execution of the call.
            assert!(bridge.has_completed_call("call-1"));
            assert!(bridge
                .clone()
                .begin_call("call-1".to_owned(), "get_task".to_owned(), json!({}))
                .is_err());
        };

        // Same length, different bytes.
        let mut changed = original.clone();
        changed[20] ^= 1;
        fs::write(&file, &changed).unwrap();
        unavailable(&bridge);
        // A different result cannot be accepted against a body that is gone.
        assert_eq!(
            bridge
                .apply_result(get_task_result("call-1", 20_001))
                .unwrap_err()
                .to_string(),
            RESULT_BODY_UNAVAILABLE_MESSAGE
        );
        // The exact result is still recognized by the digest in memory.
        assert_eq!(bridge.apply_result(result.clone()).unwrap(), result.result);

        fs::write(&file, &original[..original.len() - 1]).unwrap();
        unavailable(&bridge);
        fs::remove_file(&file).unwrap();
        unavailable(&bridge);

        // A recovered bridge without its store is the same closed failure.
        let detached: ProviderToolBridge =
            serde_json::from_str(&serde_json::to_string(&bridge).unwrap()).unwrap();
        fs::write(&file, &original).unwrap();
        unavailable(&detached);
        // A body file other users can reach is not trusted either.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
            unavailable(&bridge);
            fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(
            bridge
                .replay_result("call-1", "get_task", &json!({}))
                .unwrap(),
            Some(result)
        );

        // A tampered reference is refused when the state is read.
        let mut encoded = serde_json::to_value(&bridge).unwrap();
        encoded["completed"]["call-1"]["storedResult"]["bytes"] = json!(MAX_TOOL_VALUE_BYTES + 1);
        assert!(serde_json::from_value::<ProviderToolBridge>(encoded).is_err());
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    #[test]
    fn a_result_stays_in_memory_when_the_store_cannot_take_it() {
        let directory = result_store_directory("fallback");
        // The store path is a file, so no body can be written under it.
        fs::write(&directory, b"not a directory").unwrap();
        let mut bridge = get_task_bridge();
        bridge.attach_result_store(&directory);
        let result = get_task_result("call-1", 20_000);
        bridge
            .begin_call("call-1".to_owned(), "get_task".to_owned(), json!({}))
            .unwrap();
        bridge.apply_result(result.clone()).unwrap();
        assert!(bridge.completed["call-1"].stored_result.is_none());
        assert_eq!(
            bridge
                .replay_result("call-1", "get_task", &json!({}))
                .unwrap(),
            Some(result)
        );
        // The receipt is the inline one, counted by the unchanged budgets.
        let mut plain = get_task_bridge();
        plain
            .begin_call("call-1".to_owned(), "get_task".to_owned(), json!({}))
            .unwrap();
        plain
            .apply_result(get_task_result("call-1", 20_000))
            .unwrap();
        assert_eq!(bridge.retained_result_bytes, plain.retained_result_bytes);
        assert_eq!(bridge, plain);
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    fn get_task_bridge_with_store(directory: &Path) -> ProviderToolBridge {
        let mut bridge = get_task_bridge();
        bridge.attach_result_store(directory);
        bridge
    }

    fn acknowledgement(bridge: &ProviderToolBridge, call_id: &str) -> ResultStoreAcknowledgement {
        ResultStoreAcknowledgement {
            sha256: bridge
                .completed
                .get(call_id)
                .or_else(|| bridge.settled_results.get(call_id))
                .unwrap()
                .stored_result
                .as_ref()
                .unwrap()
                .sha256
                .clone(),
            bytes: None,
            artifact_id: Some("asset-1".to_owned()),
        }
    }

    #[test]
    fn pruning_removes_only_acknowledged_stored_results_with_matching_bodies() {
        let directory = result_store_directory("prune");
        let mut bridge = get_task_bridge_with_store(&directory);
        for call_id in ["call-1", "call-2"] {
            bridge
                .begin_call(call_id.to_owned(), "get_task".to_owned(), json!({}))
                .unwrap();
            bridge
                .apply_result(get_task_result(call_id, 20_000))
                .unwrap();
        }
        fs::write(directory.join("orphan.json"), b"{}").unwrap();
        bridge.prune_result_store();
        // No body is acknowledged yet, so all of them stay on disk.
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 3);

        // Bodies outlive the turn and stay until the server acknowledges them.
        bridge.settle_turn("provider_turn_terminated").unwrap();
        bridge.prune_result_store();
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 3);
        assert!(bridge
            .replay_result("call-2", "get_task", &json!({}))
            .unwrap()
            .is_some());
        let first = acknowledgement(&bridge, "call-1");
        assert!(bridge.acknowledge_result_store_body("call-1", first));
        let second = acknowledgement(&bridge, "call-2");
        assert!(bridge.acknowledge_result_store_body("call-2", second));
        bridge.prepare_turn().unwrap();
        assert_eq!(bridge.stored_result_bytes(), 0);
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 3);
        bridge.prune_result_store();
        // Only the two acknowledged receipts' matching files are removed; the
        // unacknowledged orphan remains as the runner's only copy.
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 1);
        assert!(directory.join("orphan.json").exists());
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    #[test]
    fn an_unacknowledged_or_changed_body_survives_pruning() {
        let directory = result_store_directory("prune-mismatch");
        let mut bridge = get_task_bridge_with_store(&directory);
        for call_id in ["call-1", "call-2"] {
            bridge
                .begin_call(call_id.to_owned(), "get_task".to_owned(), json!({}))
                .unwrap();
            bridge
                .apply_result(get_task_result(call_id, 20_000))
                .unwrap();
        }
        let call_one_file = directory.join(stored_result_file_name("call-1"));
        let call_two_file = directory.join(stored_result_file_name("call-2"));
        // A digest different from the stored body is not recorded.
        assert!(!bridge.acknowledge_result_store_body(
            "call-1",
            ResultStoreAcknowledgement {
                sha256: format!("sha256:{}", "0".repeat(64)),
                bytes: None,
                artifact_id: None,
            },
        ));
        let second = acknowledgement(&bridge, "call-2");
        assert!(bridge.acknowledge_result_store_body("call-2", second));
        // The file's bytes no longer match the acknowledged digest.
        fs::write(&call_two_file, b"changed after acknowledgement").unwrap();
        bridge.settle_turn("provider_turn_terminated").unwrap();
        bridge.prepare_turn().unwrap();
        bridge.prune_result_store();
        assert!(call_one_file.exists());
        assert!(call_two_file.exists());
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    #[test]
    fn a_small_inline_result_never_creates_a_body_file() {
        let directory = result_store_directory("inline");
        fs::create_dir_all(&directory).unwrap();
        let mut bridge = get_task_bridge_with_store(&directory);
        bridge
            .begin_call("call-1".to_owned(), "get_task".to_owned(), json!({}))
            .unwrap();
        bridge.apply_result(get_task_result("call-1", 16)).unwrap();
        assert!(bridge.completed["call-1"].stored_result.is_none());
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);
        bridge.settle_turn("provider_turn_terminated").unwrap();
        bridge.prepare_turn().unwrap();
        bridge.prune_result_store();
        assert_eq!(bridge.stored_result_bytes(), 0);
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    #[test]
    fn a_finished_call_is_checked_once_per_catalog_and_again_after_a_load() {
        let mut bridge = get_task_bridge();
        bridge
            .begin_call("call-1".to_owned(), "get_task".to_owned(), json!({}))
            .unwrap();
        bridge
            .apply_result(ToolResult {
                call_id: "call-1".to_owned(),
                operation_id: "get_task".to_owned(),
                result: json!({"ok": true}),
                is_error: false,
            })
            .unwrap();
        let digest = bridge.catalog_digest.clone().unwrap();
        assert!(!bridge.completed["call-1"].checked_catalog.is(&digest));
        bridge.validate_recovered().unwrap();
        assert!(bridge.completed["call-1"].checked_catalog.is(&digest));
        // A copy holds the same finished call, so it keeps the mark, and the
        // mark never makes two bridges differ.
        let copy = bridge.clone();
        assert!(copy.completed["call-1"].checked_catalog.is(&digest));
        assert_eq!(copy, bridge);
        // The mark is not saved. A loaded state checks every call again and
        // refuses one that does not fit the catalog.
        let saved = serde_json::to_value(&bridge).unwrap();
        assert!(!saved.to_string().contains("checkedCatalog"));
        let loaded: ProviderToolBridge = serde_json::from_value(saved.clone()).unwrap();
        assert!(!loaded.completed["call-1"].checked_catalog.is(&digest));
        loaded.validate_recovered().unwrap();
        assert!(loaded.completed["call-1"].checked_catalog.is(&digest));
        let changed = saved.to_string().replace(r#""input":{}"#, r#""input":[]"#);
        assert_ne!(changed, saved.to_string());
        let changed: ProviderToolBridge = serde_json::from_str(&changed).unwrap();
        assert!(changed.validate_recovered().is_err());
        // A call checked against another catalog is checked again.
        let other = CheckedCatalog::default();
        other.record("sha256:other");
        assert!(!other.is(&digest));
    }
}
