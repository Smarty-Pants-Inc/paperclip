//! Private Pi output custody. The replay cache and the ordinary harness backup
//! are not the archive. No local acknowledgement authorizes a prune.
use super::{provider_event_id, ProviderEventIdentity};
use crate::durable::{
    create_private_temporary_file, open_private_regular_file, verify_private_directory,
    DurableRunnerError,
};
use crate::provider_bridge::{semantic_value_digest, PendingToolCall, ToolResult};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

#[cfg(test)]
mod cold_replay;

pub(super) const FAILURE: &str = "tool_output_custody_write_failed";
pub(super) fn enabled(provider: &str) -> bool {
    provider == "pi_rpc" && std::env::var("PAPERCLIP_TOOL_OUTPUT_CUSTODY").as_deref() == Ok("1")
}
fn failure() -> DurableRunnerError {
    DurableRunnerError::invalid(FAILURE).with_classification(FAILURE)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn private_child(parent: &Path, name: &str) -> io::Result<PathBuf> {
    let path = parent.join(name);
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(&path) {
        Ok(()) => sync_dir(parent)?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    verify_private_directory(&path).map_err(|_| io::ErrorKind::PermissionDenied)?;
    Ok(path)
}

pub(super) fn validate_root(
    state: &Path,
    cwd: &str,
    session_id: &str,
) -> Result<(), DurableRunnerError> {
    if state.ancestors().nth(3)
        != Some(
            Path::new(cwd)
                .join(".paperclip-runtime/paperclip-runner")
                .as_path(),
        )
    {
        return Err(failure());
    }
    root(state, session_id).map(|_| ())
}

/// Only the remote layout qualifies. Never derive a destination from tool text,
/// HOME, the current working directory of a shell, or a supplied spill path.
pub(super) fn root(state: &Path, session_id: &str) -> Result<PathBuf, DurableRunnerError> {
    let hash = format!("{:x}", Sha256::digest(session_id));
    let runtime = state.ancestors().nth(3).ok_or_else(failure)?;
    if !state.is_absolute()
        || !runtime.ends_with(".paperclip-runtime/paperclip-runner")
        || state != runtime.join("sessions").join(&hash).join("runner")
        || fs::canonicalize(runtime).map_err(|_| failure())? != runtime
        || fs::canonicalize(state).map_err(|_| failure())? != state
    {
        return Err(failure());
    }
    let base = private_child(runtime, "tool-outputs-v1").map_err(|_| failure())?;
    private_child(&base, &hash).map_err(|_| failure())
}

/// Saved with the input before it can leave the outbox. Reattachment can
/// change the active identity before a call expires.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Admission {
    identity: ProviderEventIdentity,
    source_event_id: String,
    input_digest: String,
    // Public API log redaction retains the digest of the entire emitted
    // semantic object, not the input alone. It is not an admission-key field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_event_sha256: Option<String>,
    operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) failed_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication: Option<Publication>,
}

/// Saved in the same provider checkpoint as completion. Bind all bytes of
/// the unresolved envelope, including the original timestamp. A later closed
/// turn is not evidence that delivery was detached when we took the cut.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Publication {
    intent_id: String,
    unresolved_sha256: String,
    detached: bool,
}

fn record_identity(record: &Value) -> std::collections::BTreeMap<&'static str, &Value> {
    [
        "runId",
        "normalizedSessionId",
        "runnerInstanceId",
        "turnId",
        "itemId",
        "sourceEventId",
        "sourceEventType",
        "callId",
        "operationId",
        "inputDigest",
        "callEpoch",
        "kind",
    ]
    .into_iter()
    .map(|key| (key, &record[key]))
    .collect()
}

impl Admission {
    pub(super) fn new(
        identity: &ProviderEventIdentity,
        sequence: u64,
        call: &PendingToolCall,
        semantic: &Value,
    ) -> Self {
        Self {
            identity: identity.clone(),
            source_event_id: identity.source_event_id(&provider_event_id(sequence)),
            input_digest: semantic_value_digest(&call.input)["sha256:".len()..].to_owned(),
            input_event_sha256: Some(semantic_value_digest(semantic)["sha256:".len()..].to_owned()),
            operation_id: call.operation_id.clone(),
            failed_command: None,
            publication: None,
        }
    }

    pub(super) fn remember(&mut self, staged: &Staged, detached: bool) {
        if let Staged::New {
            seq,
            unresolved_sha256,
            ..
        } = staged
        {
            self.publication = Some(Publication {
                intent_id: seq.clone(),
                unresolved_sha256: unresolved_sha256.clone(),
                detached,
            });
        }
    }

    pub(super) fn finish_duplicate(
        &self,
        state: &Path,
        kind: &'static str,
    ) -> Result<(), DurableRunnerError> {
        let Some(proof) = &self.publication else {
            // Pre-publication-reference checkpoints and already published records.
            return Ok(());
        };
        let disposition = if proof.detached {
            "settled_after_turn"
        } else {
            "orphan"
        };
        proof
            .reconcile(self, state, disposition)
            .map_err(|_| failure().with_tool_output(kind, disposition))
    }

    // Both provider call IDs and executor sequences can recur after a cold
    // attachment. Use the original run, not the current transport's identity.
    pub(crate) fn replay_scope(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(self.identity.run_id.as_bytes());
        digest.update(b"\0");
        digest.update(self.source_event_id.as_bytes());
        format!("sha256:{:x}", digest.finalize())
    }

    pub(super) fn held_expiry(&self, call_id: &str) -> Option<Value> {
        let command_id = self.failed_command.as_deref()?;
        Some(
            json!({"disposition":"expired_after_hold","runId":self.identity.run_id,
            "commandId":command_id,"sourceEventId":self.source_event_id,"callId":call_id,"operationId":self.operation_id}),
        )
    }

    pub(super) fn check(&self, payload: &Value) -> Result<(), DurableRunnerError> {
        if payload["sourceEventId"] != self.source_event_id
            || payload["sourceEventType"] != "semantic_tool.input"
            || payload["inputDigest"] != self.input_digest
            || payload["operationId"] != self.operation_id
            || payload["correlation"] != super::semantic_correlation(&self.identity)
        {
            return Err(DurableRunnerError::invalid(
                "tool_output_custody_admission_mismatch",
            ));
        }
        Ok(())
    }

    fn record(&self, result: &ToolResult, kind: &str) -> Value {
        json!({
            "schema":"trace.tool-output.v1", "runId":self.identity.run_id,
            "normalizedSessionId":self.identity.normalized_session_id,
            "runnerInstanceId":self.identity.runner_instance_id,
            "turnId":self.identity.turn_id, "itemId":self.identity.item_id,
            "sourceEventId":self.source_event_id, "sourceEventType":"semantic_tool.input",
            "callId":result.call_id, "operationId":self.operation_id,
            "inputDigest":self.input_digest, "callEpoch":self.source_event_id,
            "inputEventSha256":self.input_event_sha256,
            "kind":kind, "disposition":"unresolved", "isError":result.is_error,
            "recordedAt":crate::provider_rate_limits::now_iso(),
        })
    }

    pub(super) fn stage(
        &self,
        state: &Path,
        result: &ToolResult,
        kind: &str,
    ) -> Result<Staged, DurableRunnerError> {
        let bytes = serde_json::to_vec(&result.result).map_err(|_| failure())?;
        let mut record = self.record(result, kind);
        record["representation"] = json!("serde_json_result_v1");
        record["bytes"] = json!(bytes.len());
        record["sha256"] = json!(format!("{:x}", Sha256::digest(&bytes)));
        record["body"] = json!(STANDARD.encode(bytes));
        self.write(state, kind, record)
    }

    pub(super) fn marker(
        &self,
        state: &Path,
        result: &ToolResult,
        payload: &Value,
    ) -> Result<(), DurableRunnerError> {
        let Some(original) = payload.get("originalNotReturned") else {
            return Ok(());
        };
        if !result.is_error
            || result.result.pointer("/error/code")
                != Some(&json!("semantic_tool_result_too_large"))
            || original["bytes"].as_u64().is_none()
            || !original["sha256"].as_str().is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            })
        {
            return Err(DurableRunnerError::invalid(
                "tool_output_custody_marker_invalid",
            ));
        }
        let mut record = self.record(result, "original_not_returned");
        record["representation"] = json!("js_json_stringify_v1");
        record["bytes"] = original["bytes"].clone();
        record["sha256"] = original["sha256"].clone();
        self.write(state, "original_not_returned", record)?
            .publish("replaced")
    }

    fn write(&self, state: &Path, kind: &str, record: Value) -> Result<Staged, DurableRunnerError> {
        let run = &self.identity.run_id;
        if !crate::stable_identity::is_stable_id(
            run,
            crate::stable_identity::DURABLE_STABLE_ID_CHARS,
        ) || run.contains(':')
        {
            return Err(failure());
        }
        let base = root(state, &self.identity.normalized_session_id)?;
        let run_dir = private_child(&base, run).map_err(|_| failure())?;
        let pending = private_child(&run_dir, "pending");
        let identity = record_identity(&record);
        let canonical = serde_json::to_vec(&identity).map_err(|_| failure())?;
        let stem = format!("{:x}.{kind}", Sha256::digest(canonical));
        // Pick the immutable name before writing the intent. Another delivery
        // of the same call never replaces a different body or consumes its key.
        let mut name = format!("{stem}.json");
        if let Ok(dir) = &pending {
            if dir.join(&name).try_exists().map_err(|_| failure())? {
                if same_record(&dir.join(&name), &record)? {
                    return Ok(Staged::Existing);
                }
                let digest = record["sha256"].as_str().ok_or_else(failure)?;
                name = format!("{stem}.json.conflict-{digest}.json");
                if dir.join(&name).try_exists().map_err(|_| failure())? {
                    return if same_record(&dir.join(&name), &record)? {
                        Ok(Staged::Existing)
                    } else {
                        Err(failure())
                    };
                }
            }
        }
        let seq = uuid::Uuid::new_v4().to_string();
        manifest(
            &run_dir,
            json!({"intentId":seq,"state":"staging","fileName":name,"identity":identity,
            "inputEventSha256":self.input_event_sha256,
            "bodyBytes":record["bytes"],"bodySha256":record["sha256"]}),
        )?;
        let dir = pending.map_err(|_| failure())?;
        let destination = dir.join(name);
        // More calls can expire together than the state writer's temporary
        // name budget. Use a unique name for each unresolved admission.
        let unresolved = dir.join(format!(".{seq}.unresolved"));
        let mut create = fs::OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            create.mode(0o600);
        }
        let mut file = create
            .write(true)
            .create_new(true)
            .open(&unresolved)
            .map_err(|_| failure())?;
        let bytes = serde_json::to_vec(&record).map_err(|_| failure())?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .and_then(|_| sync_dir(&dir))
            .map_err(|_| failure())?;
        Ok(Staged::New {
            seq,
            unresolved,
            unresolved_sha256: format!("{:x}", Sha256::digest(&bytes)),
            destination,
            record,
        })
    }
}

fn staged_line(seq: &str, bytes: &[u8]) -> Value {
    json!({"intentId":seq,"state":"staged", "archivedJsonBytes":bytes.len(),
        "archivedJsonSha256":format!("{:x}", Sha256::digest(bytes))})
}

fn complete(
    parent: &Path,
    seq: &str,
    bytes: &[u8],
    unresolved: &Path,
) -> Result<(), DurableRunnerError> {
    manifest(
        parent.parent().ok_or_else(failure)?,
        staged_line(seq, bytes),
    )?;
    // Only this duplicate temporary name is expendable. The immutable JSON
    // and its staged line have both been synced. Never undo a provider send.
    if let Err(error) = fs::remove_file(unresolved) {
        if error.kind() != io::ErrorKind::NotFound {
            eprintln!("paperclip-runnerd: tool_output_custody_extra_staging_copy");
        }
    }
    Ok(())
}

fn private_bytes(path: &Path, limit: u64) -> Result<Vec<u8>, DurableRunnerError> {
    let meta = fs::symlink_metadata(path).map_err(|_| failure())?;
    if !meta.is_file() || meta.len() > limit {
        return Err(failure());
    }
    let mut data = Vec::new();
    let file = open_private_regular_file(path).map_err(|_| failure())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let stat = file.metadata().map_err(|_| failure())?;
        if stat.nlink() != 1 || stat.mode() & 0o7777 != 0o600 {
            return Err(failure());
        }
    }
    file.take(limit + 1)
        .read_to_end(&mut data)
        .map_err(|_| failure())?;
    if data.len() as u64 != meta.len() {
        return Err(failure());
    }
    Ok(data)
}

fn read_manifest(dir: &Path) -> Result<Vec<u8>, DurableRunnerError> {
    let bytes = private_bytes(&dir.join("manifest-runner.jsonl"), 16 << 20)?;
    if !bytes.ends_with(b"\n") {
        return Err(failure());
    }
    Ok(bytes)
}

fn valid_disposition(record: &Value) -> bool {
    matches!(
        record["disposition"].as_str(),
        Some("delivered" | "undelivered" | "settled_after_turn" | "orphan" | "replaced")
    )
}

impl Publication {
    /// Reconcile the original intent only. A crash after linking but before
    /// appending `staged` must preserve the bytes (and known disposition)
    /// already at the immutable name. Never call the provider on this path.
    fn reconcile(
        &self,
        origin: &Admission,
        state: &Path,
        disposition: &str,
    ) -> Result<(), DurableRunnerError> {
        let run = &origin.identity.run_id;
        if !crate::stable_identity::is_stable_id(
            run,
            crate::stable_identity::DURABLE_STABLE_ID_CHARS,
        ) || run.contains(':')
            || uuid::Uuid::parse_str(&self.intent_id).is_err()
        {
            return Err(failure());
        }
        let dir = root(state, &origin.identity.normalized_session_id)?.join(run);
        let pending = dir.join("pending");
        verify_private_directory(&dir).map_err(|_| failure())?;
        verify_private_directory(&pending).map_err(|_| failure())?;
        let journal = read_manifest(&dir)?;
        let mut rows = Vec::new();
        for line in journal
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
        {
            let row: Value = serde_json::from_slice(line).map_err(|_| failure())?;
            if row["intentId"] == self.intent_id {
                if rows.len() == 2 {
                    return Err(failure());
                }
                rows.push(row);
            }
        }
        let start = rows.first().ok_or_else(failure)?;
        let identity = &start["identity"];
        let name = start["fileName"].as_str().ok_or_else(failure)?;
        if start["state"] != "staging"
            || identity["runId"] != *run
            || identity["sourceEventId"] != origin.source_event_id
            || name.starts_with('.')
            || name.contains("..")
            || !name.ends_with(".json")
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return Err(failure());
        }
        let destination = pending.join(name);
        let unresolved = pending.join(format!(".{}.unresolved", self.intent_id));
        let linked = destination.try_exists().map_err(|_| failure())?;
        let bytes = private_bytes(if linked { &destination } else { &unresolved }, 8 << 20)?;
        let mut record: Value = serde_json::from_slice(&bytes).map_err(|_| failure())?;
        if !record.is_object()
            || (linked && !valid_disposition(&record))
            || (!linked && record["disposition"] != "unresolved")
            || *identity != json!(record_identity(&record))
            || start["bodyBytes"] != record["bytes"]
            || start["bodySha256"] != record["sha256"]
            || start["inputEventSha256"] != record["inputEventSha256"]
        {
            return Err(failure());
        }
        record["disposition"] = json!("unresolved");
        if format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&record).map_err(|_| failure())?)
        ) != self.unresolved_sha256
        {
            return Err(failure());
        }
        if let Some(done) = rows.get(1) {
            return if linked && *done == staged_line(&self.intent_id, &bytes) {
                Ok(())
            } else {
                Err(failure())
            };
        }
        if linked {
            sync_dir(&pending).map_err(|_| failure())?;
            return complete(&pending, &self.intent_id, &bytes, &unresolved);
        }
        Staged::New {
            seq: self.intent_id.clone(),
            unresolved,
            unresolved_sha256: self.unresolved_sha256.clone(),
            destination,
            record,
        }
        .publish(disposition)
    }
}

// Runner and Pi append to this journal independently. One append syscall per
// line, no shared read/modify/write counter, and no body in the journal.
fn manifest(dir: &Path, line: Value) -> Result<(), DurableRunnerError> {
    let mut bytes = serde_json::to_vec(&line).map_err(|_| failure())?;
    bytes.push(b'\n');
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
    }
    let mut file = options
        .create(true)
        .append(true)
        .open(dir.join("manifest-runner.jsonl"))
        .map_err(|_| failure())?;
    let meta = file.metadata().map_err(|_| failure())?;
    if !meta.is_file() {
        return Err(failure());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.mode() & 0o7777 != 0o600 || meta.nlink() != 1 {
            return Err(failure());
        }
    }
    if file.write(&bytes).map_err(|_| failure())? != bytes.len() {
        return Err(failure());
    }
    file.sync_all()
        .and_then(|_| sync_dir(dir))
        .map_err(|_| failure())
}

pub(super) enum Staged {
    Existing,
    New {
        seq: String,
        unresolved: PathBuf,
        unresolved_sha256: String,
        destination: PathBuf,
        record: Value,
    },
}

fn same_record(path: &Path, record: &Value) -> Result<bool, DurableRunnerError> {
    let bytes = private_bytes(path, 8 << 20)?;
    let mut existing: Value = serde_json::from_slice(&bytes).map_err(|_| failure())?;
    if !valid_disposition(&existing) {
        return Err(failure());
    }
    let fields = existing.as_object_mut().ok_or_else(failure)?;
    // A replay has the same original bytes even if this process saw the
    // terminal on a different side of the transport write.
    for key in ["recordedAt", "disposition"] {
        fields.insert(key.to_owned(), record[key].clone());
    }
    if existing != *record {
        return Ok(false);
    }
    // The original marker and the rejected body are published *before* the
    // provider checkpoint. After a crash the file can be visible without its
    // staged line. Match its intent and commit those very bytes, not a new
    // timestamp or an inferred delivery outcome.
    let pending = path.parent().ok_or_else(failure)?;
    let dir = pending.parent().ok_or_else(failure)?;
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(failure)?;
    let mut intent = None;
    let mut staged = false;
    let journal = read_manifest(dir)?;
    for line in journal
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
    {
        let row: Value = serde_json::from_slice(line).map_err(|_| failure())?;
        if row["state"] == "staging"
            && row["fileName"] == name
            && row["bodySha256"] == record["sha256"]
        {
            if intent.is_some()
                || row["bodyBytes"] != record["bytes"]
                || row["inputEventSha256"] != record["inputEventSha256"]
                || row["identity"] != json!(record_identity(record))
            {
                return Err(failure());
            }
            let id = row["intentId"].as_str().ok_or_else(failure)?;
            uuid::Uuid::parse_str(id).map_err(|_| failure())?;
            intent = Some(id.to_owned());
        } else if let Some(id) = intent.as_deref() {
            if row["intentId"] == id {
                if staged || row != staged_line(id, &bytes) {
                    return Err(failure());
                }
                staged = true;
            }
        }
    }
    let id = intent.ok_or_else(failure)?;
    if !staged {
        sync_dir(pending).map_err(|_| failure())?;
        manifest(dir, staged_line(&id, &bytes))?;
    }
    Ok(true)
}

impl Staged {
    pub(super) fn publish(self, disposition: &str) -> Result<(), DurableRunnerError> {
        let Self::New {
            seq,
            unresolved,
            destination,
            mut record,
            ..
        } = self
        else {
            return Ok(());
        };
        let parent = destination.parent().unwrap();
        record["disposition"] = json!(disposition);
        let (temporary, mut file) =
            create_private_temporary_file(&destination).map_err(|_| failure())?;
        let bytes = serde_json::to_vec(&record).map_err(|_| failure())?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .map_err(|_| failure())?;
        drop(file);
        fs::hard_link(&temporary, &destination)
            .and_then(|_| sync_dir(parent))
            .map_err(|_| failure())?;
        // The receiver requires one link. Retire the redundant temporary
        // name before announcing the immutable file to concurrent readers.
        fs::remove_file(temporary)
            .and_then(|_| sync_dir(parent))
            .map_err(|_| failure())?;
        complete(parent, &seq, &bytes, &unresolved)
    }
}
