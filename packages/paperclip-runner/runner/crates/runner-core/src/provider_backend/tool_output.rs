//! Private output custody is separate from provider replay. Neither a terminal
//! transcript nor a file written by a same-UID client is an archive receipt.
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

fn failure() -> DurableRunnerError {
    DurableRunnerError::invalid("tool_output_custody_write_failed")
}

/// Saved with the input before its event can leave the outbox. The event may
/// be long gone by the time a controller returns the result after recovery.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Admission {
    identity: ProviderEventIdentity,
    source_event_id: String,
    input_digest: String,
    operation_id: String,
}

impl Admission {
    pub(super) fn new(
        identity: &ProviderEventIdentity,
        sequence: u64,
        call: &PendingToolCall,
    ) -> Self {
        Self {
            identity: identity.clone(),
            source_event_id: identity.source_event_id(&provider_event_id(sequence)),
            input_digest: semantic_value_digest(&call.input)["sha256:".len()..].to_owned(),
            operation_id: call.operation_id.clone(),
        }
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

    fn record(&self, result: &ToolResult, kind: &str, disposition: &str) -> Value {
        json!({
            "schema":"trace.tool-output.v1", "runId":self.identity.run_id,
            "normalizedSessionId":self.identity.normalized_session_id,
            "runnerInstanceId":self.identity.runner_instance_id,
            "turnId":self.identity.turn_id, "itemId":self.identity.item_id,
            "sourceEventId":self.source_event_id, "sourceEventType":"semantic_tool.input",
            "callId":result.call_id, "operationId":self.operation_id,
            "inputDigest":self.input_digest, "callEpoch":self.source_event_id,
            "kind":kind, "disposition":disposition, "isError":result.is_error,
            "recordedAt":crate::provider_rate_limits::now_iso(),
        })
    }

    pub(super) fn stage(
        &self,
        root: &Path,
        result: &ToolResult,
        kind: &str,
        disposition: &str,
    ) -> Result<Staged, DurableRunnerError> {
        let bytes = serde_json::to_vec(&result.result).map_err(|_| failure())?;
        let mut record = self.record(result, kind, disposition);
        record["representation"] = json!("serde_json_result_v1");
        record["bytes"] = json!(bytes.len());
        record["sha256"] = json!(format!("{:x}", Sha256::digest(&bytes)));
        record["body"] = json!(STANDARD.encode(bytes));
        self.write(root, kind, record)
    }

    pub(super) fn marker(
        &self,
        root: &Path,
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
        let mut record = self.record(result, "original_not_returned", "replaced");
        record["representation"] = json!("js_json_stringify_v1");
        record["bytes"] = original["bytes"].clone();
        record["sha256"] = original["sha256"].clone();
        self.write(root, "original_not_returned", record)?.publish()
    }

    fn write(&self, root: &Path, kind: &str, record: Value) -> Result<Staged, DurableRunnerError> {
        let run = &self.identity.run_id;
        if !crate::stable_identity::is_stable_id(
            run,
            crate::stable_identity::DURABLE_STABLE_ID_CHARS,
        ) || run.contains(':')
        {
            return Err(failure());
        }
        let mut dir = root.to_owned();
        verify_private_directory(&dir).map_err(|_| failure())?;
        for part in ["tool-outputs-v1", run, "pending"] {
            dir = private_child(&dir, part).map_err(|_| failure())?;
        }
        // The durable input id already binds the runner and executor event.
        // Never place an arbitrary tool name or call id in the filesystem path.
        let stem = format!(
            "{:x}.{kind}",
            Sha256::digest(self.source_event_id.as_bytes())
        );
        let path = dir.join(format!("{stem}.json"));
        Staged::write(path, record)
    }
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

/// The exporter only consumes published .json files. Keep an interrupted
/// publication's synced temporary file for recovery; never report a delivery
/// to the exporter before the provider transport has accepted the reply.
pub(super) struct Staged {
    temporary: PathBuf,
    destination: PathBuf,
    record: Value,
}

impl Staged {
    fn write(destination: PathBuf, record: Value) -> Result<Self, DurableRunnerError> {
        let (temporary, mut file) =
            create_private_temporary_file(&destination).map_err(|_| failure())?;
        serde_json::to_writer(&mut file, &record).map_err(|_| failure())?;
        file.flush()
            .and_then(|_| file.sync_all())
            .and_then(|_| sync_dir(destination.parent().unwrap()))
            .map_err(|_| failure())?;
        Ok(Self {
            temporary,
            destination,
            record,
        })
    }

    pub(super) fn undelivered(mut self) -> Result<(), DurableRunnerError> {
        self.record["disposition"] = json!("undelivered");
        Self::write(self.destination, self.record)?.publish()
    }

    pub(super) fn publish(self) -> Result<(), DurableRunnerError> {
        let parent = self.destination.parent().unwrap();
        let mut path = self.destination.clone();
        loop {
            match fs::hard_link(&self.temporary, &path) {
                Ok(()) => break,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    let mut bytes = Vec::new();
                    open_private_regular_file(&path)
                        .and_then(|f| f.take(8 * 1024 * 1024).read_to_end(&mut bytes))
                        .map_err(|_| failure())?;
                    let mut existing: Value =
                        serde_json::from_slice(&bytes).map_err(|_| failure())?;
                    existing["recordedAt"] = self.record["recordedAt"].clone();
                    if existing == self.record {
                        break;
                    }
                    if path != self.destination {
                        return Err(failure());
                    }
                    let digest = self.record["sha256"].as_str().ok_or_else(failure)?;
                    path = self
                        .destination
                        .with_extension(format!("conflict-{digest}.json"));
                }
                Err(_) => return Err(failure()),
            }
        }
        sync_dir(parent).map_err(|_| failure())?;
        // Only the temporary name, after the immutable record is durable.
        fs::remove_file(self.temporary).map_err(|_| failure())?;
        Ok(())
    }
}
