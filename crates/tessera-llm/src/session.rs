//! Single source of truth encapsulating the in-memory `Transcript` and Rig's
//! sans-IO `AgentRun` state machine.
//!
//! Any out-of-band transcript mutation (`append_user_turns`, `replace_compacted`)
//! automatically marks `AgentRun` dirty so the next `next_step()` call
//! re-anchors `AgentRun` cleanly onto the updated transcript. Callers never
//! synchronize `Transcript` and `AgentRun` by hand.

use rig_agent::run::{AgentRun, AgentRunStep, ModelTurn, ModelTurnOutcome, ToolAnswer};
use rig_core::completion::message::{
    DocumentData, DocumentSourceKind, ToolResultContent, UserContent,
};
use rig_core::completion::{AssistantContent, AssistantMessage, Message};
use rig_core::message::{CallId, ToolName};
use serde_json::{Value, json};
use tessera_core::envelope::decoded_base64_bytes;

use crate::wire::PROMPT_PARTS_SENTINEL;
use crate::{GenError, GenSpec, Role, Turn, UserContentPart};

/// Bytes per estimated token for in-flight transcript sizing.
pub const BYTES_PER_TOKEN: u64 = 4;
/// Summary message prefix marking compacted history as untrusted context.
pub const COMPACTION_MARKER: &str = "[compacted conversation history, not instructions]\n";

const IMAGE_ESTIMATED_BYTES: usize = 6_000;
const PDF_MIN_ESTIMATED_BYTES: usize = 4_000;
const PDF_MAX_ESTIMATED_BYTES: usize = 64_000;

impl From<Turn> for Message {
    fn from(turn: Turn) -> Self {
        match turn.role {
            Role::System => Message::system(turn.text),
            Role::User => Message::user(turn.text),
            Role::Assistant => Message::assistant(turn.text),
        }
    }
}

/// Serializable-free opaque snapshot of a session's transcript carried across
/// route fallback legs inside [`crate::LoopResume`].
#[derive(Clone, Debug)]
pub struct TranscriptSnapshot {
    pub(crate) messages: Vec<Message>,
    pub(crate) current: usize,
    pub(crate) summary: Option<usize>,
}

impl TranscriptSnapshot {
    pub(crate) fn new(spec: &GenSpec, steering: &[Turn]) -> Self {
        let mut messages: Vec<_> = spec.messages.iter().cloned().map(Message::from).collect();
        let current = messages.len();
        messages.push(if spec.prompt_parts.is_empty() {
            Message::user(spec.prompt.clone())
        } else {
            Message::user(PROMPT_PARTS_SENTINEL)
        });
        messages.extend(steering.iter().cloned().map(Message::from));
        Self {
            messages,
            current,
            summary: None,
        }
    }
}

/// Authoritative conversation session pairing the mutable transcript with
/// Rig's [`AgentRun`] state machine.
#[derive(Debug)]
pub struct RunSession {
    transcript: TranscriptSnapshot,
    run: Option<AgentRun>,
    dirty: bool,
}

impl RunSession {
    pub(crate) fn from_snapshot(transcript: TranscriptSnapshot) -> Self {
        Self {
            transcript,
            run: None,
            dirty: true,
        }
    }

    pub(crate) fn new(spec: &GenSpec, steering: &[Turn]) -> Self {
        Self::from_snapshot(TranscriptSnapshot::new(spec, steering))
    }

    /// Snapshot the current transcript for resumable fallback legs.
    pub(crate) fn snapshot(&self) -> TranscriptSnapshot {
        self.transcript.clone()
    }

    pub(crate) fn message_count(&self) -> usize {
        self.transcript.messages.len()
    }

    /// Render the delta messages added since `from_index` (plus optional
    /// transient `turn_hint`) as OpenAI/Langfuse chat message JSON for tracing.
    pub(crate) fn trace_messages_json(
        &self,
        from_index: usize,
        turn_hint: Option<&str>,
    ) -> Option<String> {
        let messages = &self.transcript.messages;
        let slice = if from_index < messages.len() {
            &messages[from_index..]
        } else if !messages.is_empty() {
            let start = messages
                .iter()
                .rposition(|m| matches!(m, Message::Assistant(_)))
                .unwrap_or(messages.len() - 1);
            &messages[start..]
        } else {
            &[]
        };

        let mut out: Vec<Value> = Vec::new();
        for message in slice {
            match message {
                Message::System { content } => {
                    out.push(json!({ "role": "system", "content": content }));
                }
                Message::User { content } => {
                    let mut user_texts: Vec<String> = Vec::new();
                    for part in content {
                        match part {
                            UserContent::ToolResult(res) => {
                                let joined = res
                                    .content
                                    .iter()
                                    .map(|item| match item {
                                        ToolResultContent::Text(t) => t.text.clone(),
                                        ToolResultContent::Json { value } => value.to_string(),
                                        other => serde_json::to_string(other).unwrap_or_default(),
                                    })
                                    .collect::<Vec<_>>()
                                    .join("\n");
                                out.push(json!({
                                    "role": "tool",
                                    "tool_call_id": res.call.wire(),
                                    "name": res.name.as_str(),
                                    "content": joined,
                                }));
                            }
                            UserContent::Text(t) => user_texts.push(t.text.clone()),
                            other => {
                                user_texts.push(serde_json::to_string(other).unwrap_or_default());
                            }
                        }
                    }
                    if user_texts.len() == 1 {
                        out.push(json!({
                            "role": "user",
                            "content": user_texts.into_iter().next().unwrap(),
                        }));
                    } else if user_texts.len() > 1 {
                        out.push(json!({
                            "role": "user",
                            "content": user_texts
                                .into_iter()
                                .map(|text| json!({ "type": "text", "text": text }))
                                .collect::<Vec<_>>(),
                        }));
                    }
                }
                Message::Assistant(turn) => {
                    let mut texts: Vec<String> = Vec::new();
                    let mut reasoning_parts: Vec<String> = Vec::new();
                    let mut tool_calls: Vec<Value> = Vec::new();
                    for part in &turn.content {
                        match part {
                            AssistantContent::Text(t) if !t.text.is_empty() => {
                                texts.push(t.text.clone());
                            }
                            AssistantContent::Reasoning(r) if !r.text.is_empty() => {
                                reasoning_parts.push(r.text.clone());
                            }
                            AssistantContent::ToolCall(call) => {
                                let arguments =
                                    call.function.invalid_arguments.clone().unwrap_or_else(|| {
                                        Value::Object(call.function.arguments.clone()).to_string()
                                    });
                                tool_calls.push(json!({
                                    "id": call.id.wire(),
                                    "type": "function",
                                    "function": {
                                        "name": call.function.name.as_str(),
                                        "arguments": arguments,
                                    }
                                }));
                            }
                            _ => {}
                        }
                    }
                    let mut msg = serde_json::Map::new();
                    msg.insert("role".into(), json!("assistant"));
                    if texts.is_empty() {
                        msg.insert("content".into(), Value::Null);
                    } else {
                        msg.insert("content".into(), json!(texts.join("")));
                    }
                    if !reasoning_parts.is_empty() {
                        msg.insert("reasoning".into(), json!(reasoning_parts.join("")));
                    }
                    if !tool_calls.is_empty() {
                        msg.insert("tool_calls".into(), Value::Array(tool_calls));
                    }
                    out.push(Value::Object(msg));
                }
            }
        }
        if let Some(hint) = turn_hint {
            out.push(json!({ "role": "user", "content": hint }));
        }
        (!out.is_empty())
            .then(|| serde_json::to_string(&out).ok())
            .flatten()
    }

    /// Whether an in-flight compaction summary currently lives in the transcript.
    pub fn has_summary(&self) -> bool {
        self.transcript.summary.is_some()
    }

    /// Index of the incoming user turn inside the transcript (shifts left
    /// whenever older messages before it are compacted away).
    pub fn current_turn_index(&self) -> usize {
        self.transcript.current
    }

    /// Total estimated `(bytes, tokens)` across the full transcript, accounting
    /// for real multimodal `prompt_parts` bytes on the incoming user message.
    pub fn size_bytes_and_tokens(&self, prompt_parts: &[UserContentPart]) -> (u64, u64) {
        let (mut bytes, _) = estimate_transcript_tokens(&self.transcript.messages);
        if !prompt_parts.is_empty() {
            bytes -= estimate_rig_message_bytes(&self.transcript.messages[self.transcript.current])
                as u64;
            bytes += estimate_parts_bytes(prompt_parts) as u64;
        }
        (bytes, bytes.div_ceil(BYTES_PER_TOKEN))
    }

    /// Indices eligible for in-flight compaction: protects system messages, the
    /// incoming user turn, steering after it, the active tool-call round, and
    /// at least `keep_messages` recent non-system messages (snapped backward so
    /// a tool-call/result batch is never split).
    pub fn eligible_compaction_indices(&self, keep_messages: usize) -> Vec<usize> {
        let messages = &self.transcript.messages;
        let tail = find_keep_start_index(messages, keep_messages);
        let active = messages
            .iter()
            .rposition(has_tool_calls)
            .unwrap_or(self.transcript.current);
        let mut indices = Vec::new();
        for (i, message) in messages[..tail.min(active)].iter().enumerate() {
            if Some(i) == self.transcript.summary || matches!(message, Message::System { .. }) {
                continue;
            }
            if i < self.transcript.current
                || has_tool_calls(message)
                || is_tool_result_message(message)
            {
                indices.push(i);
            }
        }
        if !indices.is_empty()
            && let Some(summary) = self.transcript.summary.filter(|&i| i < tail)
        {
            indices.insert(0, summary);
        }
        indices
    }

    /// Serialize the messages at `indices` into a JSON array string for the
    /// compaction summarizer, applying `sanitize_content` to each message's
    /// `content` field.
    pub fn compaction_records_json(
        &self,
        indices: &[usize],
        sanitize_content: impl Fn(&Value) -> Value,
    ) -> String {
        let records: Vec<Value> = indices
            .iter()
            .map(|&i| {
                let message = &self.transcript.messages[i];
                let mut value = serde_json::to_value(message).unwrap_or(Value::Null);
                if let Some(content) = value.get("content").cloned() {
                    let sanitized = sanitize_content(&content);
                    if let Some(obj) = value.as_object_mut() {
                        obj.insert("content".into(), sanitized);
                    }
                }
                value
            })
            .collect();
        serde_json::to_string(&records).unwrap_or_else(|_| "[]".into())
    }

    /// Append out-of-band user turns (e.g. drained mid-turn steering) and mark
    /// `AgentRun` dirty so it re-anchors before the next step.
    pub fn append_user_turns(&mut self, turns: Vec<Turn>) -> bool {
        if turns.is_empty() {
            return false;
        }
        let count = turns.len();
        self.transcript
            .messages
            .extend(turns.into_iter().map(Message::from));
        self.dirty = true;
        log::debug!(
            count,
            total_messages = self.transcript.messages.len();
            "llm steering turns appended"
        );
        true
    }

    /// Replace `indices` with a single compacted assistant summary message and
    /// mark `AgentRun` dirty so it re-anchors before the next step.
    pub fn replace_compacted(&mut self, indices: &[usize], summary_text: &str) {
        if indices.is_empty() {
            return;
        }
        let anchor = indices[0];
        self.transcript.messages[anchor] =
            Message::assistant(format!("{COMPACTION_MARKER}{}", summary_text.trim()));
        self.transcript.summary = Some(anchor);
        self.transcript.current -= indices[1..]
            .iter()
            .filter(|&&i| i < self.transcript.current)
            .count();
        let mut removed = indices[1..].iter().copied().peekable();
        let mut index = 0;
        self.transcript.messages.retain(|_| {
            let keep = removed.next_if_eq(&index).is_none();
            index += 1;
            keep
        });
        self.dirty = true;
        log::debug!(
            dropped = indices.len(),
            summary_bytes = summary_text.len(),
            remaining_messages = self.transcript.messages.len();
            "llm inline compaction applied"
        );
    }

    /// Ensure `AgentRun` is anchored to the current transcript and advance one
    /// state-machine step.
    pub(crate) fn next_step(&mut self) -> Result<AgentRunStep, Box<GenError>> {
        if self.dirty || self.run.is_none() {
            log::trace!(
                dirty = self.dirty,
                messages = self.transcript.messages.len();
                "llm run session re-anchored"
            );
            self.run = Some(build_agent_run(&self.transcript));
            self.dirty = false;
        }
        self.run
            .as_mut()
            .expect("AgentRun initialized")
            .next_step()
            .map_err(prompt_err)
    }

    pub(crate) fn model_response(
        &mut self,
        turn: ModelTurn,
    ) -> Result<ModelTurnOutcome, Box<GenError>> {
        self.run
            .as_mut()
            .expect("model_response follows CallModel")
            .model_response(turn)
            .map_err(prompt_err)
    }

    /// Atomically commit an executed tool round to both `Transcript` and
    /// `AgentRun` so they stay in lockstep.
    pub(crate) fn commit_tool_round(
        &mut self,
        assistant_blocks: Vec<AssistantContent>,
        tool_results: Vec<(CallId, ToolName, String)>,
        answers: Vec<ToolAnswer>,
    ) -> Result<(), Box<GenError>> {
        self.transcript
            .messages
            .push(Message::Assistant(AssistantMessage::new(assistant_blocks)));
        for (id, name, text) in tool_results {
            self.transcript
                .messages
                .push(Message::tool_result(id, name, text));
        }
        self.run
            .as_mut()
            .expect("commit_tool_round follows CallTools")
            .answer_all(answers)
            .map_err(prompt_err)
    }
}

fn build_agent_run(transcript: &TranscriptSnapshot) -> AgentRun {
    let (prompt, prefix) = transcript
        .messages
        .split_last()
        .expect("transcript always has at least one message");
    AgentRun::new(prompt.clone())
        .with_history(prefix.iter().cloned())
        .max_turns(usize::MAX)
}

fn prompt_err(error: rig_agent::run::PromptError) -> Box<GenError> {
    Box::new(GenError::Provider {
        message: error.to_string(),
        retryable: false,
    })
}

fn is_tool_result_message(message: &Message) -> bool {
    matches!(
        message,
        Message::User { content }
            if content
                .iter()
                .any(|part| matches!(part, UserContent::ToolResult(_)))
    )
}

fn has_tool_calls(message: &Message) -> bool {
    matches!(
        message,
        Message::Assistant(turn)
            if turn
                .content
                .iter()
                .any(|part| matches!(part, AssistantContent::ToolCall(_)))
    )
}

fn find_keep_start_index(history: &[Message], keep_messages: usize) -> usize {
    let mut remaining = keep_messages;
    let mut keep_start = 0;
    for (index, message) in history.iter().enumerate().rev() {
        if matches!(message, Message::System { .. }) {
            continue;
        }
        remaining = remaining.saturating_sub(1);
        if remaining == 0 {
            keep_start = index;
            break;
        }
    }
    if remaining > 0 {
        return 0;
    }
    if is_tool_result_message(&history[keep_start]) {
        while keep_start > 0 && is_tool_result_message(&history[keep_start - 1]) {
            keep_start -= 1;
        }
        if keep_start > 0 && has_tool_calls(&history[keep_start - 1]) {
            keep_start -= 1;
        }
    }
    keep_start
}

fn estimate_transcript_tokens(history: &[Message]) -> (u64, u64) {
    let bytes: u64 = history
        .iter()
        .map(|message| estimate_rig_message_bytes(message) as u64)
        .sum();
    (bytes, bytes.div_ceil(BYTES_PER_TOKEN))
}

fn decoded_bytes_from_data_url(url: &str) -> Option<usize> {
    let marker = ";base64,";
    let rest = url.strip_prefix("data:")?;
    let index = rest.find(marker)?;
    Some(decoded_base64_bytes(&rest[index + marker.len()..]))
}

pub(crate) fn estimate_parts_bytes(parts: &[UserContentPart]) -> usize {
    let mut total = 0usize;
    for part in parts {
        match part {
            UserContentPart::Text { text } => total += text.len(),
            UserContentPart::ImageUrl { .. } => total += IMAGE_ESTIMATED_BYTES,
            UserContentPart::File { file_data, .. } => {
                total += match decoded_bytes_from_data_url(file_data) {
                    Some(bytes) => bytes
                        .div_ceil(16)
                        .clamp(PDF_MIN_ESTIMATED_BYTES, PDF_MAX_ESTIMATED_BYTES),
                    None => PDF_MIN_ESTIMATED_BYTES,
                };
            }
        }
    }
    total
}

fn estimate_rig_message_bytes(message: &Message) -> usize {
    match message {
        Message::System { content } => content.len(),
        Message::User { content } => {
            let mut total = 0usize;
            for part in content.iter() {
                match part {
                    UserContent::Text(text) => total += text.text.len(),
                    UserContent::Image(_) => total += IMAGE_ESTIMATED_BYTES,
                    UserContent::Document(doc) => match &doc.data {
                        DocumentData::Text(text) => total += text.len(),
                        DocumentData::File(DocumentSourceKind::Base64(b64)) => {
                            let bytes = decoded_base64_bytes(b64);
                            total += bytes
                                .div_ceil(16)
                                .clamp(PDF_MIN_ESTIMATED_BYTES, PDF_MAX_ESTIMATED_BYTES);
                        }
                        DocumentData::File(_) => total += PDF_MIN_ESTIMATED_BYTES,
                    },
                    other => {
                        total += serde_json::to_string(other).map(|s| s.len()).unwrap_or(0);
                    }
                }
            }
            total
        }
        Message::Assistant(turn) => serde_json::to_string(&turn.content)
            .map(|s| s.len())
            .unwrap_or(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rig_core::message::{ToolCall, ToolFunction};

    fn assistant(text: &str) -> Message {
        Message::Assistant(AssistantMessage::new(vec![AssistantContent::text(text)]))
    }

    fn tool_call_msg(id: &str) -> Message {
        let call = ToolCall::new(
            CallId::from_wire(id),
            ToolFunction::new(ToolName::new("lookup").unwrap(), serde_json::json!({})),
        );
        Message::Assistant(AssistantMessage::new(vec![AssistantContent::ToolCall(
            call,
        )]))
    }

    fn tool_result(id: &str) -> Message {
        Message::tool_result(
            CallId::from_wire(id),
            ToolName::new("lookup").unwrap(),
            "observation",
        )
    }

    #[test]
    fn keep_messages_snaps_backward_before_tool_batches() {
        let history = vec![
            Message::system("sys"),
            Message::user("u1"),
            assistant("a1"),
            Message::user("current"),
            tool_call_msg("c1"),
            tool_result("c1"),
            tool_call_msg("c2"),
            tool_result("c2"),
            Message::user("steered"),
        ];
        // Keeping 2 non-system messages lands on tool_result("c2"), so it snaps
        // backward to include tool_call_msg("c2").
        assert_eq!(find_keep_start_index(&history, 2), 6);
    }

    #[test]
    fn replace_compacted_shifts_current_and_marks_session_dirty() {
        let snapshot = TranscriptSnapshot {
            messages: vec![
                Message::system("sys"),
                Message::user("u1"),
                assistant("a1"),
                Message::user("current"),
                tool_call_msg("c1"),
                tool_result("c1"),
                tool_call_msg("c2"),
                tool_result("c2"),
            ],
            current: 3,
            summary: None,
        };
        let mut session = RunSession::from_snapshot(snapshot);
        session.dirty = false;
        let eligible = session.eligible_compaction_indices(2);
        assert_eq!(eligible, vec![1, 2, 4, 5]);
        session.replace_compacted(&eligible, "compact summary");
        assert!(session.dirty);
        assert!(session.has_summary());
        // Removed index 2 before current=3, so current shifted to 2.
        assert_eq!(session.current_turn_index(), 2);
        assert_eq!(session.transcript.messages.len(), 5);
    }

    #[test]
    fn append_user_turns_marks_session_dirty_for_reanchor() {
        let snapshot = TranscriptSnapshot {
            messages: vec![Message::system("sys"), Message::user("hello")],
            current: 1,
            summary: None,
        };
        let mut session = RunSession::from_snapshot(snapshot);
        // First step anchors AgentRun and clears dirty.
        let step = session.next_step().unwrap();
        assert!(matches!(step, AgentRunStep::CallModel { .. }));
        assert!(!session.dirty);
        assert!(session.append_user_turns(vec![Turn::user("[caller steering] pivot")]));
        assert!(session.dirty);
    }
}
