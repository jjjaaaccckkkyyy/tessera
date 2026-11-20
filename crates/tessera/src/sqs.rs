//! The SQS fabric over one queue: send and approximate depth for the intake
//! inlet; receive-one, visibility changes, and delete for the drain.

use std::collections::HashMap;
use std::future::Future;

use aws_config::SdkConfig;
use aws_sdk_sqs::error::{DisplayErrorContext, ProvideErrorMetadata as _, SdkError};
use aws_sdk_sqs::types::{MessageSystemAttributeName, QueueAttributeName};

use crate::drain::{VisibilityError, VisibilityExtender};

#[derive(Clone, Debug)]
pub struct SqsFabric {
    client: aws_sdk_sqs::Client,
    queue_url: String,
}

impl SqsFabric {
    pub fn new(sdk: &SdkConfig, queue_url: &str) -> Self {
        Self {
            client: aws_sdk_sqs::Client::new(sdk),
            queue_url: queue_url.to_owned(),
        }
    }

    pub fn client(&self) -> &aws_sdk_sqs::Client {
        &self.client
    }

    pub fn queue_url(&self) -> &str {
        &self.queue_url
    }

    /// Returns the SQS message id.
    pub async fn send(&self, body: &str) -> anyhow::Result<String> {
        let out = self
            .client
            .send_message()
            .queue_url(&self.queue_url)
            .message_body(body)
            .send()
            .await?;
        Ok(out.message_id.unwrap_or_default())
    }

    /// One long-poll receive of at most one message, with the delivery count
    /// and server send time the drain's cap and stale checks need.
    pub async fn receive(
        &self,
        wait_seconds: i32,
        visibility_seconds: i32,
    ) -> anyhow::Result<Option<Received>> {
        let out = self
            .client
            .receive_message()
            .queue_url(&self.queue_url)
            .max_number_of_messages(1)
            .wait_time_seconds(wait_seconds)
            .visibility_timeout(visibility_seconds)
            .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
            .message_system_attribute_names(MessageSystemAttributeName::SentTimestamp)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{}", DisplayErrorContext(&e)))?;
        let Some(message) = out.messages.unwrap_or_default().into_iter().next() else {
            return Ok(None);
        };
        let (receive_count, sent_timestamp_ms) =
            parse_receive_attributes(message.attributes.as_ref());
        let (Some(body), Some(receipt_handle)) = (message.body, message.receipt_handle) else {
            return Ok(None);
        };
        Ok(Some(Received {
            body,
            receipt_handle,
            receive_count,
            sent_timestamp_ms,
        }))
    }

    /// Re-sets the message's invisibility to `seconds` from now; 0 releases it.
    pub async fn change_visibility(
        &self,
        receipt_handle: &str,
        seconds: i32,
    ) -> Result<(), VisibilityError> {
        match self
            .client
            .change_message_visibility()
            .queue_url(&self.queue_url)
            .receipt_handle(receipt_handle)
            .visibility_timeout(seconds)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(error) => {
                let status = error.raw_response().map(|r| r.status().as_u16());
                let throttled = error.code().is_some_and(|code| code.contains("Throttl"));
                let sender_fault = matches!(error, SdkError::ServiceError(_))
                    && status.is_some_and(|s| (400..500).contains(&s))
                    && !throttled;
                Err(VisibilityError {
                    sender_fault,
                    message: DisplayErrorContext(&error).to_string(),
                })
            }
        }
    }

    pub async fn delete(&self, receipt_handle: &str) -> anyhow::Result<()> {
        self.client
            .delete_message()
            .queue_url(&self.queue_url)
            .receipt_handle(receipt_handle)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{}", DisplayErrorContext(&e)))?;
        Ok(())
    }

    /// Visible + in flight + delayed. Approximate, so the backlog ceiling is
    /// loose: a few concurrent pushes can pass it.
    pub async fn depth(&self) -> anyhow::Result<u64> {
        let names = [
            QueueAttributeName::ApproximateNumberOfMessages,
            QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
            QueueAttributeName::ApproximateNumberOfMessagesDelayed,
        ];
        let mut request = self
            .client
            .get_queue_attributes()
            .queue_url(&self.queue_url);
        for name in &names {
            request = request.attribute_names(name.clone());
        }
        let attributes = request.send().await?.attributes.unwrap_or_default();
        let mut depth = 0u64;
        for name in &names {
            let raw = attributes.get(name).map(String::as_str).unwrap_or("0");
            depth += raw
                .parse::<u64>()
                .map_err(|_| anyhow::anyhow!("queue attribute {name} is not a count: {raw}"))?;
        }
        Ok(depth)
    }
}

impl VisibilityExtender for SqsFabric {
    fn extend(
        &self,
        receipt: &str,
        seconds: i32,
    ) -> impl Future<Output = Result<(), VisibilityError>> + Send {
        self.change_visibility(receipt, seconds)
    }
}

/// One received message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Received {
    pub body: String,
    pub receipt_handle: String,
    /// `ApproximateReceiveCount`: 1 on the first delivery.
    pub receive_count: Option<u32>,
    /// `SentTimestamp`, epoch milliseconds, minted by SQS.
    pub sent_timestamp_ms: Option<i64>,
}

/// The receive count (>= 1) and the send time (> 0), each absent when the
/// queue omitted it or sent something unparseable.
pub fn parse_receive_attributes(
    attributes: Option<&HashMap<MessageSystemAttributeName, String>>,
) -> (Option<u32>, Option<i64>) {
    let Some(attributes) = attributes else {
        return (None, None);
    };
    let count = attributes
        .get(&MessageSystemAttributeName::ApproximateReceiveCount)
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|n| *n >= 1);
    let sent = attributes
        .get(&MessageSystemAttributeName::SentTimestamp)
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|ms| *ms > 0);
    (count, sent)
}
