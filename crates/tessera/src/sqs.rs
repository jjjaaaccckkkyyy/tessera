//! The SQS fabric over one queue: send and approximate depth for the intake
//! inlet. The drain extends it with receive, heartbeat, and settle.

use aws_config::SdkConfig;
use aws_sdk_sqs::types::QueueAttributeName;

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
