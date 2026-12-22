use crate::config::ProcessorConfig;
use crate::processors::utils::StringToIntDatetime;
use crate::types::{InsertBatch, KafkaMessageMetadata};
use anyhow::Context;
use schemars::JsonSchema;
use sentry_arroyo::backends::kafka::types::KafkaPayload;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub fn process_message(
    payload: KafkaPayload,
    _metadata: KafkaMessageMetadata,
    _config: &ProcessorConfig,
) -> anyhow::Result<InsertBatch> {
    let payload_bytes = payload.payload().context("Expected payload")?;
    let msg: LlmProxyCost = serde_json::from_slice(payload_bytes)?;

    InsertBatch::from_rows([msg], None)
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
struct LlmProxyCost {
    #[serde(default)]
    timestamp: StringToIntDatetime,
    #[serde(default)]
    org_id: u64,
    #[serde(default)]
    project_id: u64,
    #[serde(default)]
    feature: String,
    #[serde(default)]
    model: String,
    #[serde(default)]
    region: String,
    #[serde(default)]
    call_type: String,
    #[serde(default)]
    prompt_tokens: u32,
    #[serde(default)]
    completion_tokens: u32,
    #[serde(default)]
    cache_read_tokens: u32,
    #[serde(default)]
    cache_write_tokens: u32,
    #[serde(default)]
    total_cost_usd: f64,
    #[serde(default)]
    input_cost_usd: f64,
    #[serde(default)]
    output_cost_usd: f64,
    #[serde(default)]
    cache_read_cost_usd: f64,
    #[serde(default)]
    cache_write_cost_usd: f64,
    #[serde(default)]
    litellm_cost_usd: f64,
    #[serde(default)]
    is_long_context: u8,
    #[serde(default)]
    is_regional: u8,
    #[serde(default)]
    response_time_ms: f64,
    #[serde(default)]
    litellm_call_id: String,
    #[serde(default)]
    attribution_id: Uuid,
    #[serde(default)]
    run_group_id: Uuid,
    #[serde(default)]
    run_id: Uuid,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use rstest::rstest;
    use serde_json::{json, Value};
    use std::time::SystemTime;

    #[test]
    fn test_llm_proxy_cost() {
        let data = r#"{
            "timestamp": "2026-06-30T22:15:30.123456Z",
            "org_id": 1,
            "project_id": 42,
            "feature": "autofix",
            "model": "claude-sonnet-4-6",
            "region": "us-east5",
            "call_type": "chat.completion",
            "prompt_tokens": 15000,
            "completion_tokens": 2500,
            "cache_read_tokens": 8000,
            "cache_write_tokens": 3000,
            "total_cost_usd": 0.0385,
            "input_cost_usd": 0.015,
            "output_cost_usd": 0.0125,
            "cache_read_cost_usd": 0.004,
            "cache_write_cost_usd": 0.003,
            "litellm_cost_usd": 0.035,
            "is_long_context": 0,
            "is_regional": 1,
            "response_time_ms": 4523.7,
            "litellm_call_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890"
        }"#;
        let payload = KafkaPayload::new(None, None, Some(data.as_bytes().to_vec()));
        let meta = KafkaMessageMetadata {
            partition: 0,
            offset: 1,
            timestamp: DateTime::from(SystemTime::now()),
        };
        process_message(payload, meta, &ProcessorConfig::default())
            .expect("The message should be processed");
    }

    fn process(data: &Value) -> anyhow::Result<Value> {
        let payload = KafkaPayload::new(None, None, Some(serde_json::to_vec(data).unwrap()));
        let meta = KafkaMessageMetadata {
            partition: 0,
            offset: 1,
            timestamp: DateTime::from(SystemTime::now()),
        };
        let batch = process_message(payload, meta, &ProcessorConfig::default())?;
        assert_eq!(batch.rows.num_rows, 1);
        Ok(serde_json::from_slice(&batch.rows.encoded_rows).unwrap())
    }

    fn cost_event() -> Value {
        json!({
            "timestamp": "2026-06-30T22:15:30.123456Z",
            "org_id": 1,
            "project_id": 42,
            "feature": "autofix",
            "model": "claude-sonnet-4-6",
            "prompt_tokens": 15000,
            "completion_tokens": 2500,
            "total_cost_usd": 0.0385,
        })
    }

    const ATTRIBUTION_ID: &str = "da701d36-cf95-5ba4-81e8-acf40db79863";
    const RUN_GROUP_ID: &str = "019f1d8c-ce78-7bb9-a747-edca71a82b29";
    const RUN_ID: &str = "019f1d8c-de18-73b1-87a1-685c6e1af602";

    #[rstest]
    fn test_ids_default_independently(
        #[values(None, Some(ATTRIBUTION_ID))] attribution_id: Option<&str>,
        #[values(None, Some(RUN_GROUP_ID))] run_group_id: Option<&str>,
        #[values(None, Some(RUN_ID))] run_id: Option<&str>,
    ) {
        let mut event = cost_event();
        for (key, id) in [
            ("attribution_id", attribution_id),
            ("run_group_id", run_group_id),
            ("run_id", run_id),
        ] {
            if let Some(id) = id {
                event[key] = json!(id);
            }
        }

        let row = process(&event).unwrap();
        let nil = Uuid::nil().to_string();
        assert_eq!(row["attribution_id"], attribution_id.unwrap_or(&nil));
        assert_eq!(row["run_group_id"], run_group_id.unwrap_or(&nil));
        assert_eq!(row["run_id"], run_id.unwrap_or(&nil));
        assert_eq!(row["prompt_tokens"], event["prompt_tokens"]);
        assert_eq!(row["completion_tokens"], event["completion_tokens"]);
        assert_eq!(row["total_cost_usd"], event["total_cost_usd"]);
    }

    #[test]
    fn test_explicit_nil_and_matching_run_ids() {
        let mut event = cost_event();
        event["attribution_id"] = json!(Uuid::nil());
        event["run_group_id"] = json!(RUN_ID);
        event["run_id"] = json!(RUN_ID);

        let row = process(&event).unwrap();
        assert_eq!(row["attribution_id"], json!(Uuid::nil()));
        assert_eq!(row["run_group_id"], RUN_ID);
        assert_eq!(row["run_id"], RUN_ID);
    }

    #[rstest]
    fn test_normalizes_uuid_formats(
        #[values("attribution_id", "run_group_id", "run_id")] key: &str,
    ) {
        for id in [
            "Da701d36-cf95-5BA4-81e8-acf40db79863",
            "Da701d36cf955BA481e8acf40db79863",
        ] {
            let mut event = cost_event();
            event[key] = json!(id);
            assert_eq!(process(&event).unwrap()[key], ATTRIBUTION_ID);
        }
    }

    #[rstest]
    fn test_rejects_invalid_ids(#[values("attribution_id", "run_group_id", "run_id")] key: &str) {
        for invalid in [
            Value::Null,
            json!(42),
            json!(""),
            json!("da701d36-cf95-5ba4-81e8-acf40db7986z"),
            json!("da701d36cf955ba481e8acf40db7986z"),
            json!("da701d36cf95-5ba4-81e8-acf40db79863"),
        ] {
            let mut event = cost_event();
            event[key] = invalid;
            assert!(process(&event).is_err(), "accepted {key}={}", event[key]);
        }
    }

    #[test]
    fn schema() {
        use crate::processors::tests::run_schema_type_test;
        run_schema_type_test::<LlmProxyCost>("snuba-llm-proxy-cost", None);
    }
}
