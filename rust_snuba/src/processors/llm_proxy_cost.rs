use crate::config::ProcessorConfig;
use crate::processors::utils::StringToIntDatetime;
use crate::types::{InsertBatch, KafkaMessageMetadata};
use anyhow::Context;
use schemars::JsonSchema;
use sentry_arroyo::backends::kafka::types::KafkaPayload;
use serde::{de, Deserialize, Deserializer, Serialize};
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
    #[serde(default, deserialize_with = "deserialize_hyphenated_uuid")]
    attribution_id: Uuid,
    #[serde(default, deserialize_with = "deserialize_hyphenated_uuid")]
    run_group_id: Uuid,
    #[serde(default, deserialize_with = "deserialize_hyphenated_uuid")]
    run_id: Uuid,
}

fn deserialize_hyphenated_uuid<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Uuid, D::Error> {
    let value = String::deserialize(deserializer)?;
    // Uuid also accepts compact, braced and URN forms outside the Kafka schema.
    if value.len() != uuid::fmt::Hyphenated::LENGTH {
        return Err(de::Error::custom("expected a hyphenated UUID"));
    }
    Uuid::parse_str(&value).map_err(de::Error::custom)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use serde_json::{json, Value};
    use std::time::SystemTime;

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

    #[test]
    fn test_llm_proxy_cost() {
        let mut data = json!({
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
        });
        let run_id = "019f1d8c-de18-73b1-87a1-685c6e1af602";
        let ids = [
            ("attribution_id", "Da701d36-cf95-5BA4-81e8-acf40db79863"),
            ("run_group_id", "019f1d8c-ce78-7bb9-a747-edca71a82b29"),
            ("run_id", run_id),
        ];
        let legacy = process(&data).unwrap();
        for mask in 0..(1 << ids.len()) {
            let mut message = data.clone();
            let mut expected = legacy.clone();
            for (bit, (key, id)) in ids.into_iter().enumerate() {
                if mask & (1 << bit) != 0 {
                    message[key] = json!(id);
                    expected[key] = json!(id.to_ascii_lowercase());
                } else {
                    expected[key] = json!(Uuid::nil());
                }
            }
            assert_eq!(process(&message).unwrap(), expected, "ID mask {mask:03b}");
        }

        data["attribution_id"] = json!(Uuid::nil());
        data["run_group_id"] = json!(run_id);
        data["run_id"] = json!(run_id);
        let standalone = process(&data).unwrap();
        assert_eq!(standalone["attribution_id"], json!(Uuid::nil()));
        assert_eq!(standalone["run_group_id"], run_id);
        assert_eq!(standalone["run_id"], run_id);

        for (key, id) in ids {
            for invalid in [
                Value::Null,
                json!(42),
                json!(""),
                json!("da701d36-cf95-5ba4-81e8-acf40db7986z"),
                json!(id.replace('-', "")),
                json!(format!("{{{id}}}")),
                json!(format!("urn:uuid:{id}")),
            ] {
                let mut message = data.clone();
                message[key] = invalid.clone();
                assert!(process(&message).is_err(), "accepted {key}={invalid}");
            }
        }
    }

    #[test]
    fn schema() {
        use crate::processors::tests::run_schema_type_test;
        run_schema_type_test::<LlmProxyCost>("snuba-llm-proxy-cost", None);
    }
}
