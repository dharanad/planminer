use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanRecord {
    pub stage_id: String,
    pub tid: String,
    pub query_id: String,
    pub app_id: String,
    pub plan: serde_json::Value,
}

/// app_id → stage_id → (sha256_hash → PlanRecord)
pub type AppCollection = HashMap<String, HashMap<String, IndexMap<String, PlanRecord>>>;
