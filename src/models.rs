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

/// stage_id → (sha256_hash → PlanRecord)
pub type StageCollection = HashMap<String, IndexMap<String, PlanRecord>>;

#[derive(Debug, Clone, Serialize)]
pub struct StageOutput {
    pub stage_id: String,
    pub unique_plan_count: usize,
    pub plans: Vec<PlanEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PlanEntry {
    pub plan: serde_json::Value,
}

impl StageOutput {
    pub fn from_collection_entry(stage_id: &str, records: &IndexMap<String, PlanRecord>) -> Self {
        StageOutput {
            stage_id: stage_id.to_string(),
            unique_plan_count: records.len(),
            plans: records
                .values()
                .map(|r| PlanEntry { plan: r.plan.clone() })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CombinedOutput {
    pub stages: HashMap<String, StageOutput>,
}
