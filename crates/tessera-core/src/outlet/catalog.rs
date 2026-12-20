use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::sse::validate_sse_target;
use super::{
    DEFAULT_OUTLET_SERVICE, OutletDescriptor, OutletError, OutletRegistry, OutletTarget,
    is_valid_service_slug,
};

const FORBIDDEN_TARGET_URL_KEYS: &[&str] = &["url", "callbackurl", "webhookurl", "replyto"];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OutletCatalogEntry {
    pub service: String,
    #[serde(default)]
    pub required_target_keys: Vec<String>,
    #[serde(default)]
    pub optional_target_keys: Vec<String>,
}

type TargetValidatorFn = Arc<dyn Fn(&OutletTarget) -> Result<(), String> + Send + Sync>;

/// Secret-free Intake admission catalog of registered outlet services and
/// their target validators.
#[derive(Clone)]
pub struct OutletCatalog {
    services: BTreeMap<String, TargetValidatorFn>,
}

impl std::fmt::Debug for OutletCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutletCatalog")
            .field("services", &self.services.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Default for OutletCatalog {
    fn default() -> Self {
        Self::from_json(None).expect("default outlet catalog is valid")
    }
}

impl OutletCatalog {
    /// Builds a secret-free catalog containing `"sse"` by default plus any
    /// additional services declared in `OUTLET_CATALOG_JSON`.
    pub fn from_json(raw: Option<&str>) -> Result<Self, String> {
        let mut services: BTreeMap<String, TargetValidatorFn> = BTreeMap::new();
        services.insert(
            DEFAULT_OUTLET_SERVICE.to_owned(),
            Arc::new(validate_sse_target),
        );

        let Some(raw) = raw else {
            return Ok(Self { services });
        };
        if raw.trim().is_empty() {
            return Err("OUTLET_CATALOG_JSON must not be empty when explicitly set".into());
        }
        let entries: Vec<OutletCatalogEntry> =
            serde_json::from_str(raw).map_err(|err| format!("OUTLET_CATALOG_JSON: {err}"))?;

        for entry in entries {
            if !is_valid_service_slug(&entry.service) {
                return Err(format!(
                    "OUTLET_CATALOG_JSON: invalid service slug {:?}",
                    entry.service
                ));
            }
            if services.contains_key(&entry.service) {
                return Err(format!(
                    "OUTLET_CATALOG_JSON: duplicate outlet service {:?}",
                    entry.service
                ));
            }
            let validator = build_entry_validator(&entry)?;
            services.insert(entry.service, validator);
        }

        Ok(Self { services })
    }

    /// Derives a catalog directly from the services registered in `OutletRegistry`.
    pub fn from_registry(registry: &OutletRegistry) -> Self {
        let mut services: BTreeMap<String, TargetValidatorFn> = BTreeMap::new();
        for (name, svc) in registry.services() {
            let svc = Arc::clone(svc);
            services.insert(
                name.to_owned(),
                Arc::new(move |target: &OutletTarget| {
                    svc.validate_target(target)
                        .map_err(format_outlet_target_error)
                }),
            );
        }
        Self { services }
    }

    pub fn contains(&self, service: &str) -> bool {
        self.services.contains_key(service)
    }

    pub fn validate(&self, descriptor: &OutletDescriptor) -> Result<(), String> {
        if !is_valid_service_slug(&descriptor.service) {
            return Err(format!(
                "outlet.service: invalid outlet service {:?}",
                descriptor.service
            ));
        }
        let Some(validator) = self.services.get(&descriptor.service) else {
            return Err(format!(
                "outlet.service: unknown outlet service {:?}",
                descriptor.service
            ));
        };
        validator(&descriptor.to_target())
    }
}

fn format_outlet_target_error(err: OutletError) -> String {
    match err {
        OutletError::Permanent { reason, .. } => {
            if reason.starts_with("outlet.target") {
                reason
            } else {
                format!("outlet.target: {reason}")
            }
        }
        other => format!("outlet.target: {other}"),
    }
}

fn check_catalog_key(service: &str, key: &str) -> Result<(), String> {
    if key.trim().is_empty() {
        return Err(format!(
            "OUTLET_CATALOG_JSON ({service}): target key must not be empty"
        ));
    }
    let lower = key.to_ascii_lowercase();
    if FORBIDDEN_TARGET_URL_KEYS.contains(&lower.as_str()) {
        return Err(format!(
            "OUTLET_CATALOG_JSON ({service}): target key {key:?} is forbidden by ADR-0009 SSRF policy"
        ));
    }
    Ok(())
}

fn build_entry_validator(entry: &OutletCatalogEntry) -> Result<TargetValidatorFn, String> {
    let mut required = BTreeSet::new();
    let mut allowed = BTreeSet::new();
    for key in &entry.required_target_keys {
        check_catalog_key(&entry.service, key)?;
        if !required.insert(key.clone()) {
            return Err(format!(
                "OUTLET_CATALOG_JSON ({}): duplicate requiredTargetKeys entry {key:?}",
                entry.service
            ));
        }
        allowed.insert(key.clone());
    }
    for key in &entry.optional_target_keys {
        check_catalog_key(&entry.service, key)?;
        if !allowed.insert(key.clone()) {
            return Err(format!(
                "OUTLET_CATALOG_JSON ({}): duplicate target key {key:?}",
                entry.service
            ));
        }
    }

    Ok(Arc::new(move |target: &OutletTarget| {
        for key in target.params.keys() {
            if !allowed.contains(key) {
                return Err(format!("outlet.target.{key}: unknown field"));
            }
        }
        for req in &required {
            let Some(val) = target.params.get(req) else {
                return Err(format!("outlet.target.{req}: missing required field"));
            };
            validate_target_value(req, val)?;
        }
        for (key, val) in &target.params {
            if !required.contains(key) {
                validate_target_value(key, val)?;
            }
        }
        Ok(())
    }))
}

fn validate_target_value(key: &str, val: &Value) -> Result<(), String> {
    match val {
        Value::Null => Err(format!("outlet.target.{key}: must not be null")),
        Value::String(s) if s.trim().is_empty() => Err(format!(
            "outlet.target.{key}: must not be empty or whitespace-only"
        )),
        _ => Ok(()),
    }
}
