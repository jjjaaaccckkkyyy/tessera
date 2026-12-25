//! Idempotent SurrealDB 4.1.5 DDL for bi-temporal graph memory.

pub const SCHEMA_SURQL: &str = r#"
DEFINE ANALYZER IF NOT EXISTS mem_text
    TOKENIZERS blank, class, camel, punct
    FILTERS lowercase, ascii, snowball(english);

DEFINE TABLE IF NOT EXISTS entity SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS user_id    ON TABLE entity TYPE string;
DEFINE FIELD IF NOT EXISTS agent_id   ON TABLE entity TYPE string;
DEFINE FIELD IF NOT EXISTS scope      ON TABLE entity TYPE string ASSERT $value IN ['user', 'agent'];
DEFINE FIELD IF NOT EXISTS slug       ON TABLE entity TYPE string;
DEFINE FIELD IF NOT EXISTS name       ON TABLE entity TYPE string;
DEFINE FIELD IF NOT EXISTS kind       ON TABLE entity TYPE string;
DEFINE FIELD IF NOT EXISTS summary    ON TABLE entity TYPE string;
DEFINE FIELD IF NOT EXISTS expires_at ON TABLE entity TYPE option<datetime>;
DEFINE FIELD IF NOT EXISTS updated_at ON TABLE entity TYPE datetime;
DEFINE INDEX IF NOT EXISTS idx_entity_user       ON TABLE entity FIELDS user_id;
DEFINE INDEX IF NOT EXISTS idx_entity_name_ft    ON TABLE entity FIELDS name    FULLTEXT ANALYZER mem_text BM25;
DEFINE INDEX IF NOT EXISTS idx_entity_summary_ft ON TABLE entity FIELDS summary FULLTEXT ANALYZER mem_text BM25;

DEFINE TABLE IF NOT EXISTS fact TYPE RELATION FROM entity TO entity SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS user_id    ON TABLE fact TYPE string;
DEFINE FIELD IF NOT EXISTS agent_id   ON TABLE fact TYPE string;
DEFINE FIELD IF NOT EXISTS scope      ON TABLE fact TYPE string ASSERT $value IN ['user', 'agent'];
DEFINE FIELD IF NOT EXISTS tier       ON TABLE fact TYPE string ASSERT $value IN ['long_term', 'short_term'];
DEFINE FIELD IF NOT EXISTS predicate  ON TABLE fact TYPE string;
DEFINE FIELD IF NOT EXISTS statement  ON TABLE fact TYPE string;
DEFINE FIELD IF NOT EXISTS valid_from ON TABLE fact TYPE datetime;
DEFINE FIELD IF NOT EXISTS invalid_at ON TABLE fact TYPE option<datetime>;
DEFINE FIELD IF NOT EXISTS expires_at ON TABLE fact TYPE option<datetime>;
DEFINE FIELD IF NOT EXISTS created_at ON TABLE fact TYPE datetime;
DEFINE INDEX IF NOT EXISTS idx_fact_user    ON TABLE fact FIELDS user_id;
DEFINE INDEX IF NOT EXISTS idx_fact_stmt_ft ON TABLE fact FIELDS statement FULLTEXT ANALYZER mem_text BM25;
DEFINE INDEX IF NOT EXISTS idx_fact_pred_ft ON TABLE fact FIELDS predicate FULLTEXT ANALYZER mem_text BM25;
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_contains_idempotent_ddl_scope_tier_and_ttl_fields() {
        for needle in [
            "DEFINE ANALYZER IF NOT EXISTS mem_text",
            "DEFINE TABLE IF NOT EXISTS entity SCHEMAFULL;",
            "DEFINE TABLE IF NOT EXISTS fact TYPE RELATION FROM entity TO entity SCHEMAFULL;",
            "DEFINE FIELD IF NOT EXISTS scope      ON TABLE entity TYPE string ASSERT $value IN ['user', 'agent'];",
            "DEFINE FIELD IF NOT EXISTS expires_at ON TABLE entity TYPE option<datetime>;",
            "DEFINE FIELD IF NOT EXISTS scope      ON TABLE fact TYPE string ASSERT $value IN ['user', 'agent'];",
            "DEFINE FIELD IF NOT EXISTS tier       ON TABLE fact TYPE string ASSERT $value IN ['long_term', 'short_term'];",
            "DEFINE FIELD IF NOT EXISTS expires_at ON TABLE fact TYPE option<datetime>;",
            "DEFINE INDEX IF NOT EXISTS idx_entity_user",
            "DEFINE INDEX IF NOT EXISTS idx_entity_name_ft",
            "DEFINE INDEX IF NOT EXISTS idx_entity_summary_ft",
            "DEFINE INDEX IF NOT EXISTS idx_fact_user",
            "DEFINE INDEX IF NOT EXISTS idx_fact_stmt_ft",
            "DEFINE INDEX IF NOT EXISTS idx_fact_pred_ft",
            "FULLTEXT ANALYZER mem_text BM25",
        ] {
            assert!(
                SCHEMA_SURQL.contains(needle),
                "SCHEMA_SURQL missing expected statement: {needle}"
            );
        }
        assert!(!SCHEMA_SURQL.contains("visibility"));
    }
}
