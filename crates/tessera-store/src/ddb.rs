use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;

pub(crate) fn attr_s<'a>(item: &'a HashMap<String, AttributeValue>, key: &str) -> Option<&'a str> {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
}
