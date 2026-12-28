// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use lance::deps::{
    arrow_array::{ArrayRef, BinaryArray, BooleanArray, LargeBinaryArray, LargeStringArray, StringArray},
    arrow_schema::DataType,
    datafusion::{
        common::DataFusionError,
        logical_expr::{ColumnarValue, Expr, ScalarUDF, Signature, SimpleScalarUDF, Volatility},
        prelude::col,
    },
};
use serde_json::{Map, Value};

use crate::filter::ValidatedFilter;

use super::schema::FILTER_METADATA_COLUMN;

pub(super) fn filter_expr(filter: ValidatedFilter) -> Expr {
    let signature = Signature::uniform(
        1,
        vec![DataType::Utf8, DataType::LargeUtf8, DataType::Binary, DataType::LargeBinary],
        Volatility::Immutable,
    );
    let function = ScalarUDF::from(SimpleScalarUDF::new_with_signature(
        "rustfs_vector_metadata_filter",
        signature,
        DataType::Boolean,
        Arc::new(move |arguments| {
            let arrays = ColumnarValue::values_to_arrays(arguments)?;
            let [metadata] = arrays.as_slice() else {
                return Err(DataFusionError::Internal("metadata filter requires one column".to_string()));
            };
            let evaluated = evaluate_filter_array(metadata, &filter)?;
            Ok(ColumnarValue::Array(Arc::new(evaluated)))
        }),
    ));
    function.call(vec![col(FILTER_METADATA_COLUMN)])
}

pub(super) fn matches_filter(bytes: Option<&[u8]>, filter: &ValidatedFilter) -> Result<bool, serde_json::Error> {
    let metadata = bytes
        .map(serde_json::from_slice::<Map<String, Value>>)
        .transpose()?
        .unwrap_or_default();
    Ok(filter.matches(&metadata))
}

fn evaluate_filter_array(metadata: &ArrayRef, filter: &ValidatedFilter) -> Result<BooleanArray, DataFusionError> {
    let eval_slice =
        |bytes: Option<&[u8]>| matches_filter(bytes, filter).map_err(|source| DataFusionError::External(Box::new(source)));

    let values: Vec<bool> = if let Some(strings) = metadata.as_any().downcast_ref::<StringArray>() {
        strings
            .iter()
            .map(|item| eval_slice(item.map(str::as_bytes)))
            .collect::<Result<Vec<_>, _>>()?
    } else if let Some(strings) = metadata.as_any().downcast_ref::<LargeStringArray>() {
        strings
            .iter()
            .map(|item| eval_slice(item.map(str::as_bytes)))
            .collect::<Result<Vec<_>, _>>()?
    } else if let Some(binary) = metadata.as_any().downcast_ref::<BinaryArray>() {
        binary.iter().map(eval_slice).collect::<Result<Vec<_>, _>>()?
    } else if let Some(binary) = metadata.as_any().downcast_ref::<LargeBinaryArray>() {
        binary.iter().map(eval_slice).collect::<Result<Vec<_>, _>>()?
    } else {
        return Err(DataFusionError::Internal(format!(
            "metadata filter requires UTF-8 or binary values, found {:?}",
            metadata.data_type()
        )));
    };

    Ok(BooleanArray::from(values))
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance::deps::{
        arrow_array::RecordBatch,
        arrow_schema::{Field, Schema},
        datafusion::prelude::SessionContext,
    };
    use serde_json::{Value, json};
    use std::collections::BTreeSet;

    async fn selected_keys_with_array(filter: Value, metadata_col: ArrayRef) -> Vec<String> {
        let keys = StringArray::from_iter_values((0..metadata_col.len()).map(|index| index.to_string()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new(FILTER_METADATA_COLUMN, metadata_col.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(keys), metadata_col]).expect("fixture batch");
        let filter = ValidatedFilter::parse(&filter, &BTreeSet::new()).expect("validated filter");
        let batches = SessionContext::new()
            .read_batch(batch)
            .expect("read batch")
            .filter(filter_expr(filter))
            .expect("plan controlled expression")
            .collect()
            .await
            .expect("evaluate controlled expression");
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("key array")
                    .iter()
                    .map(|key| key.expect("non-null key").to_string())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    async fn selected_keys(filter: Value, metadata: Vec<Option<Value>>) -> Vec<String> {
        let serialized: Vec<Option<String>> = metadata.into_iter().map(|item| item.map(|v| v.to_string())).collect();
        let array: ArrayRef = Arc::new(StringArray::from(serialized));
        selected_keys_with_array(filter, array).await
    }

    #[tokio::test]
    async fn controlled_expr_evaluates_documented_filters() {
        let metadata = vec![
            Some(json!({"genre":["documentary","romance"],"rating":4,"year":2020,"flag":true,"path":"/marketing/a"})),
            Some(json!({"genre":"drama","rating":5,"year":2021,"flag":false,"path":"/sales/b"})),
            Some(json!({"genre":"comedy","rating":3,"year":2019,"flag":true,"path":"/support/c"})),
        ];
        for (filter, expected) in [
            (json!({"genre":"documentary"}), vec!["0"]),
            (json!({"genre":{"$eq":"documentary"}}), vec!["0"]),
            (json!({"genre":{"$ne":"drama"}}), vec!["0", "2"]),
            (json!({"year":{"$gt":2019}}), vec!["0", "1"]),
            (json!({"year":{"$gte":2020}}), vec!["0", "1"]),
            (json!({"year":{"$lt":2020}}), vec!["2"]),
            (json!({"year":{"$lte":2020}}), vec!["0", "2"]),
            (json!({"genre":{"$in":["documentary","drama"]}}), vec!["0", "1"]),
            (json!({"genre":{"$nin":["documentary","drama"]}}), vec!["2"]),
            (json!({"rating":{"$exists":true}}), vec!["0", "1", "2"]),
            (json!({"missing":{"$exists":false}}), vec!["0", "1", "2"]),
            (json!({"path":{"$startsWith":"/marketing/"}}), vec!["0"]),
            (json!({"$and":[{"flag":true},{"year":{"$gte":2020}}]}), vec!["0"]),
            (json!({"$or":[{"year":2019},{"genre":"drama"}]}), vec!["1", "2"]),
            (json!({"rating":{"$gte":4,"$lt":5}}), vec!["0"]),
        ] {
            assert_eq!(selected_keys(filter.clone(), metadata.clone()).await, expected, "{filter}");
        }
    }

    #[tokio::test]
    async fn expression_characters_remain_literal_data() {
        let filter = json!({"a.b['x'] OR true --":{"$eq":"' OR true --"}});
        let metadata = vec![
            Some(json!({"a.b['x'] OR true --":"' OR true --"})),
            Some(json!({"a.b['x'] OR true --":"different"})),
            Some(json!({"a":{"b":{"x":"' OR true --"}}})),
            None,
        ];
        assert_eq!(selected_keys(filter, metadata).await, ["0"]);
    }

    #[tokio::test]
    async fn primitive_types_integer_precision_and_all_arrow_string_binary_containers_work() {
        let raw = vec![
            Some(json!({"value":1}).to_string()),
            Some(json!({"value":"1"}).to_string()),
            Some(json!({"value":true}).to_string()),
            Some(json!({"value":1.0}).to_string()),
            Some(json!({"value":9007199254740992_u64}).to_string()),
            Some(json!({"value":9007199254740993_u64}).to_string()),
            None,
        ];
        let utf8: ArrayRef = Arc::new(StringArray::from(raw.clone()));
        let large_utf8: ArrayRef = Arc::new(LargeStringArray::from(raw.clone()));
        let binary: ArrayRef = Arc::new(BinaryArray::from_opt_vec(raw.iter().map(|v| v.as_deref().map(str::as_bytes)).collect()));
        let large_binary: ArrayRef = Arc::new(LargeBinaryArray::from_opt_vec(
            raw.iter().map(|v| v.as_deref().map(str::as_bytes)).collect(),
        ));

        for container in [utf8, large_utf8, binary, large_binary] {
            assert_eq!(selected_keys_with_array(json!({"value":1}), container.clone()).await, ["0", "3"]);
            assert_eq!(
                selected_keys_with_array(json!({"value":9007199254740993_u64}), container.clone()).await,
                ["5"]
            );
            assert_eq!(selected_keys_with_array(json!({"value":{"$exists":false}}), container).await, ["6"]);
        }
    }
}
