// Copyright (c) 2025 Columnar Technologies Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![forbid(clippy::allow_attributes_without_reason)]

use std::sync::Arc;

pub mod bulk_ingest;
pub mod error;
pub mod get_objects;
pub mod meta;
pub mod record_reader;
#[cfg(feature = "telemetry")]
pub mod telemetry;
pub mod util;
pub mod xdbc;

/// A helper to build the result for GetInfo.
pub struct InfoBuilder {
    info_name: arrow_array::builder::UInt32Builder,
    type_id: arrow_array::builder::Int8BufferBuilder,
    offset: arrow_array::builder::Int32BufferBuilder,
    string_value: arrow_array::builder::StringBuilder,
    bool_value: arrow_array::builder::BooleanBuilder,
    int64_value: arrow_array::builder::Int64Builder,
    int32_bitmask: arrow_array::builder::Int32Builder,
    string_list: arrow_array::builder::ListBuilder<arrow_array::builder::StringBuilder>,
    int32_to_int32_list_map: arrow_array::builder::MapBuilder<
        arrow_array::builder::Int32Builder,
        arrow_array::builder::ListBuilder<arrow_array::builder::Int32Builder>,
    >,
}

impl Default for InfoBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl InfoBuilder {
    const CODE_STRING: i8 = 0;
    const CODE_BOOL: i8 = 1;
    const CODE_INT64: i8 = 2;
    const CODE_INT32_BITMASK: i8 = 3;
    const CODE_STRING_LIST: i8 = 4;
    const CODE_INT32_TO_INT32_LIST_MAP: i8 = 5;

    pub fn new() -> Self {
        // XXX: the union builder in arrow-rs doesn't let you specify static type codes
        InfoBuilder {
            info_name: arrow_array::builder::UInt32Builder::new(),
            type_id: arrow_array::builder::Int8BufferBuilder::new(16),
            offset: arrow_array::builder::Int32BufferBuilder::new(16),
            string_value: arrow_array::builder::StringBuilder::new(),
            bool_value: arrow_array::builder::BooleanBuilder::new(),
            int64_value: arrow_array::builder::Int64Builder::new(),
            int32_bitmask: arrow_array::builder::Int32Builder::new(),
            string_list: arrow_array::builder::ListBuilder::new(
                arrow_array::builder::StringBuilder::new(),
            ),
            int32_to_int32_list_map: arrow_array::builder::MapBuilder::new(
                None,
                arrow_array::builder::Int32Builder::new(),
                arrow_array::builder::ListBuilder::new(arrow_array::builder::Int32Builder::new()),
            ),
        }
    }

    /// Add a string info value with the given key.
    pub fn add_string(&mut self, name: u32, value: impl AsRef<str>) {
        self.info_name.append_value(name);
        self.type_id.append(Self::CODE_STRING);
        self.offset
            .append(arrow_array::builder::ArrayBuilder::len(&self.string_value) as i32);
        self.string_value.append_value(value);
    }

    /// Add a boolean info value with the given key (union type code 1).
    pub fn add_bool(&mut self, name: u32, value: bool) {
        self.info_name.append_value(name);
        self.type_id.append(Self::CODE_BOOL);
        self.offset
            .append(arrow_array::builder::ArrayBuilder::len(&self.bool_value) as i32);
        self.bool_value.append_value(value);
    }

    /// Add an int64 info value with the given key.
    pub fn add_int64(&mut self, name: u32, value: i64) {
        self.info_name.append_value(name);
        self.type_id.append(Self::CODE_INT64);
        self.offset
            .append(arrow_array::builder::ArrayBuilder::len(&self.int64_value) as i32);
        self.int64_value.append_value(value);
    }

    fn add_info_value(&mut self, name: u32, value: &InfoValue) {
        match value {
            InfoValue::String(s) => self.add_string(name, s),
            InfoValue::Bool(value) => self.add_bool(name, *value),
            InfoValue::Int64(value) => self.add_int64(name, *value),
        }
    }

    /// Finish building and get the result as an [arrow_array::RecordBatchReader].
    pub fn build(mut self) -> Box<dyn arrow_array::RecordBatchReader + Send> {
        let info_name = self.info_name.finish();
        // XXX: this is what arrow-rs's union builder does; but this copies. Why can't we move from the builder?
        let type_id = arrow_buffer::ScalarBuffer::from(self.type_id.as_slice().to_vec());
        let offset = arrow_buffer::ScalarBuffer::from(self.offset.as_slice().to_vec());
        let children: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(self.string_value.finish()),
            Arc::new(self.bool_value.finish()),
            Arc::new(self.int64_value.finish()),
            Arc::new(self.int32_bitmask.finish()),
            Arc::new(self.string_list.finish()),
            Arc::new(self.int32_to_int32_list_map.finish()),
        ];

        let string_field =
            arrow_schema::Field::new("string_value", arrow_schema::DataType::Utf8, true);
        let bool_field =
            arrow_schema::Field::new("bool_value", arrow_schema::DataType::Boolean, true);
        let int64_field =
            arrow_schema::Field::new("int64_value", arrow_schema::DataType::Int64, true);
        let int32_bitmask_field =
            arrow_schema::Field::new("int32_bitmask", arrow_schema::DataType::Int32, true);
        let string_list_field = arrow_schema::Field::new(
            "string_list",
            arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
                "item",
                arrow_schema::DataType::Utf8,
                true,
            ))),
            true,
        );
        let int32_to_int32_list_map_field = arrow_schema::Field::new(
            "int32_to_int32_list_map",
            arrow_schema::DataType::Map(
                Arc::new(arrow_schema::Field::new(
                    "entries",
                    arrow_schema::DataType::Struct(arrow_schema::Fields::from(vec![
                        arrow_schema::Field::new("key", arrow_schema::DataType::Int32, false),
                        arrow_schema::Field::new(
                            "value",
                            arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
                                "item",
                                arrow_schema::DataType::Int32,
                                true,
                            ))),
                            true,
                        ),
                    ])),
                    false,
                )),
                false,
            ),
            true,
        );

        let union_fields = arrow_schema::UnionFields::try_new(
            vec![
                Self::CODE_STRING,
                Self::CODE_BOOL,
                Self::CODE_INT64,
                Self::CODE_INT32_BITMASK,
                Self::CODE_STRING_LIST,
                Self::CODE_INT32_TO_INT32_LIST_MAP,
            ],
            vec![
                string_field,
                bool_field,
                int64_field,
                int32_bitmask_field,
                string_list_field,
                int32_to_int32_list_map_field,
            ],
        )
        .expect("failed to create union fields for InfoBuilder");

        let info_value = unsafe {
            arrow_array::UnionArray::new_unchecked(
                union_fields.clone(),
                type_id,
                Some(offset),
                children,
            )
        };

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("info_name", arrow_schema::DataType::UInt32, false),
            arrow_schema::Field::new(
                "info_value",
                arrow_schema::DataType::Union(union_fields, arrow_schema::UnionMode::Dense),
                true,
            ),
        ]));

        let batch = unsafe {
            arrow_array::RecordBatch::new_unchecked(
                schema.clone(),
                vec![Arc::new(info_name), Arc::new(info_value)],
                self.type_id.len(),
            )
        };

        Box::new(arrow_array::RecordBatchIterator::new(
            vec![batch].into_iter().map(Ok),
            schema,
        ))
    }
}

enum InfoValue {
    String(String),
    Bool(bool),
    Int64(i64),
}

/// A registry for info values.
#[derive(Default)]
pub struct InfoRegistry {
    info_values: std::collections::HashMap<adbc_core::options::InfoCode, InfoValue>,
}

impl InfoRegistry {
    pub fn new() -> Self {
        InfoRegistry {
            info_values: std::collections::HashMap::new(),
        }
    }

    /// Add a string info value with the given key.
    pub fn add_string(&mut self, name: adbc_core::options::InfoCode, value: impl Into<String>) {
        self.info_values
            .insert(name, InfoValue::String(value.into()));
    }

    /// Add a boolean info value with the given key.
    pub fn add_bool(&mut self, name: adbc_core::options::InfoCode, value: bool) {
        self.info_values.insert(name, InfoValue::Bool(value));
    }

    /// Add an int64 info value with the given key.
    pub fn add_int64(&mut self, name: adbc_core::options::InfoCode, value: i64) {
        self.info_values.insert(name, InfoValue::Int64(value));
    }

    /// Generate the result for a get_info, filtering by the given codes.
    pub fn get_info(
        &self,
        codes: Option<std::collections::HashSet<adbc_core::options::InfoCode>>,
    ) -> InfoBuilder {
        let mut builder = InfoBuilder::new();

        if let Some(codes) = codes {
            for code in codes {
                if let Some(value) = self.info_values.get(&code)
                    && let Some(code) = info_code_to_u32(code)
                {
                    builder.add_info_value(code, value);
                }
            }
        } else {
            for (&name, value) in &self.info_values {
                if let Some(code) = info_code_to_u32(name) {
                    builder.add_info_value(code, value);
                }
            }
        }

        builder
    }
}

fn info_code_to_u32(code: adbc_core::options::InfoCode) -> Option<u32> {
    match code {
        adbc_core::options::InfoCode::VendorName => {
            Some(adbc_core::constants::ADBC_INFO_VENDOR_NAME)
        }
        adbc_core::options::InfoCode::VendorVersion => {
            Some(adbc_core::constants::ADBC_INFO_VENDOR_VERSION)
        }
        adbc_core::options::InfoCode::VendorArrowVersion => {
            Some(adbc_core::constants::ADBC_INFO_VENDOR_ARROW_VERSION)
        }
        adbc_core::options::InfoCode::VendorSql => Some(adbc_core::constants::ADBC_INFO_VENDOR_SQL),
        adbc_core::options::InfoCode::VendorSubstrait => {
            Some(adbc_core::constants::ADBC_INFO_VENDOR_SUBSTRAIT)
        }
        adbc_core::options::InfoCode::VendorSubstraitMinVersion => {
            Some(adbc_core::constants::ADBC_INFO_VENDOR_SUBSTRAIT_MIN_VERSION)
        }
        adbc_core::options::InfoCode::VendorSubstraitMaxVersion => {
            Some(adbc_core::constants::ADBC_INFO_VENDOR_SUBSTRAIT_MAX_VERSION)
        }
        adbc_core::options::InfoCode::DriverName => {
            Some(adbc_core::constants::ADBC_INFO_DRIVER_NAME)
        }
        adbc_core::options::InfoCode::DriverVersion => {
            Some(adbc_core::constants::ADBC_INFO_DRIVER_VERSION)
        }
        adbc_core::options::InfoCode::DriverArrowVersion => {
            Some(adbc_core::constants::ADBC_INFO_DRIVER_ARROW_VERSION)
        }
        adbc_core::options::InfoCode::DriverAdbcVersion => {
            Some(adbc_core::constants::ADBC_INFO_DRIVER_ADBC_VERSION)
        }
        _ => None,
    }
}

#[cfg(test)]
mod info_tests {
    use std::collections::HashSet;

    use adbc_core::constants::{
        ADBC_INFO_DRIVER_ADBC_VERSION, ADBC_INFO_VENDOR_NAME, ADBC_INFO_VENDOR_SQL,
        ADBC_INFO_VENDOR_SUBSTRAIT,
    };
    use adbc_core::options::InfoCode;
    use arrow_array::{Array, BooleanArray, Int64Array, StringArray, UInt32Array, UnionArray};
    use arrow_schema::{DataType, Field, UnionMode};

    use super::{InfoBuilder, InfoRegistry};

    fn rows(codes: Option<HashSet<InfoCode>>) -> Vec<(u32, i8, String)> {
        let mut registry = InfoRegistry::new();
        registry.add_string(InfoCode::VendorName, "Columnar");
        registry.add_bool(InfoCode::VendorSql, true);
        registry.add_bool(InfoCode::VendorSubstrait, false);
        registry.add_int64(InfoCode::DriverAdbcVersion, 1_001_000);
        let mut rows = Vec::new();
        for batch in registry.get_info(codes).build() {
            let batch = batch.unwrap();
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<UnionArray>()
                .unwrap();
            for index in 0..batch.num_rows() {
                let type_id = values.type_id(index);
                let offset = values.value_offset(index);
                let value = match type_id {
                    0 => values
                        .child(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(offset)
                        .to_owned(),
                    1 => values
                        .child(1)
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .unwrap()
                        .value(offset)
                        .to_string(),
                    2 => values
                        .child(2)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(offset)
                        .to_string(),
                    _ => panic!("unexpected info value type code {type_id}"),
                };
                rows.push((names.value(index), type_id, value));
            }
        }
        rows.sort_unstable_by_key(|row| row.0);
        rows
    }

    #[test]
    fn mixed_values_in_unfiltered_result() {
        assert_eq!(
            rows(None),
            vec![
                (ADBC_INFO_VENDOR_NAME, 0, "Columnar".into()),
                (ADBC_INFO_VENDOR_SQL, 1, "true".into()),
                (ADBC_INFO_VENDOR_SUBSTRAIT, 1, "false".into()),
                (ADBC_INFO_DRIVER_ADBC_VERSION, 2, "1001000".into()),
            ]
        );
    }

    #[test]
    fn int64_value_in_filtered_result() {
        assert_eq!(
            rows(Some(HashSet::from([InfoCode::DriverAdbcVersion]))),
            vec![(ADBC_INFO_DRIVER_ADBC_VERSION, 2, "1001000".into())]
        );
        assert!(rows(Some(HashSet::new())).is_empty());
    }

    #[test]
    fn bool_values_in_filtered_result() {
        assert_eq!(
            rows(Some(HashSet::from([
                InfoCode::VendorSql,
                InfoCode::VendorSubstrait,
            ]))),
            vec![
                (ADBC_INFO_VENDOR_SQL, 1, "true".into()),
                (ADBC_INFO_VENDOR_SUBSTRAIT, 1, "false".into()),
            ]
        );
        assert_eq!(
            rows(Some(HashSet::from([InfoCode::VendorSubstrait]))),
            vec![(ADBC_INFO_VENDOR_SUBSTRAIT, 1, "false".into())]
        );
    }

    #[test]
    fn syntax_info_builder_key() {
        let mut builder = InfoBuilder::new();
        builder.add_bool(crate::xdbc::SqlInfoSyntax::DdlCatalog.into(), true);
        let batch = builder.build().next().unwrap().unwrap();
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::UInt32Array>()
            .unwrap();
        assert_eq!(names.value(0), 500);
    }

    #[test]
    fn bool_builder_preserves_dense_union_schema_and_offsets() {
        let mut builder = InfoBuilder::new();
        builder.add_bool(ADBC_INFO_VENDOR_SQL, true);
        builder.add_bool(ADBC_INFO_VENDOR_SUBSTRAIT, false);
        let mut reader = builder.build();
        let schema = reader.schema();
        assert_eq!(
            schema.as_ref(),
            adbc_core::schemas::GET_INFO_SCHEMA.as_ref()
        );
        assert_eq!(
            schema.field(0),
            &Field::new("info_name", DataType::UInt32, false)
        );
        let info_value = schema.field(1);
        assert!(info_value.is_nullable());
        assert_eq!(info_value.name(), "info_value");
        let DataType::Union(fields, mode) = info_value.data_type() else {
            panic!("info_value must be a union");
        };
        assert_eq!(mode, &UnionMode::Dense);
        let bool_field = fields
            .iter()
            .find(|(type_code, _)| *type_code == 1)
            .unwrap()
            .1;
        assert_eq!(
            bool_field.as_ref(),
            &Field::new("bool_value", DataType::Boolean, true)
        );

        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.schema(), schema);
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<UnionArray>()
            .unwrap();
        let bool_values = values
            .child(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert_eq!(values.len(), 2);
        assert_eq!(bool_values.len(), 2);
        assert_eq!(values.type_id(0), 1);
        assert_eq!(values.type_id(1), 1);
        assert_eq!(values.value_offset(0), 0);
        assert_eq!(values.value_offset(1), 1);
        assert!(bool_values.value(0));
        assert!(!bool_values.value(1));
    }
}
