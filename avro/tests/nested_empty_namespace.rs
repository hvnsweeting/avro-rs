// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use apache_avro::{
    Reader, Schema, Writer,
    reader::datum::GenericDatumReader,
    schema::{Name, ResolvedSchema},
    types::Value,
    writer::datum::GenericDatumWriter,
};
use apache_avro_test_helper::TestResult;
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

#[test]
fn test_nested_empty_namespace_serialize_and_roundtrip_all_named_types() -> TestResult {
    let schema_str = r#"{
        "type": "record",
        "name": "Outer",
        "namespace": "com.example",
        "fields": [
            {
                "name": "rec",
                "type": {
                    "type": "record",
                    "name": "InnerRec",
                    "namespace": "",
                    "fields": [
                        {
                            "name": "deep",
                            "type": {
                                "type": "record",
                                "name": "Deep",
                                "fields": [{"name": "x", "type": "int"}]
                            }
                        }
                    ]
                }
            },
            {
                "name": "u",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": "InnerU",
                        "namespace": "",
                        "fields": [{"name": "a", "type": "int"}]
                    }
                ]
            },
            {
                "name": "arr",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "enum",
                        "name": "InnerEnum",
                        "namespace": "",
                        "symbols": ["X", "Y"]
                    }
                }
            },
            {
                "name": "m",
                "type": {
                    "type": "map",
                    "values": {
                        "type": "fixed",
                        "name": "InnerFixed",
                        "namespace": "",
                        "size": 8
                    }
                }
            },
            {
                "name": "dec",
                "type": {
                    "type": "fixed",
                    "name": "InnerDec",
                    "namespace": "",
                    "size": 8,
                    "logicalType": "decimal",
                    "precision": 4,
                    "scale": 2
                }
            },
            {
                "name": "uuid_fixed",
                "type": {
                    "type": "fixed",
                    "name": "InnerUuid",
                    "namespace": "",
                    "size": 16,
                    "logicalType": "uuid"
                }
            },
            {
                "name": "dur",
                "type": {
                    "type": "fixed",
                    "name": "InnerDur",
                    "namespace": "",
                    "size": 12,
                    "logicalType": "duration"
                }
            }
        ]
    }"#;

    let schema = Schema::parse_str(schema_str)?;
    let expected_canonical = r#"{"name":"com.example.Outer","type":"record","fields":[{"name":"rec","type":{"name":"InnerRec","type":"record","fields":[{"name":"deep","type":{"name":"Deep","type":"record","fields":[{"name":"x","type":"int"}]}}]}},{"name":"u","type":["null",{"name":"InnerU","type":"record","fields":[{"name":"a","type":"int"}]}]},{"name":"arr","type":{"type":"array","items":{"name":"InnerEnum","type":"enum","symbols":["X","Y"]}}},{"name":"m","type":{"type":"map","values":{"name":"InnerFixed","type":"fixed","size":8}}},{"name":"dec","type":{"name":"InnerDec","type":"fixed","size":8,"precision":4,"scale":2}},{"name":"uuid_fixed","type":{"name":"InnerUuid","type":"fixed","size":16}},{"name":"dur","type":{"name":"InnerDur","type":"fixed","size":12}}]}"#;
    assert_eq!(schema.canonical_form(), expected_canonical);

    // Serialize to JSON and verify explicit `"namespace": ""` is emitted on nested null-namespace
    // types inside `"com.example"`, while `Deep` (inside `InnerRec` whose namespace is null) omits it.
    let serialized = serde_json::to_string(&schema)?;
    let json: JsonValue = serde_json::from_str(&serialized)?;
    assert_eq!(
        json["fields"][0]["type"]["namespace"],
        JsonValue::String("".into())
    );
    assert_eq!(
        json["fields"][0]["type"]["fields"][0]["type"].get("namespace"),
        None
    );
    assert_eq!(
        json["fields"][1]["type"][1]["namespace"],
        JsonValue::String("".into())
    );
    assert_eq!(
        json["fields"][2]["type"]["items"]["namespace"],
        JsonValue::String("".into())
    );
    assert_eq!(
        json["fields"][3]["type"]["values"]["namespace"],
        JsonValue::String("".into())
    );
    assert_eq!(
        json["fields"][4]["type"]["namespace"],
        JsonValue::String("".into())
    );
    assert_eq!(
        json["fields"][5]["type"]["namespace"],
        JsonValue::String("".into())
    );
    assert_eq!(
        json["fields"][6]["type"]["namespace"],
        JsonValue::String("".into())
    );

    // Round-trip parse must preserve exact schema & canonical form (matches Avro Java).
    let reparsed = Schema::parse_str(&serialized)?;
    assert_eq!(reparsed.canonical_form(), expected_canonical);
    assert_eq!(schema, reparsed);

    Ok(())
}

#[test]
fn test_nested_empty_namespace_alternating_levels() -> TestResult {
    // Matches Avro Java Test G: ns1 -> "" -> ns2 -> ""
    let schema_str = r#"{
        "type": "record",
        "name": "R1",
        "namespace": "ns1",
        "fields": [
            {
                "name": "r2",
                "type": {
                    "type": "record",
                    "name": "R2",
                    "namespace": "",
                    "fields": [
                        {
                            "name": "r3",
                            "type": {
                                "type": "record",
                                "name": "R3",
                                "namespace": "ns2",
                                "fields": [
                                    {
                                        "name": "r4",
                                        "type": {
                                            "type": "record",
                                            "name": "R4",
                                            "namespace": "",
                                            "fields": [{"name": "x", "type": "int"}]
                                        }
                                    }
                                ]
                            }
                        }
                    ]
                }
            }
        ]
    }"#;

    let schema = Schema::parse_str(schema_str)?;
    let expected_canonical = r#"{"name":"ns1.R1","type":"record","fields":[{"name":"r2","type":{"name":"R2","type":"record","fields":[{"name":"r3","type":{"name":"ns2.R3","type":"record","fields":[{"name":"r4","type":{"name":"R4","type":"record","fields":[{"name":"x","type":"int"}]}}]}}]}}]}"#;
    assert_eq!(schema.canonical_form(), expected_canonical);

    let rs = ResolvedSchema::new(&schema)?;
    assert_eq!(rs.get_names().len(), 4);
    for expected_name in ["ns1.R1", "R2", "ns2.R3", "R4"] {
        assert!(
            rs.get_names().contains_key(&Name::new(expected_name)?),
            "Missing {expected_name} in {:?}",
            rs.get_names().keys().collect::<Vec<_>>()
        );
    }

    let serialized = serde_json::to_string(&schema)?;
    let reparsed = Schema::parse_str(&serialized)?;
    assert_eq!(reparsed.canonical_form(), expected_canonical);
    assert_eq!(schema, reparsed);

    Ok(())
}

#[test]
fn test_nested_empty_namespace_references_from_outer_and_sibling_namespaces() -> TestResult {
    // Matches Avro Java Test A & C:
    // Outer(com.example) -> Inner("") -> Deep(no ns, inherits "") + refs without leading dot.
    let schema_str = r#"{
        "type": "record",
        "name": "Outer",
        "namespace": "com.example",
        "fields": [
            {
                "name": "inner",
                "type": {
                    "type": "record",
                    "name": "Inner",
                    "namespace": "",
                    "fields": [
                        {
                            "name": "deep",
                            "type": {
                                "type": "record",
                                "name": "Deep",
                                "fields": [{"name": "x", "type": "int"}]
                            }
                        },
                        { "name": "deep_ref", "type": "Deep" }
                    ]
                }
            },
            { "name": "inner_ref", "type": "Inner" },
            { "name": "deep_ref_from_outer", "type": "Deep" },
            {
                "name": "sibling",
                "type": {
                    "type": "record",
                    "name": "Sibling",
                    "namespace": "other.ns",
                    "fields": [
                        { "name": "ref_inner", "type": "Inner" },
                        { "name": "ref_deep", "type": "Deep" }
                    ]
                }
            }
        ]
    }"#;

    let schema = Schema::parse_str(schema_str)?;
    let expected_canonical = r#"{"name":"com.example.Outer","type":"record","fields":[{"name":"inner","type":{"name":"Inner","type":"record","fields":[{"name":"deep","type":{"name":"Deep","type":"record","fields":[{"name":"x","type":"int"}]}},{"name":"deep_ref","type":"Deep"}]}},{"name":"inner_ref","type":"Inner"},{"name":"deep_ref_from_outer","type":"Deep"},{"name":"sibling","type":{"name":"other.ns.Sibling","type":"record","fields":[{"name":"ref_inner","type":"Inner"},{"name":"ref_deep","type":"Deep"}]}}]}"#;
    assert_eq!(schema.canonical_form(), expected_canonical);

    let rs = ResolvedSchema::new(&schema)?;
    assert_eq!(rs.get_names().len(), 4);
    for expected_name in ["com.example.Outer", "Inner", "Deep", "other.ns.Sibling"] {
        assert!(
            rs.get_names().contains_key(&Name::new(expected_name)?),
            "Missing {expected_name} in {:?}",
            rs.get_names().keys().collect::<Vec<_>>()
        );
    }

    // Round-trip serialize -> parse
    let serialized = serde_json::to_string(&schema)?;
    let reparsed = Schema::parse_str(&serialized)?;
    assert_eq!(reparsed.canonical_form(), expected_canonical);
    assert_eq!(schema, reparsed);

    // Validate, resolve, encode, decode Value
    let make_deep = |v: i32| Value::Record(vec![("x".into(), Value::Int(v))]);
    let make_inner = |a: i32, b: i32| {
        Value::Record(vec![
            ("deep".into(), make_deep(a)),
            ("deep_ref".into(), make_deep(b)),
        ])
    };
    let val = Value::Record(vec![
        ("inner".into(), make_inner(1, 2)),
        ("inner_ref".into(), make_inner(3, 4)),
        ("deep_ref_from_outer".into(), make_deep(5)),
        (
            "sibling".into(),
            Value::Record(vec![
                ("ref_inner".into(), make_inner(6, 7)),
                ("ref_deep".into(), make_deep(8)),
            ]),
        ),
    ]);

    assert!(val.validate(&schema));
    let resolved_val = val.clone().resolve(&schema)?;
    assert_eq!(resolved_val, val);

    let encoded = GenericDatumWriter::builder(&schema)
        .build()?
        .write_value_to_vec(val.clone())?;
    let decoded = GenericDatumReader::builder(&schema)
        .build()?
        .read_value(&mut &encoded[..])?;
    assert_eq!(decoded, val);

    Ok(())
}

#[test]
fn test_nested_empty_namespace_coexists_with_same_simple_name_in_outer_namespace() -> TestResult {
    // Matches Avro Java Test B:
    // Both `Inner` (namespace: "") and `com.example.Inner` (inherits com.example) coexist.
    let schema_str = r#"{
        "type": "record",
        "name": "Outer",
        "namespace": "com.example",
        "fields": [
            {
                "name": "inner_null",
                "type": {
                    "type": "record",
                    "name": "Inner",
                    "namespace": "",
                    "fields": [{"name": "a", "type": "int"}]
                }
            },
            {
                "name": "inner_outer",
                "type": {
                    "type": "record",
                    "name": "Inner",
                    "fields": [{"name": "b", "type": "string"}]
                }
            },
            { "name": "ref_outer", "type": "Inner" },
            { "name": "ref_null", "type": ".Inner" }
        ]
    }"#;

    let schema = Schema::parse_str(schema_str)?;
    let expected_canonical = r#"{"name":"com.example.Outer","type":"record","fields":[{"name":"inner_null","type":{"name":"Inner","type":"record","fields":[{"name":"a","type":"int"}]}},{"name":"inner_outer","type":{"name":"com.example.Inner","type":"record","fields":[{"name":"b","type":"string"}]}},{"name":"ref_outer","type":"com.example.Inner"},{"name":"ref_null","type":"Inner"}]}"#;
    assert_eq!(schema.canonical_form(), expected_canonical);

    let rs = ResolvedSchema::new(&schema)?;
    assert_eq!(rs.get_names().len(), 3);
    for expected_name in ["com.example.Outer", "Inner", "com.example.Inner"] {
        assert!(
            rs.get_names().contains_key(&Name::new(expected_name)?),
            "Missing {expected_name} in {:?}",
            rs.get_names().keys().collect::<Vec<_>>()
        );
    }

    let val = Value::Record(vec![
        (
            "inner_null".into(),
            Value::Record(vec![("a".into(), Value::Int(10))]),
        ),
        (
            "inner_outer".into(),
            Value::Record(vec![("b".into(), Value::String("hi".into()))]),
        ),
        (
            "ref_outer".into(),
            Value::Record(vec![("b".into(), Value::String("world".into()))]),
        ),
        (
            "ref_null".into(),
            Value::Record(vec![("a".into(), Value::Int(20))]),
        ),
    ]);

    assert!(val.validate(&schema));
    let resolved_val = val.clone().resolve(&schema)?;
    assert_eq!(resolved_val, val);

    let encoded = GenericDatumWriter::builder(&schema)
        .build()?
        .write_value_to_vec(val.clone())?;
    let decoded = GenericDatumReader::builder(&schema)
        .build()?
        .read_value(&mut &encoded[..])?;
    assert_eq!(decoded, val);

    Ok(())
}

#[test]
fn test_nested_empty_namespace_recursive_serde_and_ocf_roundtrip() -> TestResult {
    // Matches Avro Java Test #9:
    // Recursive nested empty-namespace record, tested with SchemaAwareSerializer/Deserializer
    // AND Object Container File Writer/Reader round-trip!
    let schema_str = r#"{
        "type": "record",
        "name": "Outer",
        "namespace": "com.example",
        "fields": [
            {
                "name": "head",
                "type": {
                    "type": "record",
                    "name": "Node",
                    "namespace": "",
                    "fields": [
                        { "name": "val", "type": "int" },
                        { "name": "next", "type": ["null", "Node"] }
                    ]
                }
            }
        ]
    }"#;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Node {
        val: i32,
        next: Option<Box<Node>>,
    }

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Outer {
        head: Node,
    }

    let schema = Schema::parse_str(schema_str)?;
    let rs = ResolvedSchema::new(&schema)?;
    assert!(
        rs.get_names()
            .contains_key(&Name::new("com.example.Outer")?)
    );
    assert!(rs.get_names().contains_key(&Name::new("Node")?));

    let data = Outer {
        head: Node {
            val: 1,
            next: Some(Box::new(Node { val: 2, next: None })),
        },
    };

    // 1. Datum serde round-trip (uses SchemaAwareSerializer / SchemaAwareDeserializer)
    let encoded = GenericDatumWriter::builder(&schema)
        .build()?
        .write_ser_to_vec(&data)?;
    let decoded: Outer = GenericDatumReader::builder(&schema)
        .build()?
        .read_deser(&mut &encoded[..])?;
    assert_eq!(decoded, data);

    // 2. OCF Writer -> Reader round-trip (serializes schema into OCF header and re-parses it!)
    let mut writer = Writer::new(&schema, Vec::new())?;
    writer.append_ser(&data)?;
    let ocf_bytes = writer.into_inner()?;

    let reader = Reader::new(&ocf_bytes[..])?;
    assert_eq!(
        reader.writer_schema().canonical_form(),
        schema.canonical_form()
    );
    let mut read_items = Vec::new();
    for item in reader.into_deser_iter::<Outer>() {
        read_items.push(item?);
    }
    assert_eq!(read_items, vec![data]);

    Ok(())
}

#[test]
fn test_parse_list_null_namespace_referenced_from_named_namespace() -> TestResult {
    let null_ns_schema = r#"{
        "type": "record",
        "name": "NullRec",
        "namespace": "",
        "fields": [{"name": "x", "type": "int"}]
    }"#;
    let outer_schema = r#"{
        "type": "record",
        "name": "Outer",
        "namespace": "com.example",
        "fields": [{"name": "inner", "type": "NullRec"}]
    }"#;

    let schemas_1 = Schema::parse_list([null_ns_schema, outer_schema])?;
    let schemas_2 = Schema::parse_list([outer_schema, null_ns_schema])?;
    assert_eq!(schemas_1[0], schemas_2[1]);
    assert_eq!(schemas_1[1], schemas_2[0]);

    let rs = ResolvedSchema::new_with_schemata(vec![&schemas_1[0], &schemas_1[1]])?;
    assert!(rs.get_names().contains_key(&Name::new("NullRec")?));
    assert!(
        rs.get_names()
            .contains_key(&Name::new("com.example.Outer")?)
    );

    Ok(())
}

#[test]
fn test_nested_empty_namespace_in_union_and_denormalize_roundtrip() -> TestResult {
    // Union variant with nested empty namespace record inside a namespaced outer record.
    let schema_str = r#"{
        "type": "record",
        "name": "Outer",
        "namespace": "com.example",
        "fields": [
            {
                "name": "opt_inner",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": "Inner",
                        "namespace": "",
                        "fields": [
                            {
                                "name": "deep",
                                "type": {
                                    "type": "record",
                                    "name": "Deep",
                                    "fields": [{"name": "v", "type": "int"}]
                                }
                            },
                            { "name": "deep_ref", "type": "Deep" }
                        ]
                    }
                ]
            }
        ]
    }"#;

    let schema = Schema::parse_str(schema_str)?;
    let val = Value::Record(vec![(
        "opt_inner".into(),
        Value::Union(
            1,
            Box::new(Value::Record(vec![
                (
                    "deep".into(),
                    Value::Record(vec![("v".into(), Value::Int(7))]),
                ),
                (
                    "deep_ref".into(),
                    Value::Record(vec![("v".into(), Value::Int(8))]),
                ),
            ])),
        ),
    )]);
    assert!(val.validate(&schema));
    let resolved = val.clone().resolve(&schema)?;
    assert_eq!(resolved, val);

    let encoded = GenericDatumWriter::builder(&schema)
        .build()?
        .write_value_to_vec(val.clone())?;
    let decoded = GenericDatumReader::builder(&schema)
        .build()?
        .read_value(&mut &encoded[..])?;
    assert_eq!(decoded, val);

    // Denormalizing an external null-namespace schema into a namespaced record and serializing
    // must preserve the null namespace on round-trip.
    let null_ns = r#"{
        "type": "record",
        "name": "ExternalNull",
        "namespace": "",
        "fields": [{"name": "x", "type": "int"}]
    }"#;
    let outer = r#"{
        "type": "record",
        "name": "Outer",
        "namespace": "com.example",
        "fields": [{"name": "ext", "type": "ExternalNull"}]
    }"#;
    let (mut outer_schema, schemata) = Schema::parse_str_with_list(outer, [null_ns])?;
    outer_schema.denormalize(&schemata)?;
    let serialized = serde_json::to_string(&outer_schema)?;
    let reparsed = Schema::parse_str(&serialized)?;
    assert_eq!(reparsed.canonical_form(), outer_schema.canonical_form());
    assert_eq!(reparsed, outer_schema);

    Ok(())
}
