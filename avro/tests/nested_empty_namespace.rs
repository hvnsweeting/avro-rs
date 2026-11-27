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

use apache_avro::Schema;
use apache_avro_test_helper::TestResult;
use pretty_assertions::assert_eq;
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
