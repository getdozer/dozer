use schemars::JsonSchema;

use crate::serde::{Deserialize, Serialize};
use serde::de::{value::MapAccessDeserializer, MapAccess, SeqAccess, Visitor};
use std::{collections::BTreeMap, fmt};

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WasmUdfMap {
    pub wasm: BTreeMap<String, String>,
}

// This input shape also describes the accepted alternatives in generated schemas.
#[derive(JsonSchema)]
#[serde(untagged)]
#[allow(dead_code)]
pub enum UdfConfigInput {
    List(Vec<UdfConfig>),
    Map(WasmUdfMap),
}

pub fn deserialize_udfs<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<UdfConfig>, D::Error> {
    struct UdfsVisitor;
    impl<'de> Visitor<'de> for UdfsVisitor {
        type Value = Vec<UdfConfig>;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a UDF list or a mapping containing wasm function paths")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self::Value, A::Error> {
            let mut functions = Vec::new();
            while let Some(function) = sequence.next_element()? {
                functions.push(function);
            }
            Ok(functions)
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            let input = WasmUdfMap::deserialize(MapAccessDeserializer::new(map))?;
            Ok(input
                .wasm
                .into_iter()
                .map(|(name, path)| UdfConfig {
                    name,
                    config: UdfType::Wasm(WasmConfig { path, export: None }),
                })
                .collect())
        }
    }
    deserializer.deserialize_any(UdfsVisitor)
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Eq, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct UdfConfig {
    /// name of the model function
    pub name: String,
    /// setting for what type of udf to use; Default: Onnx
    pub config: UdfType,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Eq, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub enum UdfType {
    Onnx(OnnxConfig),
    JavaScript(JavaScriptConfig),
    Wasm(WasmConfig),
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Eq, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct WasmConfig {
    pub path: String,
    #[serde(default)]
    pub export: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Eq, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct OnnxConfig {
    /// path to the model file
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JavaScriptConfig {
    /// path to the module file
    pub module: String,
}
