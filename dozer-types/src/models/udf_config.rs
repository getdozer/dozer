use schemars::JsonSchema;

use crate::serde::{Deserialize, Serialize};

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
    Wasm { path: String },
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

#[derive(JsonSchema)]
#[schemars(untagged, deny_unknown_fields)]
#[allow(dead_code)]
pub(super) enum Udfs {
    List(Vec<UdfConfig>),
    Modules {
        wasm: std::collections::BTreeMap<String, String>,
    },
}

// Dispatch before deserializing the list so serde_yaml preserves !Onnx and !JavaScript tags.
pub(super) fn deserialize_udfs<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<UdfConfig>, D::Error> {
    use serde::de::{self, value::SeqAccessDeserializer};

    struct UdfVisitor;

    impl<'de> de::Visitor<'de> for UdfVisitor {
        type Value = Vec<UdfConfig>;

        fn expecting(&self, fmt: &mut std::fmt::Formatter) -> std::fmt::Result {
            fmt.write_str("a UDF list or a wasm mapping")
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            Vec::deserialize(SeqAccessDeserializer::new(seq))
        }

        fn visit_map<A: de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Modules {
                wasm: std::collections::BTreeMap<String, String>,
            }
            let modules = Modules::deserialize(de::value::MapAccessDeserializer::new(map))?;
            Ok(modules
                .wasm
                .into_iter()
                .map(|(name, path)| UdfConfig {
                    name,
                    config: UdfType::Wasm { path },
                })
                .collect())
        }
    }

    deserializer.deserialize_any(UdfVisitor)
}
