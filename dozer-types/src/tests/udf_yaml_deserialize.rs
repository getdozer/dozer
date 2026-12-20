use crate::models::udf_config::{OnnxConfig, UdfConfig, UdfType};

#[test]
fn standard() {
    let udf_config = r#"
    name: is_fraudulent
    config: !Onnx
      path: ./models/model_file
  "#;
    let deserializer_result = serde_yaml::from_str::<UdfConfig>(udf_config).unwrap();
    let udf_conf = UdfConfig {
        config: UdfType::Onnx(OnnxConfig {
            path: "./models/model_file".to_string(),
        }),
        name: "is_fraudulent".to_string(),
    };
    let expected = udf_conf;
    assert_eq!(expected, deserializer_result);
}

#[test]
fn wasm_mapping_and_tagged_list() {
    use crate::models::config::Config;
    let parse = |udfs| {
        serde_yaml::from_str::<Config>(&format!("version: 1\napp_name: test\nudfs:\n{udfs}"))
            .unwrap()
            .udfs
    };
    let mapped = parse("  wasm:\n    plus: udfs/math");
    assert_eq!(
        mapped,
        parse("  - name: plus\n    config: !Wasm\n      path: udfs/math")
    );
    assert_eq!(mapped[0].name, "plus");
    assert_eq!(
        mapped[0].config,
        UdfType::Wasm {
            path: "udfs/math".into()
        }
    );
    let legacy = parse("  - name: model\n    config: !Onnx\n      path: model");
    assert!(matches!(legacy[0].config, UdfType::Onnx(_)));
}
