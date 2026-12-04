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
fn wasm_issue_shorthand() {
    use crate::models::config::Config;
    let config: Config = serde_yaml::from_str(
        "version: 1\napp_name: demo\nudfs:\n  wasm:\n    double: udfs/wasm/double\n",
    )
    .unwrap();
    assert_eq!(config.udfs.len(), 1);
    assert_eq!(config.udfs[0].name, "double");
    match &config.udfs[0].config {
        UdfType::Wasm(wasm) => assert_eq!(wasm.path, "udfs/wasm/double"),
        _ => panic!("Expected a WASM function"),
    }
}

#[test]
fn tagged_udf_list_remains_supported() {
    use crate::models::config::Config;
    let config: Config = serde_yaml::from_str("version: 1\napp_name: demo\nudfs:\n  - name: model\n    config: !Onnx\n      path: model.onnx\n  - name: double\n    config: !Wasm\n      path: double.wasm\n      export: run\n").unwrap();
    assert_eq!(config.udfs.len(), 2);
    assert!(matches!(config.udfs[0].config, UdfType::Onnx(_)));
    assert!(
        matches!(&config.udfs[1].config, UdfType::Wasm(config) if config.export.as_deref() == Some("run"))
    );
}

#[test]
fn shorthand_rejects_unknown_families() {
    use crate::models::config::Config;
    assert!(serde_yaml::from_str::<Config>(
        "version: 1\napp_name: demo\nudfs:\n  unknown:\n    f: f.wasm\n"
    )
    .is_err());
}
