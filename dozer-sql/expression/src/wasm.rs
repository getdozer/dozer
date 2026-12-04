use crate::{
    error::Error,
    execution::{Expression, ExpressionType},
};
use dozer_types::{
    models::udf_config::WasmConfig,
    types::{Field, FieldType, Record, Schema, SourceDefinition},
};
use std::io::Read;
use std::sync::Arc;
use wasmi::core::ValueType;
use wasmi::{Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder, Value};

const FUEL: u64 = 100_000;
const MEMORY_BYTES: usize = 16 * 1024 * 1024;

/// A compiled module with no host imports and fresh state for each invocation.
#[derive(Clone)]
pub struct WasmFunction {
    engine: Engine,
    module: Arc<Module>,
    export: String,
    bytes: Arc<[u8]>,
    parameters: Vec<ValueType>,
    result: ValueType,
}

impl std::fmt::Debug for WasmFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmFunction")
            .field("export", &self.export)
            .finish()
    }
}

impl PartialEq for WasmFunction {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes && self.export == other.export
    }
}

impl WasmFunction {
    pub fn new(bytes: &[u8], export: &str) -> Result<Self, String> {
        let mut config = Config::default();
        config.consume_fuel(true);
        let engine = Engine::new(&config);
        let module = Module::new(&engine, bytes).map_err(|e| e.to_string())?;
        if module.imports().next().is_some() {
            return Err("WASM UDFs cannot import host functions or resources".into());
        }
        let mut function = Self {
            engine,
            module: Arc::new(module),
            export: export.into(),
            bytes: bytes.into(),
            parameters: Vec::new(),
            result: ValueType::I32,
        };
        // Validate the export at planning time, including bounded start code.
        let (store, instance) = function.instantiate()?;
        let exported = instance
            .get_func(&store, export)
            .ok_or_else(|| format!("WASM function export not found: {export}"))?;
        let signature = exported.ty(&store);
        if signature.results().len() != 1 {
            return Err("WASM UDFs must return exactly one numeric value".into());
        }
        if !signature
            .params()
            .iter()
            .chain(signature.results())
            .all(|typ| {
                matches!(
                    typ,
                    ValueType::I32 | ValueType::I64 | ValueType::F32 | ValueType::F64
                )
            })
        {
            return Err("WASM UDF signatures must contain only numeric values".into());
        }
        function.parameters = signature.params().to_vec();
        function.result = signature.results()[0];
        Ok(function)
    }

    fn instantiate(&self) -> Result<(Store<StoreLimits>, wasmi::Instance), String> {
        let limits = StoreLimitsBuilder::new()
            .memory_size(MEMORY_BYTES)
            .table_elements(10_000)
            .instances(1)
            .memories(1)
            .tables(1)
            .build();
        let mut store = Store::new(&self.engine, limits);
        store.limiter(|limits| limits);
        store.add_fuel(FUEL).map_err(|e| e.to_string())?;
        let instance = Linker::<StoreLimits>::new(&self.engine)
            .instantiate(&mut store, &self.module)
            .and_then(|instance| instance.start(&mut store))
            .map_err(|e| e.to_string())?;
        Ok((store, instance))
    }

    pub fn invoke(&self, arguments: &[Value]) -> Result<Value, String> {
        let (mut store, instance) = self.instantiate()?;
        let function = instance
            .get_func(&store, &self.export)
            .ok_or_else(|| "WASM function export disappeared".to_string())?;
        let signature = function.ty(&store);
        let mut result = [Value::default(signature.results()[0])];
        function
            .call(&mut store, arguments, &mut result)
            .map_err(|e| e.to_string())?;
        Ok(result[0].clone())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Udf {
    pub name: String,
    pub args: Vec<Expression>,
    function: WasmFunction,
}

impl Udf {
    pub fn new(
        name: String,
        config: &WasmConfig,
        args: Vec<Expression>,
        schema: &Schema,
    ) -> Result<Self, Error> {
        let path = std::path::Path::new(&config.path);
        let file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound && path.extension().is_none() =>
            {
                std::fs::File::open(path.with_extension("wasm"))
                    .map_err(|e| Error::Wasm(e.to_string()))?
            }
            Err(error) => return Err(Error::Wasm(error.to_string())),
        };
        let mut bytes = Vec::new();
        file.take(16 * 1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| Error::Wasm(e.to_string()))?;
        if bytes.len() > 16 * 1024 * 1024 {
            return Err(Error::Wasm("WASM modules must be at most 16 MiB".into()));
        }
        let function = WasmFunction::new(&bytes, config.export.as_deref().unwrap_or(&name))
            .map_err(Error::Wasm)?;
        if args.len() != function.parameters.len() {
            return Err(Error::Wasm(
                "WASM argument count does not match the export".into(),
            ));
        }
        for (arg, parameter) in args.iter().zip(&function.parameters) {
            if matches!(arg, Expression::Literal(Field::Null)) {
                continue;
            }
            let typ = arg.get_type(schema)?.return_type;
            let valid = match parameter {
                ValueType::I32 | ValueType::I64 => matches!(
                    typ,
                    FieldType::Int | FieldType::UInt | FieldType::I128 | FieldType::U128
                ),
                ValueType::F32 | ValueType::F64 => typ == FieldType::Float,
                _ => false,
            };
            if !valid {
                return Err(Error::Wasm(
                    "SQL argument type does not match the WASM numeric ABI".into(),
                ));
            }
        }
        Ok(Self {
            name,
            args,
            function,
        })
    }

    pub fn get_type(&self) -> ExpressionType {
        let typ = match self.function.result {
            ValueType::I32 | ValueType::I64 => FieldType::Int,
            _ => FieldType::Float,
        };
        ExpressionType::new(typ, true, SourceDefinition::Dynamic, false)
    }

    pub fn evaluate(&mut self, record: &Record, schema: &Schema) -> Result<Field, Error> {
        let mut arguments = Vec::with_capacity(self.args.len());
        for (arg, parameter) in self.args.iter_mut().zip(&self.function.parameters) {
            let value = arg.evaluate(record, schema)?;
            if value == Field::Null {
                return Ok(Field::Null);
            }
            let converted = match (value, parameter) {
                (Field::Int(n), ValueType::I64) => Value::I64(n),
                (Field::UInt(n), ValueType::I64) => Value::I64(
                    n.try_into()
                        .map_err(|_| Error::Wasm("integer overflow".into()))?,
                ),
                (Field::I128(n), ValueType::I64) => Value::I64(
                    n.try_into()
                        .map_err(|_| Error::Wasm("integer overflow".into()))?,
                ),
                (Field::U128(n), ValueType::I64) => Value::I64(
                    n.try_into()
                        .map_err(|_| Error::Wasm("integer overflow".into()))?,
                ),
                (Field::Int(n), ValueType::I32) => Value::I32(
                    n.try_into()
                        .map_err(|_| Error::Wasm("integer overflow".into()))?,
                ),
                (Field::UInt(n), ValueType::I32) => Value::I32(
                    n.try_into()
                        .map_err(|_| Error::Wasm("integer overflow".into()))?,
                ),
                (Field::I128(n), ValueType::I32) => Value::I32(
                    n.try_into()
                        .map_err(|_| Error::Wasm("integer overflow".into()))?,
                ),
                (Field::U128(n), ValueType::I32) => Value::I32(
                    n.try_into()
                        .map_err(|_| Error::Wasm("integer overflow".into()))?,
                ),
                (Field::Float(n), ValueType::F64) => Value::F64(n.0.into()),
                (Field::Float(n), ValueType::F32) if (n.0 as f32) as f64 == n.0 => {
                    Value::F32((n.0 as f32).into())
                }
                _ => {
                    return Err(Error::Wasm(
                        "unsupported or lossy WASM argument conversion".into(),
                    ))
                }
            };
            arguments.push(converted);
        }
        match self.function.invoke(&arguments).map_err(Error::Wasm)? {
            Value::I32(n) => Ok(Field::Int(n.into())),
            Value::I64(n) => Ok(Field::Int(n)),
            Value::F32(n) => Ok(Field::Float((f32::from(n) as f64).into())),
            Value::F64(n) => Ok(Field::Float(f64::from(n).into())),
            _ => Err(Error::Wasm("unsupported WASM result".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn module_file(source: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&wat::parse_str(source).unwrap()).unwrap();
        file
    }

    #[test]
    fn extensionless_issue_path_loads_wasm_file() {
        let directory = tempfile::tempdir().unwrap();
        let base = directory.path().join("answer");
        std::fs::write(
            base.with_extension("wasm"),
            wat::parse_str("(module (func (export \"answer\") (result i64) i64.const 42))")
                .unwrap(),
        )
        .unwrap();
        let config = WasmConfig {
            path: base.to_str().unwrap().into(),
            export: None,
        };
        let schema = Schema::default();
        let mut udf = Udf::new("answer".into(), &config, vec![], &schema).unwrap();
        assert_eq!(
            udf.evaluate(&Record::new(vec![]), &schema).unwrap(),
            Field::Int(42)
        );
    }

    #[test]
    fn sql_builder_loads_and_evaluates_wasm() {
        use crate::builder::ExpressionBuilder;
        use dozer_types::models::udf_config::{UdfConfig, UdfType};
        use sqlparser::{dialect::GenericDialect, parser::Parser};
        let file = module_file("(module (func (export \"double\") (param i64) (result i64) local.get 0 i64.const 2 i64.mul))");
        let config = UdfConfig {
            name: "double".into(),
            config: UdfType::Wasm(WasmConfig {
                path: file.path().to_str().unwrap().into(),
                export: None,
            }),
        };
        let syntax = Parser::new(&GenericDialect {})
            .try_with_sql("double(7)")
            .unwrap()
            .parse_expr()
            .unwrap();
        let runtime = Arc::new(tokio::runtime::Runtime::new().unwrap());
        let mut builder = ExpressionBuilder::new(0, runtime.clone());
        let schema = Schema::default();
        let mut expr = runtime
            .block_on(builder.build(false, &syntax, &schema, &[config]))
            .unwrap();
        assert_eq!(
            expr.evaluate(&Record::new(vec![]), &schema).unwrap(),
            Field::Int(14)
        );
        assert_eq!(expr.get_type(&schema).unwrap().return_type, FieldType::Int);
    }

    #[test]
    fn integer_narrowing_is_checked() {
        let file =
            module_file("(module (func (export \"run\") (param i32) (result i32) local.get 0))");
        let config = WasmConfig {
            path: file.path().to_str().unwrap().into(),
            export: None,
        };
        let schema = Schema::default();
        let mut udf = Udf::new(
            "run".into(),
            &config,
            vec![Expression::Literal(Field::Int(i64::MAX))],
            &schema,
        )
        .unwrap();
        assert!(udf.evaluate(&Record::new(vec![]), &schema).is_err());
    }

    #[test]
    fn nullable_column_propagates_null() {
        use dozer_types::types::FieldDefinition;
        let file =
            module_file("(module (func (export \"run\") (param i64) (result i64) local.get 0))");
        let config = WasmConfig {
            path: file.path().to_str().unwrap().into(),
            export: None,
        };
        let mut schema = Schema::default();
        schema.fields.push(FieldDefinition::new(
            "value".into(),
            FieldType::Int,
            true,
            SourceDefinition::Dynamic,
        ));
        let mut udf = Udf::new(
            "run".into(),
            &config,
            vec![Expression::Column { index: 0 }],
            &schema,
        )
        .unwrap();
        assert_eq!(
            udf.evaluate(&Record::new(vec![Field::Null]), &schema)
                .unwrap(),
            Field::Null
        );
    }

    fn function(wat: &str) -> WasmFunction {
        WasmFunction::new(&wat::parse_str(wat).unwrap(), "run").unwrap()
    }

    #[test]
    fn numeric_call() {
        let f = function("(module (func (export \"run\") (param i32) (result i32) local.get 0 i32.const 2 i32.mul))");
        assert_eq!(f.invoke(&[Value::I32(7)]).unwrap().i32(), Some(14));
    }

    #[test]
    fn state_does_not_cross_rows() {
        let f = function("(module (global $g (mut i32) (i32.const 0)) (func (export \"run\") (result i32) global.get $g i32.const 1 i32.add global.set $g global.get $g))");
        assert_eq!(f.invoke(&[]).unwrap().i32(), Some(1));
        assert_eq!(f.invoke(&[]).unwrap().i32(), Some(1));
    }

    #[test]
    fn infinite_loop_exhausts_fuel() {
        let f = function(
            "(module (func (export \"run\") (result i32) (loop $again br $again) i32.const 0))",
        );
        assert!(f.invoke(&[]).is_err());
    }

    #[test]
    fn host_imports_are_rejected() {
        let bytes = wat::parse_str("(module (import \"host\" \"read\" (func)) (func (export \"run\") (result i32) i32.const 0))").unwrap();
        assert!(WasmFunction::new(&bytes, "run").is_err());
    }

    #[test]
    fn initial_memory_is_bounded() {
        let bytes = wat::parse_str(
            "(module (memory 257) (func (export \"run\") (result i32) i32.const 0))",
        )
        .unwrap();
        assert!(WasmFunction::new(&bytes, "run").is_err());
    }

    #[test]
    fn missing_export_and_reference_results_are_rejected() {
        let bytes =
            wat::parse_str("(module (func (export \"other\") (result i32) i32.const 0))").unwrap();
        assert!(WasmFunction::new(&bytes, "run").is_err());
        let bytes =
            wat::parse_str("(module (func (export \"run\") (result externref) ref.null extern))")
                .unwrap();
        assert!(WasmFunction::new(&bytes, "run").is_err());
    }

    #[test]
    fn traps_are_errors() {
        let f = function("(module (func (export \"run\") (result i32) unreachable))");
        assert!(f.invoke(&[]).is_err());
    }
}
