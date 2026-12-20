use std::sync::Arc;

use dozer_types::{
    parking_lot::Mutex,
    types::{Field, FieldType, Record, Schema, SourceDefinition},
};
use wasmi::{
    core::ValType, Config, Engine, Func, Linker, Module, Store, StoreLimits, StoreLimitsBuilder,
    Val,
};

use crate::{
    arg_utils::{validate_arg_type, validate_num_arguments},
    error::Error,
    execution::{Expression, ExpressionType},
};

const FUEL_PER_CALL: u64 = 1_000_000;

#[derive(Clone, Debug)]
pub struct Udf {
    name: String,
    args: Vec<Expression>,
    params: Vec<ValType>,
    return_type: FieldType,
    nullable: bool,
    function: Func,
    store: Arc<Mutex<Store<StoreLimits>>>,
}

impl PartialEq for Udf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.args == other.args
    }
}

impl Udf {
    pub fn new(
        name: &str,
        path: &str,
        args: Vec<Expression>,
        schema: &Schema,
    ) -> Result<Self, Error> {
        let path = if path.ends_with(".wasm") {
            path.to_owned()
        } else {
            format!("{path}.wasm")
        };
        let error = |message| Error::Wasm {
            name: name.to_owned(),
            message,
        };
        let bytes = std::fs::read(&path).map_err(|e| error(format!("{path}: {e}")))?;
        let engine = Engine::new(Config::default().consume_fuel(true));
        let limits = StoreLimitsBuilder::new()
            .memory_size(64 << 20)
            .table_elements(10_000)
            .build();
        let mut store = Store::new(&engine, limits);
        store.limiter(|limits| limits);
        let runtime_error = |e: wasmi::Error| error(e.to_string());
        store.set_fuel(FUEL_PER_CALL).map_err(runtime_error)?;
        let module = Module::new(&engine, &bytes).map_err(runtime_error)?;
        let instance = Linker::new(&engine)
            .instantiate(&mut store, &module)
            .and_then(|pre| pre.start(&mut store))
            .map_err(runtime_error)?;
        let function = instance
            .get_func(&store, name)
            .ok_or_else(|| error(format!("missing function export in {path}")))?;
        let signature = function.ty(&store);
        let return_type = match signature.results() {
            [ValType::I32 | ValType::I64] => FieldType::Int,
            [ValType::F32 | ValType::F64] => FieldType::Float,
            _ => return Err(error("expected one numeric result".into())),
        };
        let params = signature.params();
        validate_num_arguments(params.len()..params.len() + 1, args.len(), name)?;
        let mut nullable = false;
        for (i, (arg, param)) in args.iter().zip(params).enumerate() {
            let mut expected = vec![
                FieldType::Int,
                FieldType::UInt,
                FieldType::I128,
                FieldType::U128,
                FieldType::Int8,
            ];
            match param {
                ValType::I32 | ValType::I64 => {}
                ValType::F32 | ValType::F64 => expected.push(FieldType::Float),
                _ => return Err(error(format!("unsupported parameter {i}: {param:?}"))),
            }
            if matches!(arg, Expression::Literal(Field::Null)) {
                nullable = true;
            } else {
                nullable |= validate_arg_type(arg, expected, schema, name, i)?.nullable;
            }
        }
        Ok(Self {
            name: name.to_owned(),
            args,
            params: params.to_vec(),
            return_type,
            nullable,
            function,
            store: Arc::new(Mutex::new(store)),
        })
    }

    pub fn get_type(&self) -> ExpressionType {
        ExpressionType::new(
            self.return_type,
            self.nullable,
            SourceDefinition::Dynamic,
            false,
        )
    }

    pub fn to_string(&self, schema: &Schema) -> String {
        let args = self
            .args
            .iter()
            .map(|arg| arg.to_string(schema))
            .collect::<Vec<_>>();
        format!("{}({})", self.name, args.join(","))
    }

    pub fn evaluate(&mut self, record: &Record, schema: &Schema) -> Result<Field, Error> {
        let mut inputs = Vec::with_capacity(self.args.len());
        for (i, (arg, param)) in self.args.iter_mut().zip(&self.params).enumerate() {
            let field = match arg.evaluate(record, schema)? {
                Field::Null => return Ok(Field::Null),
                Field::Int8(n) => Field::Int(n.into()),
                field => field,
            };
            let value = match param {
                ValType::I32 => field
                    .to_int()
                    .and_then(|n| i32::try_from(n).ok())
                    .map(Val::I32),
                ValType::I64 => field.to_int().map(Val::I64),
                ValType::F32 => field.to_float().map(|n| Val::F32((n as f32).into())),
                ValType::F64 => field.to_float().map(|n| Val::F64(n.into())),
                _ => None,
            };
            inputs.push(value.ok_or_else(|| Error::InvalidFunctionArgument {
                function_name: self.name.clone(),
                argument_index: i,
                argument: field,
            })?);
        }
        let mut store = self.store.lock();
        let mut outputs = [Val::I32(0)];
        store
            .set_fuel(FUEL_PER_CALL)
            .and_then(|()| self.function.call(&mut *store, &inputs, &mut outputs))
            .map_err(|e| Error::Wasm {
                name: self.name.clone(),
                message: e.to_string(),
            })?;
        match outputs[0] {
            Val::I32(n) => Ok(Field::Int(n.into())),
            Val::I64(n) => Ok(Field::Int(n)),
            Val::F32(n) => Ok(Field::Float(f64::from(f32::from(n)).into())),
            Val::F64(n) => Ok(Field::Float(f64::from(n).into())),
            _ => unreachable!("validated numeric result"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::ExpressionBuilder;
    use dozer_types::{models::config::Config, serde_yaml, types::FieldDefinition};
    use sqlparser::{dialect::GenericDialect, parser::Parser};

    // (module (func (export "plus") (param i32 i32) (result i32)
    //   local.get 0 local.get 1 i32.add))
    const PLUS: &[u8] = b"\0asm\x01\0\0\0\x01\x07\x01\x60\x02\x7f\x7f\x01\x7f\x03\x02\x01\0\x07\x08\x01\x04plus\0\0\x0a\x09\x01\x07\0\x20\0\x20\x01\x6a\x0b";

    #[test]
    fn wasm_sql_call() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("math");
        std::fs::write(path.with_extension("wasm"), PLUS).unwrap();
        let config: Config = serde_yaml::from_str(&format!(
            "version: 1\napp_name: test\nudfs:\n  wasm:\n    plus: '{}'",
            path.display()
        ))
        .unwrap();
        let mut schema = Schema::default();
        for name in ["a", "b"] {
            schema.field(
                FieldDefinition::new(name.into(), FieldType::Int, true, SourceDefinition::Dynamic),
                false,
            );
        }
        let runtime = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap(),
        );
        let mut builder = ExpressionBuilder::new(2, runtime.clone());
        let expr = Parser::new(&GenericDialect {})
            .try_with_sql("PLUS(a, b)")
            .unwrap()
            .parse_expr()
            .unwrap();
        let mut udf = runtime
            .block_on(builder.build(true, &expr, &schema, &config.udfs))
            .unwrap();
        drop(dir);
        assert_eq!(udf.to_string(&schema), "plus(a,b)");
        let typ = udf.get_type(&schema).unwrap();
        assert_eq!(typ.return_type, FieldType::Int);
        assert!(typ.nullable);
        let mut call = |a| udf.evaluate(&Record::new(vec![a, Field::Int(2)]), &schema);
        assert_eq!(call(Field::Int(40)).unwrap(), Field::Int(42));
        assert_eq!(call(Field::Null).unwrap(), Field::Null);
        assert!(matches!(
            call(Field::Int(i64::MAX)),
            Err(Error::InvalidFunctionArgument { .. })
        ));
    }

    #[test]
    fn wasm_rejects_invalid_modules_and_signatures() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("math.wasm");
        let path = file.to_str().unwrap();
        let load = |name: &str, args| Udf::new(name, path, args, &Schema::default());
        assert!(matches!(load("plus", vec![]), Err(Error::Wasm { .. })));
        std::fs::write(path, b"invalid").unwrap();
        assert!(matches!(load("plus", vec![]), Err(Error::Wasm { .. })));
        std::fs::write(path, PLUS).unwrap();
        assert!(matches!(load("missing", vec![]), Err(Error::Wasm { .. })));
        assert!(matches!(
            load("plus", vec![]),
            Err(Error::InvalidNumberOfArguments { .. })
        ));
        assert!(matches!(
            load("plus", vec![Expression::Literal(Field::Boolean(true)); 2]),
            Err(Error::InvalidFunctionArgumentType { .. })
        ));
    }
}
