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
        let function = Self {
            engine,
            module: Arc::new(module),
            export: export.into(),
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

#[cfg(test)]
mod tests {
    use super::*;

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
