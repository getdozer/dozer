# AssemblyScript Scalar UDFs

Build the checked-in numeric example from this directory:

```sh
npm ci --ignore-scripts
npm run build
```

AssemblyScript 0.27.31 compiles `assembly/index.ts` into
`build/functions.wasm`. The compiled module is checked in so Rust tests do not
require Node.js. It contains no host imports. Rebuild it after changing the source.

Add this section to a Dozer configuration, with paths relative to the process
working directory. Keep the application's existing sources and sinks:

```yaml
udfs:
  wasm:
    double: examples/wasm-udf/build/functions.wasm
    add: examples/wasm-udf/build/functions.wasm
```

Then use `double(integer_column)` or `add(float_column, other_float_column)` in
SQL. Each map key names the exported function. A path without an extension also
tries the `.wasm` suffix when the original path does not exist.

The existing list form also works and can select a differently named export:

```yaml
udfs:
  - name: twice
    config: !Wasm
      path: examples/wasm-udf/build/functions.wasm
      export: double
```

## Supported ABI and Limits

- Signed `i32` and `i64` parameters accept SQL integer fields with checked range
  conversion. Integer results become SQL `Int`. WASM does not encode signedness;
  unsigned AssemblyScript signatures are not a separate supported ABI.
- `f32` and `f64` parameters accept SQL `Float`. Conversion to `f32` must preserve
  the value exactly. Floating-point results become SQL `Float`.
- Exactly one numeric result is required. Strings, reference types, decimals,
  arrays, imported resources, WASI and host callbacks are not supported.
- A NULL argument produces NULL without calling the exported function.
- Every invocation creates fresh instance state. Mutable globals and memory do
  not persist between streaming operations.
- Each instantiation and call share 100,000 fuel units. Modules are limited to
  16 MiB of input bytes, 16 MiB of linear memory and 10,000 table elements.
  Imports, missing exports, traps and exhausted resources return errors.

## Verification

The following test uses the compiled AssemblyScript module through the actual
Dozer DAG executor. Ten inserted rows must each produce `Int(14)`:

```sh
cargo test -p dozer-sql --no-default-features --locked assemblyscript_wasm_runs_in_streaming_pipeline -- --nocapture
```

`assemblyscript_wasm_projects_update_and_delete_values` also runs an INSERT,
an UPDATE and a DELETE through the real executor. It checks the projected
values `14`, `14 -> 16`, and `16`, respectively.

Runtime and expression checks:

```sh
cargo test -p dozer-sql-expression --no-default-features --locked
cargo test -p dozer-types --no-default-features --locked udf_yaml_deserialize
```

These commands test local synthetic data. They do not establish buyer acceptance
or production performance.
