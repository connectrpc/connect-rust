//! Generates the same protos with `connectrpc-build`, whose stubs record only
//! the types it generates with vtable reflection. `src/generated` covers the
//! plugin layout.
fn main() {
    connectrpc_build::Config::new()
        .reflect_mode(connectrpc_build::ReflectMode::VTable)
        .files(&["proto/test/reflect/v1/echo.proto"])
        .includes(&["proto/"])
        .include_file("_connectrpc.rs")
        .compile()
        .unwrap();
}
