//! `guestbox-prepare <guest.wasm> <out.wasm>`: starts a guest once and writes it back as it then stands.

use std::path::PathBuf;

use wasmtime::{Caller, Config, Engine, Linker, Store};
use wasmtime_wasi::WasiCtxBuilder;
use wasmtime_wasi::p1::{self, WasiP1Ctx};

fn put(c: &mut Caller<'_, WasiP1Ctx>, at: u32, bytes: &[u8]) -> wasmtime::Result<()> {
    let memory = c.get_export("memory").and_then(|e| e.into_memory());
    let memory = memory.ok_or_else(|| wasmtime::format_err!("the guest exports no memory"))?;
    memory.write(c, at as usize, bytes)?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> wasmtime::Result<()> {
    let mut args = std::env::args_os().skip(1).map(PathBuf::from);
    let (Some(guest), Some(out), None) = (args.next(), args.next(), args.next()) else {
        eprintln!("guestbox-prepare <guest.wasm> <out.wasm>");
        std::process::exit(2);
    };
    let mut config = Config::new();
    // The NaN a processor computes has a sign of its own on each.
    config
        .cranelift_nan_canonicalization(true)
        .relaxed_simd_deterministic(true)
        .max_wasm_stack(1 << 20);
    let engine = Engine::new(&config)?;
    let mut wasi = WasiCtxBuilder::new();
    wasi.inherit_stderr().inherit_stdout();
    let mut store: Store<WasiP1Ctx> = Store::new(&engine, wasi.build_p1());
    let mut linker: Linker<WasiP1Ctx> = Linker::new(&engine);
    p1::add_to_linker_async(&mut linker, |c| c)?;
    // § ar0x136wt@7tb3k
    // The same clock and the same chance at each build, or no two are alike.
    linker.allow_shadowing(true);
    let wasi = "wasi_snapshot_preview1";
    linker.func_wrap(
        wasi,
        "clock_time_get",
        |mut c: Caller<'_, WasiP1Ctx>, _: i32, _: i64, at: u32| {
            put(&mut c, at, &[0; 8]).map(|()| 0)
        },
    )?;
    linker.func_wrap(
        wasi,
        "random_get",
        |mut c: Caller<'_, WasiP1Ctx>, at: u32, len: u32| {
            put(&mut c, at, &vec![7; len as usize]).map(|()| 0)
        },
    )?;
    // § end ar0x136wt
    linker.func_wrap(
        "guestbox",
        "function",
        |_: u32, _: u32| -> wasmtime::Result<u64> {
            wasmtime::bail!("a guest calls no function of an embedder as it is prepared")
        },
    )?;
    let guest = std::fs::read(guest)?;
    let prepared = wasmtime_wizer::Wizer::new()
        .run(&mut store, &guest, async |store, module| {
            linker.instantiate_async(store, module).await
        })
        .await;
    let prepared = prepared.map_err(|e| wasmtime::format_err!("{e:?}"))?;
    std::fs::write(out, prepared)?;
    Ok(())
}
