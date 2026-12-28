//! `guestbox-prepare <guest.wasm> <out.wasm> [--prelude <file>] [--library <folder>]`: starts a
//! guest once, with the embedder's prelude, and writes it back as it then stands.

use std::path::PathBuf;

use wasmtime::{Caller, Config, Engine, Linker, Store};
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::{FsPerms, WasiCtxBuilder};

struct Arguments {
    guest: PathBuf,
    out: PathBuf,
    prelude: Option<PathBuf>,
    library: Option<PathBuf>,
}

fn arguments() -> Option<Arguments> {
    let mut args = std::env::args_os().skip(1);
    let mut given = Arguments {
        guest: args.next()?.into(),
        out: args.next()?.into(),
        prelude: None,
        library: None,
    };
    while let Some(option) = args.next() {
        let into = match option.to_str()? {
            "--prelude" => &mut given.prelude,
            "--library" => &mut given.library,
            _ => return None,
        };
        *into = Some(args.next()?.into());
    }
    Some(given)
}

fn put(c: &mut Caller<'_, WasiP1Ctx>, at: u32, bytes: &[u8]) -> wasmtime::Result<()> {
    let memory = c.get_export("memory").and_then(|e| e.into_memory());
    let memory = memory.ok_or_else(|| wasmtime::format_err!("the guest exports no memory"))?;
    memory.write(c, at as usize, bytes)?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> wasmtime::Result<()> {
    let Some(given) = arguments() else {
        eprintln!(
            "guestbox-prepare <guest.wasm> <out.wasm> [--prelude <file>] [--library <folder>]"
        );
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
    // The prelude is alone in its folder, whatever else its own holds.
    let embedder = given.out.with_extension("embedder");
    // § one ctwxsj6re@thzbd
    if let Some(prelude) = &given.prelude {
        std::fs::create_dir_all(&embedder)?;
        std::fs::copy(prelude, embedder.join("prelude"))?;
        wasi.preopened_dir(&embedder, "/embedder", FsPerms::ReadOnly)?;
    }
    if let Some(library) = &given.library {
        wasi.preopened_dir(library, "/lib", FsPerms::ReadOnly)?;
    }
    let mut store: Store<WasiP1Ctx> = Store::new(&engine, wasi.build_p1());
    let mut linker: Linker<WasiP1Ctx> = Linker::new(&engine);
    p1::add_to_linker_async(&mut linker, |c| c)?;
    // § ar0x136wt@f9j4z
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
            wasmtime::bail!("a prelude calls no function of the embedder as it loads")
        },
    )?;
    let guest = std::fs::read(&given.guest)?;
    let prepared = wasmtime_wizer::Wizer::new()
        .run(&mut store, &guest, async |store, module| {
            linker.instantiate_async(store, module).await
        })
        .await;
    if given.prelude.is_some() {
        std::fs::remove_dir_all(&embedder)?;
    }
    let prepared = prepared.map_err(|e| wasmtime::format_err!("{e:?}"))?;
    std::fs::write(&given.out, prepared)?;
    Ok(())
}
