//! What a guest's C library and prelude find outside the sandbox: a clock and a chance where the
//! embedder gives them, its functions, and nothing else.

use std::collections::BTreeSet;

use rand_chacha::rand_core::RngCore;
use serde_json::Value;
use wasmtime::{Caller, Linker, Module, Val};

use crate::held::Held;
use crate::turn::Failure;

const WASI: &str = "wasi_snapshot_preview1";
/// WASI's number for what is not supported.
const REFUSED: i32 = 58;
const BAD_DESCRIPTOR: i32 = 8;
/// The standard output.
const PRINTED: i32 = 1;
/// No C library writes more parts in one call.
const MOST_PARTS: u32 = 1024;

/// The `len` bytes at `at` of the guest's memory, which the guest names and may name wrong.
fn slice<'a>(c: &'a mut Caller<'_, Held>, at: u32, len: u32) -> wasmtime::Result<&'a mut [u8]> {
    let memory = c.get_export("memory").and_then(|e| e.into_memory());
    let memory = memory.ok_or_else(|| wasmtime::format_err!("the guest exports no memory"))?;
    let (at, len) = (at as usize, len as usize);
    (memory.data_mut(c).get_mut(at..))
        .and_then(|rest| rest.get_mut(..len))
        .ok_or_else(|| wasmtime::format_err!("the guest names bytes outside its memory"))
}

fn put(c: &mut Caller<'_, Held>, at: u32, bytes: &[u8]) -> wasmtime::Result<()> {
    slice(c, at, bytes.len() as u32)?.copy_from_slice(bytes);
    Ok(())
}

pub(crate) fn linker(module: &Module) -> wasmtime::Result<Linker<Held>> {
    let mut linker: Linker<Held> = Linker::new(module.engine());
    let l = &mut linker;
    // § vmfvkxbj3@85zh2
    l.func_wrap(
        WASI,
        "clock_time_get",
        |mut c: Caller<'_, Held>, _: i32, _: i64, at: u32| match c.data().time {
            Some(nanos) => put(&mut c, at, &nanos.to_le_bytes()).map(|()| 0),
            // § one vmfvkxbj3.a@5p5w8
            None => Ok(REFUSED),
        },
    )?;
    l.func_wrap(
        WASI,
        "clock_res_get",
        |mut c: Caller<'_, Held>, _: i32, at: u32| put(&mut c, at, &1u64.to_le_bytes()).map(|()| 0),
    )?;
    l.func_wrap(
        WASI,
        "random_get",
        |mut c: Caller<'_, Held>, at: u32, len: u32| {
            let Some(mut chance) = c.data_mut().chance.take() else {
                return Ok(REFUSED);
            };
            chance.fill_bytes(slice(&mut c, at, len)?);
            c.data_mut().chance = Some(chance);
            Ok(0)
        },
    )?;
    // § end vmfvkxbj3
    for sizes in ["environ_sizes_get", "args_sizes_get"] {
        l.func_wrap(WASI, sizes, |mut c: Caller<'_, Held>, n: u32, len: u32| {
            put(&mut c, n, &[0; 4])?;
            put(&mut c, len, &[0; 4]).map(|()| 0)
        })?;
    }
    for list in ["environ_get", "args_get"] {
        l.func_wrap(WASI, list, |_: i32, _: i32| 0)?;
    }
    // No folder is open: the C library asks from the third descriptor on until it hears this.
    l.func_wrap(WASI, "fd_prestat_get", |_: i32, _: i32| BAD_DESCRIPTOR)?;
    l.func_wrap(WASI, "fd_write", written)?;
    // § one zdv5x0p53@k1q8m
    l.func_wrap_async("guestbox", "function", |c, (at, len): (u32, u32)| {
        Box::new(function(c, at, len))
    })?;
    // Every other import of the module is refused by name, or ends the script where it answers
    // nothing, as `proc_exit` does.
    let mut store = wasmtime::Store::new(module.engine(), Held::empty());
    let known = l.iter(&mut store).filter(|(module, ..)| *module == WASI);
    let known: BTreeSet<String> = known.map(|(_, name, _)| name.to_owned()).collect();
    for import in module.imports() {
        let ty = import.ty();
        let Some(ty) = ty.func().filter(|_| import.module() == WASI) else {
            continue;
        };
        if known.contains(import.name()) {
            continue;
        }
        l.func_new(WASI, import.name(), ty.clone(), |_, _, results| {
            match results.first_mut() {
                Some(first) => *first = Val::I32(REFUSED),
                None => wasmtime::bail!("the guest exits"),
            }
            Ok(())
        })?;
    }
    Ok(linker)
}

/// What a script prints, on the standard output, and the last words of a guest that gives up, on the
/// standard error, whose end is kept for the embedder.
fn written(mut c: Caller<'_, Held>, to: i32, parts: u32, n: u32, at: u32) -> wasmtime::Result<i32> {
    if n > MOST_PARTS {
        wasmtime::bail!("the guest writes in {n} parts at once");
    }
    let mut total = 0u32;
    for i in 0..n {
        let part = parts.wrapping_add(i.wrapping_mul(8));
        let mut word = |at: u32| -> wasmtime::Result<u32> {
            let bytes: &[u8] = slice(&mut c, at, 4)?;
            Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
        };
        let (from, len) = (word(part)?, word(part.wrapping_add(4))?);
        let bytes = slice(&mut c, from, len)?;
        match to {
            PRINTED => {
                let bytes = bytes.to_vec();
                c.data_mut().prints(&bytes)?;
            }
            _ => {
                let last = bytes[bytes.len().saturating_sub(Held::LAST_WORDS)..].to_vec();
                c.data_mut().said(&last);
            }
        }
        total = total.saturating_add(len);
    }
    put(&mut c, at, &total.to_le_bytes())?;
    Ok(0)
}

#[derive(serde::Deserialize)]
struct Asked {
    name: String,
    args: Vec<Value>,
}

/// Calls a function of the embedder.
async fn function(mut c: Caller<'_, Held>, at: u32, len: u32) -> wasmtime::Result<u64> {
    // § one t9rrpf9ak@26r6r
    c.data_mut().gives(len as usize)?;
    let bytes: &[u8] = slice(&mut c, at, len)?;
    let given: Result<Value, Failure> = match serde_json::from_slice::<Asked>(bytes) {
        Ok(Asked { name, args }) => match c.data().world.find(&name) {
            Some(f) => f(args),
            None => wasmtime::bail!("the guest calls {name:?}, which is no function"),
        },
        Err(e) => Err(Failure::new(
            "InvalidArgument",
            format!("the arguments do not cross: {e}"),
        )),
    };
    let text = serde_json::to_vec(&given)?;
    let len = u32::try_from(text.len())?;
    let alloc = c.get_export("guest_alloc").and_then(|e| e.into_func());
    let alloc = alloc.ok_or_else(|| wasmtime::format_err!("the guest exports no guest_alloc"))?;
    let alloc = alloc.typed::<u32, u32>(&c)?;
    let at = alloc.call_async(&mut c, len).await?;
    put(&mut c, at, &text)?;
    Ok(u64::from(at) << 32 | u64::from(len))
}
