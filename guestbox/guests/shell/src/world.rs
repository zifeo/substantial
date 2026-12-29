//! What the shell reads outside: the embedder's clock, chance and functions.

use bashkit::{Builtin, BuiltinContext, ExecResult};
use serde_json::Value;

use crate::Failure;

#[repr(C)]
struct Part {
    at: *const u8,
    len: usize,
}

#[link(wasm_import_module = "wasi_snapshot_preview1")]
unsafe extern "C" {
    fn clock_time_get(clock: i32, precision: i64, at: *mut u64) -> i32;
    fn random_get(at: *mut u8, len: usize) -> i32;
    fn fd_write(to: i32, parts: *const Part, n: usize, wrote: *mut usize) -> i32;
}

#[link(wasm_import_module = "guestbox")]
unsafe extern "C" {
    #[link_name = "function"]
    fn embedder_function(at: *const u8, len: usize) -> u64;
}

/// The embedder's time in nanoseconds, `None` where it gives none.
pub fn now() -> Option<u64> {
    let mut nanos = 0;
    // SAFETY: the host writes eight bytes there, or none.
    (unsafe { clock_time_get(0, 1, &raw mut nanos) } == 0).then_some(nanos)
}

fn fill(at: *mut u8, len: usize) -> bool {
    // SAFETY: `len` bytes at `at` are the caller's, and the host writes no others.
    unsafe { random_get(at, len) == 0 }
}

/// A number of the embedder's chance, `None` where it gives none.
pub fn draw() -> Option<u32> {
    let mut bytes = [0; 4];
    fill(bytes.as_mut_ptr(), 4).then(|| u32::from_le_bytes(bytes))
}

pub fn function(asked: &str) -> Result<Value, Failure> {
    // SAFETY: the host reads the text, and gives one it asked `guest_alloc` for.
    let answer = unsafe {
        let gave = embedder_function(asked.as_ptr(), asked.len());
        let (at, len) = ((gave >> 32) as usize as *mut u8, gave as u32 as usize);
        Vec::from_raw_parts(at, len, len)
    };
    serde_json::from_slice(&answer).expect("a result of the embedder")
}

/// Gives the embedder what the script prints at once: a bound that ends it takes along all that is
/// still here.
pub fn print(bytes: &[u8]) {
    let mut wrote = 0;
    let part = Part {
        at: bytes.as_ptr(),
        len: bytes.len(),
    };
    // SAFETY: the host reads the bytes, and writes how many it took.
    let failed = unsafe { fd_write(1, &raw const part, 1, &raw mut wrote) };
    assert_eq!(failed, 0, "a text it prints does not go out");
}

/// `sleep` where the embedder gives no call of that name: the shell's own would wait for a clock that
/// never moves.
pub struct NoSleep;

// § one vmfvkxbj3.b@get7r
#[async_trait::async_trait]
impl Builtin for NoSleep {
    async fn execute(&self, given: BuiltinContext<'_>) -> bashkit::Result<ExecResult> {
        Ok(match given.args {
            [none] if none.trim_end_matches(['s', 'm', 'h', 'd']).parse() == Ok(0.0) => {
                ExecResult::ok(String::new())
            }
            _ => ExecResult::err(
                "sleep: it needs the call `sleep`, which the embedder does not give\n".to_owned(),
                1,
            ),
        })
    }
}

/// `date` where the embedder gives no time.
pub struct NoTime;

#[async_trait::async_trait]
impl Builtin for NoTime {
    async fn execute(&self, _: BuiltinContext<'_>) -> bashkit::Result<ExecResult> {
        Ok(ExecResult::err(
            "date: the embedder gives no time\n".to_owned(),
            1,
        ))
    }
}

/// What the shell measures its own time with, which never moves inside a turn.
#[unsafe(no_mangle)]
extern "Rust" fn __bashkit_host_now_micros() -> u64 {
    now().unwrap_or(0) / 1000
}

#[unsafe(no_mangle)]
unsafe extern "Rust" fn __getrandom_v03_custom(
    at: *mut u8,
    len: usize,
) -> Result<(), getrandom_old::Error> {
    match fill(at, len) {
        true => Ok(()),
        false => panic!("the embedder gives no chance"),
    }
}
