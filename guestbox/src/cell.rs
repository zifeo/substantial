//! An instance of a guest: its memory, its bounds, a text in and a text out, and why it stopped.

use std::time::Duration;

use wasmtime::{Instance, Memory, Store, Trap, TypedFunc, UpdateDeadline, WasmResults};

use crate::guest::Loaded;
use crate::held::{Held, now};
use crate::turn::Bound;
use crate::world::{Limits, World};

/// What takes a text and gives one.
pub(crate) type Asked = TypedFunc<(u32, u32), u64>;

/// How many ticks of the clock a guest that was told has to stop by itself.
const GRACE: u64 = 2;

pub(crate) struct Cell {
    store: Store<Held>,
    instance: Instance,
    memory: Memory,
    alloc: TypedFunc<u32, u32>,
    free: TypedFunc<(u32, u32), ()>,
    panic: TypedFunc<(), u64>,
    /// The line where a script stopped, for a guest that tells it.
    line: Option<TypedFunc<(), u32>>,
    text: usize,
}

/// Runs what waits for nothing outside: a guest runs on a stack of its own, and only wasmtime itself
/// yields, as it collects the guest's exceptions, to be asked again at once.
pub(crate) fn at_once<T>(run: impl Future<Output = T>) -> T {
    let mut run = std::pin::pin!(run);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        if let std::task::Poll::Ready(ended) = run.as_mut().poll(&mut cx) {
            return ended;
        }
    }
}

impl Cell {
    /// An instance of the guest as its scripts find it, nothing asked yet.
    pub(crate) fn open(loaded: &Loaded, limits: Limits, world: World) -> wasmtime::Result<Self> {
        let engine = loaded.linked.module().engine();
        let held = Held::new(limits.memory, limits.compute, world);
        let mut store = Store::new(engine, held);
        store.data_mut().text = limits.text;
        store.limiter(|held| held);
        // § bcpsx7j6g@fn3f5
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|mut store| {
            let held = store.data();
            if now().saturating_sub(held.began) <= held.compute {
                return Ok(UpdateDeadline::Continue(1));
            }
            // A guest that can is told first: it stops at the next line of its script, which it knows.
            if let Some((memory, at, word)) = held.watch.filter(|_| !held.warned) {
                if at as usize > memory.data_size(&store).saturating_sub(4) {
                    wasmtime::bail!("the guest names a word outside its memory");
                }
                // SAFETY: the four bytes are in the guest's memory, checked above, and its code, the
                // only one that reads them, waits for this call.
                unsafe {
                    let word_at = memory.data_ptr(&store).add(at as usize).cast();
                    std::ptr::write_unaligned(word_at, word.to_le_bytes());
                }
                store.data_mut().warned = true;
                return Ok(UpdateDeadline::Continue(GRACE));
            }
            // § one bcpsx7j6g.b@kev5p
            Ok(UpdateDeadline::Interrupt)
        });
        // § end bcpsx7j6g
        let instance = at_once(loaded.linked.instantiate_async(&mut store))?;
        let memory = instance.get_memory(&mut store, "memory");
        let mut cell = Self {
            memory: memory.ok_or_else(|| wasmtime::format_err!("it exports no memory"))?,
            alloc: instance.get_typed_func(&mut store, "guest_alloc")?,
            free: instance.get_typed_func(&mut store, "guest_free")?,
            panic: instance.get_typed_func(&mut store, "guest_panic")?,
            line: instance.get_typed_func(&mut store, "guest_line").ok(),
            store,
            instance,
            text: limits.text,
        };
        if let Some(image) = &loaded.embedded {
            image.restore(cell.memory, &mut cell.store)?;
        }
        cell.watch()?;
        Ok(cell)
    }

    /// Asks the guest which word stops it, if it has one.
    fn watch(&mut self) -> wasmtime::Result<()> {
        let watch = self
            .instance
            .get_typed_func::<(), u64>(&mut self.store, "guest_watch");
        if let Ok(watch) = watch {
            let told = at_once(watch.call_async(&mut self.store, ()))?;
            let word = ((told >> 32) as u32, told as u32);
            self.store.data_mut().watch = Some((self.memory, word.0, word.1));
        }
        Ok(())
    }

    pub(crate) fn function<R: WasmResults>(
        &mut self,
        name: &str,
    ) -> wasmtime::Result<TypedFunc<(u32, u32), R>> {
        self.instance.get_typed_func(&mut self.store, name)
    }

    pub(crate) fn held(&mut self) -> &mut Held {
        self.store.data_mut()
    }

    pub(crate) fn memory(&self) -> &[u8] {
        self.memory.data(&self.store)
    }

    /// Gives `text` to `f`, which gives nothing back.
    pub(crate) fn tell(
        &mut self,
        f: &TypedFunc<(u32, u32), ()>,
        text: &[u8],
    ) -> wasmtime::Result<()> {
        at_once(self.cross(f, text))
    }

    /// Gives `text` to `f` and reads what it gives with `read`, within what `spent` leaves of its time.
    pub(crate) fn ask<T>(
        &mut self,
        f: &Asked,
        text: &[u8],
        spent: Duration,
        read: impl FnOnce(&[u8]) -> wasmtime::Result<T>,
    ) -> wasmtime::Result<T> {
        let held = self.store.data_mut();
        held.began = now().saturating_sub(spent);
        held.asked = 0;
        let gave = at_once(async {
            let gave = self.cross(f, text).await?;
            let (at, len) = ((gave >> 32) as u32, gave as u32);
            // § one t9rrpf9ak@vxj14
            if len as usize > self.text {
                self.store.data_mut().over = Some(Bound::Text);
                wasmtime::bail!("the script gives more text than its bound");
            }
            let read = read(self.bytes(at, len))?;
            self.free.call_async(&mut self.store, (at, len)).await?;
            Ok(read)
        });
        let held = self.store.data_mut();
        held.spent = now().saturating_sub(held.began);
        if gave.is_ok() {
            self.calm();
        }
        gave
    }

    async fn cross<R: WasmResults + Sync>(
        &mut self,
        f: &TypedFunc<(u32, u32), R>,
        text: &[u8],
    ) -> wasmtime::Result<R> {
        let len = u32::try_from(text.len())?;
        let at = self.alloc.call_async(&mut self.store, len).await?;
        self.memory.write(&mut self.store, at as usize, text)?;
        let gave = f.call_async(&mut self.store, (at, len)).await?;
        self.free.call_async(&mut self.store, (at, len)).await?;
        Ok(gave)
    }

    /// Takes back the word written in a turn that ended before it saw it.
    fn calm(&mut self) {
        let held = self.store.data_mut();
        if std::mem::take(&mut held.warned)
            && let Some((memory, at, _)) = held.watch
        {
            let word = memory.write(&mut self.store, at as usize, &[0; 4]);
            word.expect("it was written there before");
        }
    }

    /// The line where the script stopped.
    pub(crate) fn line(&mut self) -> Option<u32> {
        let line = self.line.clone()?;
        let held = self.store.data_mut();
        // The guest has a moment to say it, whatever the script spent.
        held.began = now();
        held.warned = true;
        let line = at_once(line.call_async(&mut self.store, ())).ok()?;
        (line > 0).then_some(line)
    }

    fn bytes(&self, at: u32, len: u32) -> &[u8] {
        let data = self.memory.data(&self.store);
        let from = data.get(at as usize..).unwrap_or_default();
        from.get(..len as usize).unwrap_or_default()
    }

    // § one y7tw4rvkk@mcqm5
    pub(crate) fn bound(&mut self, e: &wasmtime::Error) -> Bound {
        if let Some(bound) = self.store.data_mut().over.take() {
            return bound;
        }
        match e.downcast_ref::<Trap>() {
            Some(Trap::Interrupt) => Bound::Compute,
            Some(Trap::UnreachableCodeReached) if self.store.data().warned => Bound::Compute,
            Some(Trap::StackOverflow) => Bound::Stack,
            _ => Bound::Engine(self.last_words(e)),
        }
    }

    fn last_words(&mut self, e: &wasmtime::Error) -> String {
        // The guest has a moment to say why, whatever the script spent.
        self.store.data_mut().began = now();
        self.store.data_mut().warned = true;
        let said = at_once(self.panic.call_async(&mut self.store, ())).unwrap_or_default();
        let said = self.bytes((said >> 32) as u32, said as u32);
        let mut said =
            String::from_utf8_lossy(&said[..said.len().min(Held::LAST_WORDS)]).into_owned();
        if said.is_empty() {
            said = String::from_utf8_lossy(&self.store.data().last_words)
                .trim()
                .to_owned();
        }
        match said.is_empty() {
            true => e.root_cause().to_string(),
            false => said,
        }
    }
}
