//! What the host keeps beside an instance: its bounds, and what it reads of the world.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cpu_time::ThreadTime;
use rand_chacha::ChaCha20Rng;
use rand_chacha::rand_core::SeedableRng;
use wasmtime::{Memory, ResourceLimiter};

use crate::turn::Bound;
use crate::world::World;

/// The bytes one element of a table takes in the host.
const TABLE_ELEMENT: usize = size_of::<usize>();

pub(crate) fn now() -> Duration {
    ThreadTime::now().as_duration()
}

/// What the host keeps beside an instance.
pub(crate) struct Held {
    memory_left: usize,
    pub(crate) compute: Duration,
    // § one bcpsx7j6g.a@7esq2
    /// The thread's processor time as the turn began.
    pub(crate) began: Duration,
    /// The word that has the guest stop by itself once it is written, and what to write there.
    pub(crate) watch: Option<(Memory, u32, u32)>,
    /// Whether it was written in this turn.
    pub(crate) warned: bool,
    /// What the last turn spent.
    pub(crate) spent: Duration,
    /// The bound that a trap below comes from, where the trap does not say it.
    pub(crate) over: Option<Bound>,
    pub(crate) time: Option<u64>,
    pub(crate) chance: Option<ChaCha20Rng>,
    pub(crate) world: World,
    pub(crate) last_words: Vec<u8>,
    // § one zdv5x0p53.b@mb0dx
    /// What it printed in this turn, kept here so that a bound does not take it along.
    pub(crate) printed: Vec<u8>,
    /// How long a text may be that the guest gives in one piece.
    pub(crate) text: usize,
    /// The text it printed and gave the embedder's functions in this turn.
    pub(crate) asked: usize,
}

impl Held {
    pub(crate) const LAST_WORDS: usize = 1024;

    pub(crate) fn empty() -> Self {
        Self::new(0, Duration::ZERO, World::default())
    }

    pub(crate) fn new(memory_left: usize, compute: Duration, world: World) -> Self {
        Self {
            memory_left,
            compute,
            began: now(),
            watch: None,
            warned: false,
            spent: Duration::ZERO,
            over: None,
            time: world.time.map(nanos),
            chance: world.seed.map(ChaCha20Rng::from_seed),
            world,
            last_words: Vec::new(),
            printed: Vec::new(),
            text: usize::MAX,
            asked: 0,
        }
    }

    pub(crate) fn said(&mut self, bytes: &[u8]) {
        self.last_words.extend_from_slice(bytes);
        let old = self.last_words.len().saturating_sub(Self::LAST_WORDS);
        self.last_words.drain(..old);
    }

    /// Counts `bytes` of text that the guest gives in the middle of its turn.
    pub(crate) fn gives(&mut self, bytes: usize) -> wasmtime::Result<()> {
        self.asked = self.asked.saturating_add(bytes);
        if self.asked > self.text {
            self.over = Some(Bound::Text);
            wasmtime::bail!("the script gives more text than its bound");
        }
        Ok(())
    }

    // § one t9rrpf9ak.a@yhb9a
    /// Keeps what the script prints, up to its bound.
    pub(crate) fn prints(&mut self, bytes: &[u8]) -> wasmtime::Result<()> {
        let room = self.text.saturating_sub(self.asked);
        self.printed
            .extend_from_slice(&bytes[..bytes.len().min(room)]);
        self.gives(bytes.len())
    }

    /// The lines printed in this turn.
    pub(crate) fn lines(&mut self) -> Vec<String> {
        let printed = std::mem::take(&mut self.printed);
        if printed.is_empty() {
            return Vec::new();
        }
        let printed = String::from_utf8_lossy(&printed);
        let printed = printed.strip_suffix('\n').unwrap_or(&printed);
        printed.split('\n').map(str::to_owned).collect()
    }

    fn take(&mut self, bytes: usize) -> wasmtime::Result<bool> {
        // § pd9bc33r0@8s8wt
        match self.memory_left.checked_sub(bytes) {
            Some(left) => {
                self.memory_left = left;
                Ok(true)
            }
            None => {
                // § one pd9bc33r0.a@nj2s1
                // An error and no `false`: the script would see an allocation fail, and catch it.
                self.over = Some(Bound::Memory);
                wasmtime::bail!("the script asks for more memory than its bound")
            }
        }
    }
}

pub(crate) fn nanos(time: SystemTime) -> u64 {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
}

impl ResourceLimiter for Held {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        _: Option<usize>,
    ) -> wasmtime::Result<bool> {
        self.take(desired.saturating_sub(current))
    }

    fn table_growing(
        &mut self,
        current: usize,
        desired: usize,
        _: Option<usize>,
    ) -> wasmtime::Result<bool> {
        self.take(
            desired
                .saturating_sub(current)
                .saturating_mul(TABLE_ELEMENT),
        )
    }
}
