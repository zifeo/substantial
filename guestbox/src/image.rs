//! What a guest's memory became since its module was instantiated, to give another instance the same.

use wasmtime::{AsContextMut, Memory};

/// Finer than a page of WebAssembly: a prelude changes a few bytes in many of those.
const PAGE: usize = 4096;

/// A guest keeps its whole state in its memory between two turns: its globals are then as they began.
pub(crate) struct Image {
    len: usize,
    /// The parts that changed, each with its place.
    parts: Vec<(usize, Vec<u8>)>,
}

impl Image {
    pub(crate) fn between(before: &[u8], after: &[u8]) -> Self {
        let mut parts: Vec<(usize, Vec<u8>)> = Vec::new();
        for (n, page) in after.chunks(PAGE).enumerate() {
            let at = n * PAGE;
            // Memory that grew begins as zeros.
            let same = match before.get(at..at + page.len()) {
                Some(was) => was == page,
                None => page.iter().all(|&byte| byte == 0),
            };
            if same {
                continue;
            }
            match parts.last_mut() {
                Some((from, part)) if *from + part.len() == at => part.extend_from_slice(page),
                _ => parts.push((at, page.to_vec())),
            }
        }
        Self {
            len: after.len(),
            parts,
        }
    }

    /// The bytes a memory holds with it.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Makes `memory`, of an instance just made, what this one was.
    pub(crate) fn restore(
        &self,
        memory: Memory,
        mut store: impl AsContextMut<Data = crate::held::Held>,
    ) -> wasmtime::Result<()> {
        let more = self.len.saturating_sub(memory.data_size(&store)) as u64;
        if more > 0 {
            let pages = more.div_ceil(memory.page_size(&store));
            crate::running::at_once(memory.grow_async(&mut store, pages))?;
        }
        for (at, part) in &self.parts {
            memory.write(&mut store, *at, part)?;
        }
        Ok(())
    }
}
