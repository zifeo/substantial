//! Browser engines return -1 from a denied memory.grow. Trap before the
//! interpreter can catch it. Only the prepared Guestbox memory32 images
//! (one defined memory and no imported globals) are supported.
use wasm_bindgen::prelude::*;
use wasm_encoder::{
    reencode::{self, Reencode, utils},
    *,
};
use wasmparser as parse;

type Error = reencode::Error<&'static str>;
struct Guard {
    pages: u64,
    slot: Option<u32>,
    bounded: bool,
}

impl Reencode for Guard {
    type Error = &'static str;

    fn memory_type(&mut self, ty: parse::MemoryType) -> Result<MemoryType, Error> {
        // § pd9bc33r0@erdwy
        if self.bounded
            || ty.memory64
            || ty.shared
            || ty.page_size_log2.is_some()
            || ty.initial > self.pages
        {
            return Err(Error::UserError(
                "engine exceeds memory limit or uses unsupported memory",
            ));
        }
        self.bounded = true;
        let mut mem = utils::memory_type(self, ty);
        mem.maximum = Some(mem.maximum.unwrap_or(self.pages).min(self.pages));
        Ok(mem)
    }

    fn parse_global_section(
        &mut self,
        globals: &mut GlobalSection,
        section: parse::GlobalSectionReader<'_>,
    ) -> Result<(), Error> {
        utils::parse_global_section(self, globals, section)?;
        self.slot = Some(globals.len());
        globals.global(
            GlobalType {
                val_type: ValType::I32,
                mutable: true,
                shared: false,
            },
            &ConstExpr::i32_const(0),
        );
        Ok(())
    }

    fn parse_export_section(
        &mut self,
        exports: &mut ExportSection,
        section: parse::ExportSectionReader<'_>,
    ) -> Result<(), Error> {
        utils::parse_export_section(self, exports, section)?;
        exports.export(
            "guestbox_growth",
            ExportKind::Global,
            self.slot.ok_or(Error::UserError("missing globals"))?,
        );
        Ok(())
    }

    fn parse_function_body(
        &mut self,
        code: &mut CodeSection,
        body: parse::FunctionBody<'_>,
    ) -> Result<(), Error> {
        // § pd9bc33r0.a@tbmy7
        let slot = self.slot.ok_or(Error::UserError("missing globals"))?;
        let mut f = self.new_function_with_parsed_locals(&body)?;
        let mut ops = body.get_operators_reader()?;
        while !ops.eof() {
            let op = self.parse_instruction(&mut ops)?;
            f.instruction(&op);
            if matches!(op, Instruction::MemoryGrow(_)) {
                f.instructions()
                    .global_set(slot)
                    .global_get(slot)
                    .i32_const(-1)
                    .i32_eq()
                    .if_(BlockType::Empty)
                    .unreachable()
                    .end()
                    .global_get(slot);
            }
        }
        code.function(&f);
        Ok(())
    }
}

#[wasm_bindgen]
pub fn limit_memory(image: &[u8], pages: u32) -> Result<Vec<u8>, JsError> {
    let mut module = Module::new();
    let mut guard = Guard {
        pages: pages.into(),
        slot: None,
        bounded: false,
    };
    guard
        .parse_core_module(&mut module, parse::Parser::new(0), image)
        .map_err(|e| JsError::new(&e.to_string()))?;
    if !guard.bounded {
        return Err(JsError::new("missing memory"));
    }
    Ok(module.finish())
}
