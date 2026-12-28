# AGENTS, Substantial

<silcrow notes="docs/decisions/**/*.md" default-branch="main" code="**/*" docs="" tests="conventions" test-markers="error rust/tests/**:allow python/tests/**:allow typescript/test/**:allow" note-words="error:3000" scheme="26 md=25 rust=27 js=27 python=27 html=25 css=25 hcl=25 helm=28 cedar=25 dockerfile=25 prisma=25 jsonc=25 sql=29 fallback=25">
This repo follows [Silcrow](https://github.com/zifeo/silcrow).
Decisions: the notes the `notes` list matches, `docs/decisions/**/*.md` by default. Before any change, run `silcrow agent` and follow its output.
Engineering principles:
- Locality: keep behavior, data, and decisions close to where they are used, and fix a shared defect once at its source.
- Explicitness: make inputs, outputs, dependencies, and failure modes visible.
- Economy: use the smallest mechanism that completely solves the problem, reusing existing code before adding any, and finish every caller, test, and fixture it touches.
- Stability: preserve observable behavior, including error handling and validation, across refactors unless a law changes it.
- Decisions: state each law as a business decision, in plain and abstract words a person can reason about and steer behavior with, never as a restatement of the code, and leave out any value or detail with no reason behind it.
- Verifiability: prefer deterministic behavior that can be checked directly, leave a test for new non-trivial logic, and name what was skipped or left unchecked.
- Order: make it work, then make it right, then make it fast only when a measured need or a law demands it.
</silcrow>

The laws of the protocol core, `wasm/substantial.wasm`, are carried by the conformance tests that exercise it (`rust/tests/`, `python/tests/`, `typescript/test/`, `dev/cross/`), and the layout it keeps by its schema in `proto/`. Host code carries the host's own laws, at the code that decides them, never at a value it only passes to the core.
