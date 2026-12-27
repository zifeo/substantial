//! The walks of a script: the values of every `for .. in` are given to the prelude's `__walk`,
//! which walks a table in an order of its keys, where Luau's own depends on the addresses of what
//! the table held, others at each replay.
//!
//! Luau walks a table by itself, without a call that a host could take over, so the source is
//! rewritten, its lines kept. It is read only once Luau compiled it, so what no compiler takes
//! never comes here.

#[derive(Clone, Copy, PartialEq)]
enum Token<'a> {
    /// A name or a keyword.
    Word(&'a str),
    Open,
    Close,
    /// Any other token that a statement may follow: a literal, or the end of a type.
    Operand,
    Operator,
}

/// What a token opened, until what closes it.
#[derive(Clone, Copy, PartialEq)]
enum Open {
    Bracket,
    /// Until `end` or `until`.
    Block,
    /// An `if` statement, until `end`.
    If,
    /// An `if` expression, until its `else`.
    IfExpression,
    /// A `while` or a `for`, until its `do`.
    Head,
    /// A `for .. in`, whose values start at this byte, until its `do`.
    Values(usize),
}

/// The line of a word that no script may write, and why.
pub(super) fn refused(source: &str) -> Option<(usize, &'static str)> {
    let tokens = tokens(source)?;
    let texts: Vec<&str> = (tokens.iter()).map(|(_, a, b)| &source[*a..*b]).collect();
    // `name =`, `.name =` or `["name"] =`, never a comparison.
    let given = |i: usize| {
        let quoted = !matches!(tokens[i].0, Token::Word(_));
        let at = i + 1 + usize::from(quoted && texts.get(i + 1) == Some(&"]"));
        texts.get(at) == Some(&"=") && texts.get(at + 1) != Some(&"=")
    };
    tokens.iter().enumerate().find_map(|(i, (_, start, _))| {
        let word = texts[i].trim_matches(['"', '\'', '[', ']']);
        let why = match word {
            "__mode" if given(i) => {
                "a table with weak references loses its entries when memory is collected, at \
                 another moment at each replay"
            }
            "__walk" if texts[i] == "__walk" => "__walk is the runner's own",
            _ => return None,
        };
        Some((source[..*start].matches('\n').count() + 1, why))
    })
}

/// `source` with the values of every `for .. in` given to `__walk`; `None` if it is not read to
/// its end.
pub(super) fn walked(source: &str) -> Option<String> {
    // A `>` ends a type or compares, which only what follows tells. Before an `if`, each is read both
    // ways, first as its line suggests, until every block closes.
    let tokens = tokens(source)?;
    let doubts = tokens.windows(2);
    let doubts = doubts.filter(|w| source[w[0].1..w[0].2] == *">" && w[1].0 == Token::Word("if"));
    let same_line: Vec<bool> = doubts
        .map(|w| !source[w[0].2..w[1].1].contains('\n'))
        .collect();
    let readings = 1_usize << same_line.len().min(10);
    (0..readings).find_map(|flips| {
        let compares = |i: usize| same_line[i] != (i < 10 && flips >> i & 1 == 1);
        walked_as(source, &tokens, compares)
    })
}

/// `compares`: whether the `>` before the `if` number `i` that follows one compares.
fn walked_as(
    source: &str,
    tokens: &[(Token<'_>, usize, usize)],
    compares: impl Fn(usize) -> bool,
) -> Option<String> {
    let mut doubts = 0;
    let mut open: Vec<Open> = Vec::new();
    let mut inserts: Vec<(usize, &str)> = Vec::new();
    // Whether a statement may start at the next token: an `if` is an expression elsewhere.
    let mut statement = true;
    for (i, &(token, start, end)) in tokens.iter().enumerate() {
        let at_statement = std::mem::replace(&mut statement, true);
        match token {
            Token::Operand => {
                let doubted = source[start..end] == *">"
                    && tokens.get(i + 1).is_some_and(|t| t.0 == Token::Word("if"));
                // A `;` between two items of a table starts no statement.
                let item = source[start..end] == *";" && open.last() == Some(&Open::Bracket);
                statement = !item && !(doubted && compares(doubts));
                doubts += usize::from(doubted);
            }
            Token::Operator => statement = false,
            Token::Open => {
                open.push(Open::Bracket);
                statement = false;
            }
            Token::Close => (open.pop()? == Open::Bracket).then_some(())?,
            Token::Word("function" | "repeat") => open.push(Open::Block),
            Token::Word("while" | "for") => {
                open.push(Open::Head);
                statement = false;
            }
            Token::Word("in") => {
                *open.last_mut().filter(|o| **o == Open::Head)? = Open::Values(end);
                statement = false;
            }
            Token::Word("do") => {
                match open.last() {
                    Some(Open::Values(from)) => {
                        inserts.extend([(*from, " __walk("), (start, ") ")]);
                        open.pop();
                    }
                    Some(Open::Head) => {
                        open.pop();
                    }
                    _ => {}
                }
                open.push(Open::Block);
            }
            Token::Word("if") => {
                open.push(match at_statement {
                    true => Open::If,
                    false => Open::IfExpression,
                });
                statement = false;
            }
            Token::Word("then") => match open.last()? {
                Open::If => {}
                Open::IfExpression => statement = false,
                _ => return None,
            },
            Token::Word("else") => match open.last()? {
                Open::If => {}
                Open::IfExpression => {
                    open.pop();
                    statement = false;
                }
                _ => return None,
            },
            Token::Word("elseif" | "until" | "return" | "and" | "or" | "not") => {
                if token == Token::Word("until") {
                    (open.pop()? == Open::Block).then_some(())?;
                }
                statement = false;
            }
            Token::Word("end") => {
                matches!(open.pop()?, Open::Block | Open::If).then_some(())?;
            }
            Token::Word(_) => {}
        }
    }
    if !open.is_empty() {
        return None;
    }
    // An outer loop's `do` comes after the loops in its values.
    inserts.sort_by_key(|(at, _)| *at);
    let mut rewritten = String::with_capacity(source.len() + inserts.len() * 8);
    let mut from = 0;
    for (at, text) in inserts {
        rewritten.push_str(&source[from..at]);
        rewritten.push_str(text);
        from = at;
    }
    rewritten.push_str(&source[from..]);
    Some(rewritten)
}

/// The tokens of a source, with their first byte and the one after their last; `None` for a
/// string or a comment without its end. The text of an interpolated string is an operand, and
/// each of its expressions stands between brackets.
fn tokens(source: &str) -> Option<Vec<(Token<'_>, usize, usize)>> {
    let s = source.as_bytes();
    let mut tokens = Vec::new();
    // Whether each brace open is an interpolated string's.
    let mut braces: Vec<bool> = Vec::new();
    let mut i = 0;
    while i < s.len() {
        let start = i;
        let token = match s[i] {
            c if c.is_ascii_whitespace() || c == 0x0b => {
                i += 1;
                continue;
            }
            b'-' if s[i..].starts_with(b"--") => {
                i = match long_bracket(s, i + 2) {
                    Some(end) => end?,
                    None => (s[i..].iter().position(|c| *c == b'\n')).map_or(s.len(), |n| i + n),
                };
                continue;
            }
            b'[' if let Some(end) = long_bracket(s, i) => {
                i = end?;
                Token::Operand
            }
            quote @ (b'"' | b'\'') => {
                i = 1 + until(s, i + 1, &[quote])?;
                Token::Operand
            }
            c if c == b'`' || (c == b'}' && braces.last() == Some(&true)) => {
                if c == b'}' {
                    braces.pop();
                    tokens.push((Token::Close, i, i + 1));
                }
                i = 1 + until(s, i + 1, b"`{")?;
                if s[i - 1] == b'{' {
                    braces.push(true);
                    Token::Open
                } else {
                    Token::Operand
                }
            }
            c @ (b'(' | b'[' | b'{') => {
                if c == b'{' {
                    braces.push(false);
                }
                i += 1;
                Token::Open
            }
            c @ (b')' | b']' | b'}') => {
                if c == b'}' {
                    braces.pop()?;
                }
                i += 1;
                Token::Close
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                while i < s.len() && (s[i].is_ascii_alphanumeric() || s[i] == b'_') {
                    i += 1;
                }
                Token::Word(&source[start..i])
            }
            c if c.is_ascii_digit() => {
                while i < s.len() && (s[i].is_ascii_alphanumeric() || b"_.".contains(&s[i])) {
                    i += 1;
                }
                Token::Operand
            }
            b'.' if s[i..].starts_with(b"...") => {
                i += 3;
                Token::Operand
            }
            // The last two may end a type, `T?` or `Array<T>`.
            b';' | b'?' | b'>' => {
                i += 1;
                Token::Operand
            }
            _ => {
                i += 1;
                Token::Operator
            }
        };
        tokens.push((token, start, i));
    }
    Some(tokens)
}

/// Where the first of `ends` stands from `i`, none of them after a backslash.
fn until(s: &[u8], mut i: usize, ends: &[u8]) -> Option<usize> {
    while !ends.contains(s.get(i)?) {
        i += if s[i] == b'\\' { 2 } else { 1 };
    }
    Some(i)
}

/// The end of the long string or comment whose bracket opens at `i`: `None` if none opens there,
/// `Some(None)` if it never ends.
fn long_bracket(s: &[u8], i: usize) -> Option<Option<usize>> {
    let level = s.get(i + 1..)?.iter().take_while(|c| **c == b'=').count();
    if s.get(i) != Some(&b'[') || s.get(i + 1 + level) != Some(&b'[') {
        return None;
    }
    let close = format!("]{}]", "=".repeat(level)).into_bytes();
    let from = i + 2 + level;
    let end = s[from..].windows(close.len()).position(|w| w == close);
    Some(end.map(|n| from + n + close.len()))
}

#[cfg(test)]
mod tests {
    use super::walked;

    fn same(source: &str) {
        assert_eq!(walked(source).as_deref(), Some(source));
    }

    #[test]
    fn the_values_of_a_walk_are_given_to_the_prelude() {
        for (source, expected) in [
            ("for k in t do end", "for k in __walk( t ) do end"),
            (
                "for k: string, v: {T} in pairs(t) do\nend",
                "for k: string, v: {T} in __walk( pairs(t) ) do\nend",
            ),
            (
                "for k in (function() for x in a do end return a end)() do end",
                "for k in __walk( (function() for x in __walk( a ) do end return a end)() ) do end",
            ),
            (
                "for k in if a then b else c do end",
                "for k in __walk( if a then b else c ) do end",
            ),
            (
                "local s = `{(function() for x in a do end end)()} in {b} do`",
                "local s = `{(function() for x in __walk( a ) do end end)()} in {b} do`",
            ),
        ] {
            assert_eq!(walked(source).as_deref(), Some(expected));
        }
    }

    #[test]
    fn a_source_without_a_walk_is_kept() {
        for source in [
            "for i = 1, 10 do end while a do end repeat do end until b",
            "-- for k in t do\n--[[ for k in t do ]] --[==[ ]] for k in t do ]==]",
            "local s = 'for k in t do \\' ' .. \"in\" .. [[ for k in t do ]] .. [=[ ]] ]=]",
            "local x: Array<T>\nif a then b() elseif c then d() else e() end",
            "local x: string?\nif a then end",
            "local x = a > if b then 1 else 0\nif x then end",
            "local x: Array<number>\nif a then b() end\nlocal y = 3 > if c then 1 else 2",
            "local t = { 1; if c then 2 else 3 } if t then end",
            "local x: Array<T>\nif a then b() end local y = 1 >= if a then b else c",
            "local x = if a then if b then 1 else 2 else if c then 3 else 4\nif x then end",
            "local x = if a then 1 elseif b then 2 else 3 if x then end",
            "f(if a then 1 else 2) if a then end return if a then 1 else 2",
            "local s = `a \\{ in {`{b}` .. '}'} do` local t = { {}, `{1}` }",
            "local n = 1e5 local m = 0x1F local t = {...} if t then end",
        ] {
            same(source);
        }
    }

    #[test]
    fn a_source_without_its_ends_is_not_read() {
        for source in [
            "for k in t do",
            "local s = 'a",
            "end",
            ")",
            "local s = [[ a",
        ] {
            assert_eq!(walked(source), None);
        }
    }
}
