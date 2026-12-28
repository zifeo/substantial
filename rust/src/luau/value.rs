//! Values between a script and JSON.
//!
//! A Lua table is both a list and an object, and an empty one is neither. One read from a JSON
//! object carries the metatable `objects`, which tells it once it is empty; any other empty table
//! is a list.

use mlua::{LightUserData, Lua, Table, Value as Lua_};
use serde_json::{Map, Number, Value};
use std::collections::BTreeMap;

use super::vm::Objects;

/// Below what serde_json reads, inside the values of the host that hold it.
const DEPTH: usize = 120;

/// The largest integer a double holds with every one before it.
const SAFE: f64 = ((1_i64 << 53) - 1) as f64;

/// What a list holds for a JSON null, which `nil` would cut it at: the script's `null`.
pub(super) const NULL: LightUserData = LightUserData(std::ptr::null_mut());

/// What a script calls the type of `value`.
pub(super) fn kind(value: &Lua_) -> &'static str {
    match value {
        Lua_::Integer(_) => "number",
        Lua_::LightUserData(_) | Lua_::Error(_) => "userdata",
        other => other.type_name(),
    }
}

/// `value` as a script reads it: a null is `nil`, and `null` inside a list.
pub(super) fn to_lua(lua: &Lua, objects: &Objects, value: &Value) -> mlua::Result<Lua_> {
    Ok(match value {
        Value::Null => Lua_::Nil,
        Value::Bool(b) => Lua_::Boolean(*b),
        // An integer past 2^53 - 1 comes from a TypeScript run alone, which wrote a double.
        Value::Number(n) => Lua_::Number(
            n.as_f64()
                .ok_or_else(|| mlua::Error::runtime(format!("the number {n} is not a double")))?,
        ),
        Value::String(s) => Lua_::String(lua.create_string(s)?),
        Value::Array(items) => {
            let list = lua.create_table_with_capacity(items.len(), 0)?;
            for (i, item) in items.iter().enumerate() {
                let item = match item {
                    // § one w05vv0dbf.b@y643a
                    Value::Null => Lua_::LightUserData(NULL),
                    item => to_lua(lua, objects, item)?,
                };
                list.raw_set(i + 1, item)?;
            }
            Lua_::Table(list)
        }
        Value::Object(fields) => {
            let object = lua.create_table_with_capacity(0, fields.len())?;
            for (key, field) in fields {
                object.raw_set(key.as_str(), to_lua(lua, objects, field)?)?;
            }
            object.set_metatable(Some(objects.meta.clone()))?;
            Lua_::Table(object)
        }
    })
}

/// The JSON of a script's value, or where in it something JSON cannot hold stands, and what.
pub(super) fn to_json(objects: &Objects, value: &Lua_) -> Result<Value, String> {
    Writer {
        objects,
        path: Vec::new(),
        left: objects.most,
    }
    .value(value)
}

/// As [`to_json`], of a value that is an object even empty: an input, the state of a loop.
pub(super) fn to_object(objects: &Objects, value: &Lua_) -> Result<Value, String> {
    match to_json(objects, value)? {
        Value::Array(items) if items.is_empty() => Ok(Value::Object(Map::new())),
        value @ Value::Object(_) => Ok(value),
        Value::Array(_) => Err("a list, where only a table of named fields goes".into()),
        other => Err(format!("{other}, where only a table of named fields goes")),
    }
}

struct Writer<'a> {
    objects: &'a Objects,
    /// The keys down to the value being written.
    path: Vec<String>,
    /// The bytes it may still take: a table held twice is written twice, at each level again.
    left: usize,
}

impl Writer<'_> {
    fn refused(&self, what: &str) -> String {
        match self.path.is_empty() {
            true => what.to_owned(),
            false => format!("{what} at {}", self.path.concat().trim_start_matches('.')),
        }
    }

    fn inside(&mut self, key: String, value: &Lua_) -> Result<Value, String> {
        if self.path.len() == DEPTH {
            return Err("a table that holds itself, or is too deep".into());
        }
        self.path.push(key);
        let written = self.value(value)?;
        self.path.pop();
        Ok(written)
    }

    fn value(&mut self, value: &Lua_) -> Result<Value, String> {
        // § w05vv0dbf@atcj4
        let text = match value {
            Lua_::String(s) => s.as_bytes().len(),
            _ => 0,
        };
        self.take(size_of::<Value>() + text)?;
        match value {
            Lua_::Nil => Ok(Value::Null),
            Lua_::LightUserData(p) if *p == NULL => Ok(Value::Null),
            Lua_::Boolean(b) => Ok(Value::Bool(*b)),
            Lua_::Integer(i) => self.number(*i as f64),
            Lua_::Number(n) => self.number(*n),
            Lua_::String(s) => match s.to_str() {
                Ok(s) => Ok(Value::String(s.to_owned())),
                Err(_) => Err(self.refused("a string that is not UTF-8")),
            },
            Lua_::Table(t) => self.table(t),
            other => Err(self.refused(&format!("a {}, which is not JSON", kind(other)))),
        }
    }

    fn take(&mut self, bytes: usize) -> Result<(), String> {
        // § ewmweve2j.b@ncnmt
        let left = self.left.checked_sub(bytes);
        self.left = left.ok_or("larger, as JSON, than the memory of the script")?;
        Ok(())
    }

    fn number(&self, n: f64) -> Result<Value, String> {
        // Without a fraction, as TypeScript writes its own.
        // § one w05vv0dbf.d@v97qm
        if n.fract() == 0.0 && n.abs() <= SAFE {
            return Ok(Value::Number(Number::from(n as i64)));
        }
        let number = Number::from_f64(n);
        number.map_or_else(
            || Err(self.refused(&format!("the number {n}"))),
            |n| Ok(Value::Number(n)),
        )
    }

    fn table(&mut self, table: &Table) -> Result<Value, String> {
        // By key: the order of a table is not one.
        let mut fields = BTreeMap::new();
        let mut items = Vec::new();
        for pair in table.pairs::<Lua_, Lua_>() {
            let (key, value) = pair.map_err(|e| e.to_string())?;
            let index = match &key {
                Lua_::Integer(i) => Some(*i as f64),
                Lua_::Number(n) => Some(*n),
                _ => None,
            };
            match (&key, index) {
                (_, Some(n)) => {
                    let item = self.inside(format!("[{n}]"), &value)?;
                    items.push((n, item));
                }
                (Lua_::String(s), _) => {
                    let Ok(key) = s.to_str() else {
                        return Err(self.refused("a key that is not UTF-8"));
                    };
                    self.take(key.len())?;
                    let field = self.inside(format!(".{}", &*key), &value)?;
                    fields.insert(key.to_owned(), field);
                }
                (other, _) => {
                    let what = format!("a key that is a {}, which is not JSON", kind(other));
                    return Err(self.refused(&what));
                }
            }
        }
        // § one w05vv0dbf.a@k523z
        if items.is_empty() {
            let object =
                !fields.is_empty() || table.metatable().as_ref() == Some(&self.objects.meta);
            return Ok(match object {
                true => Value::Object(fields.into_iter().collect()),
                false => Value::Array(Vec::new()),
            });
        }
        // § w05vv0dbf.c@38ac5
        if !fields.is_empty() {
            return Err(self.refused("a table with both named fields and items"));
        }
        items.sort_by(|(a, _), (b, _)| a.total_cmp(b));
        if let Some(i) = (items.iter().enumerate()).position(|(i, (n, _))| *n != (i + 1) as f64) {
            return Err(self.refused(&format!("a list without its item {}", i + 1)));
        }
        // § end w05vv0dbf.c
        Ok(Value::Array(items.into_iter().map(|(_, v)| v).collect()))
    }
}
