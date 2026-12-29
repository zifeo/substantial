-- What replaces the parts of Luau's own library whose answers depend on addresses, on the machine or
-- on the memory collected.
local given = ...

local native_error, native_next, native_tostring = error, next, tostring
local native_setmetatable, native_format = setmetatable, string.format
local rawequal, rawget, select, type = rawequal, rawget, select, type
local concat, sort, unpack = table.concat, table.sort, table.unpack
local getmetatable, null = given.metatable, given.null

-- The order of a table

local addressed = { table = true, ["function"] = true, userdata = true, thread = true, buffer = true }

-- The order of two keys of one kind, and of the kinds.
local ranks = { number = 1, string = 2, boolean = 3, vector = 4 }

local function before(a, b)
  local x, y = type(a), type(b)
  if x ~= y then
    return ranks[x] < ranks[y]
  end
  if x == "number" or x == "string" then
    return a < b
  end
  return native_tostring(a) < native_tostring(b)
end

-- A `level` is that of `error`, from the function it is given to.
local function check_key(key, level)
  if addressed[type(key)] then
    native_error("the table walked has keys that are tables or functions, which have no order of their own: give its entries text or numbers as keys", level + 1)
  end
end

local function keys_of(t, level)
  local keys, items = {}, 0
  for key in native_next, t do
    check_key(key, level)
    items = items + 1
    keys[items] = key
  end
  -- A list, whose keys are its items' places, is the most walked: it needs no sort.
  for i = 1, items do
    if rawget(t, i) == nil then
      sort(keys, before)
      return keys, items
    end
  end
  for i = 1, items do
    keys[i] = i
  end
  return keys, items
end

-- As Luau's own walk, it skips what is removed on the way, and may miss what is added.
local function walk(t, level)
  local keys, items = keys_of(t, level + 1)
  local i = 0
  return function()
    while i < items do
      i = i + 1
      local key = keys[i]
      local value = rawget(t, key)
      if value ~= nil then
        return key, value
      end
    end
    return nil
  end
end

-- The walk that `next` last went on with, one key after the other.
local stepped, stepped_keys, stepped_items, stepped_at

function next(t, key)
  if key == nil then
    stepped = nil
    local first = nil
    for k in native_next, t do
      check_key(k, 2)
      if first == nil or before(k, first) then
        first = k
      end
    end
    if first == nil then
      return nil
    end
    return first, rawget(t, first)
  end
  local i
  if rawequal(stepped, t) and stepped_keys[stepped_at] == key then
    i = stepped_at + 1
  else
    check_key(key, 2)
    stepped, stepped_keys, stepped_items = t, keys_of(t, 3)
    i = 1
    while i <= stepped_items and not before(key, stepped_keys[i]) do
      i = i + 1
    end
  end
  while i <= stepped_items do
    local after = stepped_keys[i]
    local value = rawget(t, after)
    if value ~= nil then
      stepped_at = i
      return after, value
    end
    i = i + 1
  end
  stepped = nil
  return nil
end

function pairs(t)
  if type(t) ~= "table" then
    native_error("invalid argument #1 to 'pairs' (table expected, got " .. type(t) .. ")", 2)
  end
  return walk(t, 3)
end

-- What the values of each `for .. in` pass through.
_G["(walk)"] = function(values, state, first)
  if values == next and type(state) == "table" and first == nil then
    return walk(state, 3)
  end
  if type(values) ~= "table" then
    return values, state, first
  end
  local meta = getmetatable(values)
  if type(meta) == "table" and (rawget(meta, "__iter") or rawget(meta, "__call")) then
    return values, state, first
  end
  return walk(values, 3)
end

function setmetatable(t, meta)
  if type(meta) == "table" and rawget(meta, "__mode") ~= nil then
    native_error("a table with weak references loses its entries when memory is collected, at a moment no script can know", 2)
  end
  return native_setmetatable(t, meta)
end

-- Texts, without the address of what has no text of its own

function tostring(value)
  if value == null then
    return "null"
  end
  if addressed[type(value)] then
    local meta = getmetatable(value)
    if type(meta) ~= "table" or rawget(meta, "__tostring") == nil then
      return type(value)
    end
  end
  return native_tostring(value)
end

-- An interpolated string is formatted by it too.
function string.format(format, ...)
  local values = { ... }
  for i = 1, select("#", ...) do
    if addressed[type(values[i])] then
      values[i] = tostring(values[i])
    end
  end
  return native_format(format, unpack(values, 1, select("#", ...)))
end

function print(...)
  local texts = {}
  for i = 1, select("#", ...) do
    texts[i] = tostring((select(i, ...)))
  end
  given.print(concat(texts, "\t") .. "\n")
end

-- Time and chance

local function now(name, monotonic)
  return given.clock(monotonic) or native_error(name .. ": the embedder gives no time", 3)
end

local native_time, native_date = os.time, os.date

function os.time(date)
  return date ~= nil and native_time(date) or now("os.time", false) // 1
end

function os.clock()
  return now("os.clock", true)
end

function os.date(format, time)
  return native_date(format, time or now("os.date", false) // 1)
end

-- What the script starts with gives them.
given.variables = {}

function os.getenv(name)
  return given.variables[name]
end

local native_random, native_randomseed = math.random, math.randomseed
local seeded = false

function math.random(...)
  if not seeded then
    native_randomseed(given.chance() or native_error("math.random: the embedder gives no chance", 2))
    seeded = true
  end
  return native_random(...)
end

function math.randomseed(seed)
  native_randomseed(seed)
  seeded = true
end

-- Failures

-- What its details hold reads as a field of its own: `e.cause` is `e.details.cause`.
local Failure = table.freeze({
  __index = function(e, name)
    local details = rawget(e, "details")
    return type(details) == "table" and details[name] or nil
  end,
  __tostring = function(e)
    return e.kind .. ": " .. e.message
  end,
})

function given.failure(kind, message, details)
  return table.freeze(native_setmetatable({ kind = kind, message = message, details = details }, Failure))
end

given.setmetatable = native_setmetatable
