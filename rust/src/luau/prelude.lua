-- What a script finds beside Luau's own functions, and what replaces those a replay would answer
-- otherwise. The host runs it once per instance, before it closes the globals to writes. Written
-- in what Lua and Luau share, for the tools that read Lua alone.
local host = ...

local native_next, native_pcall, native_error = next, pcall, error
local native_tostring, native_setmetatable, native_format = tostring, setmetatable, string.format
local rawget, select, type, unpack = rawget, select, type, table.unpack
local sort, native_find, native_split = table.sort, string.find, string.split
-- The metatable itself, whatever its `__metatable` says.
local getmetatable = host.metatable

local addressed = { table = true, ["function"] = true, userdata = true, thread = true, buffer = true }

-- The order of two keys of one kind, and of the kinds.
local ranks = { number = 1, string = 2, boolean = 3, vector = 4 }

local function before(a, b)
  local x, y = type(a), type(b)
  if x ~= y then
    return (ranks[x] or 5) < (ranks[y] or 5)
  end
  if x == "number" or x == "string" then
    return a < b
  end
  return native_tostring(a) < native_tostring(b)
end

-- The keys of a table in an order of their own. Luau walks a table by the places of its keys in
-- memory, which depend on the addresses of those that are tables or functions, and stay where
-- they were put once such a key is removed.
local function keys_of(t)
  -- § crjxjh8jy@btpat
  local keys, items = {}, 0
  for key in native_next, t do
    if addressed[type(key)] then
      native_error("the table walked has keys that are tables or functions, which no two replays order alike: give its entries text or numbers as keys", 0)
    end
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

-- The walk that `next` last went on with, one key after the other.
local stepped, stepped_keys, stepped_items, stepped_at

function next(t, key)
  if key == nil then
    stepped = nil
    local first = nil
    for k in native_next, t do
      if addressed[type(k)] then
        keys_of(t)
      end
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
  if stepped == t and stepped_keys[stepped_at] == key then
    i = stepped_at + 1
  else
    stepped, stepped_keys, stepped_items = t, keys_of(t)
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

-- As Luau's own walk, it skips what is removed on the way, and may miss what is added.
local function walk(t)
  local keys, items = keys_of(t)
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

function pairs(t)
  if type(t) ~= "table" then
    native_error("pairs takes a table, not " .. type(t), 2)
  end
  return walk(t)
end

function __walk(values, state, first)
  if values == next and type(state) == "table" and first == nil then
    return walk(state)
  end
  if type(values) ~= "table" then
    return values, state, first
  end
  local meta = getmetatable(values)
  if type(meta) == "table" and (rawget(meta, "__iter") or rawget(meta, "__call")) then
    return values, state, first
  end
  return walk(values)
end

-- Without the address of what has no text of its own.
function tostring(value)
  -- § nq6x404d6.b@gsww5
  if value == null then
    return "null"
  end
  if addressed[type(value)] then
    local meta = getmetatable(value)
    if type(meta) ~= "table" or rawget(meta, "__tostring") == nil then
      if not host.is_caught(value) then
        return type(value)
      end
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
  host.log(table.concat(texts, " "))
end

function setmetatable(t, meta)
  -- § nq6x404d6.c@6zskm
  if type(meta) == "table" and rawget(meta, "__mode") ~= nil then
    native_error("a table with weak references loses its entries when memory is collected, at another moment at each replay", 2)
  end
  return native_setmetatable(t, meta)
end

local function settled(ok, ...)
  if ok then
    return true, ...
  end
  return false, host.caught((...))
end

function pcall(f, ...)
  return settled(native_pcall(f, ...))
end

local function handled(handler, ok, ...)
  if ok then
    return true, ...
  end
  return false, handler(...)
end

function xpcall(f, handler, ...)
  return handled(handler, pcall(f, ...))
end

function error(message, level)
  -- § arrjxmqv3.a@4nh78
  if host.is_caught(message) then
    host.raise(message)
  end
  -- § end arrjxmqv3.a
  level = level or 1
  native_error(message, level > 0 and level + 1 or 0)
end

function assert(value, ...)
  if value then
    return value, ...
  end
  if select("#", ...) == 0 then
    native_error("assertion failed!", 2)
  end
  error((...), 0)
end

function fail(kind, message)
  -- § vx0hcm53y.b@d9c1t
  host.fail(kind, message)
end

function object()
  return native_setmetatable({}, host.objects)
end

function minutes(n)
  return n * 60
end

function hours(n)
  return n * 3600
end

function days(n)
  return n * 86400
end

-- The context: every verb of the host as a method.
local c = {}
for name, verb in native_next, host.verbs do
  c[name] = function(self, ...)
    if self ~= c then
      native_error(name .. " is called with a colon, c:" .. name .. "(...)", 2)
    end
    return verb(...)
  end
end

local child = {}
for name, verb in native_next, host.child do
  child[name] = function(self, ...)
    if type(self) ~= "table" or getmetatable(self) ~= child then
      native_error(name .. " is called with a colon, child:" .. name .. "(...)", 2)
    end
    return verb(self[child], ...)
  end
end
child.__index = child
child.chain = function(self)
  if type(self) ~= "table" or getmetatable(self) ~= child then
    native_error("chain is called with a colon, child:chain()", 2)
  end
  return self[child]
end

local function handle(chain)
  return table.freeze(native_setmetatable({ [child] = chain }, child))
end

local start, held = c.start, c.child
c.start = function(...)
  return handle(start(...))
end
c.child = function(...)
  return handle(held(...))
end

-- Two loops of verbs, whose turns are the script's own functions.
local poll, schedule, next_fire = c.poll, c.schedule, host.next_fire
local min, floor = math.min, math.floor

c.poll = function(self, try, options)
  local every, timeout = poll(self, options)
  -- In whole milliseconds, as the times are: a difference of two is a little off.
  local function left(deadline)
    return floor((deadline - c:now()) * 1000 + 0.5) / 1000
  end
  local deadline = c:now() + timeout
  while true do
    local value = try()
    if value ~= nil and value ~= null then
      return value
    end
    local rest = left(deadline)
    if rest <= 0 then
      return nil
    end
    c:sleep(min(every, rest))
  end
end

c.schedule = function(self, turn, options)
  schedule(self, options)
  repeat
    local go_on = turn(next_fire())
  until go_on == false
end

-- What is not named is out of a script's reach: the clocks, the chance and the threads of Luau,
-- what depends on the memory collected, and what loads or inspects code.
-- § one nq6x404d6@j5dj9
for name in native_next, table.clone(host.globals) do
  if not host.allowed[name] then
    host.globals[name] = nil
  end
end

-- What a model of Luau expects, and what to call in its place.
local function instead(name, verb)
  return function()
    native_error(name .. " gives another answer at each replay: use " .. verb, 2)
  end
end
math.random = instead("math.random", "c:random()")
math.randomseed = instead("math.randomseed", "c:random()")
os = table.freeze({
  time = instead("os.time", "c:now()"),
  clock = instead("os.clock", "c:now()"),
  date = instead("os.date", "c:now()"),
})

-- Luau looks for a text in another by comparing it at each place, without a pause where a bound
-- could stop it.
local function sought(s, p)
  if type(s) == "string" and type(p) == "string" and #s * #p > 1e10 then
    host.spent()
  end
end

function string.find(s, p, ...)
  sought(s, p)
  return native_find(s, p, ...)
end

function string.split(s, separator)
  sought(s, separator or ",")
  return native_split(s, separator)
end
table.foreach, table.foreachi, table.getn = nil, nil, nil

return table.freeze(c)
