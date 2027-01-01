-- What a script finds beside Luau's own library, and how it starts.
local given = ...
local turns = given.turns

local native_error, native_next, native_status = error, next, coroutine.status
local native_close, native_create, native_resume = coroutine.close, coroutine.create, coroutine.resume
local native_running, native_yield = coroutine.running, coroutine.yield
local native_isyieldable, info = coroutine.isyieldable, debug.info
local WAIT, busy, failure = turns.WAIT, turns.busy, turns.failure
local pcall, setmetatable, tostring, type = pcall, given.setmetatable, tostring, type
local freeze, pack, unpack = table.freeze, table.pack, table.unpack
local gmatch = string.gmatch

function fail(kind, message)
  if type(kind) ~= "string" or type(message) ~= "string" then
    native_error("fail takes a kind and a message, two strings", 2)
  end
  native_error(turns.made(failure(kind, message)))
end

function object()
  return setmetatable({}, given.objects)
end

-- Luau's coroutines, inside of which a script calls its embedder as anywhere: the wait goes out
-- through each `resume`, and the answer back in.

local coroutines = table.clone(coroutine)

local function resumed(thread, ...)
  local ok, gave = ...
  if not ok or gave ~= WAIT then
    return ...
  end
  local results
  repeat
    busy[thread] = true
    if not native_isyieldable() then
      turns.refuse_wait()
      native_error(turns.INSIDE, 3)
    end
    results = pack(native_resume(thread, native_yield(WAIT)))
  until not results[1] or results[2] ~= WAIT
  busy[thread] = nil
  return unpack(results, 1, results.n)
end

function coroutines.resume(thread, ...)
  if busy[thread] then
    return false, "cannot resume non-suspended coroutine"
  end
  return resumed(thread, native_resume(thread, ...))
end

local function unwrapped(ok, ...)
  if ok then
    return ...
  end
  native_error((...), 0)
end

function coroutines.wrap(f)
  local thread = native_create(f)
  return function(...)
    return unwrapped(coroutines.resume(thread, ...))
  end
end

function coroutines.yield(...)
  if turns.at_root() then
    native_error("attempt to yield from outside a coroutine", 2)
  end
  return native_yield(...)
end

function coroutines.status(thread)
  local status = native_status(thread)
  return status == "suspended" and busy[thread] and "normal" or status
end

function coroutines.close(thread)
  if busy[thread] and native_status(thread) == "suspended" then
    native_error("cannot close normal coroutine", 2)
  end
  return native_close(thread)
end

-- The modules of a script

local name, sources
local LOADING = {}
local loaded = {}

function require(module)
  local text = type(module) == "string" and sources[module]
  if not text then
    local known = {}
    for other in sources do
      known[#known + 1] = '"' .. other .. '"'
    end
    table.sort(known)
    native_error('no module "' .. tostring(module) .. '", only [' .. table.concat(known, ", ") .. "]", 2)
  end
  local held = loaded[module]
  if held == LOADING then
    native_error('the module "' .. module .. '" requires itself', 2)
  elseif held then
    return held[1]
  end
  local load, line = given.source(module, text)
  if line then
    native_error(failure("SyntaxError", module .. ":" .. line .. ": " .. load))
  end
  loaded[module] = LOADING
  local ok, value = pcall(load)
  if not ok then
    loaded[module] = nil
    native_error(value, 0)
  end
  loaded[module] = { value }
  return value
end

-- What is not named is out of a script's reach: what loads or inspects code, what tells the memory
-- in use, and Luau's older walks, in the order of addresses. `_G` is for an embedder's prelude alone,
-- which gives a script globals by their names.
local KEPT = {}
for _, kept in
  ipairs({
    "(walk)", "_G", "_VERSION", "assert", "bit32", "buffer", "coroutine", "debug", "error", "fail", "getmetatable",
    "ipairs", "math", "next", "null", "object", "os", "pairs", "pcall", "print", "rawequal", "rawget",
    "rawlen", "rawset", "require", "select", "setmetatable", "string", "table", "tonumber", "tostring",
    "type", "typeof", "unpack", "utf8", "vector", "xpcall",
  })
do
  KEPT[kept] = true
end
null = given.null
coroutine = coroutines
debug = { traceback = debug.traceback }
table.foreach, table.foreachi, table.getn = nil, nil, nil
local globals = _G
for global in native_next, table.clone(globals) do
  if not KEPT[global] then
    globals[global] = nil
  end
end

local entry, gave

local function enter(main, input)
  main.line = info(entry, "l")
  return entry(gave, input)
end

local function start(begin, embedder)
  name, sources = begin.name, begin.modules or {}
  given.variables = begin.variables or {}
  given.named(name)
  local host = {}
  for _, method in ipairs(begin.functions or {}) do
    host[method] = turns.ask(method)
  end
  host.all, host.race = turns.side_by_side("all", false), turns.side_by_side("race", true)
  for _, method in ipairs(begin.calls or {}) do
    host[method] = turns.call(method)
  end
  freeze(host)
  turns.begin(name, function(main)
    gave = host
    if embedder then
      gave = embedder(host, turns.tools)
    end
    globals._G = nil
    -- § cyfygr4fc@br1cp
    local returned
    if begin.check then
      globals["(returned)"] = function(at)
        returned = at
      end
    end
    given.close(native_running())
    for module, text in begin.check and sources or {} do
      local refused, at = given.source(module, text)
      if at then
        native_error(failure("SyntaxError", module .. ":" .. at .. ": " .. refused))
      end
    end
    local load, line = given.source(name, begin.source, begin.check)
    if line then
      local refused = failure("SyntaxError", load)
      turns.origins[refused] = { line = line }
      native_error(refused)
    end
    entry = load()
    if type(entry) ~= "function" then
      local why = "the script returns a " .. type(entry) .. ", not its entry, a function(host, input)"
      if not begin.check then
        native_error(why, 0)
      end
      if not returned then
        -- Falling off the end of a chunk leaves no return statement.
        returned = 1
        for _ in gmatch(begin.source, "\n") do
          returned += 1
        end
      end
      local refused = failure("LuauError", why)
      turns.origins[refused] = { line = returned }
      native_error(refused)
    end
    if begin.check then
      return nil
    end
    -- § end cyfygr4fc
    return enter(main, begin.input)
  end)
end

local function again(call)
  turns.again(function(main)
    return enter(main, call.input)
  end)
end

return start, turns.answer, again
