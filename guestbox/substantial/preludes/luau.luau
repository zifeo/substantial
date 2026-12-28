-- Substantial's context for a script of Luau, as its native Luau runner gives it: a script written for
-- one runs in the other. A duration or a time is a number of seconds.

local isyieldable, running, status = coroutine.isyieldable, coroutine.running, coroutine.status
local floor, min = math.floor, math.min
local raise, say, globals = fail, print, _G
-- The metatable of the failures that the host gives and `fail` makes.
local Failure = getmetatable(select(2, pcall(raise, "", "")))

local function refuse(what)
  raise("InvalidArgument", "invalid argument: " .. what)
end

-- Out of the reach of a native script, or another answer at each replay.
coroutine, debug, unpack = nil, nil, nil
local function instead(name, verb)
  return function()
    error(`{name} gives another answer at each replay: use {verb}`, 2)
  end
end
math.random, math.randomseed = instead("math.random", "c:random()"), instead("math.randomseed", "c:random()")
os = { time = instead("os.time", "c:now()"), clock = instead("os.clock", "c:now()"), date = instead("os.date", "c:now()") }

local function spans(unit)
  return function(n)
    if type(n) ~= "number" then
      error(`attempt to perform arithmetic (mul) on {type(n)} and number`, 2)
    end
    return n * unit
  end
end
minutes, hours, days = spans(60), spans(3600), spans(86400)

-- A failure of a verb is raised again as it is, where Luau takes texts alone.
function assert(value, ...)
  if value then
    return value, ...
  elseif select("#", ...) == 0 then
    error("assertion failed!", 2)
  end
  error((...), 0)
end

local function seconds(n)
  if type(n) ~= "number" or not (n >= 0 and n < 2 ^ 64) then
    refuse(`{n} is not a duration in seconds, zero or more`)
  end
  return n
end

-- The options of a verb, each of one type: Luau would read `"false"` as true.
local function options(given, known)
  for key, value in given or {} do
    if known[key] == nil then
      local names = {}
      for name in known do
        table.insert(names, `"{name}"`)
      end
      refuse(`no option "{key}", only [{table.concat(names, ", ")}]`)
    elseif type(value) ~= known[key] then
      refuse(`the option {key} is a {type(value)}, not a {known[key]}`)
    end
  end
  return given or {}
end

local function timeout_of(given)
  local timeout = options(given, { timeout = "number" }).timeout
  return timeout and seconds(timeout)
end

local function is_function(f, verb)
  if type(f) ~= "function" then
    refuse(`c:{verb} takes a function, not a {type(f)}`)
  end
end

-- `value`, which is an object even empty: an input, the state of a loop. `what` names it.
local function as_object(value, what)
  local shown
  if type(value) == "table" then
    local first = next(value)
    if first == nil then
      return object()
    elseif type(first) == "number" and #value > 0 and next(value, #value) == nil then
      shown = "a list"
    end
  elseif value == nil or type(value) == "userdata" then
    shown = "null"
  elseif type(value) ~= "function" then
    shown = type(value) == "string" and string.format("%q", value) or tostring(value)
  end
  if shown then
    refuse(`{what} is {shown}, where only a table of named fields goes`)
  end
  return value
end

-- What a call of the host's gave. `what` names the value that JSON may not hold, else it is the
-- argument of a step, after the saga.
local function gave(what, ok, value)
  if ok then
    return value
  end
  local details = getmetatable(value) == Failure and value.details
  if details and details.wrong then
    refuse(`{what or "argument " .. details.argument - 1} is {details.wrong}`)
  end
  error(value, 0)
end

return function(host, tools)
  local c = {}
  local keys = 0
  local function new_key()
    keys += 1
    return keys
  end

  -- What asks a function of the script to run between two of its verbs, if one does.
  local aside
  local AT_ONCE = { chain = true, log = true, patched = true, publish = true }

  local function enter(verb)
    if aside == "wait_until" then
      tools.fail(`the function given to wait_until calls {verb}, where it may only read what the script holds, and ask whether a child is done`)
      error("the script ended", 0)
    elseif aside == "handler" and not AT_ONCE[verb] then
      tools.fail(`a handler calls c:{verb}(), which waits: it may read and change what the script holds, publish and log`)
    elseif not isyieldable() and not AT_ONCE[verb] then
      error("a verb waits inside a function that Luau calls itself, such as the comparator of table.sort, the function given to string.gsub or a metamethod", 3)
    end
  end

  -- What `f` gives, run between two verbs of the script. Its error blocks the run, a `fail` too.
  local broken = false
  local function beside(kind, f, ...)
    aside = kind
    local ok, value = xpcall(f, function(e)
      broken = true
      tools.fail(e)
    end, ...)
    aside = nil
    if not ok then
      tools.fail()
    end
    return ok and value
  end

  function fail(kind, message)
    if type(kind) ~= "string" or type(message) ~= "string" then
      error("fail takes a kind and a message, two strings", 2)
    end
    if not aside then
      host:failing(kind, message)
    end
    raise(kind, message)
  end

  function print(...)
    local texts = {}
    for i = 1, select("#", ...) do
      texts[i] = tostring((select(i, ...)))
    end
    local line = table.concat(texts, " ")
    -- The guest's own takes what is not UTF-8 too, which no call does.
    if utf8.len(line) then
      host:log("info", line)
    else
      say(line)
    end
  end

  local function verb(name, f)
    c[name] = function(self, ...)
      if self ~= c then
        error(`{name} is called with a colon, c:{name}(...)`, 2)
      end
      enter(name)
      return f(...)
    end
  end

  local chain = host:chain()
  verb("chain", function()
    return chain
  end)
  for _, name in { "now", "random", "uuid", "cost", "patched", "cancel", "rollback" } do
    verb(name, function(given)
      return host[name](host, given)
    end)
  end

  verb("sleep", function(n)
    host:sleep(seconds(n))
  end)
  verb("sleep_until", function(n)
    if type(n) ~= "number" or n - n ~= 0 then
      refuse(`{n} is not a time in seconds since 1970`)
    end
    host:sleep_until(n)
  end)
  verb("receive", function(name, given)
    return host:receive(name, timeout_of(given))
  end)
  verb("result", function(chain, given)
    return host:result(chain, timeout_of(given))
  end)
  verb("publish", function(key, value)
    gave("the value published", pcall(host.publish, host, key, value))
  end)
  verb("log", function(level, message)
    if not table.find({ "trace", "debug", "info", "warn", "error" }, level) then
      refuse(`the level "{level}" of c:log is none of trace, debug, info, warn and error`)
    end
    host:log(level, tostring(message))
  end)

  local function send(chain, name, value, given)
    local id = options(given, { id = "string" }).id
    gave("the message", pcall(host.send, host, chain, name, value, id))
  end
  verb("send", send)

  verb("continue_as_new", function(input)
    gave("the input", pcall(host.continue_as_new, host, as_object(input, "the input")))
  end)
  verb("continue_as_new_to", function(workflow, input, given)
    local version = options(given, { version = "number" }).version
    input = as_object(input, "the input")
    gave("the input", pcall(host.continue_as_new_to, host, workflow, input, version))
  end)

  -- Children

  local child = {}
  child.__index = child
  local function of_child(name, f)
    child[name] = function(self, ...)
      if type(self) ~= "table" or getmetatable(self) ~= child then
        error(`{name} is called with a colon, child:{name}({name == "chain" and "" or "..."})`, 2)
      end
      if name ~= "chain" and name ~= "done" then
        enter(name)
      end
      return f(self[child], ...)
    end
  end
  of_child("chain", function(chain)
    return chain
  end)
  of_child("done", function(chain)
    return host:done(chain)
  end)
  of_child("result", function(chain)
    return host:child_result(chain)
  end)
  of_child("cancel", function(chain, reason)
    host:child_cancel(chain, reason)
  end)
  of_child("send", send)
  local function handle(chain)
    return table.freeze(setmetatable({ [child] = chain }, child))
  end

  verb("child", function(chain)
    return handle(host:child(chain))
  end)
  verb("start", function(workflow, input, given)
    given = table.clone(options(given, { abandon = "boolean", budget = "table", id = "string", version = "number" }))
    given.budget = given.budget and as_object(given.budget, "the budget")
    input = as_object(input, "the input")
    return handle(gave("the input", pcall(host.start, host, workflow, input, setmetatable(given, getmetatable(object())))))
  end)

  -- Conditions and handlers

  local conditions = {}
  -- A condition is asked each time the script rests: only what it heard since could change it.
  tools.at_rest(function()
    for key, condition in conditions do
      if broken then
        return
      elseif status(condition.thread) == "dead" then
        conditions[key] = nil
      elseif beside("wait_until", condition.holds) then
        host:hold(key)
        conditions[key] = nil
      end
    end
  end)

  -- The end of a child comes with no call of the script's: this one asks its conditions again.
  local listening = false
  local function listen()
    while next(conditions) ~= nil do
      host:heard()
    end
    listening = false
  end

  verb("wait_until", function(holds, given)
    is_function(holds, "wait_until")
    local timeout, key = timeout_of(given), new_key()
    conditions[key] = { holds = holds, thread = running() }
    if not listening then
      listening = true
      tools.beside(listen)
    end
    local ok, held = pcall(host.wait_until, host, key, timeout)
    conditions[key] = nil
    return gave(nil, ok, held)
  end)

  local bindings = {}
  local function deliver(message)
    beside("handler", bindings[message.binding][message.name], message.value)
  end
  local delivering = false

  verb("handle_all", function(handlers)
    local names = {}
    for name, f in handlers do
      is_function(f, "handle_all")
      table.insert(names, name)
    end
    bindings[host:handle(table.unpack(names))] = handlers
    -- Those consumed so far, before the script goes on.
    for _, message in host:delivered() do
      deliver(message)
    end
    if not delivering then
      delivering = true
      tools.beside(function()
        while true do
          deliver(host:message())
        end
      end)
    end
  end)
  local handle_all = c.handle_all
  verb("handle", function(name, f)
    is_function(f, "handle")
    handle_all(c, { [name] = f })
  end)

  -- Branches and sagas: a step joins the saga of the branch that calls it.

  local sagas = {}

  for _, name in { "all", "race" } do
    verb(name, function(functions)
      if type(functions) ~= "table" or (name == "race" and #functions == 0) then
        refuse(`c:{name} takes a function at least`)
      end
      local saga, branches = sagas[running()], {}
      for i = 1, #functions do
        local f = functions[i]
        if type(f) ~= "function" then
          refuse(`c:{name} takes functions, and item {i} is none`)
        end
        branches[i] = saga and function()
          sagas[running()] = saga
          return f()
        end or f
      end
      return host[name](host, branches)
    end)
  end

  verb("saga", function(f)
    is_function(f, "saga")
    local thread, key = running(), new_key()
    local around = sagas[thread]
    host:saga_begin(key, around)
    sagas[thread] = key
    local ok, value = pcall(f)
    sagas[thread] = around
    if ok then
      host:saga_end(key, nil)
      return value
    end
    -- Its undos ran where it raises, `false` stands for a bug of the script, which ends it here, whoever
    -- would catch it.
    if getmetatable(value) == Failure then
      local undone, left = pcall(host.saga_end, host, key, { value.kind, value.message })
      if not undone then
        error(left.kind == "UndoFailed" and left or value, 0)
      end
    end
    tools.fail(value)
  end)

  -- Loops

  verb("iterate", function(first, given)
    local upgrade = options(given, { upgrade = "boolean" }).upgrade == true
    local key = new_key()
    first = as_object(first, "the state of iterate")
    local state = gave("the state of iterate", pcall(host.iterate, host, key, first, upgrade))
    local function boundary()
      local left = as_object(state, "the state of iterate")
      return gave("the state of iterate", pcall(host.boundary, host, key, left))
    end
    local turning = false
    return function()
      if turning then
        enter("iterate")
        local ok, after = pcall(boundary)
        if not ok then
          -- No script catches it: the state is the next run's.
          local _, lost = pcall(raise, "NotCompressible", (string.gsub(after.message, "^invalid argument", "not compressible")))
          tools.fail(lost)
        end
        state = after
      end
      turning = true
      return state
    end
  end)

  local scheduled = false
  verb("schedule", function(turn, given)
    is_function(turn, "schedule")
    local upgrade = options(given, { upgrade = "boolean" }).upgrade == true
    if scheduled then
      refuse("c:schedule is called once: it is the workflow's one loop")
    end
    scheduled = true
    local key = new_key()
    repeat
    until turn(host:fire(key, upgrade)) == false
  end)

  verb("poll", function(try, given)
    given = options(given, { every = "number", timeout = "number" })
    for _, name in { "every", "timeout" } do
      local n = given[name]
      if n == nil then
        refuse(`c:poll needs the option {name}, in seconds`)
      elseif floor(seconds(n) * 1e6 + 0.5) % 1000 ~= 0 then
        local shown = n >= 1 and `{n}s` or n >= 0.001 and `{n * 1e3}ms` or `{n * 1e6}µs`
        refuse(`a duration is a whole number of milliseconds, not {shown}`)
      end
    end
    if given.every == 0 then
      refuse("every is a positive duration, not 0")
    end
    -- In whole milliseconds, as the times are: a difference of two is a little off.
    local deadline = host:now() + given.timeout
    while true do
      local value = try()
      if value ~= nil and value ~= null then
        return value
      end
      local rest = floor((deadline - host:now()) * 1000 + 0.5) / 1000
      if rest <= 0 then
        return nil
      end
      host:sleep(min(given.every, rest))
    end
  end)

  -- The kit

  for name, call in host do
    if string.sub(name, 1, 5) == "step:" then
      verb(string.sub(name, 6), function(...)
        return gave(nil, pcall(call, host, sagas[running()], ...))
      end)
    elseif string.sub(name, 1, 3) == "fn:" then
      local called = string.sub(name, 4)
      globals[called] = function(...)
        local ok, value = pcall(call, host, ...)
        if not ok then
          error(`{called}: {value.message}`, 2)
        end
        return value
      end
    end
  end
  return table.freeze(c)
end
