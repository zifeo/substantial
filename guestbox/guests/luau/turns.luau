-- The turns of a script: the branches it runs in, the calls they wait for, and its end.
local given = ...

local native_error, native_next, native_status = error, next, coroutine.status
local native_close, native_create, native_resume = coroutine.close, coroutine.create, coroutine.resume
local native_running, native_yield = coroutine.running, coroutine.yield
local native_isyieldable = coroutine.isyieldable
local pcall, rawequal, rawget, tonumber = pcall, rawequal, rawget, tonumber
local setmetatable, tostring, type = given.setmetatable, tostring, type
local freeze, remove, unpack = table.freeze, table.remove, table.unpack
local match, sub = string.match, string.sub

local function weak()
  return setmetatable({}, { __mode = "k" })
end

local failure = given.failure
-- The call and the line of a failure, whoever raises it again.
local origins = weak()

-- The branches of a script: its own code, and each function that runs beside others. One runs at a
-- time, until it waits.

local WAIT = {}
local INSIDE = "a call waits inside a function that Luau calls itself, such as the comparator of table.sort, the function given to string.gsub or a metamethod"

local name, running
local waiting, ready = {}, {}
local ended, made = false, 0
-- The threads that only the turns below may resume: the branches', and those that wait in a call.
local busy = weak()

local function branch(f, group)
  local thread = native_create(f)
  busy[thread] = true
  return { thread = thread, group = group }
end

local function push(to, ok, value)
  ready[#ready + 1] = { to, ok, value }
end

local function await()
  local ok, value = native_yield(WAIT)
  if ok then
    return value
  end
  local origin = origins[value]
  if origin and not origin.line then
    origin.line = given.line(native_running(), name)
  end
  native_error(value, 0)
end

-- Stops all that a wait is for: the call goes unanswered, the group's branches go no further.
local function give_up(waits)
  local left = { waits }
  while #left > 0 do
    local one = remove(left)
    if type(one) == "number" then
      waiting[one] = nil
      given.drop(one)
    else
      for i = #one.branches, 1, -1 do
        local inside = one.branches[i]
        if not inside.over then
          inside.over = true
          left[#left + 1] = inside.waits
          native_close(inside.thread)
        end
      end
    end
  end
end

local function settle(group, ok, value)
  give_up(group)
  push(group.parent, ok, value)
end

-- The last error that left a branch, and its line: the branch that waited for it raises it again.
local left_error, left_line

-- Ends the script with `e`, which left it at `line`.
local function finish(e, line)
  local kind, message = "LuauError", nil
  if type(e) == "string" then
    message = e
    if sub(e, 1, #name + 1) == name .. ":" then
      local at, rest = match(sub(e, #name + 2), "^(%d+): (.*)$")
      if at then
        line, message = tonumber(at), rest
      end
    end
  elseif type(e) == "table" then
    local own_kind, own_message = rawget(e, "kind"), rawget(e, "message")
    kind = type(own_kind) == "string" and own_kind or kind
    message = type(own_message) == "string" and own_message or nil
  end
  if not message then
    local ok, text = pcall(tostring, e)
    message = ok and text or "an error whose text cannot be read"
  end
  local origin = e ~= nil and origins[e] or {}
  ended = true
  given.failed(origin.call, kind, message, origin.line or line)
end

local function fell(from, e)
  if e == nil or not rawequal(e, left_error) then
    left_error, left_line = e, given.line(from.thread, name)
  end
  if type(from.group) == "table" then
    settle(from.group, false, e)
  else
    finish(e, left_line)
  end
end

local function returned(from, value)
  local group = from.group
  if group == "aside" then
    return
  elseif not group then
    ended = true
    local wrong = given.done(value)
    if wrong then
      given.failed(nil, "Json", "the script returns " .. wrong, from.line)
    end
  elseif group.first then
    settle(group, true, value)
  else
    group.values[from.place] = value == nil and given.null or value
    group.left = group.left - 1
    if group.left == 0 then
      settle(group, true, group.values)
    end
  end
end

-- What an embedder's prelude does each time the script rests.
local rests = {}

local function rested()
  local again = false
  for _, f in ipairs(rests) do
    again = not ended and f() == true or again
  end
  return again
end

local function run()
  repeat
    while #ready > 0 and not ended do
      local to, ok, value = unpack(ready[#ready], 1, 3)
      ready[#ready] = nil
      if not to.over then
        running, to.waits = to, nil
        local alive, gave = native_resume(to.thread, ok, value)
        if ended then
          return
        elseif not alive then
          to.over = true
          fell(to, gave)
        elseif native_status(to.thread) == "dead" then
          to.over = true
          returned(to, gave)
        end
      end
    end
  until ended or not rested()
  if not ended and native_next(waiting) == nil then
    ended = true
    given.failed(nil, "Stuck", "the script waits for nothing that will come", given.line(running.thread, name))
  end
end

local function check_host(self, method)
  if type(self) ~= "table" then
    native_error(method .. " is called with a colon, host:" .. method .. "(...)", 3)
  end
end

-- The error of a call whose argument `at` JSON does not hold.
local function unsaid(method, wrong, at)
  local message = method .. ": argument " .. at .. " is " .. wrong
  return failure("InvalidArgument", message, { argument = at, wrong = wrong })
end

local function call(method)
  return function(self, ...)
    check_host(self, method)
    if not native_isyieldable() then
      native_error(INSIDE, 2)
    end
    local id, wrong, at = given.call(method, ...)
    if not id then
      native_error(unsaid(method, wrong, at))
    end
    made = id + 1
    running.waits, waiting[id] = id, running
    return await()
  end
end

local function ask(method)
  return function(self, ...)
    check_host(self, method)
    local result, wrong, at = given.ask(method, ...)
    if not result then
      native_error(unsaid(method, wrong, at))
    elseif result.Err then
      local e = result.Err
      native_error(failure(e.kind, e.message, e.details))
    end
    return result.Ok
  end
end

-- `host:all` gives what its functions return in their order, `host:race` what the first to end
-- returns. The first to raise ends either with its error.
local function side_by_side(method, first)
  return function(self, functions)
    check_host(self, method)
    if type(functions) ~= "table" or (first and #functions == 0) then
      native_error(method .. " takes a list of functions" .. (first and ", one at least" or ""), 2)
    end
    if not native_isyieldable() then
      native_error(INSIDE, 2)
    end
    local group = { parent = running, first = first, branches = {}, values = {}, left = #functions }
    for i = 1, #functions do
      local f = functions[i]
      if type(f) ~= "function" then
        native_error(method .. " takes functions, and item " .. i .. " is a " .. type(f), 2)
      end
      -- It is resumed with an answer, which is none of its arguments.
      group.branches[i] = branch(function()
        return (f())
      end, group)
      group.branches[i].place = i
    end
    if #functions == 0 then
      return {}
    end
    for i = #functions, 1, -1 do
      push(group.branches[i], true)
    end
    running.waits = group
    return await()
  end
end

local function answer(given_answer)
  local id, result = given_answer.id, given_answer.result
  local to = waiting[id]
  if not to then
    -- Its script dropped it, or ended.
    if id < made then
      return
    end
    native_error("the host answers a call that was not made")
  end
  waiting[id] = nil
  if result.Err then
    local e = failure(result.Err.kind, result.Err.message, result.Err.details)
    origins[e] = { call = id }
    push(to, false, e)
  else
    push(to, true, result.Ok)
  end
  run()
end

-- What an embedder's prelude has beside the host.
local tools = freeze({
  at_rest = function(f)
    rests[#rests + 1] = f
  end,
  -- It does not return to the code of a branch: the script ends there.
  fail = function(e)
    if not ended then
      finish(e, given.line(native_running(), name))
    end
    if native_isyieldable() then
      native_yield(WAIT)
    end
  end,
  -- Runs `f` beside the script, which ends without it. Luau has no task of its own.
  beside = function(f)
    push(branch(function() f() end, "aside"), true)
  end,
})

local function enter(main)
  local first
  first = branch(function()
    return main(first)
  end)
  push(first, true)
  run()
end

given.turns = {
  WAIT = WAIT,
  INSIDE = INSIDE,
  answer = answer,
  ask = ask,
  busy = busy,
  call = call,
  failure = failure,
  origins = origins,
  side_by_side = side_by_side,
  tools = tools,
  -- Notes the line where the script makes the failure `e`.
  made = function(e)
    -- Without a name, an embedder's prelude makes it as the guest is prepared.
    origins[e] = { line = name and given.line(native_running(), name) }
    return e
  end,
  -- Whether the thread that runs is a branch's own, no coroutine of the script.
  at_root = function()
    return running ~= nil and native_running() == running.thread
  end,
  -- The wait of the branch that runs, which cannot go out of it.
  refuse_wait = function()
    give_up(running.waits)
    running.waits = nil
  end,
  -- Runs `main`, the code of the script `script`, given its branch, whose `line` is its entry's.
  begin = function(script, main)
    if name then
      native_error("the host starts a second script")
    end
    name = script
    enter(main)
  end,
  -- Runs `main` as `begin` does, for a script that ended.
  again = function(main)
    waiting, ready, ended = {}, {}, false
    enter(main)
  end,
}
