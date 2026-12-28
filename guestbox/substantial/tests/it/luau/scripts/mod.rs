//! The scripts that both runners run, most of them those of the native runner's own tests.

mod ends;

pub use ends::{ALIKE, APART, ENDLESS};

/// What the world does once a run waits.
pub enum Move {
    Advance(u64),
    /// To a chain, by name, a JSON text.
    Send(&'static str, &'static str, &'static str),
    Cancel(&'static str),
}

pub struct Case {
    pub verb: &'static str,
    pub body: &'static str,
    pub moves: &'static [Move],
}

use Move::{Advance, Cancel, Send};

pub const HISTORIES: &[Case] = &[
    Case {
        verb: "steps",
        body: "return c:double(c:double(input.n))",
        moves: &[],
    },
    Case {
        verb: "steps side by side",
        body: "return c:all({
            function() return c:double(3) end,
            function() return c:double(4) end,
            function() c:sleep(60) return c:double(1) end,
            function() return c:double(tonumber(c:receive('n'))) end,
          })",
        moves: &[Send("r", "n", r#""5""#), Advance(60)],
    },
    Case {
        verb: "a failed step",
        body: "return c:refuse('no')",
        moves: &[],
    },
    Case {
        verb: "sleep and sleep_until",
        body: "c:sleep(60)\nc:sleep_until(c:now() + 90)\nreturn 'awake'",
        moves: &[Advance(60), Advance(90)],
    },
    Case {
        verb: "receive",
        body: "local ok = pcall(function() return c:receive('none', { timeout = 60 }) end)
          assert(not ok)
          return c:receive('word')",
        moves: &[Advance(60), Send("r", "word", r#""hello""#)],
    },
    Case {
        verb: "publish, patched and fail",
        body: "if c:patched('new') then c:publish('at', { turn = 1 }) end
          c:sleep(60)
          fail('Refused', 'not today')",
        moves: &[Advance(60)],
    },
    Case {
        verb: "start, send, wait_until, result and cancel of children",
        body: "local one = c:start('asked', object(), { id = 'r.1' })
          local two = c:start('asked', {}, { id = 'r.2', abandon = true })
          c:send(one:chain(), 'answer', 'yes')
          c:wait_until(function() return one:done() or two:done() end)
          two:cancel('late')
          assert(not pcall(function() return two:result() end))
          local same = c:result(one:chain())
          return { one:result(), same }",
        moves: &[],
    },
    Case {
        verb: "iterate and child",
        body: "for state in c:iterate({ turn = 0 }) do
            state.turn += 1
            if state.turn == 1 then
              state.child = c:start('asked', {}, { id = 'r.child' }):chain()
            end
            c:sleep(60)
            if state.turn == 3 then return c:child(state.child):result() end
          end",
        moves: &[
            Advance(60),
            Send("r.child", "answer", r#""at last""#),
            Advance(60),
            Advance(60),
        ],
    },
    Case {
        verb: "continue_as_new",
        body: "c:sleep(60)
          if input.n == 21 then c:continue_as_new({ n = 22 }) end
          return input.n",
        moves: &[Advance(60), Advance(60)],
    },
    Case {
        verb: "continue_as_new_to",
        body: "c:continue_as_new_to('asked', {})",
        moves: &[Send("r", "answer", r#""done""#)],
    },
    Case {
        verb: "cancel of itself",
        body: "c:cancel('enough')",
        moves: &[],
    },
    Case {
        verb: "a cancel from outside",
        body: "return c:receive('word')",
        moves: &[Cancel("stop")],
    },
    Case {
        verb: "random, uuid, cost and chain",
        body: "local x, id = c:random(), c:uuid()
          local paid = c:cost().requests > 0
          c:sleep(60)
          return { x < 1, #id, paid, c:chain() }",
        moves: &[Advance(60)],
    },
    Case {
        verb: "every verb at once",
        body: r#"local before = c:now()
          c:sleep(minutes(1))
          c:sleep_until(before + minutes(2))
          local slept = c:now() - before
          c:publish("seen", { who = input.n })
          local a = c:start("asked", { task = "a" }, { id = c:chain() .. ".1" })
          local b = c:start("asked", { task = "b" }, { id = "r.2" })
          c:send(a:chain(), "answer", { n = 1 })
          b:send("answer", { n = 2 })
          local both = c:wait_until(function() return a:done() and b:done() end)
          local late = c:wait_until(function() return false end, { timeout = 5 })
          local ok, none = pcall(function() return c:receive("nothing", { timeout = 5 }) end)
          return {
            slept = slept, both = both, late = late,
            a = a:result(), again = c:result(a:chain()), b = b:result(),
            none = none.kind, ok = ok,
            chance = c:random() < 1, id = #c:uuid(), patched = c:patched("new"),
            cost = c:cost().requests > 0, echo = c:echo({ 1, 2 }), who = input.who,
          }"#,
        moves: &[Advance(600)],
    },
    Case {
        verb: "race",
        body: "c:send(c:chain(), 'word', 'told')
          local word = c:race({
            function() return c:receive('word') end,
            function() c:sleep(minutes(1)) return 'late' end,
          })
          local slow = c:race({
            function() return c:receive('never') end,
            function() c:sleep(1) return 'late' end,
          })
          c:sleep(1)
          local ok, e = pcall(function()
            c:race({ function() fail('Lost', 'first') end, function() c:sleep(minutes(1)) end })
          end)
          return { word = word, slow = slow, kind = e.kind, none = c:race({ function() end }) == nil }",
        moves: &[Advance(1), Advance(1)],
    },
    Case {
        verb: "a receive that lost takes no message",
        body: "local jobs = {}
          while #jobs < 2 do
            local job = c:race({
              function() return c:receive('job') end,
              function() c:sleep(1) return false end,
            })
            if job then table.insert(jobs, job) end
          end
          return jobs",
        moves: &[
            Advance(2),
            Send("r", "job", r#""first""#),
            Advance(3),
            Send("r", "job", r#""second""#),
        ],
    },
    Case {
        verb: "handlers",
        body: "local seen, more = {}, 0
          c:receive('go')
          c:handle_all({
            b = function(v) table.insert(seen, 'b' .. v) end,
            a = function(v) table.insert(seen, 'a' .. v) c:publish('last', v) end,
          })
          local past = #seen
          c:handle('a', function() more += 1 end)
          c:wait_until(function() return #seen == 4 end)
          return { seen = seen, more = more, past = past }",
        moves: &[
            Send("r", "a", "1"),
            Send("r", "b", "2"),
            Send("r", "go", "0"),
            Send("r", "b", "3"),
            Send("r", "a", "4"),
        ],
    },
    Case {
        verb: "a handler beside a timeout",
        body: "local seen = {}
          c:handle('note', function(n) table.insert(seen, n) end)
          local enough = c:wait_until(function() return #seen == 2 end, { timeout = hours(1) })
          local more = c:wait_until(function() return #seen == 3 end, { timeout = 5 })
          return { seen = seen, enough = enough, more = more }",
        moves: &[Send("r", "note", "1"), Send("r", "note", "null"), Send("r", "note", "2"), Advance(5)],
    },
    Case {
        verb: "poll",
        body: "local n = 0
          local got = c:poll(function() n += 1 if n == 1 then return null end return c:echo(n) end,
            { every = 1, timeout = 5 })
          local none = c:poll(function() return c:echo(nil) end, { every = 2, timeout = 3 })
          return { got = got, none = none == nil }",
        moves: &[Advance(1), Advance(2), Advance(1)],
    },
    Case {
        verb: "a saga that ends, one that fails, one inside another",
        body: "local out = c:saga(function() return c:book('barn', 1) end)
          local ok, e = pcall(function()
            c:saga(function()
              c:book('inn', 2)
              c:all({ function() c:book('tent', 3) end, function() c:double(1) end })
              pcall(function() c:saga(function() c:book('hut', 4) c:refuse('full') end) end)
              fail('Full', 'no room')
            end)
          end)
          c:sleep(60)
          return { out = out, ok = ok, kind = e.kind, message = e.message }",
        moves: &[Advance(60)],
    },
    Case {
        verb: "a saga that a failure of its script ends",
        body: "c:saga(function()\n c:book('inn', 2)\n fail('Full', 'no room') end)",
        moves: &[],
    },
    Case {
        verb: "a saga whose undo fails",
        body: "local ok, e = pcall(function()
            c:saga(function() c:book('castle', 1) fail('Full', '') end)
          end)
          return { e.kind, e.step, e.error.message }",
        moves: &[],
    },
    Case {
        verb: "rollback",
        body: "c:book('inn', 2)\nc:rollback('enough')",
        moves: &[],
    },
    Case {
        verb: "a saga that a cancel leaves",
        body: "c:saga(function() c:book('inn', 2) c:cancel('no more') end)",
        moves: &[],
    },
    Case {
        verb: "a saga that a cancel from outside leaves",
        body: "c:saga(function() c:book('inn', 2) c:sleep(days(1)) end)",
        moves: &[Cancel("stop")],
    },
    Case {
        verb: "a saga that a continuation leaves",
        body: "if input.on then return 'on' end
          c:saga(function() c:book('inn', 2) c:continue_as_new({ on = true }) end)",
        moves: &[],
    },
    Case {
        verb: "a cancel is not caught",
        body: "pcall(function() c:cancel('enough') end) return 1",
        moves: &[],
    },
    Case {
        verb: "a loop that keeps its state and its children",
        body: "for state in c:iterate({ turn = 0, got = {} }) do
            state.turn += 1
            table.insert(state.got, c:receive('next'))
            if state.turn == 1 then
              state.kept = c:start('asked', {}, { id = 'r.1' }):chain()
              state.dropped = c:start('asked', {}, { id = 'r.2' }):chain()
            elseif state.turn == 3 then
              local kept, dropped = c:child(state.kept), c:child(state.dropped)
              dropped:cancel('enough')
              kept:send('answer', 'found')
              c:wait_until(function() return kept:done() and dropped:done() end)
              local ok, e = pcall(function() return dropped:result() end)
              local _, stranger = pcall(function() c:child('stranger') end)
              return { kept = kept:result(), ok = ok, status = e.status, stranger = stranger.kind, state = state }
            end
          end",
        moves: &[Send("r", "next", "1"), Send("r", "next", "2"), Send("r", "next", "3")],
    },
    Case {
        verb: "a script that computes long, between timeouts",
        body: "local function burn() local n = 0 for i = 1, 1e6 do n += i % 7 end end
          for i = 1, 12 do burn() c:wait_until(function() return false end, { timeout = 0.001 }) end
          return 1",
        moves: &[Advance(60)],
    },
    Case {
        verb: "branches in their sagas, as others end",
        body: "local function crowd(f, last)
            local all = table.create(50, f)
            table.insert(all, last)
            return all
          end
          c:all({
            function() c:all(crowd(function() end, function() c:sleep(1) c:double(1) end)) end,
            function()
              c:double(2)
              c:all(crowd(function()
                pcall(function()
                  c:saga(function() c:sleep(2) c:book('inn', 2) fail('Full', 'no') end)
                end)
              end, function() end))
            end,
          })
          return 'done'",
        moves: &[Advance(1), Advance(1)],
    },
];
