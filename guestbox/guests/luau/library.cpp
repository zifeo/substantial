// What the prelude alone calls.
#include "guest.h"
#include <cstdlib>
#include <cstring>
#include <wasi/api.h>
#include "lobject.h"
#include "lstate.h"

extern "C" __attribute__((import_module("guestbox"), import_name("function"))) uint64_t guestbox_function(const char* at, size_t n);

namespace {

int calls_made;
/// The name of the script, whose lines its calls are said to come from, and the line of the last.
std::string script;
int last_line;

void separate(std::string& list) {
    if (!list.empty())
        list += ',';
}

/// The innermost line of the source `name` where a thread is, 0 for none.
int line_of(lua_State* thread, const char* name) {
    lua_Debug at;
    for (int level = 0; lua_getinfo(thread, level, "sl", &at); level++)
        if (at.currentline > 0 && strcmp(at.short_src, name) == 0)
            return at.currentline;
    return 0;
}

/// Adds the name and the arguments of a request, the values from the first, to `out`. For one that JSON
/// does not hold, it gives nil, what is wrong and the place of the argument.
int add_request(lua_State* L, std::string& out) {
    size_t n;
    const char* name = luaL_checklstring(L, 1, &n);
    out += "\"name\":";
    add_text(out, name, n);
    out += ",\"args\":";
    std::string wrong;
    int at = add_arguments(L, 2, out, wrong);
    out += "}";
    if (at == 0)
        return 0;
    lua_pushnil(L);
    lua_pushlstring(L, wrong.data(), wrong.size());
    lua_pushinteger(L, at);
    return 3;
}

/// `call(name, ...)`: the id of a call of the embedder's, or what `add_request` gives.
int call(lua_State* L) {
    std::string request = "{\"id\":" + std::to_string(calls_made) + ",";
    if (int refused = add_request(L, request))
        return refused;
    int line = line_of(L, script.c_str());
    last_line = line ? line : last_line;
    request.back() = ',';
    request += "\"line\":" + (line ? std::to_string(line) : "null") + "}";
    separate(turn.calls);
    turn.calls += request;
    lua_pushinteger(L, calls_made++);
    return 1;
}

/// `ask(name, ...)`: the `result` of a function of the embedder's, or what `add_request` gives.
int ask(lua_State* L) {
    std::string request = "{";
    if (int refused = add_request(L, request))
        return refused;
    uint64_t gave = guestbox_function(request.data(), request.size());
    char* at = reinterpret_cast<char*>(uintptr_t(gave >> 32));
    push_json(L, at, size_t(gave & 0xffffffff));
    free(at);
    return 1;
}

int drop(lua_State* L) {
    separate(turn.dropped);
    turn.dropped += std::to_string(luaL_checkinteger(L, 1));
    return 0;
}

/// What a script prints goes out at once: a bound that ends the script takes along all that is still here.
int print(lua_State* L) {
    size_t n, wrote;
    const char* text = luaL_checklstring(L, 1, &n);
    __wasi_ciovec_t part{reinterpret_cast<const uint8_t*>(text), n};
    if (__wasi_fd_write(1, &part, 1, &wrote) != 0)
        die("a line it prints does not go out");
    return 0;
}

/// `done(value)`: what JSON cannot hold of it, if anything.
int done(lua_State* L) {
    std::string end = "{\"Done\":", wrong;
    if (!add_json(L, 1, end, wrong)) {
        lua_pushlstring(L, wrong.data(), wrong.size());
        return 1;
    }
    turn.end = end + "}";
    return 0;
}

/// `failed(call, kind, message, line)`, the first and the last nil or a number.
int failed(lua_State* L) {
    auto number = [&](int i) { return lua_isnoneornil(L, i) ? std::string("null") : std::to_string(luaL_checkinteger(L, i)); };
    size_t n;
    turn.end = "{\"Failed\":{\"call\":" + number(1) + ",\"error\":{\"kind\":";
    const char* kind = luaL_checklstring(L, 2, &n);
    add_text(turn.end, kind, n);
    turn.end += ",\"message\":";
    const char* message = luaL_checklstring(L, 3, &n);
    add_text(turn.end, message, n);
    turn.end += ",\"line\":" + number(4) + "}}}";
    return 0;
}

/// `source(name, text, check_entry?)`: its function, or its error and the line of it.
int source(lua_State* L) {
    size_t n;
    const char* name = luaL_checkstring(L, 1);
    const char* text = luaL_checklstring(L, 2, &n);
    return push_source(L, name, text, n, false, lua_toboolean(L, 3));
}

/// `line(thread, name)`: the innermost line of the source `name` where a thread is, or stopped. The one
/// that runs the turns, beside every branch, is nil to Luau.
int line(lua_State* L) {
    lua_State* thread = lua_isnil(L, 1) ? L : lua_tothread(L, 1);
    int found = line_of(thread, luaL_checkstring(L, 2));
    if (!found)
        return 0;
    lua_pushinteger(L, found);
    return 1;
}

/// `named(name)`: the script is `name`.
int named(lua_State* L) {
    script = luaL_checkstring(L, 1);
    return 0;
}

/// The metatable itself, whatever its `__metatable` says.
int metatable(lua_State* L) {
    return lua_istable(L, 1) && lua_getmetatable(L, 1) ? 1 : 0;
}

/// `clock(monotonic)`: seconds, or nothing where the embedder gives no time.
int clock(lua_State* L) {
    __wasi_timestamp_t now;
    auto which = lua_toboolean(L, 1) ? __WASI_CLOCKID_MONOTONIC : __WASI_CLOCKID_REALTIME;
    if (__wasi_clock_time_get(which, 1, &now) != 0)
        return 0;
    lua_pushnumber(L, double(now) / 1e9);
    return 1;
}

/// `chance()`: a seed, or nothing where the embedder gives no chance.
int chance(lua_State* L) {
    int32_t seed;
    if (__wasi_random_get(reinterpret_cast<uint8_t*>(&seed), sizeof seed) != 0)
        return 0;
    lua_pushinteger(L, seed);
    return 1;
}

/// `close(thread)`: the globals take no more writes, and what the thread loads next writes its own.
int close(lua_State* L) {
    luaL_sandbox(lua_mainthread(L));
    luaL_sandboxthread(lua_tothread(L, 1));
    return 0;
}

const luaL_Reg LIBRARY[] = {
    {"call", call},
    {"ask", ask},
    {"drop", drop},
    {"print", print},
    {"done", done},
    {"failed", failed},
    {"source", source},
    {"line", line},
    {"named", named},
    {"metatable", metatable},
    {"clock", clock},
    {"chance", chance},
    {"close", close},
    {nullptr, nullptr},
};

} // namespace

int stopped_line(lua_State* L) {
    int line = 0;
    // A thread that runs another is in the function that resumes it, whose first argument it is.
    for (lua_State* at = L; at;) {
        if (int found = line_of(at, script.c_str()))
            line = found;
        StkId first = at->ci->base;
        bool resumes = at->ci != at->base_ci && ttisfunction(at->ci->func) && clvalue(at->ci->func)->isC && first < at->top &&
            ttisthread(first) && thvalue(first) != at && thvalue(first)->isactive;
        at = resumes ? thvalue(first) : nullptr;
    }
    // Out of the script's own code, as an embedder's prelude asks a condition, it is where it waits.
    return line ? line : last_line;
}

void push_library(lua_State* L) {
    lua_newtable(L);
    for (const luaL_Reg* f = LIBRARY; f->name; f++) {
        lua_pushcfunction(L, f->func, f->name);
        lua_setfield(L, -2, f->name);
    }
    lua_getref(L, objects);
    lua_setfield(L, -2, "objects");
    lua_pushlightuserdata(L, nullptr);
    lua_setfield(L, -2, "null");
}
