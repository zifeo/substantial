// The exports of the guest: a script is a machine of turns, which takes and gives JSON.
#include "guest.h"
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>

#define EXPORT(name) extern "C" __attribute__((export_name(name)))

Turn turn;

namespace {

const char LIBRARY[] = {
#embed "library.luau"
};
const char TURNS[] = {
#embed "turns.luau"
};
const char PRELUDE[] = {
#embed "prelude.luau"
};

char said[1024];
size_t said_n;
lua_State* state;
int start, answer, again, embedder = LUA_REFNIL;

[[noreturn]] void stop(const char* why, size_t n) {
    said_n = std::min(n, sizeof said);
    memcpy(said, why, said_n);
    __builtin_trap();
}

void* bounded(void* at, size_t n) {
    if (void* moved = realloc(at, n))
        return moved;
    static const char WHY[] = "the script needs more memory than its bound";
    stop(WHY, sizeof WHY - 1);
}

void* allocate(void*, void* at, size_t, size_t n) {
    if (n)
        return bounded(at, n);
    free(at);
    return nullptr;
}

/// Calls the function under its arguments, which leaves no error of a script.
void must(lua_State* L, int args, int results, const char* what) {
    if (lua_pcall(L, args, results, 0) != 0) {
        const char* why = lua_tostring(L, -1);
        die(std::string(what) + ": " + (why ? why : "an error that is no text"));
    }
}

void source(lua_State* L, const char* name, const char* at, size_t n, bool ours) {
    if (push_source(L, name, at, n, ours) == 2)
        die(std::string(name) + ":" + std::to_string(lua_tointeger(L, -1)) + ": " + lua_tostring(L, -2));
}

void load_embedder(lua_State* L) {
    FILE* file = fopen("/embedder/prelude", "rb");
    if (!file)
        return;
    std::string text;
    char part[4096];
    while (size_t n = fread(part, 1, sizeof part, file))
        text.append(part, n);
    if (ferror(file))
        die("the embedder's prelude cannot be read");
    fclose(file);
    source(L, "prelude", text.data(), text.size(), false);
    must(L, 0, 1, "the embedder's prelude");
    if (!lua_isfunction(L, -1))
        die("the embedder's prelude returns no function(host)");
    embedder = lua_ref(L, -1);
}

/// Runs `function` of the prelude with the value of a text, and gives the turn it made.
uint64_t take(int function, const char* at, size_t n) {
    lua_State* L = state;
    lua_getref(L, function);
    push_json(L, at, n);
    lua_getref(L, embedder);
    must(L, 2, 0, "the prelude");
    std::string text = "{\"calls\":[" + turn.calls + "],\"dropped\":[" + turn.dropped + "],\"end\":" +
        (turn.end.empty() ? "null" : turn.end) + "}";
    turn = {};
    char* out = static_cast<char*>(bounded(nullptr, text.size()));
    memcpy(out, text.data(), text.size());
    return uint64_t(uintptr_t(out)) << 32 | text.size();
}

} // namespace

void die(const std::string& why) {
    stop(why.data(), why.size());
}

void* operator new(size_t n) {
    return bounded(nullptr, n ? n : 1);
}
void operator delete(void* at) noexcept {
    free(at);
}
void operator delete(void* at, size_t) noexcept {
    free(at);
}

extern "C" void __wasm_call_ctors();

EXPORT("wizer-initialize") void guest_init() {
    __wasm_call_ctors();
    lua_State* L = state = lua_newstate(allocate, nullptr);
    luaL_openlibs(L);
    lua_newtable(L);
    lua_setreadonly(L, -1, true);
    objects = lua_ref(L, -1);
    push_library(L);
    int given = lua_gettop(L);
    auto run = [&](const char* name, const char* at, size_t n, int results) {
        source(L, name, at, n, true);
        lua_pushvalue(L, given);
        must(L, 1, results, name);
    };
    run("library", LIBRARY, sizeof LIBRARY, 0);
    run("turns", TURNS, sizeof TURNS, 0);
    run("prelude", PRELUDE, sizeof PRELUDE, 3);
    start = lua_ref(L, -3);
    answer = lua_ref(L, -2);
    again = lua_ref(L, -1);
    load_embedder(L);
    lua_settop(L, 0);
    lua_gc(L, LUA_GCCOLLECT, 0);
}

EXPORT("guest_alloc") void* guest_alloc(size_t n) {
    return bounded(nullptr, n ? n : 1);
}
EXPORT("guest_free") void guest_free(void* at, size_t) {
    free(at);
}
EXPORT("guest_panic") uint64_t guest_panic() {
    return uint64_t(uintptr_t(said)) << 32 | said_n;
}
/// Written where Luau keeps its interrupt, which it calls at the next turn of a loop or call.
void interrupted(lua_State*, int gc) {
    static const char WHY[] = "the script computes past its time";
    if (gc < 0)
        stop(WHY, sizeof WHY - 1);
}

EXPORT("guest_watch") uint64_t guest_watch() {
    return uint64_t(uintptr_t(&lua_callbacks(state)->interrupt)) << 32 | uint32_t(uintptr_t(interrupted));
}
EXPORT("guest_line") uint32_t guest_line() {
    return stopped_line(state);
}
EXPORT("guest_start") uint64_t guest_start(const char* at, size_t n) {
    return take(start, at, n);
}
EXPORT("guest_answer") uint64_t guest_answer(const char* at, size_t n) {
    return take(answer, at, n);
}
EXPORT("guest_again") uint64_t guest_again(const char* at, size_t n) {
    return take(again, at, n);
}
