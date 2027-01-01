#pragma once
#include <cstddef>
#include <cstdint>
#include <string>
#include "lua.h"
#include "lualib.h"

/// Says why, for `guest_panic`, and traps.
[[noreturn]] void die(const std::string& why);

/// What the turn under way gives back: the items of its lists, and its end.
struct Turn {
    std::string calls, dropped, end;
};
extern Turn turn;

// read.cpp

/// Pushes the value of a JSON text. One that is not JSON is the host's mistake, and traps.
void push_json(lua_State* L, const char* at, size_t n);
/// The metatable that tells an empty object from an empty list, on the registry.
extern int objects;

// write.cpp

/// Adds the JSON of the value at `index` to `out`, or says in `wrong` what JSON cannot hold, and where.
bool add_json(lua_State* L, int index, std::string& out, std::string& wrong);
/// As `add_json`, the list of the values from `from` to the top: 0, or the place of the one that is wrong.
int add_arguments(lua_State* L, int from, std::string& out, std::string& wrong);
/// Adds a JSON string, with U+FFFD for what is not UTF-8.
void add_text(std::string& out, const char* at, size_t n);

// source.cpp

/// Pushes the function of a source, or the text and the line of its error: 1 or 2 values. One of
/// `ours` walks tables as Luau does, and the errors it raises name no line of it. A check of the
/// entry tells the prelude which return supplied it.
int push_source(lua_State* L, const char* name, const char* at, size_t n, bool ours = false, bool check_entry = false);

// library.cpp

/// Pushes the table of what the prelude is given.
void push_library(lua_State* L);
/// The innermost line of the script where it is, whatever thread of `L` runs, 0 for none.
int stopped_line(lua_State* L);
