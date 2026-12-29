// The values of a script to JSON. A Luau table is both a list and an object, and an empty one is
// neither: one read from a JSON object carries the metatable `objects`, which tells it once it is
// empty, and any other empty table is a list.
#include "guest.h"
#include <algorithm>
#include <cmath>
#include <cstring>
#include <vector>
#include "lcommon.h"
#include "lnumutils.h"

namespace {

constexpr size_t DEPTH = 120;
/// The largest integer a double holds with every one before it.
constexpr double SAFE = 9007199254740991.0;

/// The bytes of the UTF-8 character at `at`, 0 for none.
size_t character(const unsigned char* at, size_t left) {
    unsigned char a = at[0];
    size_t n = a < 0x80 ? 1 : a < 0xC2 ? 0 : a < 0xE0 ? 2 : a < 0xF0 ? 3 : a < 0xF5 ? 4 : 0;
    if (n == 0 || n > left)
        return 0;
    for (size_t i = 1; i < n; i++)
        if ((at[i] & 0xC0) != 0x80)
            return 0;
    bool overlong = (a == 0xE0 && at[1] < 0xA0) || (a == 0xF0 && at[1] < 0x90);
    bool outside = (a == 0xED && at[1] > 0x9F) || (a == 0xF4 && at[1] > 0x8F);
    return overlong || outside ? 0 : n;
}

void add_escape(std::string& out, unsigned char c) {
    static const char NAMED[] = "\"\\\n\r\t\b\f", NAMES[] = "\"\\nrtbf", HEX[] = "0123456789abcdef";
    out += '\\';
    if (const char* named = c ? strchr(NAMED, c) : nullptr) {
        out += NAMES[named - NAMED];
        return;
    }
    out += "u00";
    out += HEX[c >> 4];
    out += HEX[c & 15];
}

/// Whether all of the text was UTF-8.
bool add_string(std::string& out, const char* text, size_t n) {
    const unsigned char* at = reinterpret_cast<const unsigned char*>(text);
    bool valid = true;
    out += '"';
    size_t from = 0;
    for (size_t i = 0; i < n;) {
        unsigned char c = at[i];
        size_t bytes = c < 0x80 ? 1 : character(at + i, n - i);
        if (bytes > 0 && c >= 0x20 && c != '"' && c != '\\') {
            i += bytes;
            continue;
        }
        out.append(text + from, i - from);
        if (bytes == 0) {
            valid = false;
            out += "\xEF\xBF\xBD";
        } else {
            add_escape(out, c);
        }
        from = ++i;
    }
    out.append(text + from, n - from);
    out += '"';
    return valid;
}

/// Bytes, as `{ "base64": ".." }`.
void add_bytes(std::string& out, const unsigned char* at, size_t n) {
    static const char DIGITS[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    out += "{\"base64\":\"";
    for (size_t i = 0; i < n; i += 3) {
        size_t left = std::min<size_t>(n - i, 3);
        uint32_t three = at[i] << 16 | (left > 1 ? at[i + 1] << 8 : 0) | (left > 2 ? at[i + 2] : 0);
        for (size_t digit = 0; digit < 4; digit++)
            out += digit <= left ? DIGITS[three >> (18 - 6 * digit) & 63] : '=';
    }
    out += "\"}";
}

struct Field {
    const char* at;
    size_t n;
    bool operator<(const Field& other) const {
        int order = memcmp(at, other.at, std::min(n, other.n));
        return order != 0 ? order < 0 : n < other.n;
    }
};

struct Writer {
    lua_State* L;
    std::string &out, &wrong;
    /// The keys down to the value being written.
    std::vector<std::string> path;

    bool refuse(const std::string& what) {
        std::string where;
        for (const std::string& key : path)
            where += key;
        wrong = where.empty() ? what : what + " at " + where.substr(where[0] == '.');
        return false;
    }

    const char* kind(int index) { return lua_typename(L, lua_type(L, index)); }

    bool number(double n) {
        if (std::isnan(n) || std::isinf(n))
            return refuse(std::string("the number ") + (std::isnan(n) ? "NaN" : n > 0 ? "inf" : "-inf"));
        char text[LUAI_MAXNUM2STR];
        if (n == std::trunc(n) && std::fabs(n) <= SAFE) {
            char* at = text + sizeof text;
            uint64_t left = uint64_t(std::fabs(n));
            do
                *--at = char('0' + left % 10);
            while (left /= 10);
            if (n < 0)
                *--at = '-';
            out.append(at, size_t(text + sizeof text - at));
            return true;
        }
        size_t length = size_t(luai_num2str(text, n) - text);
        out.append(text, length);
        // An integer no host is sure to hold stays a double for the one that reads it.
        if (!memchr(text, '.', length) && !memchr(text, 'e', length))
            out += ".0";
        return true;
    }

    /// Writes the value on the top, and pops it.
    bool inside(std::string key) {
        if (path.size() == DEPTH) {
            wrong = "a table that holds itself, or is too deep";
            return false;
        }
        path.push_back(std::move(key));
        if (!value(lua_gettop(L)))
            return false;
        path.pop_back();
        lua_pop(L, 1);
        return true;
    }

    bool table(int index) {
        std::vector<Field> fields;
        int items = 0;
        for (int i = 0; (i = lua_rawiter(L, index, i)) >= 0; lua_pop(L, 2)) {
            int type = lua_type(L, -2);
            if (type == LUA_TNUMBER) {
                items++;
            } else if (type == LUA_TSTRING) {
                Field field;
                field.at = lua_tolstring(L, -2, &field.n);
                fields.push_back(field);
            } else {
                return refuse(std::string("a key that is a ") + kind(-2) + ", which is not JSON");
            }
        }
        if (items == 0)
            return object(index, fields);
        if (!fields.empty())
            return refuse("a table with both named fields and items");
        return list(index, items);
    }

    bool list(int index, int items) {
        for (int i = 1; i <= items; i++) {
            out += i == 1 ? '[' : ',';
            if (lua_rawgeti(L, index, i) == LUA_TNIL)
                return refuse("a list without its item " + std::to_string(i));
            if (!inside("[" + std::to_string(i) + "]"))
                return false;
        }
        out += ']';
        return true;
    }

    bool object(int index, std::vector<Field>& fields) {
        if (fields.empty()) {
            bool object = false;
            if (lua_getmetatable(L, index)) {
                lua_getref(L, objects);
                object = lua_rawequal(L, -1, -2);
                lua_pop(L, 2);
            }
            out += object ? "{}" : "[]";
            return true;
        }
        // By key: the order of a table is not one.
        std::sort(fields.begin(), fields.end());
        for (const Field& field : fields) {
            out += &field == fields.data() ? '{' : ',';
            if (!add_string(out, field.at, field.n))
                return refuse("a key that is not UTF-8");
            out += ':';
            lua_pushlstring(L, field.at, field.n);
            lua_rawget(L, index);
            if (!inside("." + std::string(field.at, field.n)))
                return false;
        }
        out += '}';
        return true;
    }

    bool value(int index) {
        lua_rawcheckstack(L, 8);
        switch (lua_type(L, index)) {
        case LUA_TNIL:
            out += "null";
            return true;
        case LUA_TBOOLEAN:
            out += lua_toboolean(L, index) ? "true" : "false";
            return true;
        case LUA_TNUMBER:
            return number(lua_tonumber(L, index));
        case LUA_TSTRING: {
            size_t n;
            const char* text = lua_tolstring(L, index, &n);
            return add_string(out, text, n) || refuse("a string that is not UTF-8");
        }
        case LUA_TBUFFER: {
            size_t n;
            const void* bytes = lua_tobuffer(L, index, &n);
            add_bytes(out, static_cast<const unsigned char*>(bytes), n);
            return true;
        }
        case LUA_TTABLE:
            return table(index);
        case LUA_TLIGHTUSERDATA: // `null`, the only one a script has.
            out += "null";
            return true;
        default:
            return refuse(std::string("a ") + kind(index) + ", which is not JSON");
        }
    }
};

} // namespace

bool add_json(lua_State* L, int index, std::string& out, std::string& wrong) {
    int top = lua_gettop(L);
    bool written = Writer{L, out, wrong, {}}.value(index);
    lua_settop(L, top);
    return written;
}

int add_arguments(lua_State* L, int from, std::string& out, std::string& wrong) {
    out += '[';
    for (int i = from, last = lua_gettop(L); i <= last; i++) {
        if (i > from)
            out += ',';
        if (!add_json(L, i, out, wrong))
            return i - from + 1;
    }
    out += ']';
    return 0;
}

void add_text(std::string& out, const char* at, size_t n) {
    add_string(out, at, n);
}
