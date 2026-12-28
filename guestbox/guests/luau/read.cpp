// JSON to the values of a script. A null is `nil`, and `null` inside a list, which `nil` would cut.
#include "guest.h"
#include <cmath>
#include <cstdlib>
#include <cstring>

int objects;

namespace {

/// As serde_json's own, one deeper for the envelope of a value.
constexpr int DEPTH = 129;

struct Reader {
    lua_State* L;
    const char *at, *end;
    int depth = 0;
    std::string text;

    [[noreturn]] void refuse(const char* what) { die(std::string("the host gave a text that is not JSON: ") + what); }

    char peek() {
        while (at < end && (*at == ' ' || *at == '\n' || *at == '\t' || *at == '\r'))
            at++;
        return at < end ? *at : '\0';
    }

    void take(char c) {
        if (peek() != c)
            refuse("a character out of its place");
        at++;
    }

    void word(const char* w) {
        size_t n = strlen(w);
        if (size_t(end - at) < n || memcmp(at, w, n) != 0)
            refuse("an unknown word");
        at += n;
    }

    unsigned unit() {
        unsigned code = 0;
        if (end - at < 4)
            refuse("an escape cut short");
        for (int i = 0; i < 4; i++) {
            char c = *at++, letter = char(c | 32);
            int digit = c >= '0' && c <= '9' ? c - '0' : letter >= 'a' && letter <= 'f' ? letter - 'a' + 10 : -1;
            if (digit < 0)
                refuse("an escape without its digits");
            code = code << 4 | unsigned(digit);
        }
        return code;
    }

    void encode(unsigned code) {
        if (code < 0x80) {
            text += char(code);
            return;
        }
        if (code < 0x800) {
            text += char(0xC0 | code >> 6);
        } else {
            if (code < 0x10000) {
                text += char(0xE0 | code >> 12);
            } else {
                text += char(0xF0 | code >> 18);
                text += char(0x80 | (code >> 12 & 63));
            }
            text += char(0x80 | (code >> 6 & 63));
        }
        text += char(0x80 | (code & 63));
    }

    void escape() {
        static const char FROM[] = "\"\\/bfnrt", TO[] = "\"\\/\b\f\n\r\t";
        char c = at < end ? *at++ : '\0';
        if (const char* known = c ? strchr(FROM, c) : nullptr) {
            text += TO[known - FROM];
            return;
        }
        if (c != 'u')
            refuse("an unknown escape");
        unsigned code = unit();
        if (code >= 0xD800 && code < 0xDC00 && end - at >= 6 && at[0] == '\\' && at[1] == 'u') {
            const char* second = at;
            at += 2;
            unsigned low = unit();
            if (low >= 0xDC00 && low < 0xE000)
                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
            else
                at = second;
        }
        // Half a pair, which a string of JavaScript may hold: as its own TextEncoder writes it.
        encode(code >= 0xD800 && code < 0xE000 ? 0xFFFD : code);
    }

    void string() {
        take('"');
        const char* from = at;
        while (at < end && *at != '"' && *at != '\\')
            at++;
        if (at < end && *at == '"') {
            lua_pushlstring(L, from, size_t(at++ - from));
            return;
        }
        text.assign(from, size_t(at - from));
        while (at < end && *at != '"') {
            if (*at == '\\') {
                at++;
                escape();
            } else {
                text += *at++;
            }
        }
        take('"');
        lua_pushlstring(L, text.data(), text.size());
    }

    void number() {
        const char* from = at;
        bool whole = true;
        for (; at < end && *at && strchr("+-.0123456789Ee", *at); at++)
            whole = whole && ((*at >= '0' && *at <= '9') || (*at == '-' && at == from));
        if (at == from)
            refuse("no value where one goes");
        // What a double holds without a rounding.
        if (whole && at - from <= 15) {
            bool minus = *from == '-';
            int64_t n = 0;
            for (const char* c = from + minus; c < at; c++)
                n = n * 10 + (*c - '0');
            lua_pushnumber(L, minus ? -double(n) : double(n));
            return;
        }
        text.assign(from, size_t(at - from));
        char* stop;
        double n = strtod(text.c_str(), &stop);
        if (*stop || !std::isfinite(n))
            refuse("a number no double holds");
        lua_pushnumber(L, n);
    }

    void list() {
        lua_newtable(L);
        at++;
        if (peek() == ']') {
            at++;
            return;
        }
        for (int i = 1;; i++) {
            value();
            if (lua_isnil(L, -1)) {
                lua_pop(L, 1);
                lua_pushlightuserdata(L, nullptr);
            }
            lua_rawseti(L, -2, i);
            if (peek() == ']') {
                at++;
                return;
            }
            take(',');
        }
    }

    void object() {
        lua_newtable(L);
        lua_getref(L, objects);
        lua_setmetatable(L, -2);
        at++;
        if (peek() == '}') {
            at++;
            return;
        }
        for (;;) {
            peek();
            string();
            take(':');
            value();
            lua_rawset(L, -3);
            if (peek() == '}') {
                at++;
                return;
            }
            take(',');
        }
    }

    void value() {
        if (++depth > DEPTH)
            refuse("it is too deep");
        lua_rawcheckstack(L, 4);
        switch (peek()) {
        case 'n':
            word("null");
            lua_pushnil(L);
            break;
        case 't':
            word("true");
            lua_pushboolean(L, 1);
            break;
        case 'f':
            word("false");
            lua_pushboolean(L, 0);
            break;
        case '"':
            string();
            break;
        case '[':
            list();
            break;
        case '{':
            object();
            break;
        default:
            number();
        }
        depth--;
    }
};

} // namespace

void push_json(lua_State* L, const char* at, size_t n) {
    Reader reader{L, at, at + n};
    reader.value();
    reader.peek();
    if (reader.at != reader.end)
        reader.refuse("more after its value");
}
