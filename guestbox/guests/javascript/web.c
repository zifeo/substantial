// What `web.js` leaves to C: texts and bytes, addresses, digests and the embedder's chance.
#include "guest.h"
#include <stdlib.h>
#include <string.h>
#include <wasi/api.h>
#include "ada_c.h"

typedef struct {
    char *at;
    size_t n;
} Text;

static Text text_of(JSContext *cx, JSValueConst value) {
    Text text;
    text.at = (char *)JS_ToCStringLen(cx, &text.n, value);
    return text;
}

static JSValue encode(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    Text text = text_of(cx, args[0]);
    if (!text.at) return JS_EXCEPTION;
    JSValue bytes = JS_NewUint8ArrayCopy(cx, (uint8_t *)text.at, text.n);
    JS_FreeCString(cx, text.at);
    return bytes;
}

// The bytes at `at` that begin a character: all of them where `*valid`, else those that U+FFFD stands for.
// `*cut` where they are good and the text ends among them.
static size_t character(const uint8_t *at, size_t left, int *valid, int *cut) {
    uint8_t first = at[0], low = 0x80, high = 0xbf;
    size_t n = first < 0x80 ? 1 : first < 0xc2 ? 0 : first < 0xe0 ? 2 : first < 0xf0 ? 3 : first < 0xf5 ? 4 : 0;
    *valid = n > 0, *cut = 0;
    if (first == 0xe0) low = 0xa0;
    if (first == 0xed) high = 0x9f;
    if (first == 0xf0) low = 0x90;
    if (first == 0xf4) high = 0x8f;
    for (size_t i = 1; i < n; i++, low = 0x80, high = 0xbf) {
        if (i < left && at[i] >= low && at[i] <= high) continue;
        *valid = 0, *cut = i == left;
        return i;
    }
    return n ? n : 1;
}

// The text of `len` bytes, and in `*read` how many of them it took: all but a character cut at the end where
// `more` are to come.
static JSValue decoded(JSContext *cx, const uint8_t *at, size_t len, bool fatal, bool more, size_t *read) {
    size_t from = 0, i = 0, out = 0;
    char *text = NULL;
    while (i < len) {
        int valid, cut;
        size_t took = character(at + i, len - i, &valid, &cut);
        if (valid) {
            i += took;
            continue;
        }
        if (cut && more) break;
        if (fatal) {
            free(text);
            return JS_ThrowTypeError(cx, "the bytes are no UTF-8");
        }
        // Three bytes for one at the most.
        if (!text) text = malloc(len * 3);
        memcpy(text + out, at + from, i - from);
        out += i - from;
        memcpy(text + out, "\xef\xbf\xbd", 3);
        out += 3;
        from = i += took;
    }
    *read = i;
    if (!text) return JS_NewStringLen(cx, (const char *)at, i);
    memcpy(text + out, at + from, i - from);
    JSValue value = JS_NewStringLen(cx, text, out + i - from);
    free(text);
    return value;
}

// `decode(bytes, fatal, more)`: the text, and how many bytes it took.
static JSValue decode(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    size_t len, read;
    const uint8_t *at = JS_GetUint8Array(cx, &len, args[0]);
    if (!at && JS_HasException(cx)) return JS_EXCEPTION;
    JSValue text = decoded(cx, at, len, JS_ToBool(cx, args[1]), JS_ToBool(cx, args[2]), &read);
    if (JS_IsException(text)) return text;
    JSValue pair[2] = {text, JS_NewUint32(cx, read)};
    return JS_NewArrayFrom(cx, 2, pair);
}

// A part of a query, whose escapes may write bytes that are no UTF-8.
static JSValue unescaped(JSContext *cx, ada_string part) {
    size_t read;
    return decoded(cx, (const uint8_t *)part.data, part.length, false, false, &read);
}

// The parts of an address, in the order `web.js` names them.
static JSValue parts(JSContext *cx, ada_url url) {
    if (!ada_is_valid(url)) {
        ada_free(url);
        return JS_UNDEFINED;
    }
    ada_string (*const GET[])(ada_url) = {ada_get_href, ada_get_protocol, ada_get_username, ada_get_password, ada_get_host,
        ada_get_hostname, ada_get_port, ada_get_pathname, ada_get_search, ada_get_hash};
    enum { N = sizeof GET / sizeof *GET };
    JSValue all[N + 1];
    for (int i = 0; i < N; i++) {
        ada_string part = GET[i](url);
        all[i] = JS_NewStringLen(cx, part.data, part.length);
    }
    ada_owned_string origin = ada_get_origin(url);
    all[N] = JS_NewStringLen(cx, origin.data, origin.length);
    ada_free_owned_string(origin);
    ada_free(url);
    return JS_NewArrayFrom(cx, N + 1, all);
}

// `address(text, base)`, the base a text or `undefined`.
static JSValue address(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    Text text = text_of(cx, args[0]), base = {0};
    if (!JS_IsUndefined(args[1])) base = text_of(cx, args[1]);
    ada_url url = base.at ? ada_parse_with_base(text.at, text.n, base.at, base.n) : ada_parse(text.at, text.n);
    JS_FreeCString(cx, text.at);
    if (base.at) JS_FreeCString(cx, base.at);
    return parts(cx, url);
}

static bool set_search(ada_url url, const char *at, size_t n) {
    ada_set_search(url, at, n);
    return true;
}
static bool set_hash(ada_url url, const char *at, size_t n) {
    ada_set_hash(url, at, n);
    return true;
}

// `changed(address, part, value)`: its parts once `part`, by its place, is `value`. A part it refuses
// changes nothing, and a whole address it refuses gives `undefined`.
static JSValue changed(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    bool (*const SET[])(ada_url, const char *, size_t) = {ada_set_href, ada_set_protocol, ada_set_username, ada_set_password,
        ada_set_host, ada_set_hostname, ada_set_port, ada_set_pathname, set_search, set_hash};
    int part;
    JS_ToInt32(cx, &part, args[1]);
    Text text = text_of(cx, args[0]), value = text_of(cx, args[2]);
    ada_url url = ada_parse(text.at, text.n);
    bool set = SET[part](url, value.at, value.n);
    JS_FreeCString(cx, text.at);
    JS_FreeCString(cx, value.at);
    if (!set && part == 0) {
        ada_free(url);
        return JS_UNDEFINED;
    }
    return parts(cx, url);
}

// `pairs(text)`: the names and the values of a query, one after the other.
static JSValue pairs(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    Text text = text_of(cx, args[0]);
    ada_url_search_params params = ada_parse_search_params(text.at, text.n);
    JS_FreeCString(cx, text.at);
    JSValue all = JS_NewArray(cx);
    uint32_t i = 0;
    ada_url_search_params_entries_iter each = ada_search_params_get_entries(params);
    while (ada_search_params_entries_iter_has_next(each)) {
        ada_string_pair pair = ada_search_params_entries_iter_next(each);
        JS_SetPropertyUint32(cx, all, i++, unescaped(cx, pair.key));
        JS_SetPropertyUint32(cx, all, i++, unescaped(cx, pair.value));
    }
    ada_free_search_params_entries_iter(each);
    ada_free_search_params(params);
    return all;
}

// `query(pairs)`: the text of a query, from its names and its values, one after the other.
static JSValue query(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    ada_url_search_params params = ada_parse_search_params("", 0);
    int64_t len = 0;
    JS_GetLength(cx, args[0], &len);
    for (int64_t i = 0; i + 1 < len; i += 2) {
        JSValue key = JS_GetPropertyInt64(cx, args[0], i), item = JS_GetPropertyInt64(cx, args[0], i + 1);
        Text name = text_of(cx, key), value = text_of(cx, item);
        ada_search_params_append(params, name.at, name.n, value.at, value.n);
        JS_FreeCString(cx, name.at);
        JS_FreeCString(cx, value.at);
        JS_FreeValue(cx, key);
        JS_FreeValue(cx, item);
    }
    ada_owned_string text = ada_search_params_to_string(params);
    JSValue given = JS_NewStringLen(cx, text.data, text.length);
    ada_free_owned_string(text);
    ada_free_search_params(params);
    return given;
}

// `digested(bits, bytes)`.
static JSValue digested(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    int bits;
    size_t len;
    JS_ToInt32(cx, &bits, args[0]);
    const uint8_t *at = JS_GetUint8Array(cx, &len, args[1]);
    if (!at && JS_HasException(cx)) return JS_EXCEPTION;
    uint8_t out[64];
    return JS_NewArrayBufferCopy(cx, out, digest(bits, at, len, out));
}

static JSValue fill(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    size_t len;
    uint8_t *at = JS_GetUint8Array(cx, &len, args[0]);
    if (!at && JS_HasException(cx)) return JS_EXCEPTION;
    if (len && __wasi_random_get(at, len)) return JS_ThrowTypeError(cx, "the embedder gives no chance");
    return JS_UNDEFINED;
}

JSValue web_natives(JSContext *cx) {
    static const struct {
        const char *name;
        JSCFunction *f;
        int n;
    } ALL[] = {{"encode", encode, 1}, {"decode", decode, 3}, {"address", address, 2}, {"changed", changed, 3},
        {"pairs", pairs, 1}, {"query", query, 1}, {"digested", digested, 2}, {"fill", fill, 1}};
    JSValue natives = JS_NewObject(cx);
    for (size_t i = 0; i < sizeof ALL / sizeof *ALL; i++)
        JS_SetPropertyStr(cx, natives, ALL[i].name, JS_NewCFunction(cx, ALL[i].f, ALL[i].name, ALL[i].n));
    return natives;
}
