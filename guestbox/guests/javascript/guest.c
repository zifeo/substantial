// QuickJS-NG as a guest. The engine and the prelude start once, as the guest is prepared.
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <wasi/api.h>
#include "guest.h"

#define EXPORT(name) __attribute__((export_name(name)))

__attribute__((import_module("guestbox"), import_name("function"))) uint64_t embedder_function(const char *at, size_t len);

static const char PRELUDE[] = {
#embed "prelude.js"
    , 0};
static const char WEB[] = {
#embed "web.js"
    , 0};

// What an engine of JavaScript may take of the stack. The shadow stack beside it is larger.
static const size_t STACK = 512 << 10;

static JSRuntime *rt;
static JSContext *cx;
static JSValue prelude, sources;
static char said[1024];

static uint64_t give(const char *at, size_t len) { return (uint64_t)(uintptr_t)at << 32 | (uint32_t)len; }

EXPORT("guest_panic") uint64_t guest_panic(void) { return give(said, strlen(said)); }
EXPORT("guest_alloc") void *guest_alloc(size_t n) { return malloc(n ? n : 1); }
EXPORT("guest_free") void guest_free(void *p, size_t n) { free(p); }

static _Noreturn void die(const char *what) {
    JSValue e = JS_GetException(cx);
    const char *text = JS_ToCString(cx, e);
    snprintf(said, sizeof said, "%s: %s", what, text ? text : "?");
    fprintf(stderr, "%s\n", said);
    __builtin_trap();
}

static JSValue must(JSValue v, const char *what) {
    if (JS_IsException(v)) die(what);
    return v;
}

// Calls the function `name` of the prelude, whose own errors are ours. It frees its arguments.
static JSValue ask(const char *name, int n, JSValue *args) {
    JSValue f = JS_GetPropertyStr(cx, prelude, name);
    JSValue gave = JS_Call(cx, f, JS_UNDEFINED, n, args);
    JS_FreeValue(cx, f);
    for (int i = 0; i < n; i++) JS_FreeValue(cx, args[i]);
    return must(gave, name);
}

static JSValue wall_clock(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    __wasi_timestamp_t nanos;
    if (__wasi_clock_time_get(__WASI_CLOCKID_REALTIME, 1, &nanos)) return JS_ThrowTypeError(cx, "the embedder gives no time");
    return JS_NewInt64(cx, nanos / 1000000);
}

static JSValue chance(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    uint64_t bits;
    if (__wasi_random_get((uint8_t *)&bits, sizeof bits)) return JS_ThrowTypeError(cx, "the embedder gives no chance");
    return JS_NewFloat64(cx, (double)(bits >> 11) * 0x1p-53);
}

static JSValue function(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    size_t len;
    const char *text = JS_ToCStringLen(cx, &len, args[0]);
    if (!text) return JS_EXCEPTION;
    uint64_t gave = embedder_function(text, len);
    JS_FreeCString(cx, text);
    char *at = (char *)(uintptr_t)(gave >> 32);
    JSValue answer = JS_NewStringLen(cx, at, (uint32_t)gave);
    free(at);
    return answer;
}

// What a script prints goes out at once: a bound that ends the script takes along all that is still here.
static JSValue print(JSContext *cx, JSValueConst self, int n, JSValueConst *args) {
    size_t len, wrote;
    const char *text = JS_ToCStringLen(cx, &len, args[0]);
    if (!text) return JS_EXCEPTION;
    __wasi_ciovec_t part = {(const uint8_t *)text, len};
    if (__wasi_fd_write(1, &part, 1, &wrote)) die("a line it prints");
    JS_FreeCString(cx, text);
    return JS_UNDEFINED;
}

// A module of the script's own, from the sources it came with. No other exists.
static JSModuleDef *load(JSContext *cx, const char *name, void *opaque, JSValueConst attributes) {
    JSValue source = JS_GetPropertyStr(cx, sources, name);
    if (!JS_IsString(source)) {
        JS_FreeValue(cx, source);
        JS_ThrowReferenceError(cx, "no module '%s'", name);
        return NULL;
    }
    size_t len;
    const char *text = JS_ToCStringLen(cx, &len, source);
    JSValue m = JS_Eval(cx, text, len, name, JS_EVAL_TYPE_MODULE | JS_EVAL_FLAG_COMPILE_ONLY);
    JS_FreeCString(cx, text);
    JS_FreeValue(cx, source);
    if (JS_IsException(m)) return NULL;
    JSModuleDef *def = JS_VALUE_GET_PTR(m);
    JS_FreeValue(cx, m);
    return def;
}

static char *keep_name(JSContext *cx, const char *base, const char *name, void *opaque) { return js_strdup(cx, name); }

static void run_jobs(void) {
    JSContext *of;
    int r;
    while ((r = JS_ExecutePendingJob(rt, &of))) {
        if (r > 0) continue;
        JSValue e = JS_GetException(cx);
        JS_FreeValue(cx, ask("fail", 1, &e));
        return;
    }
}

// QuickJS skips some line separators inside comments. Count to the export's byte
// offset from the parser, or to the end if the script has no default export.
// § cyfygr4fc@cs788
static JSValue entry_line(JSModuleDef *def, const char *text, uint32_t end) {
    JSValue offset = JS_GetModulePrivateValue(cx, def);
    if (!JS_IsUndefined(offset)) JS_ToUint32(cx, &end, offset);
    JS_FreeValue(cx, offset);
    const uint8_t *s = (const uint8_t *)text;
    uint32_t line = 1;
    for (size_t i = 0; i < end; i++) {
        if (s[i] == '\n' || (s[i] == '\r' && (i + 1 == end || s[i + 1] != '\n')) ||
            (s[i] == 0xe2 && i + 2 < end && s[i + 1] == 0x80 && (s[i + 2] == 0xa8 || s[i + 2] == 0xa9))) line++;
    }
    return JS_NewUint32(cx, line);
}

// Its promise and exports, and during a check the line of its entry, or false with the error raised.
static int start_module(const char *name, const char *text, size_t len, JSValue out[2], JSValue *line) {
    JSValue m = JS_Eval(cx, text, len, name, JS_EVAL_TYPE_MODULE | JS_EVAL_FLAG_COMPILE_ONLY);
    if (JS_IsException(m)) return 0;
    JSModuleDef *def = JS_VALUE_GET_PTR(m);
    out[0] = JS_EvalFunction(cx, m);
    if (JS_IsException(out[0])) return 0;
    out[1] = JS_GetModuleNamespace(cx, def);
    if (line) *line = entry_line(def, text, len);
    return 1;
}
// § end cyfygr4fc

EXPORT("guest_prelude") void guest_prelude(const char *at, size_t len) {
    // QuickJS reads the zero past the end of its text.
    char *text = malloc(len + 1);
    memcpy(text, at, len);
    text[len] = 0;
    JSValue module[2];
    if (!start_module("prelude", text, len, module, NULL)) die("the embedder's prelude");
    run_jobs();
    if (JS_PromiseState(cx, module[0]) != JS_PROMISE_FULFILLED) {
        JS_Throw(cx, JS_PromiseResult(cx, module[0]));
        die("the embedder's prelude");
    }
    JS_FreeValue(cx, module[0]);
    JS_FreeValue(cx, ask("embed", 1, &module[1]));
    free(text);
    JS_RunGC(rt);
}

// What the function of a text of ours gives. It frees its arguments.
static JSValue made(const char *text, size_t len, int n, JSValue *args) {
    JSValue make = must(JS_Eval(cx, text, len, "guestbox", JS_EVAL_TYPE_GLOBAL), "the prelude");
    JSValue gave = must(JS_Call(cx, make, JS_UNDEFINED, n, args), "the prelude");
    JS_FreeValue(cx, make);
    for (int i = 0; i < n; i++) JS_FreeValue(cx, args[i]);
    return gave;
}

EXPORT("wizer-initialize") void guest_init(void) {
    rt = JS_NewRuntime();
    JS_SetMaxStackSize(rt, STACK);
    JS_SetModuleLoaderFunc2(rt, keep_name, load, NULL, NULL);
    cx = JS_NewContextRaw(rt);
    JS_AddIntrinsicBaseObjects(cx);
    JS_AddIntrinsicDate(cx);
    JS_AddIntrinsicEval(cx);
    JS_AddIntrinsicRegExpCompiler(cx);
    JS_AddIntrinsicRegExp(cx);
    JS_AddIntrinsicJSON(cx);
    JS_AddIntrinsicProxy(cx);
    JS_AddIntrinsicMapSet(cx);
    JS_AddIntrinsicTypedArrays(cx);
    JS_AddIntrinsicPromise(cx);
    JS_AddIntrinsicBigInt(cx);
    JS_AddIntrinsicWeakRef(cx);
    JS_AddIntrinsicDOMException(cx);
    JS_AddIntrinsicAToB(cx);
    JSValue natives = web_natives(cx);
    JSValue given[5] = {
        JS_NewCFunction(cx, wall_clock, "now", 0),
        JS_NewCFunction(cx, chance, "random", 0),
        JS_NewCFunction(cx, function, "function", 1),
        JS_NewCFunction(cx, print, "print", 1),
        made(WEB, sizeof WEB - 1, 1, &natives),
    };
    prelude = made(PRELUDE, sizeof PRELUDE - 1, 5, given);
    JS_RunGC(rt);
}

static uint64_t turn(void) {
    int again;
    do {
        run_jobs();
        JSValue went_on = ask("rest", 0, NULL);
        again = JS_ToBool(cx, went_on);
        JS_FreeValue(cx, went_on);
    } while (again);
    JSValue text = ask("take", 0, NULL);
    size_t len;
    const char *at = JS_ToCStringLen(cx, &len, text);
    if (!at) die("a turn");
    char *out = guest_alloc(len);
    memcpy(out, at, len);
    JS_FreeCString(cx, at);
    JS_FreeValue(cx, text);
    return give(out, len);
}

// Compiles every module, for a script that is checked: one that it never imports is wrong too.
static bool check_modules(void) {
    JSPropertyEnum *names;
    uint32_t n, i = 0;
    if (JS_GetOwnPropertyNames(cx, &names, &n, sources, JS_GPN_STRING_MASK | JS_GPN_ENUM_ONLY)) die("the modules");
    for (; i < n; i++) {
        const char *name = JS_AtomToCString(cx, names[i].atom);
        if (load(cx, name, NULL, JS_UNDEFINED)) {
            JS_FreeCString(cx, name);
            continue;
        }
        JSValue wrong[2] = {JS_NewString(cx, name), JS_GetException(cx)};
        JS_FreeCString(cx, name);
        JS_FreeValue(cx, ask("fail_in", 2, wrong));
        break;
    }
    JS_FreePropertyEnum(cx, names, n);
    return i == n;
}

EXPORT("guest_start") uint64_t guest_start(const char *at, size_t len) {
    JS_UpdateStackTop(rt);
    JSValue given = JS_NewStringLen(cx, at, len);
    JSValue start = ask("start", 1, &given);
    sources = JS_GetPropertyStr(cx, start, "modules");
    JSValue name = JS_GetPropertyStr(cx, start, "name"), source = JS_GetPropertyStr(cx, start, "source");
    size_t n;
    const char *file = JS_ToCString(cx, name), *text = JS_ToCStringLen(cx, &n, source);
    // § cyfygr4fc@1gn3v
    JSValue module[3], check = JS_GetPropertyStr(cx, start, "check");
    int checking = JS_ToBool(cx, check);
    JS_FreeValue(cx, check);
    if (checking && !check_modules()) {
        // It said what is wrong.
    } else if (start_module(file, text, n, module, checking ? &module[2] : NULL)) {
        JS_FreeValue(cx, ask("run", checking ? 3 : 2, module));
    } else {
        JSValue e = JS_GetException(cx);
        JS_FreeValue(cx, ask("fail", 1, &e));
    }
    // § end cyfygr4fc
    JS_FreeCString(cx, file);
    JS_FreeCString(cx, text);
    JS_FreeValue(cx, name);
    JS_FreeValue(cx, source);
    JS_FreeValue(cx, start);
    return turn();
}

EXPORT("guest_again") uint64_t guest_again(const char *at, size_t len) {
    JS_UpdateStackTop(rt);
    JSValue given = JS_NewStringLen(cx, at, len);
    JS_FreeValue(cx, ask("again", 1, &given));
    return turn();
}

EXPORT("guest_answer") uint64_t guest_answer(const char *at, size_t len) {
    JS_UpdateStackTop(rt);
    JSValue given = JS_NewStringLen(cx, at, len);
    JS_FreeValue(cx, ask("answer", 1, &given));
    return turn();
}
