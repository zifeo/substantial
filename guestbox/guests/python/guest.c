// CPython as a guest: it starts once, as it is prepared, with its library and the prelude loaded.
#include <Python.h>

#include <errno.h>
#include <stdbool.h>
#include <strings.h>
#include <wasi/api.h>

__attribute__((import_module("guestbox"), import_name("function"))) uint64_t guestbox_function(const char *at, size_t n);

// Python's library as code objects. Not `const`: once it is read, its place becomes the script's memory.
_Alignas(1 << 14) static unsigned char library[] = {
#embed "library.bin"
};

static const struct _frozen modules[] = {
#include "library.inc"
    {0, 0, 0, 0}};

static const char WORLD[] = {
#embed "world.py"
    , 0};
static const char PRELUDE[] = {
#embed "prelude.py"
    , 0};
static const char FETCH[] = {
#embed "fetch.py"
    , 0};

static PyObject *f_start, *f_answer, *f_again;
static char said[1024];
static bool full = false;  // No memory is to be had: see `fill_holes`.

__attribute__((export_name("guest_panic"))) uint64_t guest_panic(void) {
    return (uint64_t)(uintptr_t)said << 32 | strlen(said);
}

static _Noreturn void end(const char *why) {
    snprintf(said, sizeof said, "%s", why);
    __builtin_trap();
}

// What the C library calls to give up, and Python once its stack is past repair.
_Noreturn void abort(void) { end("the interpreter gave up: the script recursed past its stack"); }

// All memory comes from here. A refusal ends the script at once, before a `MemoryError` it could catch.
void *sbrk(intptr_t n) {
    if (n && full) return (void *)-1;
    size_t was = n ? __builtin_wasm_memory_grow(0, (size_t)n >> 16) : __builtin_wasm_memory_size(0);
    if (was == SIZE_MAX) end("the script needs more memory than it may have");
    return (void *)(was << 16);
}

static _Noreturn void die(const char *what) {
    PyObject *e = PyErr_GetRaisedException();
    PyObject *repr = e ? PyObject_Repr(e) : NULL;
    const char *text = repr ? PyUnicode_AsUTF8(repr) : NULL;
    char why[sizeof said];
    snprintf(why, sizeof why, "%s%s%s", what, text ? ": " : "", text ? text : "");
    end(why);
}

static void check(PyStatus status) {
    if (PyStatus_Exception(status)) die(status.err_msg);
}

// Once the library is read, its place serves Python's allocator before the heap grows.
#define ARENA (256 << 10)
static size_t arenas_free = 0;
static unsigned char *arenas[sizeof library / ARENA + 1];

static void *arena_alloc(void *ctx, size_t n) {
    if (full) return NULL;
    return arenas_free && n <= ARENA ? arenas[--arenas_free] : malloc(n);
}

static void arena_free(void *ctx, void *p, size_t n) {
    if ((unsigned char *)p >= library && (unsigned char *)p < library + sizeof library)
        arenas[arenas_free++] = p;
    else
        free(p);
}

static void give_library_place(void) {
    explicit_bzero(library, sizeof library);
    for (size_t i = sizeof library / ARENA; i--;) arenas[arenas_free++] = library + i * ARENA;
}

// What the start freed keeps its bytes, in holes between what it left. They are emptied, for the size of
// the module, and the small ones never used again: a script that fills them writes over pages far apart.
static void fill_holes(void) {
    void **large = NULL;
    full = true;
    for (size_t n = 16 << 20; n >= 4096; n /= 2)
        for (void **p; (p = malloc(n)); large = p) {
            memset(p, 0, n);
            *p = large;
        }
    for (size_t n = 512; n; n -= 8)
        for (void *p; (p = PyObject_Malloc(n));) memset(p, 0, n);
    while (large) {
        void **next = *large;
        free(large);
        large = next;
    }
    full = false;
}

static PyObject *function(PyObject *self, PyObject *text) {
    Py_ssize_t n;
    const char *at = PyUnicode_AsUTF8AndSize(text, &n);
    if (!at) return NULL;
    uint64_t gave = guestbox_function(at, n);
    char *answer = (char *)(uintptr_t)(gave >> 32);
    PyObject *result = PyUnicode_DecodeUTF8(answer, (uint32_t)gave, NULL);
    free(answer);
    return result;
}

// What a script prints goes out at once: a bound that ends the script takes along all that is still here.
static PyObject *print(PyObject *self, PyObject *text) {
    Py_ssize_t n;
    size_t wrote;
    const char *at = PyUnicode_AsUTF8AndSize(text, &n);
    if (!at) return NULL;
    __wasi_ciovec_t part = {(const uint8_t *)at, n};
    if (__wasi_fd_write(1, &part, 1, &wrote)) end("a text it prints does not go out");
    Py_RETURN_NONE;
}

static PyMethodDef methods[] = {{"function", function, METH_O, NULL}, {"print", print, METH_O, NULL}, {0}};
static PyModuleDef definition = {PyModuleDef_HEAD_INIT, "_guestbox", NULL, -1, methods};
static PyMODINIT_FUNC guestbox_module(void) { return PyModule_Create(&definition); }

static PyObject *embedder(void) {
    FILE *file = fopen("/embedder/prelude", "rb");
    if (!file) {
        if (errno != ENOENT && errno != ENOTCAPABLE && errno != EBADF) die(strerror(errno));
        return Py_NewRef(Py_None);
    }
    char *text = NULL;
    size_t n = 0, had;
    do {
        text = realloc(text, n + 65536);
        had = fread(text + n, 1, 65536, file);
        n += had;
    } while (had);
    if (ferror(file)) die("/embedder/prelude cannot be read");
    fclose(file);
    PyObject *source = PyUnicode_DecodeUTF8(text, n, NULL);
    free(text);
    return source;
}

static void start_python(void) {
    PyPreConfig pre;
    PyPreConfig_InitIsolatedConfig(&pre);
    pre.utf8_mode = 1;
    check(Py_PreInitialize(&pre));
    PyConfig config;
    PyConfig_InitIsolatedConfig(&config);
    config.site_import = 0;
    config.write_bytecode = 0;
    config.use_hash_seed = 1;
    config.hash_seed = 0;
    config.install_signal_handlers = 0;
    config.module_search_paths_set = 1;
    check(PyConfig_SetString(&config, &config.executable, L"/python"));
    check(PyConfig_SetString(&config, &config.home, L"/"));
    check(Py_InitializeFromConfig(&config));
    PyConfig_Clear(&config);
    if (PyUnstable_ThreadState_SetStackProtection(PyThreadState_Get(), (void *)0, SHADOW_STACK)) die("stack");
}

static void run(const char *source, const char *name, PyObject *dict) {
    PyObject *code = Py_CompileStringExFlags(source, name, Py_file_input, NULL, 2);
    PyObject *ran = code ? PyEval_EvalCode(code, dict, dict) : NULL;
    if (!ran) die(name);
    Py_DECREF(ran);
    Py_DECREF(code);
}

__attribute__((export_name("wizer-initialize"))) void guest_init(void) {
    PyObject_SetArenaAllocator(&(PyObjectArenaAllocator){NULL, arena_alloc, arena_free});
    PyImport_FrozenModules = modules;
    PyImport_AppendInittab("_guestbox", guestbox_module);
    start_python();

    PyObject *names = PyList_New(0);
    for (const struct _frozen *m = modules; m->name; m++) {
        PyObject *name = PyUnicode_FromString(m->name);
        PyList_Append(names, name);
        Py_DECREF(name);
    }
    PyObject *source = embedder();
    if (!source) die("/embedder/prelude");
    PyObject *dict = PyModule_GetDict(PyModule_New("prelude"));
    PyDict_SetItemString(dict, "LIBRARY", names);
    PyDict_SetItemString(dict, "EMBEDDER", source);
    Py_DECREF(names);
    Py_DECREF(source);
    run(WORLD, "<world>", dict);
    run(PRELUDE, "<prelude>", dict);
    run(FETCH, "<fetch>", dict);
    run("prepared()", "<prepared>", dict);
    f_start = Py_XNewRef(PyDict_GetItemString(dict, "start"));
    f_answer = Py_XNewRef(PyDict_GetItemString(dict, "answer"));
    f_again = Py_XNewRef(PyDict_GetItemString(dict, "again"));

    fill_holes();
    give_library_place();
    // What the start left on the stack would weigh in the module too.
    memset((void *)1024, 0, (uintptr_t)__builtin_frame_address(0) - 8192);
}

__attribute__((export_name("guest_alloc"))) void *guest_alloc(size_t n) { return malloc(n); }
__attribute__((export_name("guest_free"))) void guest_free(void *p, size_t n) { free(p); }

static uint64_t turn(PyObject *f, const char *at, size_t len) {
    PyObject *text = PyUnicode_DecodeUTF8(at, len, NULL);
    if (!text) die("the text of a turn is no UTF-8");
    PyObject *gave = PyObject_CallOneArg(f, text);
    Py_DECREF(text);
    if (!gave) die("a turn fails");
    Py_ssize_t n;
    const char *s = PyUnicode_AsUTF8AndSize(gave, &n);
    if (!s) die("a turn gives no UTF-8");
    char *out = malloc(n);
    memcpy(out, s, n);
    Py_DECREF(gave);
    return (uint64_t)(uintptr_t)out << 32 | (uint32_t)n;
}

__attribute__((export_name("guest_start"))) uint64_t guest_start(const char *at, size_t len) {
    return turn(f_start, at, len);
}

__attribute__((export_name("guest_answer"))) uint64_t guest_answer(const char *at, size_t len) {
    return turn(f_answer, at, len);
}

__attribute__((export_name("guest_again"))) uint64_t guest_again(const char *at, size_t len) {
    return turn(f_again, at, len);
}
