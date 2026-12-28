// The system SQLite runs on: no file, the embedder's time and chance.
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "sqlite3.h"

static int no_open(sqlite3_vfs *vfs, sqlite3_filename name, sqlite3_file *file, int flags, int *out) {
    file->pMethods = NULL;
    return SQLITE_CANTOPEN;
}

static int no_delete(sqlite3_vfs *vfs, const char *name, int sync) { return SQLITE_IOERR_DELETE_NOENT; }

static int no_access(sqlite3_vfs *vfs, const char *name, int flags, int *out) {
    *out = 0;
    return SQLITE_OK;
}

static int full_path(sqlite3_vfs *vfs, const char *name, int n, char *out) {
    sqlite3_snprintf(n, out, "%s", name);
    return SQLITE_OK;
}

static int chance(sqlite3_vfs *vfs, int n, char *out) {
    if (n > 256) n = 256;
    return getentropy(out, n) ? 0 : n;
}

static int no_sleep(sqlite3_vfs *vfs, int microseconds) { return 0; }
static int last_error(sqlite3_vfs *vfs, int n, char *out) { return 0; }

static int now(sqlite3_vfs *vfs, sqlite3_int64 *out) {
    struct timespec at;
    if (clock_gettime(CLOCK_REALTIME, &at)) return SQLITE_ERROR;
    *out = 210866760000000LL + at.tv_sec * 1000LL + at.tv_nsec / 1000000;  // Milliseconds of the Julian calendar.
    return SQLITE_OK;
}

int sqlite3_os_init(void) {
    static sqlite3_vfs none = {
        .iVersion = 2, .szOsFile = sizeof(sqlite3_file), .mxPathname = 512, .zName = "none", .xOpen = no_open,
        .xDelete = no_delete, .xAccess = no_access, .xFullPathname = full_path, .xRandomness = chance,
        .xSleep = no_sleep, .xGetLastError = last_error, .xCurrentTimeInt64 = now};
    return sqlite3_vfs_register(&none, 1);
}

int sqlite3_os_end(void) { return SQLITE_OK; }
