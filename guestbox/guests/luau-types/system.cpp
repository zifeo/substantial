// What the checker asks of a system, which it has none of here.
#include "Luau/TypedAllocator.h"

#include <new>
#include <time.h>

// It times itself for statistics that nothing reads. The host refuses it a clock, and bounds its time.
extern "C" int clock_gettime(clockid_t, timespec* now) {
    *now = {};
    return 0;
}
extern "C" clock_t clock() {
    return 0;
}

// Luau's own `TypedAllocator.cpp` protects its pages under a debugging flag, by calls that WebAssembly has none of.
namespace Luau {

void* pagedAllocate(size_t size) {
    return ::operator new(size, std::nothrow);
}
void pagedDeallocate(void* ptr, size_t) {
    ::operator delete(ptr);
}
void pagedFreeze(void*, size_t) {}
void pagedUnfreeze(void*, size_t) {}

} // namespace Luau
