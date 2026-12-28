#pragma once
#include <stddef.h>
#include <stdint.h>
#include "quickjs.h"

// web.c: what `web.js` is made of.
JSValue web_natives(JSContext *cx);

// digest.c: the digest of a text, SHA-1 for 1 and SHA-2 for its bits: 256, 384 or 512. It gives its size.
size_t digest(int bits, const uint8_t *at, size_t len, uint8_t out[64]);
