#ifndef WORKER_SHA256_H
#define WORKER_SHA256_H

#include <stddef.h>
#include <stdint.h>

/*
 * Section 13: programs are identified by content, not by name.
 * A small self-contained SHA-256 so the worker needs no crypto library on
 * either Linux or macOS.
 */

#define SHA256_DIGEST_LEN 32
#define SHA256_HEX_LEN 64 /* without the NUL */

typedef struct {
    uint32_t state[8];
    uint64_t bit_len;
    uint8_t block[64];
    size_t block_len;
} sha256_ctx_t;

void sha256_init(sha256_ctx_t *ctx);
void sha256_update(sha256_ctx_t *ctx, const void *data, size_t len);
void sha256_final(sha256_ctx_t *ctx, uint8_t out[SHA256_DIGEST_LEN]);

/* One-shot: lowercase hex digest of data into hex (SHA256_HEX_LEN + 1 bytes). */
void sha256_hex(const void *data, size_t len, char hex[SHA256_HEX_LEN + 1]);

#endif /* WORKER_SHA256_H */
