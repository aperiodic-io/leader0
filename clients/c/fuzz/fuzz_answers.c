/* Nodes' answers to latest, merged (latest_merge): the input split at its first NUL into two
 * nodes' answers; refused or merged, never a crash. */
#include "../src/internal.h"

#include <stdlib.h>

#include <string.h>

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    const uint8_t *nul = memchr(data, 0, size);
    size_t a = nul ? (size_t)(nul - data) : size;
    jdoc docs[2];
    size_t n = 0;
    if (json_parse((const char *)data, a, &docs[0])) n++;
    if (nul && json_parse((const char *)nul + 1, size - a - 1, &docs[n])) n++;
    if (n) {
        l0_entries e = {0};
        (void)latest_merge(docs, n, &e);
        l0_entries_free(&e);
    }
    for (size_t i = 0; i < n; i++) json_free(&docs[i]);
    return 0;
}
