/* What a read's answer holds (batches_take, Batches and TimedBatches bodies), a frame's header and
 * an AppendMany's acks: refused or read, the cursor moved only by an answer that reads whole. */
#include "../src/internal.h"

#include <stdlib.h>

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (size < 1) return 0;
    bool timed = data[0] & 1;
    l0_cursor *c = l0_cursor_new();
    l0_cursor_set(c, "producer-a", 1700000000123456789ull, data[0] >> 1);
    l0_events ev = {0};
    size_t batches;
    if (batches_take(data + 1, size - 1, timed, c, &ev, &batches) != L0_OK && (c->n != 1 || ev.n)) __builtin_trap();
    if (size >= 13) {
        uint8_t kind;
        uint64_t id;
        uint32_t n;
        (void)frame_header(data, &kind, &id, &n);
    }
    (void)acks_split(data, size, data[0]);
    l0_events_free(&ev);
    l0_cursor_free(c);
    return 0;
}
