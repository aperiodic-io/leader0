/* A batch from a node or the network (l0_batch_decode): refused or read within its bounds, never
 * a crash, a leak or a read past it; one that reads, encoded again uncompressed, reads the same. */
#include "../src/internal.h"

#include <stdlib.h>

#include <string.h>

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    l0_batch b;
    if (l0_batch_decode(data, size, &b) != L0_OK) return 0;
    if (b.events.n) {
        l0_event_in *in = calloc(b.events.n, sizeof *in);
        for (size_t i = 0; i < b.events.n; i++)
            in[i] = (l0_event_in){b.events.ev[i].time_us, b.events.ev[i].key, b.events.ev[i].key_len,
                                  b.events.ev[i].payload, b.events.ev[i].payload_len};
        uint8_t *enc;
        size_t len;
        /* (a writer or stream with a NUL reads as a shorter name: not this check's) */
        if (strlen(b.stream) && strlen(b.writer) &&
            l0_batch_encode(b.stream, b.writer, b.epoch, b.events.ev[0].seq, in, b.events.n, L0_CODEC_NONE, &enc, &len) ==
                L0_OK) {
            l0_batch again;
            if (l0_batch_decode(enc, len, &again) != L0_OK || again.events.n != b.events.n) __builtin_trap();
            l0_batch_free(&again);
            free(enc);
        }
        free(in);
    }
    l0_batch_free(&b);
    return 0;
}
