/* A node's control answer (json_parse and what reads it: cursors, bytes, u64s): refused or read,
 * never a crash, at any depth. */
#include "../src/internal.h"

#include <stdlib.h>

static void walk(const jval *v) {
    uint64_t x;
    uint8_t *b;
    size_t n;
    l0_cursor c = {0};
    (void)json_u64(v, &x);
    (void)json_str(v);
    if (json_bytes(v, &b, &n)) free(b);
    if (cursor_from_json(v, &c)) {
        buf w = {0};
        cursor_json(&w, &c);
        buf_free(&w);
    }
    cursor_clear(&c);
    for (size_t i = 0; (v->t == J_ARR || v->t == J_OBJ) && i < v->n; i++) walk(&v->kids[i]);
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    jdoc d;
    if (!json_parse((const char *)data, size, &d)) return 0;
    walk(&d.root);
    (void)json_get(&d.root, "op");
    json_free(&d);
    return 0;
}
