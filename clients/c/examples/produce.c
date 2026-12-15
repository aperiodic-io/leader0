/* Appends events to a stream, each with a dedup id: a retry, or a replica sending the same
 * events, is stored once.
 *   produce <token> <stream> <count> tcp://host:port...   */
#include <leader0.h>

#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv) {
    if (argc < 5) {
        fprintf(stderr, "usage: %s <token> <stream> <count> tcp://host:port...\n", argv[0]);
        return 2;
    }
    l0_client *c;
    l0_status st = l0_connect((const char *const *)argv + 4, (size_t)(argc - 4), argv[1], NULL, &c);
    if (st) {
        fprintf(stderr, "connect: %s\n", l0_status_name(st));
        return 1;
    }
    l0_producer *p;
    if ((st = l0_producer_new(c, argv[2], "example-producer", &p))) {
        fprintf(stderr, "producer: %s\n", l0_errmsg(c));
        return 1;
    }
    long n = atol(argv[3]);
    for (long i = 0; i < n && !st; i++) {
        char id[32], payload[64];
        int il = snprintf(id, sizeof id, "tick-%ld", i);
        int pl = snprintf(payload, sizeof payload, "{\"px\":%ld}", 100 + i);
        l0_producer_send(p, (uint64_t)i, id, (size_t)il, payload, (size_t)pl);
        if (l0_producer_full(p)) st = l0_producer_flush(p);
    }
    if (!st) st = l0_producer_flush(p);
    if (!st) st = l0_producer_sync(p); /* (every batch acknowledged: durable) */
    if (st) fprintf(stderr, "flush: %s: %s\n", l0_status_name(st), l0_errmsg(c));
    else printf("appended %ld events to %s (epoch %llu)\n", n, argv[2], (unsigned long long)l0_producer_epoch(p));
    l0_producer_free(p);
    l0_close(c);
    return st ? 1 : 0;
}
