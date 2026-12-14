/* Reads a stream as a group from its committed position (the beginning the first time), prints
 * each event, and commits; with --follow, then waits for new events on a tail.
 *   consume <token> <stream> <group> [--follow] tcp://host:port...   */
#include <leader0.h>

#include <stdio.h>
#include <string.h>

static void print(const l0_events *ev) {
    for (size_t i = 0; i < ev->n; i++)
        printf("%s/%llu/%llu %.*s\n", ev->ev[i].writer, (unsigned long long)ev->ev[i].epoch,
               (unsigned long long)ev->ev[i].seq, (int)ev->ev[i].payload_len, (const char *)ev->ev[i].payload);
}

int main(int argc, char **argv) {
    int at = 4, follow = argc > 4 && strcmp(argv[4], "--follow") == 0;
    at += follow;
    if (argc <= at) {
        fprintf(stderr, "usage: %s <token> <stream> <group> [--follow] tcp://host:port...\n", argv[0]);
        return 2;
    }
    l0_client *c;
    l0_status st = l0_connect((const char *const *)argv + at, (size_t)(argc - at), argv[1], NULL, &c);
    l0_consumer *r = NULL;
    if (!st) st = l0_consumer_open(c, argv[2], argv[3], L0_START_COMMITTED_OR_BEGINNING, 0, &r);
    l0_events ev = {0};
    while (!st && !(st = l0_consumer_poll(r, 1 << 20, &ev)) && ev.n) print(&ev);
    if (!st) st = l0_consumer_commit(r);
    l0_tail *t = NULL;
    if (!st && follow) st = l0_tail_open(c, argv[2], l0_consumer_cursor(r), &t);
    while (!st && follow) {
        st = l0_tail_next(t, 1000, &ev);
        if (st == L0_TIMEOUT) st = L0_OK;
        else if (!st) print(&ev);
    }
    if (st) fprintf(stderr, "%s: %s\n", l0_status_name(st), c ? l0_errmsg(c) : "");
    l0_events_free(&ev);
    l0_tail_close(t);
    l0_consumer_free(r);
    l0_close(c);
    return st ? 1 : 0;
}
