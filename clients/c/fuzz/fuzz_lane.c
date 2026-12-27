/* What a node may put in the frames that producers' appends go by, whatever their ids and bodies:
 * the answers on the connection it is asked on (lane_takes), and those to appends (takes), with
 * attempts begun, given up on and moved between them. Never a crash; a batch counts just the attempts
 * that its connections do, and one that waits for an answer has an attempt out. test_lane runs it
 * too, over inputs drawn at random. No byte leaves the process: the connections have no socket. */
#include "../src/client.c"

static const char *const lane_nodes[] = {"tcp://127.0.0.1:1", "tcp://127.0.0.1:2", "tcp://127.0.0.1:3"};

static l0_client *lane_client(void) {
    l0_options o = {1000, 100000, NULL, NULL};
    l0_client *c;
    return l0_connect(lane_nodes, 3, "t", &o, &c) == L0_OK ? c : NULL;
}

static conn *lane_conn(void) {
    conn *k = calloc(1, sizeof *k);
    if (!k) abort();
    k->fd = -1;
    k->state = UP;
    return k;
}

/* a producer whose `n` batches are out at its home, node 0 */
static l0_producer *lane_producer(l0_client *c, uint64_t n, uint64_t now) {
    l0_producer *p;
    if (!c || l0_producer_at(c, "s", "w", 1, 0, &p)) abort();
    p->led = true;
    p->at = p->turn = 0;
    for (size_t i = 0; i < 3; i++) {
        way *w = calloc(1, sizeof *w);
        if (!w) abort();
        c->nodes[i].lane = lane_conn();
        w->k = lane_conn();
        w->node = i;
        w->next = p->ways;
        p->ways = w;
    }
    for (; p->tail < n; p->tail++) {
        buf_u8(&nth(p, p->tail)->body, 2);
        p->fl_bytes++;
    }
    send_due(p, now);
    return p;
}

static void lane_holds(l0_producer *p) {
    size_t nout[3] = {0};
    for (uint64_t s = p->head; s < p->tail; s++) {
        const struct flight *f = nth(p, s);
        uint32_t out = 0;
        for (way *w = p->ways; w; w = w->next) {
            out += w->out[s % MAX_IN_FLIGHT];
            nout[w->node] += w->out[s % MAX_IN_FLIGHT] > 0;
        }
        if (out != f->out || ((f->state == OUT || f->state == HELD) && !out)) abort();
    }
    for (way *w = p->ways; w; w = w->next)
        if (w->nout != nout[w->node]) abort();
}

/* the frame that `data` says, into k->in: its id, near one that means something or any */
static uint64_t lane_frame(conn *k, const uint8_t *data, size_t size, uint8_t *kind, uint64_t base) {
    static const uint8_t kinds[] = {K_CONTROL_RESP, K_ERROR, K_ACK, 0};
    uint64_t any = 0;
    for (size_t i = 0; i < 8 && i + 1 < size; i++) any |= (uint64_t)data[i + 1] << 8 * i;
    size_t at = size < 9 ? size : 9;
    *kind = size ? kinds[data[0] & 3] : 0;
    k->in.len = 0;
    k->in.oom = false;
    if (!buf_reserve(&k->in, size + 1)) abort();
    buf_put(&k->in, data + at, size - at);
    k->heard++;
    return size && data[0] & 4 ? base ^ (any & 0xff) ^ (any & 0xff00) << (ASKED_BITS - 8) : any;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    l0_client *c = lane_client();
    if (!c) return 0;
    uint8_t kind;
    for (size_t i = 0; i < 3; i++) c->nodes[i].lane = lane_conn();
    c->start = START_ID | 1;
    for (size_t i = 0; i < 3; i++) {
        c->nodes[i].waits = true;
        uint64_t id = lane_frame(c->nodes[i].lane, data, size, &kind, i ? ASK_ID : c->start);
        lane_takes(c, i, kind, id, now_ms());
        if (c->started) json_free(&c->start_doc);
        c->started = false;
        if (c->all > c->n + LEARNT_MAX) abort();
        for (size_t k = 0; k < c->all; k++)
            if (!c->addrs[k] || c->nodes[k].ask.named.leader >= (int64_t)c->all) abort();
    }
    l0_close(c);

    /* (each 12 bytes a step) */
    uint64_t now = now_ms();
    c = lane_client();
    l0_producer *p = lane_producer(c, 3, now);
    for (; size >= 12; data += 12, size -= 12) {
        way *w = way_to(p, data[11] % 3u);
        if (data[10] % 4 == 0) {
            home_to(p, w->node, now);
            send_due(p, now);
        } else if (data[10] % 4 == 1) { /* (heard, but not of these: they are given up on) */
            now += c->rpc_ms;
            w->k->heard++;
            way_late(p, w, now, true);
        } else {
            uint64_t id = lane_frame(w->k, data, 12, &kind, 0), s = id >> 5 & 3;
            if (data[0] & 4) id = s << TRY_BITS | (id & 31);
            takes(p, w, kind, id, now);
        }
        lane_holds(p);
    }
    l0_producer_free(p);
    l0_close(c);
    return 0;
}
