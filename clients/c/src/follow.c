/* A client moves its appends off a node that stops answering, to the leader that another node
 * names (`follows` in the answer to `nodes`): the Follow model (crates/models/src/follow.rs), whose
 * rules the comments name, as every SDK does (clients/ARCHITECTURE.md, R21). This is the asking,
 * with no clock and no connection of its own, and what becomes of an append on its way to more
 * than one node; client.c asks and moves (hear). */
#include "internal.h"

#include <string.h>

/* Whether a client leaves its home, which said `home` (SAYS_NOTHING: nothing, or not in time), for
 * a leader of `term` that another node names: the home is silent, follows nobody, or follows a
 * leader of an older term (rules silent, nobody, newer). One that follows a leader as new keeps
 * its appends, however slow (rule by_term). */
static bool leaves(follow_said home, uint64_t term) { return home.leader < 0 || home.term < term; }

void asking_init(asking *a, size_t n, size_t home) {
    memset(a, 0, sizeof *a);
    a->n = n;
    a->home = a->other = home;
    a->pause = FOLLOW_AGAIN_MS;
    a->asked = -1;
    a->at.leader = SAYS_NOTHING;
    a->named.leader = NOBODY;
}

bool asking_leaderless(const asking *a) { return a->none && !a->led; }

size_t asking_next(asking *a, int64_t now, int64_t late, size_t ask[2]) {
    size_t k = 0;
    if (!a->out) {
        if (a->asked < 0) a->asked = now;
        a->out = true;
        ask[k++] = a->home;
    }
    a->named.leader = NOBODY; /* (what one said in a round before is old by now) */
    if ((a->other = (a->other + 1) % a->n) == a->home) a->other = (a->other + 1) % a->n;
    a->pause = now - late < FOLLOW_OFTEN_MS ? FOLLOW_AGAIN_MS : 2 * a->pause;
    if (a->pause > FOLLOW_SELDOM_MS) a->pause = FOLLOW_SELDOM_MS;
    a->round = now + a->pause;
    ask[k++] = a->other;
    return k;
}

void asking_said(asking *a, size_t i, bool ok, follow_said s) {
    a->led = a->led || (ok && s.leader != SAYS_NOTHING);
    a->none = a->none || (ok && s.leader == SAYS_NOTHING);
    if (i == a->home) {
        a->out = false; /* (without an answer: asked again next round, silent since the first) */
        if (ok) a->asked = -1, a->at = s;
    } else if (ok && s.leader >= 0 && (a->named.leader < 0 || s.term > a->named.term)) {
        a->named = s;
    }
}

int64_t asking_to(const asking *a, int64_t now) {
    follow_said home = a->at;
    if (a->named.leader < 0 || (size_t)a->named.leader == a->home) return -1;
    if (a->asked >= 0) {
        if (now < a->asked + FOLLOW_ANSWERS_MS) return -1; /* (it has time yet) */
        /* (it said better than that before it fell silent: the other is behind) */
        if (home.leader != SAYS_NOTHING && a->named.term < home.term) return -1;
        home.leader = SAYS_NOTHING;
    }
    return leaves(home, a->named.term) ? a->named.leader : -1;
}

int64_t asking_wake(const asking *a, int64_t now) {
    int64_t silent = a->asked + FOLLOW_ANSWERS_MS;
    return a->asked >= 0 && silent > now && silent < a->round ? silent : a->round;
}

follow_said follows_of(const jdoc *d, size_t i, char *const *addrs, size_t n) {
    follow_said s = {SAYS_NOTHING, 0};
    const char *op = json_str(json_get(&d->root, "op"));
    const jval *f = json_get(&d->root, "follows"), *ns = json_get(&d->root, "nodes");
    uint64_t leader, id;
    if (!op || strcmp(op, "nodes") || !json_u64(json_get(f, "term"), &s.term)) return s;
    s.leader = NOBODY;
    if (!json_u64(json_get(f, "leader"), &leader) || !ns || ns->t != J_ARR) return s;
    for (size_t k = 0; k < ns->n; k++) {
        const char *a = json_str(json_get(&ns->kids[k], "addr"));
        if (!json_u64(json_get(&ns->kids[k], "id"), &id) || id != leader || !a) continue;
        if (!*a) s.leader = (int64_t)i; /* (the node itself, under its config's list) */
        for (size_t x = 0; x < n && *a; x++)
            if (!strcmp(addrs[x], a)) s.leader = (int64_t)x;
        break;
    }
    return s;
}

/* An Append body: u8 copies | 4 bytes of magic | u16 length | the stream's name ... */
void stream_of(uint8_t kind, const uint8_t *body, size_t n, char out[MAX_NAME + 1]) {
    size_t at = kind == K_APPEND_MANY ? 4 : 0, len;
    out[0] = 0;
    if (n < at + 7 || (len = rd16(body + at + 5)) > MAX_NAME || n - at - 7 < len) return;
    memcpy(out, body + at + 7, len);
    out[len] = 0;
}

void outcome_take(outcome *o, size_t lane, bool home, const uint8_t *ack, bool maybe) {
    uint8_t bit = (uint8_t)(1u << lane), status = ack ? ack[0] & (uint8_t)~ACK_BY_ID : 0;
    bool bad = ack && ack[0] == ACK_BAD;
    if (!(o->out & bit)) return;
    o->out &= (uint8_t)~bit;
    if (o->done) return;
    if (ack && status <= 1) {
        memcpy(o->ack, ack, 2);
        o->done = true;
    } else if (ack && (status == 2 || status == 4)) {
        /* (held while another attempt may yet say that it is stored) */
        memcpy(o->ack, ack, 2);
        o->held = true;
        o->done = !o->out;
    } else {
        o->doubt = o->doubt || (ack ? !bad : maybe);
        if (!o->held) {
            o->ack[0] = ack ? ack[0] : ACK_NONE;
            o->ack[1] = ack ? ack[1] : 0;
        }
        o->done = !o->out || (home && !o->held);
        /* (tried again beside an attempt that may store it) */
        o->doubt = o->doubt || (o->done && o->out);
    }
}
