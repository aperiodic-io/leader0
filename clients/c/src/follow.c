/* Whom to ask which leader the nodes follow, and where a home's appends go by what they say: rules 2
 * to 4 of R21 (clients/ARCHITECTURE.md), the Follow model (crates/models/src/follow.rs), and what
 * crates/wire/src/client/follow.rs does. No clock and no connection of its own: times are ms on any
 * one clock. Every SDK has it, held to the runs of clients/conformance/follow.json. client.c asks
 * and moves (l0_producer). */
#include "internal.h"

void asking_init(asking *a, size_t home) {
    *a = (asking){.home = home, .other = home, .asked = INT64_MIN, .its = {SAYS_NOTHING, 0}, .named = {NOBODY, 0}};
}

/* the node after `last` in turn, of n, `but` passed over */
size_t next_of(size_t last, size_t but, size_t n) {
    size_t to = (last + 1) % n;
    return to == but ? (to + 1) % n : to;
}

/* The home is asked at `now`, and one other of the n nodes, the next in turn: which. */
size_t asking_ask(asking *a, int64_t now, size_t n) {
    a->asked = now;
    a->answered = false;
    return a->other = next_of(a->other, a->home, n);
}

/* Node i's answer, come at `now`, to what it was asked at `asked`. */
void asking_said(asking *a, size_t i, int64_t asked, int64_t now, follow_said s) {
    if (i == a->home) {
        a->answered = a->answered || (a->asked == asked && now <= asked + ANSWERS_MS);
        a->its = s;
        a->its_at = now;
    } else if (s.leader >= 0) {
        a->named = s;
        a->named_at = now;
    }
}

/* An append that waited since `since` was stored at `now`, by the home or by another node. */
void stores_stored(follow_stores *s, bool by_home, int64_t since, int64_t now) {
    if (by_home) {
        s->homed = true, s->away = false, s->home = now;
        return;
    }
    if (!s->away || since < s->away_since) s->away_since = since;
    s->away = true, s->took = now;
}

/* Since when the appends waited, the oldest that waits since `oldest`. */
int64_t stores_from(const follow_stores *s, int64_t oldest) {
    if (s->away && s->away_since < oldest) oldest = s->away_since;
    return s->homed && s->home > oldest ? s->home : oldest;
}

/* An append begins at `now`, and none waits: those another node took are forgotten once none was
 * taken in the LATE_MS before (kept, the first append after a pause was late at once). */
void stores_begins(follow_stores *s, int64_t now) {
    if (s->away && s->took + LATE_MS <= now) stores_moved(s);
}

/* The home moves: those another node took are forgotten. */
void stores_moved(follow_stores *s) { s->away = false; }

/* Whether one was stored, by the home or another node. */
bool stores_ever(const follow_stores *s) { return s->homed || s->away; }

/* The leader that the appends whose home this is since `since` go to at `now`, or NOBODY if they
 * stay. What was said before that is forgotten. */
int64_t asking_to(const asking *a, int64_t now, int64_t since) {
    if (a->named.leader < 0 || a->named_at < since || (size_t)a->named.leader == a->home) return NOBODY;
    bool silent = a->asked >= since && !a->answered && now >= a->asked + ANSWERS_MS;
    bool worse = a->its.leader != SAYS_NOTHING && a->its_at >= since &&
                 (a->its.leader == NOBODY || a->its.term < a->named.term);
    return silent || worse ? a->named.leader : NOBODY;
}
