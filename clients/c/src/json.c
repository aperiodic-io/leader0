/* JSON (RFC 8259) for the nodes' control answers: a parse into a tree whose every allocation is
 * on one list, freed at once. At most 64 deep; a number is kept as its text (u64s are read
 * from it exactly). */
#include "internal.h"

#include <stdlib.h>
#include <string.h>

#define MAX_DEPTH 64

typedef struct arena {
    void **p;
    size_t n, cap;
} arena;

static void *amalloc(arena *a, size_t n) {
    if (a->n == a->cap) {
        size_t cap = a->cap ? 2 * a->cap : 32;
        void **v = realloc(a->p, cap * sizeof *v);
        if (!v) return NULL;
        a->p = v;
        a->cap = cap;
    }
    void *m = malloc(n ? n : 1);
    if (m) a->p[a->n++] = m;
    return m;
}

typedef struct parser {
    const char *s;
    size_t n, i;
    arena *a;
} parser;

static void ws(parser *p) {
    while (p->i < p->n && (p->s[p->i] == ' ' || p->s[p->i] == '\t' || p->s[p->i] == '\n' || p->s[p->i] == '\r'))
        p->i++;
}

static bool lit(parser *p, const char *w) {
    size_t n = strlen(w);
    if (p->n - p->i < n || memcmp(p->s + p->i, w, n) != 0) return false;
    p->i += n;
    return true;
}

static int hexv(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

static bool hex4(parser *p, uint32_t *v) {
    if (p->n - p->i < 4) return false;
    *v = 0;
    for (int k = 0; k < 4; k++) {
        int h = hexv(p->s[p->i++]);
        if (h < 0) return false;
        *v = *v << 4 | (uint32_t)h;
    }
    return true;
}

/* a string's body after its quote, unescaped into the arena */
static bool string(parser *p, const char **out, size_t *len) {
    size_t start = p->i, cap = 0;
    /* its length unescaped is at most its length escaped */
    while (p->i < p->n && p->s[p->i] != '"') {
        if (p->s[p->i] == '\\') p->i++;
        p->i++;
    }
    if (p->i >= p->n) return false;
    cap = p->i - start;
    p->i = start;
    char *o = amalloc(p->a, cap + 1);
    if (!o) return false;
    size_t k = 0;
    for (;;) {
        if (p->i >= p->n) return false;
        unsigned char c = (unsigned char)p->s[p->i++];
        if (c == '"') break;
        if (c < 0x20) return false;
        if (c != '\\') {
            o[k++] = (char)c;
            continue;
        }
        if (p->i >= p->n) return false;
        char e = p->s[p->i++];
        uint32_t u;
        switch (e) {
        case '"': o[k++] = '"'; break;
        case '\\': o[k++] = '\\'; break;
        case '/': o[k++] = '/'; break;
        case 'b': o[k++] = '\b'; break;
        case 'f': o[k++] = '\f'; break;
        case 'n': o[k++] = '\n'; break;
        case 'r': o[k++] = '\r'; break;
        case 't': o[k++] = '\t'; break;
        case 'u':
            if (!hex4(p, &u)) return false;
            if (u >= 0xD800 && u < 0xDC00) { /* a surrogate pair */
                uint32_t lo;
                if (!lit(p, "\\u") || !hex4(p, &lo) || lo < 0xDC00 || lo >= 0xE000) return false;
                u = 0x10000 + ((u - 0xD800) << 10) + (lo - 0xDC00);
            } else if (u >= 0xDC00 && u < 0xE000) {
                return false;
            }
            /* (6 or 12 escaped bytes make at most 3 or 4: within cap) */
            if (u < 0x80) {
                o[k++] = (char)u;
            } else if (u < 0x800) {
                o[k++] = (char)(0xC0 | u >> 6);
                o[k++] = (char)(0x80 | (u & 0x3F));
            } else if (u < 0x10000) {
                o[k++] = (char)(0xE0 | u >> 12);
                o[k++] = (char)(0x80 | (u >> 6 & 0x3F));
                o[k++] = (char)(0x80 | (u & 0x3F));
            } else {
                o[k++] = (char)(0xF0 | u >> 18);
                o[k++] = (char)(0x80 | (u >> 12 & 0x3F));
                o[k++] = (char)(0x80 | (u >> 6 & 0x3F));
                o[k++] = (char)(0x80 | (u & 0x3F));
            }
            break;
        default: return false;
        }
    }
    o[k] = 0;
    *out = o;
    *len = k;
    return true;
}

static bool digits(parser *p) {
    size_t s = p->i;
    while (p->i < p->n && p->s[p->i] >= '0' && p->s[p->i] <= '9') p->i++;
    return p->i > s;
}

static bool number(parser *p, jval *v) {
    size_t s = p->i;
    if (p->i < p->n && p->s[p->i] == '-') p->i++;
    if (p->i < p->n && p->s[p->i] == '0') {
        p->i++;
    } else if (!digits(p)) {
        return false;
    }
    if (p->i < p->n && p->s[p->i] == '.') {
        p->i++;
        if (!digits(p)) return false;
    }
    if (p->i < p->n && (p->s[p->i] == 'e' || p->s[p->i] == 'E')) {
        p->i++;
        if (p->i < p->n && (p->s[p->i] == '+' || p->s[p->i] == '-')) p->i++;
        if (!digits(p)) return false;
    }
    char *t = amalloc(p->a, p->i - s + 1);
    if (!t) return false;
    memcpy(t, p->s + s, p->i - s);
    t[p->i - s] = 0;
    v->t = J_NUM;
    v->s = t;
    v->len = p->i - s;
    return true;
}

static bool value(parser *p, jval *v, int depth);

/* an array's or an object's members, into the arena once they are all read */
static bool members(parser *p, jval *v, bool obj, int depth) {
    size_t n = 0, cap = 0;
    jval *kids = NULL;
    const char **keys = NULL;
    bool ok = false;
    ws(p);
    if (p->i < p->n && p->s[p->i] == (obj ? '}' : ']')) {
        p->i++;
        ok = true;
        goto done;
    }
    for (;;) {
        if (n == cap) {
            cap = cap ? 2 * cap : 4;
            jval *k = realloc(kids, cap * sizeof *k);
            if (!k) goto done;
            kids = k;
            if (obj) {
                const char **ks = realloc(keys, cap * sizeof *ks);
                if (!ks) goto done;
                keys = ks;
            }
        }
        ws(p);
        if (obj) {
            size_t kl;
            if (!lit(p, "\"") || !string(p, &keys[n], &kl)) goto done;
            ws(p);
            if (!lit(p, ":")) goto done;
        }
        if (!value(p, &kids[n], depth + 1)) goto done;
        n++;
        ws(p);
        if (lit(p, ",")) continue;
        if (lit(p, obj ? "}" : "]")) break;
        goto done;
    }
    ok = true;
done:
    if (ok) {
        v->n = n;
        v->kids = amalloc(p->a, n * sizeof *kids);
        if (!v->kids) ok = false;
        else if (n) memcpy(v->kids, kids, n * sizeof *kids);
        if (ok && obj) {
            v->keys = amalloc(p->a, n * sizeof *keys);
            if (!v->keys) ok = false;
            else if (n) memcpy(v->keys, keys, n * sizeof *keys);
        }
    }
    free(kids);
    free(keys);
    return ok;
}

static bool value(parser *p, jval *v, int depth) {
    memset(v, 0, sizeof *v);
    if (depth > MAX_DEPTH) return false;
    ws(p);
    if (p->i >= p->n) return false;
    switch (p->s[p->i]) {
    case '{': p->i++; v->t = J_OBJ; return members(p, v, true, depth);
    case '[': p->i++; v->t = J_ARR; return members(p, v, false, depth);
    case '"': p->i++; v->t = J_STR; return string(p, &v->s, &v->len);
    case 't': v->t = J_BOOL; v->b = true; return lit(p, "true");
    case 'f': v->t = J_BOOL; return lit(p, "false");
    case 'n': v->t = J_NULL; return lit(p, "null");
    default: return number(p, v);
    }
}

bool json_parse(const char *text, size_t n, jdoc *out) {
    arena *a = calloc(1, sizeof *a);
    memset(out, 0, sizeof *out);
    if (!a) return false;
    parser p = {text, n, 0, a};
    out->arena = a;
    if (!text || !value(&p, &out->root, 0)) goto fail;
    ws(&p);
    if (p.i != n) goto fail;
    return true;
fail:
    json_free(out);
    return false;
}

void json_free(jdoc *d) {
    arena *a = d->arena;
    if (a) {
        for (size_t i = 0; i < a->n; i++) free(a->p[i]);
        free(a->p);
        free(a);
    }
    memset(d, 0, sizeof *d);
}

const jval *json_get(const jval *obj, const char *key) {
    if (!obj || obj->t != J_OBJ) return NULL;
    for (size_t i = 0; i < obj->n; i++)
        if (strcmp(obj->keys[i], key) == 0) return &obj->kids[i];
    return NULL;
}

bool json_u64(const jval *v, uint64_t *out) {
    if (!v || v->t != J_NUM || v->len == 0 || v->len > 20) return false;
    if (v->len > 1 && v->s[0] == '0') return false;
    uint64_t x = 0;
    for (size_t i = 0; i < v->len; i++) {
        char c = v->s[i];
        if (c < '0' || c > '9') return false;
        unsigned d = (unsigned)(c - '0');
        if (x > (UINT64_MAX - d) / 10) return false;
        x = x * 10 + d;
    }
    *out = x;
    return true;
}

const char *json_str(const jval *v) { return v && v->t == J_STR ? v->s : NULL; }

bool json_bytes(const jval *v, uint8_t **out, size_t *len) {
    *out = NULL;
    *len = 0;
    if (!v || v->t != J_ARR) return false;
    uint8_t *b = malloc(v->n ? v->n : 1);
    if (!b) return false;
    for (size_t i = 0; i < v->n; i++) {
        uint64_t x;
        if (!json_u64(&v->kids[i], &x) || x > 255) {
            free(b);
            return false;
        }
        b[i] = (uint8_t)x;
    }
    *out = b;
    *len = v->n;
    return true;
}
