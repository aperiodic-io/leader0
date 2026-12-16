// LD_PRELOAD shim of scripts/mutants.sh: fsync and its kin return at once. A mutant's tests run
// on a disk whose flushes dominate them (leader0-node's suite: 265 s, 139 s with this), and
// nothing there can tell: a test kills a process, never the machine, and the page cache outlives
// a process. A mutant that drops an fsync is one only a power cut catches either way.
#define _GNU_SOURCE
#include <fcntl.h>
#include <sys/mman.h>
int fsync(int fd) { (void)fd; return 0; }
int fdatasync(int fd) { (void)fd; return 0; }
int syncfs(int fd) { (void)fd; return 0; }
int msync(void *a, size_t n, int f) { (void)a; (void)n; (void)f; return 0; }
int sync_file_range(int fd, off64_t o, off64_t n, unsigned f) { (void)fd; (void)o; (void)n; (void)f; return 0; }
