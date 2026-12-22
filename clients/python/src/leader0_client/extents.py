"""The trace codec's encoder, the one the gateway and every reader decode with, as a shared
library loaded with ctypes. An event goes as a zstd frame with its writer log's previous event
as its prefix.

The library is `LEADER0_CODEC` if set, else `libleader0_codec.so` (`.dylib`, `leader0_codec.dll`)
beside this file: the wheel for Linux x86_64 (glibc 2.34 or newer) carries it, and
clients/codec/build.sh builds it. Without it only an encoder (`Leader0.writer`,
`claim(..., encode=True)`) cannot be made."""

import ctypes
import os
import sys
import threading

_NAME = {"darwin": "libleader0_codec.dylib", "win32": "leader0_codec.dll"}.get(sys.platform, "libleader0_codec.so")
_lib: ctypes.CDLL | None = None
_loading = threading.Lock()


def _codec() -> ctypes.CDLL:
    global _lib
    # (once, under a lock: a thread could call the library while another set its signatures)
    with _loading:
        if _lib is not None:
            return _lib
        path = os.environ.get("LEADER0_CODEC") or os.path.join(os.path.dirname(os.path.abspath(__file__)), _NAME)
        lib = ctypes.CDLL(path)
        lib.leader0_encoder.argtypes, lib.leader0_encoder.restype = [ctypes.c_uint32, ctypes.c_size_t], ctypes.c_void_p
        lib.leader0_encoder_free.argtypes, lib.leader0_encoder_free.restype = [ctypes.c_void_p], None
        lib.leader0_encode.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_size_t]
        lib.leader0_encode.restype = ctypes.c_ssize_t
        lib.leader0_out.argtypes, lib.leader0_out.restype = [ctypes.c_void_p], ctypes.c_void_p
        lib.leader0_park.argtypes, lib.leader0_park.restype = [ctypes.c_void_p], None
        _lib = lib
    return _lib


class Encoder:
    """One writer log's encoder: its events are encoded in sequence order, and each one encoded
    must be stored before the next (the next names its bytes). Safe to share between threads:
    each call into the native encoder, and the copy of what it wrote, holds the encoder's lock
    (ctypes lets go of the GIL inside a call: two at once raced on its memory)."""

    def __init__(self, reset_events: int = 0, arena_bytes: int = 0) -> None:
        # (the library it holds, not the module's: at shutdown `__del__` may run after the
        # module's globals are gone)
        self._lib = _codec()
        self._c = self._lib.leader0_encoder(reset_events, arena_bytes)
        if not self._c:
            raise MemoryError("the codec could not make an encoder")
        self._lock = threading.Lock()

    def encode(self, seq: int, event: bytes) -> bytes:
        """The event at sequence `seq` as its log stores it."""
        event = bytes(event)
        with self._lock:
            n = self._lib.leader0_encode(self._c, seq, event, len(event))
            if n < 0:
                raise ValueError(f"an event of {len(event)} bytes the codec refuses")
            return ctypes.string_at(self._lib.leader0_out(self._c), n)

    def park(self) -> None:
        """Forgets the chain: the next event is a root."""
        with self._lock:
            self._lib.leader0_park(self._c)

    def __del__(self) -> None:
        lock = getattr(self, "_lock", None)
        if lock is None:
            return
        with lock:
            if self._c:
                self._lib.leader0_encoder_free(self._c)
                self._c = None
