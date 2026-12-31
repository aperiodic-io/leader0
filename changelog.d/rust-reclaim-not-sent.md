- The Rust SDK's `Error::reclaim()` is true only for an owner's `reclaim` answer, not for a
  request that reached no node; `Error::not_sent()` tells the latter. The two classes overlapped
  (gap G6), so a caller could not tell "claim again" from "sent nothing, may send again".
