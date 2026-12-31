- The Rust SDK's `Error::reclaim()` is true only for an owner's `reclaim` answer, not for a
  request that reached no node; `Error::not_sent()` tells the latter. The two classes overlapped
  (gap G6), so a caller could not tell "claim again" from "sent nothing, may send again".
  A caller that claims again when the claim's node is down as well now asks for both.
- An owner's append of the Rust SDK that no node could be dialled for is `not_sent`, and the owner
  goes on. It was told as outcome unknown, and the owner took no other append.
