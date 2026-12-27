- `l0_tail_next` and `l0_follow_next` of the C client, and the C++ client's over them, return at their
  timeout though the node keeps sending frames that hold nothing new for the caller. Before, they
  read on for as long as such frames came.
