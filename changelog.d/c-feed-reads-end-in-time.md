- `l0_tail_next` and `l0_follow_next` of the C client, and the C++ client's over them, return at their
  timeout though the node keeps sending frames that hold nothing new for the caller; before, they
  read on for as long as such frames came. What had come by the timeout is still read.
  A feed reads its nodes in turn: one that sends without end no longer keeps the others' events back.
- The C++ client's `Tail::next` and `Follow::next` free the memory of a push that held no event for
  the caller when they then time out or fail; it leaked.
