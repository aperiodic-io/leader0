- The Go, Python, TypeScript, C and C++ clients move their unanswered appends off a node that stops
  answering to the leader another node names (`follows`), as the Rust client does: the same bytes,
  in their order, without waiting for the request timeout. With nodes that name no leader they do
  as before.
