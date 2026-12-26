- The Rust producer no longer asks where its stream is with every batch while the stream's first node
  is down: when another node takes a batch in its place it asks again at most every 10 s.
