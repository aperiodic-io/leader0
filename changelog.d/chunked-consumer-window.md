- The Rust SDK's chunked consumer skips an event whose dedup id it delivered within the dedup
  window, as its other consumers do. A consumer of parts gets an abort in place of a second
  copy's last part.
