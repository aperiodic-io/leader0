- The Rust, Go, Python and TypeScript SDKs agree on when a producer's home stays (R21, rule 6): a
  home that stored one of its own appends since it became the home stays when an answer that names
  a leader lists another node first, and any other gives way to the node listed first. A home that
  fails is still left. Before, Go kept a home whose appends another node had stored until a pause,
  and Rust moved a guessed home that stored its own. A home begun again (Python, TypeScript) forgets
  what another node took for the one before, and Python counts it as a new home, so a late ack of
  the home left is not the new one's.
