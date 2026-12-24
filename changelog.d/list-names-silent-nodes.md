- A list of streams names the nodes that did not answer (`silent` in the nodes' answer and the HTTP
  door's; `leader0-node streams` prints them on stderr). A stream written with one copy is missing
  from a list while its node is down, and the list said nothing. The Rust SDK's `streams_page` gives
  them as a third value.
