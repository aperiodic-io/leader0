- `ClientExt::event` (Rust agents' SDK), and one event read through the gateway, answer from any node
  that holds the event. It is gone once a node's retention took it and no node that answers holds it;
  before, the first node to say so was believed, though each trims by its own clock and size.
