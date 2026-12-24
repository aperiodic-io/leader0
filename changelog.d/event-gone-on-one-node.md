- `ClientExt::event` (Rust agents' SDK), and one event read through the gateway, ask a stream's nodes
  in turn and answer with the event from any that gives it in time. It is gone once a node's
  retention took it and no node that answered holds it.
