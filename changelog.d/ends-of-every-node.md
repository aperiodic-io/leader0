- A consumer whose position names many writer logs shortens it only by what every node of the stream
  says, through the gateway as well: the frames door merges the nodes' answers to `Control::Ends`
  into one (`ControlResp::EndsOf`), and the position is kept as it is while a node gives none.
  The Go SDK shortens no position on a stream with a node whose address it was not given, and reads
  nothing past 4,096 writer logs: give it every node's.
