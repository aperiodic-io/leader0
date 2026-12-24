- A reader that starts at a time, or at a stream's end, asks enough of the stream's nodes where that
  is, in every SDK and through the gateway: one node, back from being down and not repaired yet, or new
  to the stream, answered a start before events logged long before the time, and the reader read them
  too. No event was lost. With too few of the stream's nodes up, opening such a reader is an error.
