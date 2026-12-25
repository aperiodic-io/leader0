- A reader that starts at a time, or at a stream's end, asks enough of the stream's nodes where that
  is, in every SDK and through the gateway: one node, back from being down and not repaired yet, or new
  to the stream, answered a start before events logged long before the time, and the reader read them
  too. A node says which writer logs it cannot answer for, its retention having taken what was there
  (peer protocol 16), so a reader does not skip what another node still holds. With too few of the
  stream's nodes up, opening such a reader is an error; so are, through the gateway, a tenant's commit
  over the SDKs' protocol and the rebuild of a consumer's dedup window.
