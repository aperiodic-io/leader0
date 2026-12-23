- A read through the gateway's frames door says there is nothing more only once enough of the
  stream's nodes say so, as an SDK that reads the nodes themselves counts them. The gateway asks
  the stream's other nodes when the first has nothing, and gives the tenant what any of them has.
  If too few of them answer, the read is an error, and the reader tries again.
