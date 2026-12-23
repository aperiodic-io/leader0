- A node that takes a new list of nodes settles under it only once every write it let in under an
  earlier list is stored, and handed off if its stream is no longer the node's. It takes no more
  such writes while it does the last of this, so it settles however many keep coming.
