- A node looks at an owned stream's fence again before it answers an owner's append or catch-up. If
  a newer owner was promised meanwhile, the node is not counted among those that hold the batch; an
  append left with fewer nodes than it needs ends with its outcome unknown.
