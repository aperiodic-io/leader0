- The Go client exports `NotSent` (`errors.As`): the error of a request that no node could be dialled
  for, so nothing was applied and it may be sent again. A request that a node took is never one,
  though every attempt after it reached none.
