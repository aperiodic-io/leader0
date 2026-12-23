- A list of streams (`streams`, in every SDK and `leader0-node streams`) asks every node that may
  hold one while the operator changes the list of nodes too. It could leave out a stream that had
  not reached its new nodes yet; no stream was lost, and it was listed again once the nodes had
  settled. The node that is asked now also asks the nodes an earlier list names, until every node
  has settled, and refuses the list if too many of them do not answer. While a list settles, a
  stream may still be missing if two nodes are silent, one of them taken out (that one alone, for
  a class of one copy): let a node taken out settle before you switch it off
  ([docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), Listing streams). A node of the release before
  does not say which lists it goes by, and counts as one that does not answer.
