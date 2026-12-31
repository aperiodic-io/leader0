- The Go client no longer takes an append's outcome for unknown because a node could not be dialled:
  nothing was sent to it. A batch that is refused after such attempts alone, those before its append
  deadline too, is `ErrRefused`, not `ErrOutcomeUnknown`.
