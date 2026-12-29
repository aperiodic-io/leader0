- A batch sent again while the leader has it in its log and has not applied it (a client's resend
  after a timeout, a hedge through another node) is logged once: the copy goes in as an alias of a few
  bytes and is told what the first is. `leader0_appends_logged_as_alias_total` counts them.
