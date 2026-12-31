- A cell node counts a tenant's appends under its token's prefixes in `/metrics`:
  `leader0_token_appends_total` and `leader0_token_append_bytes_total`, labelled with the
  prefixes (`token="acme/"`; the unscoped token is `token="*"`), never the token itself, which is
  a secret. Tokens with the same prefixes count together, and the series do not grow with the
  number of streams or sessions. Only acknowledged appends count: one refused, over its share or
  its rate or by the leader, is counted in its own refusal counter, not here.
