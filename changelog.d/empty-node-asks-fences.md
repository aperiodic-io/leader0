- A node started on an empty data directory asks its peers which streams an owner has taken
  before it takes a plain writer's batch. Until one of a stream's other nodes has answered, it
  answers that stream's plain appends as outcome unknown (docs/runbooks/owned-streams.md). An
  owner's first claim of a stream asks each node for its promise twice, one more round trip.
