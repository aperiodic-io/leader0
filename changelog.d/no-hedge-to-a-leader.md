- The Rust SDK's producer no longer hedges an append to another node where the nodes name a
  leader (a cell): the twin reached the same leader through its follower and was logged twice, so a
  slow leader got twice the load and slowed further (16 single-record producers: 8k msg/s on CI
  against 159k before the cell). An append still moves off a leader that fails or goes silent.
