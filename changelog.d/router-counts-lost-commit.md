- The trace router counts a delivered batch whose commit's answer is lost, in `leader0_router_spans_total` and in
  what a gateway's `Delivered` hook is told. Before, if the commit had landed, the batch was in neither. It still
  is in neither if the gateway stops, loses the lease or is refused the commit 150 times (some five
  minutes) before a node says that it landed. Nodes that are down do not count as a refusal.
