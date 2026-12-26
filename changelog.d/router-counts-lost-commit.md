- The trace router counts a delivered batch whose commit's answer is lost, in `leader0_router_spans_total` and in
  what a gateway's `Delivered` hook is told. Before, if the commit had landed, the batch was in neither.
