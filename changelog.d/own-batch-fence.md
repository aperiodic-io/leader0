- An owned stream's node looks at the stream's fence again once an owner's batch is stored, and does
  not count for the append if a newer claim was promised meanwhile: the append's outcome is unknown
  to its client, which claims again.
