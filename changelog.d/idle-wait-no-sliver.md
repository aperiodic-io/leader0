- Python SDK: `Mailbox.next` and `Requester.reply` start no look with less than their poll interval
  (50 ms) left before the wait's end. The last look got a timeout of a millisecond, and a door that
  took longer than that cost the client its kept connection, so the next request opened another.
