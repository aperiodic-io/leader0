- A Go consumer's position says what it went on past where retention had cut a log, and a consumer
  that starts there delivers those events from any other copy of them. A caller that keeps the
  `Cursor` itself keeps `Consumer.Missed` beside it (`SetMissed`); `Client.Rewind` keeps what was
  missed before where the group is taken back to.
