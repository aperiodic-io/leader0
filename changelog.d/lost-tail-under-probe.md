- A node whose disk lost records it had synced exits with status 70 also when the leader that
  heard it had lost touch with it while it was down: that leader filled it again from where its
  log ended, and it ran on.
