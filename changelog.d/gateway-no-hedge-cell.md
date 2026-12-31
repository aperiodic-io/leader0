- The gateway's frames door no longer hedges an append where the nodes name a leader (a cell):
  the hedged copy was forwarded to the leader and logged again, doubling what a slow leader
  stored. An append is sent once while the node answers, and moves off a silent one as the
  Follow model has it. Where no node names a leader (a mesh), a round hedges as before.
