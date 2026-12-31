- A delete is answered once no node of the cell shows the stream: once every member applied it, as
  the leader says, or once a member that did not could no longer be read. Before, a read sent right
  after the answer to a node a moment behind could still show the deleted events. A delete takes a
  heartbeat or two longer; a member whose disk is full, and so can be read by nobody, holds it up no
  longer than its lease. The nodes' peer protocol is 40: a node links only to nodes of the same.
