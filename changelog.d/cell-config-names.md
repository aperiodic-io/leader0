- A `node-N.json` written by an `init` of an earlier build (0.9's, or main's before the cell's own
  config) is refused until it is written again: it holds every setting of the releases before,
  which a cell refuses by name. Run `leader0-node init` again, or take those settings out.
- A field that a section of a node's config does not know is named with its section
  (`tls: unknown field `cas``), a class of streams that is not an object with its class, and the
  releases before's `archive`, `packs` and a class's `pack` say what took their place.
