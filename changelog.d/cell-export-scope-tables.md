- An edition's node may keep a table a scope in the cell's export (`edition::Local::tables`): each
  stream in the table of the scope its edition names (`<url>/<scope>`), the rest at `<url>/_`, and a
  scope's table emptied once the edition says it was deleted (`edition::State::deleted`). A node that
  comes to lead passes each scope's table, so what was deleted goes from it though no log goes there
  now. The layout is the edition's from a cell's first export: turned on over a cell that exported to
  `<url>` already, it starts new tables beside the old one and exports all again. Core's own edition
  keeps the one table at `<url>`, as before.
