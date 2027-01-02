- `leader0-export-compactor` given the url of an export whose nodes keep a table a scope
  (`<url>/<scope>`) merges each scope's table; it said there was no table at the url.
  Only a table its node stamped as that scope's (metaData `leader0.scope`) is merged, so a copy of one under another name is never touched.
