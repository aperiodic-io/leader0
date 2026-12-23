- A sealed segment's index file that goes bad under a running node, with no error from the disk,
  is an error of the reads that take the damaged part. They no longer read as if the node held no
  such record, or as another record. A restart rebuilds the file from its segment. The file's
  format is the same; the node keeps 4 bytes of RAM for each 4 KiB of index.
