//! The export's tests that run a node (`LocalNode`), moved here from leader0-export, which a node
//! is built on (each module's were its `export` module's of the same name). Each is
//! `cfg(test)` again, for `scripts/formal-gate.py`, which reads a test module by its parent alone.

#[cfg(test)]
mod model_compactor;
#[cfg(test)]
mod model_export;
#[cfg(test)]
mod model_iceberg;
#[cfg(test)]
mod model_iceberg_review;
#[cfg(test)]
mod model_ids;
#[cfg(test)]
mod props_bounds;
#[cfg(test)]
mod props_ext;
