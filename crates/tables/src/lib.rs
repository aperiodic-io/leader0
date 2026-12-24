//! The files of the export's tables, written and read: Iceberg's manifests, which are Avro (`avro`),
//! and Parquet, for the shapes those tables have (strings, bytes, integers, doubles and booleans,
//! groups of them, and lists and maps of strings; one row group a file) and for every engine that
//! reads the format.
#![forbid(unsafe_code)]

pub mod avro;
mod bloom;
pub mod reader;
mod rle;
pub mod schema;
mod thrift;
pub mod writer;
