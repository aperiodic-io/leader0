//! The files of the export's tables: Parquet, written for the shapes those tables have (strings,
//! bytes, integers, doubles and booleans, groups of them, and lists and maps of strings; one row
//! group a file) and for every engine that reads the format.
#![forbid(unsafe_code)]

pub mod bloom;
pub mod rle;
pub mod schema;
pub mod thrift;
pub mod writer;
