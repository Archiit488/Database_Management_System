use anyhow::Result;
pub mod filter;
pub mod project;    // Add this if you have project.rs
pub mod scan;       // This makes scan.rs accessible
pub mod disk_comms; // This makes disk_comms.rs accessible
// Define the data types supported by the disk (Page 6/10 of PDF)
#[derive(Debug, Clone, PartialEq, PartialOrd)]
pub enum DatabaseValue {
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    String(String),
}

// This is your generic Row structure
#[derive(Debug, Clone)]
pub struct DbRow {
    pub values: Vec<DatabaseValue>,
}

pub trait RowIterator {
    // Every operator will now return this generic DbRow
    fn next(&mut self) -> Result<Option<DbRow>>;
}
