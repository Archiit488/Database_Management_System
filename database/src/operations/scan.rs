use anyhow::{Result, Context};
use crate::operations::{RowIterator, DbRow, DatabaseValue};
use crate::storage::buffer_pool::BufferPoolManager;
use db_config::table::ColumnSpec;
use common::DataType;
use std::collections::VecDeque;

pub struct ScanOperator<'a> {
    bpm: &'a mut BufferPoolManager,
    column_specs: Vec<ColumnSpec>,
    
    // Physical Metadata
    start_block: usize,
    total_blocks: usize,
    
    // State trackers
    current_block_offset: usize,
    row_buffer: VecDeque<DbRow>, // Our local cache of parsed rows
}

impl<'a> ScanOperator<'a> {
    pub fn new(
        start_block: usize,
        total_blocks: usize,
        column_specs: Vec<ColumnSpec>, 
        bpm: &'a mut BufferPoolManager,
    ) -> Self {
        Self {
            bpm,
            column_specs,
            start_block,
            total_blocks,
            current_block_offset: 0,
            row_buffer: VecDeque::new(),
        }
    }

    fn load_next_block(&mut self) -> Result<bool> {
        if self.current_block_offset >= self.total_blocks {
            return Ok(false); 
        }

        let page_id = self.start_block + self.current_block_offset;
        
        // Scope the frame access so the borrow ends before we unpin
        {
            let frame = self.bpm.fetch_page(page_id)?; 
            let mut cursor = 0;
            
            // Extract footer to see how many rows are in this block
            let footer_start = frame.data.len() - 2;
            let num_rows = u16::from_le_bytes([
                frame.data[footer_start], 
                frame.data[footer_start + 1]
            ]);

            // Parse all rows in the block into our buffer
            for _ in 0..num_rows {
                let mut values = Vec::with_capacity(self.column_specs.len());

                for col in &self.column_specs {
                    match col.data_type {
                        DataType::Int32 => {
                            let bytes: [u8; 4] = frame.data[cursor..cursor + 4].try_into()?;
                            values.push(DatabaseValue::I32(i32::from_le_bytes(bytes)));
                            cursor += 4;
                        }
                        DataType::Int64 => {
                            let bytes: [u8; 8] = frame.data[cursor..cursor + 8].try_into()?;
                            values.push(DatabaseValue::I64(i64::from_le_bytes(bytes)));
                            cursor += 8;
                        }
                        DataType::Float32 => {
                            let bytes: [u8; 4] = frame.data[cursor..cursor + 4].try_into()?;
                            values.push(DatabaseValue::F32(f32::from_le_bytes(bytes)));
                            cursor += 4;
                        }
                        DataType::Float64 => {
                            let bytes: [u8; 8] = frame.data[cursor..cursor + 8].try_into()?;
                            values.push(DatabaseValue::F64(f64::from_le_bytes(bytes)));
                            cursor += 8;
                        }
                        DataType::String => {
                            let mut string_bytes = Vec::new();
                            loop {
                                let byte = frame.data[cursor];
                                cursor += 1;
                                if byte == 0 { break; }
                                string_bytes.push(byte);
                            }
                            values.push(DatabaseValue::String(String::from_utf8(string_bytes)?));
                        }
                    }
                }
                self.row_buffer.push_back(DbRow { values });
            }
        } // Frame reference dropped here

        // Now we can safely unpin because we've copied all data into self.row_buffer
        self.bpm.unpin_page(page_id, false)?;
        self.current_block_offset += 1;
        
        Ok(true)
    }
}

impl<'a> RowIterator for ScanOperator<'a> {
    fn next(&mut self) -> Result<Option<DbRow>> {
        // If our local cache is empty, load the next block from disk
        if self.row_buffer.is_empty() {
            if !self.load_next_block()? {
                return Ok(None); 
            }
        }

        // Pop the front row from our pre-parsed buffer
        Ok(self.row_buffer.pop_front())
    }
}