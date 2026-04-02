use anyhow::{Result, Context};
use crate::operations::{RowIterator, DbRow, DatabaseValue, disk_comms::DiskChannel};
use db_config::table::ColumnSpec;
use common::DataType;

pub struct ScanOperator {
    disk: DiskChannel,
    column_specs: Vec<ColumnSpec>,
    
    // Physical Metadata fetched from Disk
    start_block: u64,
    total_blocks: u64,
    block_size: usize,
    
    // State trackers
    current_block_offset: u64,
    current_block_data: Vec<u8>,
    rows_remaining_in_block: u16,
    cursor: usize,
}

impl ScanOperator {
    pub fn new(
        file_id: &str, 
        column_specs: Vec<ColumnSpec>, 
        mut disk: DiskChannel, 
        block_size: usize
    ) -> Result<Self> {
        // 1. Get the starting physical block ID
        disk.send_command(&format!("get file start-block {}", file_id))?;
        let start_block: u64 = disk.read_line_response()?.parse()?;

        // 2. Get the total span of the file
        disk.send_command(&format!("get file num-blocks {}", file_id))?;
        let total_blocks: u64 = disk.read_line_response()?.parse()?;

        Ok(Self {
            disk,
            column_specs,
            start_block,
            total_blocks,
            block_size,
            current_block_offset: 0,
            current_block_data: Vec::new(),
            rows_remaining_in_block: 0,
            cursor: 0,
        })
    }

fn load_next_block(&mut self) -> Result<bool> {
        if self.current_block_offset >= self.total_blocks {
            return Ok(false); 
        }

        let block_id = self.start_block + self.current_block_offset;
        self.disk.send_command(&format!("get block {} 1", block_id))?;
        
        // 1. Fetch and immediately store
        self.current_block_data = self.disk.read_raw_bytes(self.block_size)?;
        
        // 2. Extract footer from the stored data
        let footer_start = self.block_size - 2;
        let count_bytes: [u8; 2] = [
            self.current_block_data[footer_start], 
            self.current_block_data[footer_start + 1]
        ];

        self.rows_remaining_in_block = u16::from_le_bytes(count_bytes);
        
        // 3. Reset state
        self.cursor = 0;
        self.current_block_offset += 1;
        
        Ok(true)
    }
}

impl RowIterator for ScanOperator {
fn next(&mut self) -> Result<Option<DbRow>> {
        if self.rows_remaining_in_block == 0 {
            if !self.load_next_block()? {
                return Ok(None); 
            }
        }

        let mut values = Vec::new();

        // Use the existing loop over column_specs
        for col in &self.column_specs {
            match col.data_type {
                DataType::Int32  => {
                    let bytes : [u8; 4]= self.current_block_data[self.cursor..self.cursor + 4]
                        .try_into()
                        .unwrap();
                    values.push(DatabaseValue::I32(i32::from_le_bytes(bytes)));
                    self.cursor += 4;
                }
                DataType::Int64  => {
                    let bytes : [u8; 8]= self.current_block_data[self.cursor..self.cursor + 8]
                        .try_into()
                        .unwrap();
                    values.push(DatabaseValue::I64(i64::from_le_bytes(bytes)));
                    self.cursor += 8;
                }
                DataType::Float32  => {
                    let bytes : [u8; 4]= self.current_block_data[self.cursor..self.cursor + 4]
                        .try_into()
                        .unwrap();
                    values.push(DatabaseValue::F32(f32::from_le_bytes(bytes)));
                    self.cursor += 4;
                }
                DataType::Float64  => {
                    let bytes : [u8; 8]= self.current_block_data[self.cursor..self.cursor + 8]
                        .try_into()
                        .unwrap();
                    values.push(DatabaseValue::F64(f64::from_le_bytes(bytes)));
                    self.cursor += 8;
                }
                DataType::String => {
                    let mut string_bytes = Vec::new();
                    // Read until we hit 0x00
                    loop {
                        let byte = self.current_block_data[self.cursor];
                        self.cursor += 1; // Always move cursor
                        if byte == 0 {
                            break;
                        }
                        string_bytes.push(byte);
                    }
                    let s = String::from_utf8(string_bytes)
                        .context("Invalid UTF-8 in block")?;
                    values.push(DatabaseValue::String(s));
                }
            }
        }

        self.rows_remaining_in_block -= 1;
        Ok(Some(DbRow { values }))
    }
}