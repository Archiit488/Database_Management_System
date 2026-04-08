use anyhow::{Result, Context, anyhow};
use crate::operations::{RowIterator, DbRow, DatabaseValue};
use crate::storage::buffer_pool::BufferPoolManager;
use std::collections::BinaryHeap;
use std::cmp::Ordering;
use common::DataType;

/// Internal spec mapping column index to direction
#[derive(Clone)]
pub struct InternalSortSpec {
    pub column_idx: usize,
    pub ascending: bool,
}

/// Helper to compare two rows based on multiple specifications
fn compare_rows(a: &DbRow, b: &DbRow, specs: &[InternalSortSpec]) -> Ordering {
    for spec in specs {
        let val_a = &a.values[spec.column_idx];
        let val_b = &b.values[spec.column_idx];

        // DatabaseValue must implement PartialOrd
        let ord = val_a.partial_cmp(val_b).unwrap_or(Ordering::Equal);

        if ord != Ordering::Equal {
            return if spec.ascending { ord } else { ord.reverse() };
        }
    }
    Ordering::Equal
}

/// Element stored in the Min-Heap during the merge phase
struct MergeElement<'a> {
    row: DbRow,
    run_index: usize,
    specs: &'a [InternalSortSpec],
}

impl PartialEq for MergeElement<'_> {
    fn eq(&self, other: &Self) -> bool {
        compare_rows(&self.row, &other.row, self.specs) == Ordering::Equal
    }
}
impl Eq for MergeElement<'_> {}

impl Ord for MergeElement<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse for Min-Heap: we want the "smallest" row at the top
        compare_rows(&self.row, &other.row, self.specs).reverse()
    }
}

impl PartialOrd for MergeElement<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub struct ExternalSortOperator<'a> {
    input: Box<dyn RowIterator + 'a>,
    bpm: &'a mut BufferPoolManager,
    
    // Config
    sort_specs: Vec<InternalSortSpec>,
    max_frames: usize,
    page_size: usize,

    // State
    runs: Vec<Vec<usize>>, // Each inner Vec is a list of Page IDs for that run
    merge_heap: BinaryHeap<MergeElement<'a>>,
    
    // Cursors for Phase 2
    run_page_indices: Vec<usize>, 
    run_row_cursors: Vec<usize>,
    active_pages: Vec<usize>,

    has_processed: bool,
    column_types: Option<Vec<DataType>>,
}

impl<'a> ExternalSortOperator<'a> {
    pub fn new(
        input: Box<dyn RowIterator + 'a>,
        bpm: &'a mut BufferPoolManager,
        sort_specs: Vec<InternalSortSpec>,
        max_frames: usize,
        page_size: usize,
    ) -> Self {
        Self {
            input,
            bpm,
            sort_specs,
            max_frames,
            page_size,
            runs: Vec::new(),
            merge_heap: BinaryHeap::new(),
            run_page_indices: Vec::new(),
            run_row_cursors: Vec::new(),
            active_pages: Vec::new(),
            has_processed: false,
            column_types: None,
        }
    }
    fn map_value_to_type(val: &DatabaseValue) -> DataType {
    match val {
        DatabaseValue::I32(_) => DataType::Int32,
        DatabaseValue::I64(_) => DataType::Int64,
        DatabaseValue::F32(_) => DataType::Float32,
        DatabaseValue::F64(_) => DataType::Float64,
        DatabaseValue::String(_) => DataType::String,
    }
}
    // --- PHASE 1: RUN GENERATION ---

    fn generate_runs(&mut self) -> Result<()> {
        let mut current_mem_rows = Vec::new();
        let mut est_size = 0;

        while let Some(row) = self.input.next()? {
            if self.column_types.is_none(){
                self.column_types = Some(row.values.iter().map(|v| Self::map_value_to_type(v)).collect());
            }
            let row_size = self.estimate_row_size(&row);

            // If adding this row exceeds 90% of our frame budget, spill it
            if est_size + row_size > (self.max_frames * self.page_size * 9 / 10) {
                self.spill_run(&mut current_mem_rows)?;
                est_size = 0;
            }

            est_size += row_size;
            current_mem_rows.push(row);
        }

        if !current_mem_rows.is_empty() {
            self.spill_run(&mut current_mem_rows)?;
        }
        Ok(())
    }

    fn spill_run(&mut self, rows: &mut Vec<DbRow>) -> Result<()> {
        // 1. Sort the in-memory batch using multi-column specs
        rows.sort_by(|a, b| compare_rows(a, b, &self.sort_specs));
        let mut cursor=0;
        let mut rows_in_page=0;
        // 2. TODO: Serialize sorted rows into anonymous pages via BPM
        // 3. TODO: Store the resulting Page IDs into self.runs
        let mut pages=Vec::new();
        let mut page_id=self.bpm.allocate_page()?;
        pages.push(page_id);
        let mut frame = self.bpm.fetch_page(page_id)?;
        for row in rows.drain(..){
            let serialized_row=self.serialize_row(&row);
            let row_len=serialized_row.len();
            if cursor+row_len>(self.page_size-2){
                let footer_pos=self.page_size-2;
                frame.data[footer_pos..].copy_from_slice(&(rows_in_page as u16).to_le_bytes());
                drop(frame);
                self.bpm.unpin_page(page_id, true)?;
                page_id=self.bpm.allocate_page()?;
                cursor=0; rows_in_page=0;
                pages.push(page_id);
                frame=self.bpm.fetch_page(page_id)?;
            }
            frame.data[cursor..cursor + row_len].copy_from_slice(&serialized_row);
            cursor += row_len;
            rows_in_page += 1;
        }
        let footer_pos = self.page_size - 2;
        frame.data[footer_pos..].copy_from_slice(&(rows_in_page as u16).to_le_bytes());
        drop(frame);
        self.bpm.unpin_page(page_id, true)?;
        self.runs.push(pages);
        Ok(())
    }

    // --- PHASE 2: MERGING ---

    fn initialize_merge(&mut self) -> Result<()> {
        // 1. Reduce self.runs until it fits in (max_frames - 1)
        self.perform_multi_pass_merge()?;

        let num_runs = self.runs.len();
        self.run_page_indices = vec![0; num_runs];
        self.run_row_cursors = vec![0; num_runs]; // Used for BYTE OFFSETS
        // We'll reuse self.active_pages to track ROWS PROCESSED in the current page
        self.active_pages = vec![0; num_runs];

        for i in 0..num_runs {
            if let Some(&page_id) = self.runs[i].first() {
                let frame = self.bpm.fetch_page(page_id)?;
                let mut offset = 0;
                
                let row = self.deserialize_row(&frame.data, &mut offset)?;
                self.merge_heap.push(MergeElement {
                    row,
                    run_index: i,
                    specs: &self.sort_specs,
                });

                self.run_row_cursors[i] = offset;
                self.active_pages[i] =1;
                self.bpm.unpin_page(page_id, false)?;
            }
        }
        Ok(())
    }

    fn merge_step(&mut self) -> Result<Option<DbRow>> {
    let smallest = match self.merge_heap.pop() {
        Some(el) => el,
        None =>{
            self.cleanup_old_runs();
            return Ok(None);
        }
    };

    let run_idx = smallest.run_index;
    let page_idx = self.run_page_indices[run_idx];
    let page_id = self.runs[run_idx][page_idx];
    
    let frame = self.bpm.fetch_page(page_id)?;
    let footer_pos = self.page_size - 2;
    let total_rows = u16::from_le_bytes(frame.data[footer_pos..footer_pos+2].try_into().unwrap()) as usize;
    let rows_done = self.active_pages[run_idx];

    if rows_done < total_rows {
        // Still rows left on this page
        let mut offset = self.run_row_cursors[run_idx];
        let next_row = self.deserialize_row(&frame.data, &mut offset)?;
        
        self.merge_heap.push(MergeElement {
            row: next_row,
            run_index: run_idx,
            specs: &self.sort_specs,
        });
        
        self.run_row_cursors[run_idx] = offset;
        self.active_pages[run_idx] =rows_done+1;
        self.bpm.unpin_page(page_id, false)?;
    } else {
        // Page exhausted, unpin and try next page in run
        self.bpm.unpin_page(page_id, false)?;
        self.run_page_indices[run_idx] += 1;
        
        if self.run_page_indices[run_idx] < self.runs[run_idx].len() {
            let next_page_id = self.runs[run_idx][self.run_page_indices[run_idx]];
            let next_frame = self.bpm.fetch_page(next_page_id)?;
            
            let mut offset = 0;
            let next_row = self.deserialize_row(&next_frame.data, &mut offset)?;
            
            self.merge_heap.push(MergeElement {
                row: next_row,
                run_index: run_idx,
                specs: &self.sort_specs,
            });
            
            self.run_row_cursors[run_idx] = offset;
            self.active_pages[run_idx] =1; // Reset counter for new page
            self.bpm.unpin_page(next_page_id, false)?;
        }
    }

    Ok(Some(smallest.row))
}
    fn perform_multi_pass_merge(&mut self) -> Result<()> {
    // While we have more runs than we can fit in memory at once (B-1)
    // We need 1 frame for each input run + 1 for the output spill
    while self.runs.len() >= self.max_frames {
        let mut new_intermediate_runs = Vec::new();
        
        // Process runs in chunks of B-1
        for chunk in self.runs.chunks(self.max_frames - 1) {
            let merged_run = self.merge_subset_to_new_run(chunk)?;
            new_intermediate_runs.push(merged_run);
        }
        
        // CRITICAL: After a pass, delete the old short runs from disk!
        self.cleanup_old_runs(); 
        
        self.runs = new_intermediate_runs;
    }
    Ok(())
}
    fn merge_subset_to_new_run(&mut self, run_chunk: &[Vec<usize>]) -> Result<Vec<usize>> {
    let mut heap = BinaryHeap::new();
    let mut new_run_pages = Vec::new();
    let num_runs = run_chunk.len();
    let mut run_page_indices = vec![0; num_runs];
    let mut run_row_offsets = vec![0; num_runs];
    let mut rows_processed_in_page = vec![0; num_runs];
    for i in 0..num_runs{
        let page_id=run_chunk[i][0];
        let frame=self.bpm.fetch_page(page_id)?;
        let footer_pos = self.page_size - 2;
        let mut offset=0;
        let row=self.deserialize_row(&frame.data, &mut offset)?;
        heap.push(MergeElement {
        row,
        run_index: i,
        specs: &self.sort_specs,
        });
        run_row_offsets[i] = offset;
        rows_processed_in_page[i]+=1;
        self.bpm.unpin_page(page_id, false)?;
    }
    // HINT: Initialize heap with the first row of each run in this chunk.
    // Use logic similar to your `initialize_merge`.
    
    // Setup for writing the new intermediate run
    let mut current_page_id = self.bpm.allocate_page()?;
    new_run_pages.push(current_page_id);
    let mut frame = self.bpm.fetch_page(current_page_id)?;
    let mut cursor = 0;
    let mut rows_in_page = 0;

    while let Some(element) = heap.pop() {
        let serialized = self.serialize_row(&element.row);
        if cursor+serialized.len()>self.page_size-2{
            let footer_pos=self.page_size-2;
            frame.data[footer_pos..].copy_from_slice(&(rows_in_page as u16).to_le_bytes());
            self.bpm.unpin_page(current_page_id, true)?;
            current_page_id=self.bpm.allocate_page()?;
            new_run_pages.push(current_page_id);
            frame=self.bpm.fetch_page(current_page_id)?;
            cursor=0;
            rows_in_page=0;
        }
        frame.data[cursor..cursor+serialized.len()].copy_from_slice(&serialized);
        cursor+=serialized.len();
        rows_in_page+=1;
        let run_index=element.run_index;
        let page_index=run_page_indices[run_index];
        let page_id=run_chunk[run_index][page_index];
        let page=self.bpm.fetch_page(page_id)?;
        let footer_pos=self.page_size-2;
        let total_rows_in_page = u16::from_le_bytes(
            page.data[footer_pos..footer_pos + 2].try_into().unwrap()
        ) as usize;
        if rows_processed_in_page[run_index]<total_rows_in_page {
            let mut offset=run_row_offsets[run_index];
            let next_row=self.deserialize_row(&page.data, &mut offset)?;
            heap.push(MergeElement { row: next_row, run_index: run_index, specs: &self.sort_specs });
            run_row_offsets[run_index]=offset;
            rows_processed_in_page[run_index]+=1;
            self.bpm.unpin_page(page_id, false)?;
        }
        else{
            self.bpm.unpin_page(page_id, false)?;
            run_page_indices[run_index]+=1;
            if run_page_indices[run_index]<run_chunk[run_index].len(){
                let page_index=run_page_indices[run_index];
                let page_id=run_chunk[run_index][page_index];
                let page=self.bpm.fetch_page(page_id)?;
                let mut offset=0;
                let next_row=self.deserialize_row(&page.data, &mut offset)?;
                heap.push(MergeElement { row: next_row, run_index: run_index, specs: &self.sort_specs });
                run_row_offsets[run_index]=offset;
                rows_processed_in_page[run_index]=1;
                self.bpm.unpin_page(page_id, false)?;
            }
        }
    }   
    let footer_pos=self.page_size-2;
    frame.data[footer_pos..].copy_from_slice(&(rows_in_page as u16).to_le_bytes());
    self.bpm.unpin_page(current_page_id, true)?;
    Ok(new_run_pages)
}
fn cleanup_old_runs(&mut self) {
    // 1. Move the runs out of self to satisfy the borrow checker
    let old_runs = std::mem::take(&mut self.runs);

    for run in old_runs {
        for page_id in run {
            // 2. Call your existing free_page method. 
            // This will handle unpin checks, clearing the frame, 
            // and adding the ID to your deallocated_list for reuse.
            if let Err(e) = self.bpm.free_page(page_id) {
                // Log or handle the error if a page was unexpectedly pinned
                eprintln!("Warning: Failed to free page {}: {}", page_id, e);
            }
        }
    }
}
    // --- HELPERS ---

    fn estimate_row_size(&self, row: &DbRow) -> usize {
        row.values.iter().map(|val| match val {
            DatabaseValue::I32(_) | DatabaseValue::F32(_) => 4,
            DatabaseValue::I64(_) | DatabaseValue::F64(_) => 8,
            DatabaseValue::String(s) => s.len() + 1,
        }).sum()
    }
        fn serialize_row(&self, row: &DbRow) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.estimate_row_size(row));
        for value in &row.values {
            match value {
                DatabaseValue::I32(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                DatabaseValue::I64(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                DatabaseValue::F32(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                DatabaseValue::F64(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                DatabaseValue::String(s) => {
                    bytes.extend_from_slice(s.as_bytes());
                    bytes.push(0x00); // The 0x00 null terminator
                }
            }
        }
        bytes
    }
    fn deserialize_row(&self, data: &[u8], offset: &mut usize) -> Result<DbRow> {
        let mut values = Vec::new();

        // We use the column_types we captured during Phase 1 (Serialization)
        let types = self.column_types.as_ref().ok_or_else(|| anyhow!("Column types not initialized"))?;
        for data_type in types {
            match data_type {
                DataType::Int32 => {
                    let end = *offset + 4;
                    // Spec: 4 bytes, signed little-endian
                    let bytes = data[*offset..end].try_into()
                        .map_err(|_| anyhow!("Buffer overflow reading Int32"))?;
                    values.push(DatabaseValue::I32(i32::from_le_bytes(bytes)));
                    *offset = end;
                }
                DataType::Int64 => {
                    let end = *offset + 8;
                    // Spec: 8 bytes, signed little-endian
                    let bytes = data[*offset..end].try_into()
                        .map_err(|_| anyhow!("Buffer overflow reading Int64"))?;
                    values.push(DatabaseValue::I64(i64::from_le_bytes(bytes)));
                    *offset = end;
                }
                DataType::Float32 => {
                    let end = *offset + 4;
                    // Spec: 4 bytes, IEEE-754 LE
                    let bytes = data[*offset..end].try_into()
                        .map_err(|_| anyhow!("Buffer overflow reading Float32"))?;
                    values.push(DatabaseValue::F32(f32::from_le_bytes(bytes)));
                    *offset = end;
                }
                DataType::Float64 => {
                    let end = *offset + 8;
                    // Spec: 8 bytes, IEEE-754 LE
                    let bytes = data[*offset..end].try_into()
                        .map_err(|_| anyhow!("Buffer overflow reading Float64"))?;
                    values.push(DatabaseValue::F64(f64::from_le_bytes(bytes)));
                    *offset = end;
                }
                DataType::String => {
                    // Spec: UTF-8 bytes followed by a 0x00 null terminator
                    // Find the position of the null terminator starting from current offset
                    let rel_null_pos = data[*offset..].iter()
                        .position(|&b| b == 0x00)
                        .ok_or_else(|| anyhow!("String null terminator not found"))?;

                    let str_bytes = &data[*offset..*offset + rel_null_pos];
                    let s = std::str::from_utf8(str_bytes)
                        .context("Invalid UTF-8 sequence in string column")?;

                    values.push(DatabaseValue::String(s.to_string()));
                    
                    // Move offset past the string data AND the 0x00 terminator
                    *offset += rel_null_pos + 1;
                }
            }
        }

        Ok(DbRow { values })
    }
}

impl<'a> RowIterator for ExternalSortOperator<'a> {
    fn next(&mut self) -> Result<Option<DbRow>> {
        if !self.has_processed {
            self.generate_runs()?;
            self.initialize_merge()?;
            self.has_processed = true;
        }
        self.merge_step()
    }
}