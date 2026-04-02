use anyhow::Result;
use crate::operations::{RowIterator, DbRow, DatabaseValue};
use common::query::ProjectData;

pub struct ProjectOperator {
    child: Box<dyn RowIterator>,
    /// Maps the original row index to its new position in the output row
    /// e.g., if we want the 3rd column of the child to be the 1st column of the output,
    /// this might store: [(2, "new_name")]
    data: ProjectData,
    column_mapping: std::collections::HashMap<String, usize>,
}

impl ProjectOperator {
    pub fn new(
        child: Box<dyn RowIterator>, 
        data: ProjectData,
        // You'll calculate this in your architect by matching 
        // data.column_name_map names against the child's schema
        mapping: std::collections::HashMap<String, usize>
    ) -> Self {
        Self {
            child,
            data,
            column_mapping:mapping
        }
    }
}

impl RowIterator for ProjectOperator {
    fn next(&mut self) -> Result<Option<DbRow>> {
        // 1. Pull from child
        match self.child.next()? {
            Some(mut old_row) => {

                // 2. TODO: Pick the values we want
                // Hint: For every index in self.projection_map, 
                // get that value from old_row.values.
                let mut output_vec=Vec::with_capacity(self.data.column_name_map.len());
                let mut picked=Vec::with_capacity(old_row.values.len());
                for _i in 0..old_row.values.len(){picked.push(-1);}
                for i in 0..self.data.column_name_map.len(){
                    let pair=&self.data.column_name_map[i];
                    let original=&pair.0;
                    let index=self.column_mapping.get(original).unwrap();
                    if picked[*index]==-1 {
                        let value = std::mem::replace(&mut old_row.values[*index], DatabaseValue::I32(0));
                        picked[*index]=i as i32;
                        output_vec.push(value);
                    }
                    else{
                        let source_index=picked[*index] as usize;
                        let value=output_vec[source_index].clone();
                        output_vec.push(value);
                    }
                }
                // Efficiency Tip: Since we are creating a new row, we can use 
                // .remove() or .swap_remove() on the old vector to avoid 
                // cloning heavy Strings. Note that .remove(i) shifts everything, 
                // so work carefully with indices!
                
                Ok(Some(DbRow { values: output_vec }))
            }
            None => Ok(None),
        }
    }
}