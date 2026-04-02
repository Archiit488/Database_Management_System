use anyhow::Result;
use crate::operations::{RowIterator, DbRow, DatabaseValue};
use common::query::{FilterData,  ComparisionValue, ComparisionOperator};

pub struct FilterOperator {
    child: Box<dyn RowIterator>,
    data: FilterData,
    // You'll need this to map "c_name" -> values[1]
    column_mapping: std::collections::HashMap<String, usize>, 
}

impl FilterOperator {
    pub fn new(
        child: Box<dyn RowIterator>, 
        data: FilterData, 
        mapping: std::collections::HashMap<String, usize>
    ) -> Self {
        Self { child, data, column_mapping: mapping }
    }

fn matches(&self, row: &DbRow) -> bool {
    for predicate in &self.data.predicates {
        // 1. Get the left-hand side value from the row
        let index = self.column_mapping.get(&predicate.column_name).unwrap();
        let row_val = &row.values[*index];

        // 2. Get the right-hand side value as a 'DbValue'
        let val_to_compare = match &predicate.value {
            ComparisionValue::Column(name) => {
                let idx = self.column_mapping.get(name).unwrap();
                row.values[*idx].clone()
            }
            ComparisionValue::I32(n) => DatabaseValue::I32(*n), 
            ComparisionValue::I64(n) => DatabaseValue::I64(*n),
            ComparisionValue::F32(n) => DatabaseValue::F32(*n),
            ComparisionValue::F64(n) => DatabaseValue::F64(*n),
            ComparisionValue::String(s) => DatabaseValue::String(s.clone()),
        };
        let does_match = match predicate.operator {
            ComparisionOperator::EQ => row_val == &val_to_compare,
            ComparisionOperator::NE => row_val != &val_to_compare,
            ComparisionOperator::GT => row_val > &val_to_compare,
            ComparisionOperator::GTE => row_val >= &val_to_compare,
            ComparisionOperator::LT => row_val < &val_to_compare,
            ComparisionOperator::LTE => row_val <= &val_to_compare,   
        };

        if !does_match {
            return false; // Short-circuit: skip this row immediately
        }
    }
    true // All predicates passed
}
}

impl RowIterator for FilterOperator {
    fn next(&mut self) -> Result<Option<DbRow>> {
        // TODO: The Volcano "Pull" logic
        // while let Some(row) = self.child.next()? { ... }
        while let Some(row)=self.child.next()? {
            if self.matches(&row){
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}