// SPDX-License-Identifier: MIT
//! Writes the tables of tests/fixtures/lance with Lance's own writer. The README there says what is in them.
use std::error::Error;
use std::sync::Arc;

use arrow::array::types::{Float32Type, Int32Type};
use arrow::array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Decimal256Array, DurationSecondArray, FixedSizeListArray, Int32Array,
    Int64Array, ListArray, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema, i256};
use lance_table::transaction::{Operation, Transaction};
use lance_table_runtime::{CommitBuilder, InsertBuilder, Table, WriteMode, WriteParams};

type AnyResult<T> = Result<T, Box<dyn Error>>;

/// The rows [begin, end) of `history`. Every value follows from the id.
fn history(begin: i64, end: i64) -> AnyResult<RecordBatch> {
    let ids = || begin..end;
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from_iter_values(ids()))),
        ("k", Arc::new(Int32Array::from_iter(ids().map(|i| (i % 13 != 0).then_some((i * 7919 % 1000) as i32))))),
        ("name", Arc::new(StringArray::from_iter(ids().map(|i| (i % 11 != 0).then(|| format!("name {}", i % 700)))))),
        (
            "price",
            Arc::new(Decimal128Array::from_iter_values(ids().map(|i| i as i128 * 25 - 1000)).with_precision_and_scale(12, 2)?),
        ),
        ("day", Arc::new(Date32Array::from_iter_values(ids().map(|i| 20000 + (i / 10) as i32)))),
        (
            "v",
            Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                ids().map(|i| (i % 17 != 0).then(|| [Some(i as f32), None, Some(-i as f32), Some(0.5)])),
                4,
            )),
        ),
        (
            "tags",
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
                ids().map(|i| (i % 7 != 0).then(|| (0..i % 4).map(move |j| Some((i + j) as i32)))),
            )),
        ),
        ("note", Arc::new(StringArray::from_iter_values(ids().map(|i| format!("old {i}"))))),
    ];
    Ok(RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, values)| (name, values, true)))?)
}

async fn write(path: &str, batches: Vec<RecordBatch>, version: &str, mode: WriteMode) -> AnyResult<Table> {
    let params = WriteParams {
        data_storage_version: Some(version.parse()?),
        max_rows_per_file: 300,
        mode,
        ..Default::default()
    };
    let schema = batches[0].schema();
    let source = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    Ok(InsertBuilder::new(path).with_params(&params).execute_stream(source).await?)
}

async fn commit(table: Table, operation: Operation) -> AnyResult<Table> {
    let transaction = Transaction::new(table.version_id(), operation, None);
    Ok(CommitBuilder::new(Arc::new(table)).execute(transaction).await?)
}

async fn write_history(path: &str, format: &str) -> AnyResult<()> {
    // Version 1: three fragments of 300 rows.
    let table = write(path, vec![history(0, 900)?], format, WriteMode::Create).await?;
    // Version 2 lost each tenth row, a block of rows and one whole fragment.
    let (mut updated, mut deleted) = (Vec::new(), Vec::new());
    for (index, fragment) in table.get_fragments().into_iter().enumerate() {
        let id = fragment.id() as u64;
        let gone = (0..300u32).filter(|row| index == 1 || row % 10 == 3 || (index == 2 && (50..110).contains(row)));
        match fragment.extend_deletions(gone).await? {
            Some(fragment) => updated.push(fragment.metadata().clone()),
            None => deleted.push(id),
        }
    }
    commit(table, Operation::Delete { updated_fragments: updated, deleted_fragment_ids: deleted, predicate: "false".into() }).await?;
    // Version 3 got 150 rows more.
    let table = write(path, vec![history(900, 1050)?], format, WriteMode::Append).await?;
    // Version 4 has other values in `note`, in files of their own.
    let mut replacements = Vec::new();
    for fragment in table.get_fragments() {
        let schema = table.schema().project(&["note"])?;
        let first = [0i64, 600, 900][fragment.id().min(3) - usize::from(fragment.id() > 0)];
        let rows = fragment.physical_rows().await? as i64;
        let notes = StringArray::from_iter_values((first..first + rows).map(|i| format!("new {i}")));
        let batch = RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::from(&schema)), vec![Arc::new(notes)])?;
        replacements.push(fragment.write_columns(futures::stream::iter([Ok(batch)]), &schema).await?);
    }
    commit(table, Operation::DataReplacement { replacements, data_change: true }).await?;
    Ok(())
}

/// Ten rows with columns that Quixote refuses, beside one that it reads.
async fn write_unsupported(path: &str) -> AnyResult<()> {
    let wide = Decimal256Array::from_iter_values((0..10).map(i256::from_i128)).with_precision_and_scale(50, 2)?;
    let blob = Field::new("picture", DataType::LargeBinary, true)
        .with_metadata([("lance-encoding:blob".to_string(), "true".to_string())].into());
    let columns: Vec<(Field, ArrayRef)> = vec![
        (Field::new("id", DataType::Int64, false), Arc::new(Int64Array::from_iter_values(0..10))),
        (Field::new("wide", wide.data_type().clone(), false), Arc::new(wide)),
        (
            Field::new("lasted", DataType::Duration(arrow::datatypes::TimeUnit::Second), false),
            Arc::new(DurationSecondArray::from_iter_values(0..10)),
        ),
        (blob, Arc::new(arrow::array::LargeBinaryArray::from_iter_values((0..10u8).map(|i| [i; 3])))),
    ];
    let (fields, values): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    // Blobs of this kind need a file format before 2.2.
    write(path, vec![RecordBatch::try_new(Arc::new(Schema::new(fields)), values)?], "2.1", WriteMode::Create).await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> AnyResult<()> {
    let out = std::env::args().nth(1).ok_or("usage: write_fixtures DIRECTORY")?;
    write_history(&format!("{out}/history-2.2.lance"), "2.2").await?;
    write_history(&format!("{out}/history-2.3.lance"), "2.3").await?;
    write_unsupported(&format!("{out}/unsupported.lance")).await?;
    let empty = history(0, 0)?;
    write(&format!("{out}/empty.lance"), vec![empty], "2.2", WriteMode::Create).await?;
    Ok(())
}
