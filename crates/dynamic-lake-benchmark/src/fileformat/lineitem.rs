use std::sync::Arc;

use arrow::array::{
    Date32Array, Decimal128Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use tpchgen::generators::{LineItem, LineItemGenerator};

pub(super) const INPUT_BATCH_ROWS: usize = 8192;

pub(super) fn rows(sf: f64) -> impl Iterator<Item = LineItem<'static>> {
    LineItemGenerator::new(sf, 1, 1).into_iter()
}

pub(super) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_partkey", DataType::Int64, false),
        Field::new("l_suppkey", DataType::Int64, false),
        Field::new("l_linenumber", DataType::Int32, false),
        Field::new("l_quantity", DataType::Decimal128(15, 2), false),
        Field::new("l_extendedprice", DataType::Decimal128(15, 2), false),
        Field::new("l_discount", DataType::Decimal128(15, 2), false),
        Field::new("l_tax", DataType::Decimal128(15, 2), false),
        Field::new("l_returnflag", DataType::Utf8, false),
        Field::new("l_linestatus", DataType::Utf8, false),
        Field::new("l_shipdate", DataType::Date32, false),
        Field::new("l_commitdate", DataType::Date32, false),
        Field::new("l_receiptdate", DataType::Date32, false),
        Field::new("l_shipinstruct", DataType::Utf8, false),
        Field::new("l_shipmode", DataType::Utf8, false),
        Field::new("l_comment", DataType::Utf8, false),
    ]))
}

pub(super) fn batches(
    sf: f64,
    schema: SchemaRef,
) -> impl Iterator<Item = Result<RecordBatch, ArrowError>> {
    let mut rows = rows(sf);
    std::iter::from_fn(move || {
        let chunk = rows.by_ref().take(INPUT_BATCH_ROWS).collect::<Vec<_>>();
        (!chunk.is_empty()).then(|| batch(&schema, &chunk))
    })
}

pub(super) fn batch(schema: &SchemaRef, chunk: &[LineItem<'_>]) -> Result<RecordBatch, ArrowError> {
    let decimal = |values: Decimal128Array| values.with_precision_and_scale(15, 2).map(Arc::new);
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(
                chunk.iter().map(|r| r.l_orderkey),
            )),
            Arc::new(Int64Array::from_iter_values(
                chunk.iter().map(|r| r.l_partkey),
            )),
            Arc::new(Int64Array::from_iter_values(
                chunk.iter().map(|r| r.l_suppkey),
            )),
            Arc::new(Int32Array::from_iter_values(
                chunk.iter().map(|r| r.l_linenumber),
            )),
            decimal(Decimal128Array::from_iter_values(
                chunk.iter().map(|r| i128::from(r.l_quantity) * 100),
            ))?,
            decimal(Decimal128Array::from_iter_values(
                chunk
                    .iter()
                    .map(|r| i128::from(r.l_extendedprice.into_inner())),
            ))?,
            decimal(Decimal128Array::from_iter_values(
                chunk.iter().map(|r| i128::from(r.l_discount.into_inner())),
            ))?,
            decimal(Decimal128Array::from_iter_values(
                chunk.iter().map(|r| i128::from(r.l_tax.into_inner())),
            ))?,
            Arc::new(StringArray::from_iter_values(
                chunk.iter().map(|r| r.l_returnflag),
            )),
            Arc::new(StringArray::from_iter_values(
                chunk.iter().map(|r| r.l_linestatus),
            )),
            Arc::new(Date32Array::from_iter_values(
                chunk.iter().map(|r| r.l_shipdate.to_unix_epoch()),
            )),
            Arc::new(Date32Array::from_iter_values(
                chunk.iter().map(|r| r.l_commitdate.to_unix_epoch()),
            )),
            Arc::new(Date32Array::from_iter_values(
                chunk.iter().map(|r| r.l_receiptdate.to_unix_epoch()),
            )),
            Arc::new(StringArray::from_iter_values(
                chunk.iter().map(|r| r.l_shipinstruct),
            )),
            Arc::new(StringArray::from_iter_values(
                chunk.iter().map(|r| r.l_shipmode),
            )),
            Arc::new(StringArray::from_iter_values(
                chunk.iter().map(|r| r.l_comment),
            )),
        ],
    )
}
