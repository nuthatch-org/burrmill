//! Exercise the workspace Parquet fork through real page readers.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Int32Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::column::integer_runs::aggregate;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::reader::{FileReader, SerializedFileReader};

fn file(
    values: &[Option<i64>],
    optional: bool,
    props: WriterProperties,
) -> SerializedFileReader<std::fs::File> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, optional),
        Field::new("y", DataType::Int32, optional),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(values.to_vec())),
            Arc::new(Int32Array::from_iter(
                values.iter().map(|v| v.map(|x| x as i32)),
            )),
        ],
    )
    .unwrap();
    let mut f = tempfile::tempfile().unwrap();
    let mut writer = ArrowWriter::try_new(&mut f, schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    SerializedFileReader::new(f).unwrap()
}

#[test]
fn runs_and_packed_tails_match_rows() {
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        for optional in [false, true] {
            let values: Vec<_> = (0..2)
                .flat_map(|group| {
                    std::iter::repeat_n(Some(42 - group), 10001)
                        .chain((0..259).map(move |i| Some((i + group) % 13 - 6)))
                })
                .collect();
            let props = WriterProperties::builder()
                .set_writer_version(version)
                .set_max_row_group_row_count(Some(10260))
                .set_data_page_row_count_limit(9000)
                .set_write_batch_size(1000)
                .build();
            let reader = file(&values, optional, props);
            assert_eq!(reader.num_row_groups(), 2);
            for (index, rows) in values.chunks(10260).enumerate() {
                let group = reader.get_row_group(index).unwrap();
                for col in 0..2 {
                    let result = aggregate(&*group, col, |v| v > 0).unwrap();
                    let mut expected = BTreeMap::new();
                    let mut sum = 0i128;
                    for &value in rows.iter().flatten().filter(|&&v| v > 0) {
                        *expected.entry(value).or_insert(0u64) += 1;
                        sum += i128::from(value);
                    }
                    assert_eq!(result.count, expected.values().copied().sum::<u64>());
                    assert_eq!(result.groups, expected);
                    assert_eq!(result.sum, Some(sum));
                    assert_eq!(result.extrema(), Some((1, rows[0].unwrap())));
                    assert!(result.pages >= 2 && result.repeated > 0);
                    let empty = aggregate(&*group, col, |_| false).unwrap();
                    assert_eq!((empty.count, empty.sum, empty.extrema()), (0, None, None));
                }
            }
        }
    }
}

#[test]
fn nullable_and_plain_chunks_defer_to_the_reader() {
    for rate in [0, 1, 10, 50, 100] {
        let values: Vec<_> = (0..1000)
            .map(|i| (i % 100 >= rate).then_some(i % 11))
            .collect();
        for dictionary in [false, true] {
            let props = WriterProperties::builder()
                .set_dictionary_enabled(dictionary)
                .build();
            let reader = file(&values, true, props);
            let group = reader.get_row_group(0).unwrap();
            assert_eq!(
                aggregate(&*group, 0, |_| true).is_some(),
                dictionary && rate == 0
            );
        }
    }
}

#[test]
fn widened_sum_includes_boundary_values() {
    for value in [i64::MAX, i64::MIN] {
        let reader = file(&[Some(value); 999], false, WriterProperties::default());
        let group = reader.get_row_group(0).unwrap();
        assert_eq!(
            aggregate(&*group, 0, |_| true).unwrap().sum,
            Some(i128::from(value) * 999)
        );
    }
}
