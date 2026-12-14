//! Arrow C Stream export and lifecycle ownership.
//!
//! nanoarrow owns the outer `FFI_ArrowArrayStream` allocation. Rust moves an
//! initialized stream into that allocation. The release callback drops the
//! reader and all resources tied to the active stream.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr::NonNull;

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};

/// Prevent a reader panic from unwinding through Arrow's `extern "C"` callback.
struct PanicBoundaryReader {
    schema: SchemaRef,
    inner: Option<Box<dyn RecordBatchReader + Send>>,
}

impl Iterator for PanicBoundaryReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let reader = self.inner.as_mut()?;
        let result = match catch_unwind(AssertUnwindSafe(|| reader.next())) {
            Ok(Some(Ok(batch))) => return Some(Ok(batch)),
            Ok(Some(Err(error))) => {
                // Arrow exports the error as a NUL-terminated C string.
                let message = error.to_string();
                if message.contains('\0') {
                    Some(Err(ArrowError::ComputeError(message.replace('\0', "\\0"))))
                } else {
                    Some(Err(error))
                }
            }
            Ok(None) => None,
            Err(_) => Some(Err(ArrowError::ComputeError(
                "panic contained at Arrow stream boundary".to_string(),
            ))),
        };
        // EOF, errors and panics all release the reader and stop future pulls.
        self.inner = None;
        result
    }
}

impl RecordBatchReader for PanicBoundaryReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

pub(crate) fn record_batch_stream(
    reader: Box<dyn RecordBatchReader + Send>,
) -> FFI_ArrowArrayStream {
    FFI_ArrowArrayStream::new(Box::new(PanicBoundaryReader {
        schema: reader.schema(),
        inner: Some(reader),
    }))
}

/// Populate a nanoarrow-owned stream shell exactly once.
pub(crate) fn populate_stream<F>(
    destination: NonNull<FFI_ArrowArrayStream>,
    make_stream: F,
) -> Result<(), String>
where
    F: FnOnce() -> Result<FFI_ArrowArrayStream, String>,
{
    // nanoarrow initializes `release` to NULL for an output stream shell.
    // SAFETY: the C shim validated that this pointer came from a nanoarrow
    // external pointer and remains alive for the duration of this call.
    if unsafe { (*destination.as_ptr()).release.is_some() } {
        return Err("nanoarrow stream output is already initialized".to_string());
    }

    let stream = catch_unwind(AssertUnwindSafe(make_stream))
        .map_err(|_| "panic contained while creating Arrow stream".to_string())??;

    // SAFETY: destination is aligned, non-null, and owned by nanoarrow. Only
    // its NULL release slot has been initialized; this moves in the stream.
    unsafe { destination.as_ptr().write(stream) };
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::ffi_stream::ArrowArrayStreamReader;
    use arrow_array::types::Int32Type;
    use arrow_array::{
        ArrayRef, Decimal128Array, Int32Array, Int64Array, ListArray, RecordBatchIterator,
        StringArray, StructArray, TimestampMicrosecondArray,
    };
    use arrow_schema::DataType;

    use super::*;

    fn fixture_batch() -> RecordBatch {
        let amounts = Decimal128Array::from(vec![0, 10_000, 20_000])
            .with_precision_and_scale(20, 4)
            .unwrap();
        let times = TimestampMicrosecondArray::from(vec![0, 1_000, 2_000]).with_timezone("UTC");
        let values = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(2)]),
            None,
            Some(vec![Some(3), None]),
        ]);
        RecordBatch::try_from_iter([
            (
                "batch_index",
                Arc::new(Int32Array::from(vec![0; 3])) as ArrayRef,
            ),
            ("row_index", Arc::new(Int64Array::from(vec![0, 1, 2]))),
            ("label", Arc::new(StringArray::from(vec!["a", "b", "c"]))),
            ("amount", Arc::new(amounts)),
            ("event_time", Arc::new(times)),
            ("values", Arc::new(values)),
        ])
        .unwrap()
    }

    fn fixture_stream(
        count: usize,
        error_after: Option<usize>,
        panic_after: Option<usize>,
    ) -> FFI_ArrowArrayStream {
        let batch = fixture_batch();
        let schema = batch.schema();
        let batches = (0..count).map(move |index| {
            if panic_after == Some(index) {
                std::panic::resume_unwind(Box::new("synthetic reader panic"));
            }
            if error_after == Some(index) {
                return Err(ArrowError::ComputeError(
                    "synthetic reader error\0detail".into(),
                ));
            }
            Ok(batch.clone())
        });
        record_batch_stream(Box::new(RecordBatchIterator::new(batches, schema)))
    }

    #[test]
    fn empty_one_and_many_batches_round_trip() {
        for expected_batches in [0, 1, 4] {
            let stream = fixture_stream(expected_batches, None, None);
            let reader = ArrowArrayStreamReader::try_new(stream).unwrap();
            let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();

            assert_eq!(batches.len(), expected_batches);
            assert!(batches.iter().all(|batch| batch.num_rows() == 3));
        }
    }

    #[test]
    fn reader_errors_and_panics_are_terminal_and_sanitized() {
        let stream = fixture_stream(3, Some(1), None);
        let mut reader = ArrowArrayStreamReader::try_new(stream).unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 3);
        let error = reader.next().unwrap().unwrap_err().to_string();
        assert!(error.contains(r"synthetic reader error\0detail"));
        assert!(reader.next().is_none());

        let stream = fixture_stream(3, None, Some(0));
        let mut reader = ArrowArrayStreamReader::try_new(stream).unwrap();
        let error = reader.next().unwrap().unwrap_err().to_string();
        assert!(error.contains("panic contained at Arrow stream boundary"));
        assert!(!error.contains("synthetic reader panic"));
        assert!(reader.next().is_none());
    }

    #[test]
    fn emitted_array_buffers_outlive_stream_release() {
        let mut stream = fixture_stream(2, None, None);
        let mut array = arrow_array::ffi::FFI_ArrowArray::empty();
        let get_next = stream.get_next.unwrap();
        // SAFETY: the stream is live and the output is an empty Arrow array.
        assert_eq!(unsafe { get_next(&mut stream, &mut array) }, 0);

        let release = stream.release.unwrap();
        // SAFETY: release this stream exactly once after a successful pull.
        unsafe { release(&mut stream) };

        let expected = fixture_batch();
        let data_type = DataType::Struct(expected.schema().fields().clone());
        // SAFETY: get_next returned a live array with this exact logical type.
        let data = unsafe { arrow_array::ffi::from_ffi_and_data_type(array, data_type) }.unwrap();
        assert_eq!(RecordBatch::from(StructArray::from(data)), expected);
    }

    #[test]
    fn populate_stream_rejects_reuse_and_contains_panics() {
        let mut initialized = fixture_stream(1, None, None);
        let destination = NonNull::from(&mut initialized);
        assert!(populate_stream(destination, || unreachable!())
            .unwrap_err()
            .contains("already initialized"));

        let mut empty = FFI_ArrowArrayStream::empty();
        let destination = NonNull::from(&mut empty);
        let error = populate_stream(destination, || panic!("constructor panic must-not-escape"))
            .unwrap_err();
        assert!(error.contains("panic contained while creating Arrow stream"));
        assert!(!error.contains("must-not-escape"));
        assert!(empty.release.is_none());
    }
}
