//! Isolation layer for concrete Delta Kernel APIs.
//!
//! No other package module should depend on concrete Delta Kernel types. This
//! adapter accepts only an already-prepared local table location and compact
//! scan controls, then exposes logical Arrow record batches.

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, Schema, SchemaRef as ArrowSchemaRef};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::schema::Schema as KernelSchema;
use delta_kernel::table_changes::TableChanges;
use delta_kernel::{DeltaResult, Engine, EngineData, Snapshot, SnapshotRef};
use delta_kernel_default_engine::DefaultEngineBuilder;
use url::Url;

const MAX_BATCH_SIZE: usize = 1_000_000;
const MIN_SOURCE_BATCH_SIZE: usize = 1_000;
const MAX_SOURCE_BATCH_SIZE: usize = 65_536;

pub(crate) struct SnapshotReadOptions {
    table_location: String,
    columns: Option<Vec<String>>,
    limit: Option<u64>,
    batch_size: usize,
}

pub(crate) struct CdfReadOptions {
    table_location: String,
    columns: Option<Vec<String>>,
    start_version: u64,
    end_version: u64,
    provider_versions: Vec<i64>,
    batch_size: usize,
}

impl SnapshotReadOptions {
    pub(crate) fn try_new(
        table_location: String,
        columns: Option<Vec<String>>,
        limit: Option<u64>,
        batch_size: usize,
    ) -> Result<Self, String> {
        validate_table_location(&table_location)?;
        validate_batch_size(batch_size)?;
        validate_projection(columns.as_ref())?;

        Ok(Self {
            table_location,
            columns,
            limit,
            batch_size,
        })
    }
}

impl CdfReadOptions {
    pub(crate) fn try_new(
        table_location: String,
        columns: Option<Vec<String>>,
        start_version: u64,
        end_version: u64,
        batch_size: usize,
    ) -> Result<Self, String> {
        validate_table_location(&table_location)?;
        validate_batch_size(batch_size)?;
        validate_projection(columns.as_ref())?;
        if end_version < start_version {
            return Err(
                "`end_version` must be greater than or equal to `start_version`".to_string(),
            );
        }
        Ok(Self {
            table_location,
            columns,
            start_version,
            end_version,
            provider_versions: Vec::new(),
            batch_size,
        })
    }

    /// Map compact local commits back to the original, inclusive provider range.
    pub(crate) fn set_provider_versions(&mut self, versions: &[f64]) -> Result<(), String> {
        if versions.first() != Some(&(self.start_version as f64))
            || versions.last() != Some(&(self.end_version as f64))
            || versions.windows(2).any(|pair| pair[0] >= pair[1])
            || versions.iter().any(|v| v.fract() != 0.0)
        {
            return Err("invalid provider versions for the change feed".into());
        }
        self.provider_versions = versions.iter().map(|&v| v as i64).collect();
        self.start_version = 0;
        self.end_version = versions.len() as u64 - 1;
        Ok(())
    }
}

fn validate_batch_size(batch_size: usize) -> Result<(), String> {
    if !(1..=MAX_BATCH_SIZE).contains(&batch_size) {
        return Err(format!(
            "`batch_size` must be between 1 and {MAX_BATCH_SIZE}"
        ));
    }
    Ok(())
}

fn validate_projection(columns: Option<&Vec<String>>) -> Result<(), String> {
    let Some(columns) = columns else {
        return Ok(());
    };
    if columns.is_empty() {
        return Err("`columns` must be NULL or contain at least one name".to_string());
    }
    let mut seen = HashSet::with_capacity(columns.len());
    for column in columns {
        if column.is_empty() {
            return Err("`columns` must not contain empty names".to_string());
        }
        if column.as_bytes().contains(&0) {
            return Err("`columns` must not contain NUL bytes".to_string());
        }
        if !seen.insert(column.to_lowercase()) {
            return Err(format!(
                "`columns` contains the duplicate Delta column name `{column}`"
            ));
        }
    }
    Ok(())
}

fn validate_table_location(table_location: &str) -> Result<(), String> {
    if table_location.is_empty() {
        return Err("`table_location` must not be empty".to_string());
    }
    if table_location.as_bytes().contains(&0) {
        return Err("`table_location` must not contain NUL bytes".to_string());
    }

    if table_location.starts_with("file://") {
        return Ok(());
    }
    if table_location.contains("://") {
        return Err(
            "only an absolute local path or `file://` URI is accepted by the native scan"
                .to_string(),
        );
    }
    if !Path::new(table_location).is_absolute() {
        return Err("`table_location` must be an absolute local path or `file://` URI".to_string());
    }

    Ok(())
}

fn source_batch_size(batch_size: usize) -> NonZeroUsize {
    NonZeroUsize::new(batch_size.clamp(MIN_SOURCE_BATCH_SIZE, MAX_SOURCE_BATCH_SIZE))
        .expect("source batch size is always non-zero")
}

fn default_engine(batch_size: usize) -> Arc<dyn Engine> {
    Arc::new(
        DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
            .with_batch_size(source_batch_size(batch_size))
            .build(),
    )
}

pub(crate) fn snapshot_reader(
    options: SnapshotReadOptions,
) -> Result<Box<dyn RecordBatchReader + Send>, String> {
    let engine = default_engine(options.batch_size);
    let snapshot = Snapshot::builder_for(&options.table_location)
        .build(engine.as_ref())
        .map_err(|_| "Delta Kernel snapshot preparation failed".to_string())?;

    let output_logical_schema = match options.columns.as_ref() {
        Some(columns) => snapshot
            .schema()
            .project(columns)
            .map_err(|_| "Delta Kernel projection validation failed".to_string())?,
        None => snapshot.schema(),
    };

    let mut scan = snapshot
        .clone()
        .scan_builder()
        .with_schema(output_logical_schema.clone())
        .build()
        .map_err(|_| "Delta Kernel scan planning failed".to_string())?;

    // Delta Kernel 0.26's default Parquet engine cannot currently decode a
    // zero-field physical schema. A projection containing only partition
    // columns produces exactly that shape because those values come from the
    // Delta log rather than Parquet. Add one hidden data column only in this
    // case, then project it away after Kernel reconstructs the logical batch.
    if scan.physical_schema().num_fields() == 0 {
        let columns = options.columns.as_ref().ok_or_else(|| {
            "Delta Kernel cannot scan a table with no physical data columns".to_string()
        })?;
        let selected: HashSet<String> =
            columns.iter().map(|column| column.to_lowercase()).collect();
        let mut replacement = None;
        for field in snapshot.schema().fields() {
            if selected.contains(&field.name().to_lowercase()) {
                continue;
            }
            let mut physical_columns = columns.clone();
            physical_columns.push(field.name().to_string());
            let physical_logical_schema = snapshot
                .schema()
                .project(&physical_columns)
                .map_err(|_| "Delta Kernel projection validation failed".to_string())?;
            let candidate = snapshot
                .clone()
                .scan_builder()
                .with_schema(physical_logical_schema)
                .build()
                .map_err(|_| "Delta Kernel scan planning failed".to_string())?;
            if candidate.physical_schema().num_fields() > 0 {
                replacement = Some(candidate);
                break;
            }
        }
        scan = replacement.ok_or_else(|| {
            "Delta Kernel partition-only projection requires one physical data column".to_string()
        })?;
    }

    let schema = BatchSchema::try_new(scan.logical_schema(), output_logical_schema.num_fields())?;
    let source = scan
        .execute(engine.clone())
        .map_err(|_| "Delta Kernel scan initialization failed".to_string())?;

    Ok(Box::new(KernelRecordBatchReader {
        schema,
        source: Box::new(source),
        // These fields intentionally retain the engine and snapshot until the
        // Arrow stream is exhausted or released early.
        _engine: engine,
        _owner: KernelReadOwner::Snapshot {
            _snapshot: snapshot,
        },
        pending: None,
        remaining: options.limit,
        batch_size: options.batch_size,
    }))
}

fn local_table_url(table_location: &str) -> Result<Url, String> {
    if table_location.starts_with("file://") {
        let url = Url::parse(table_location)
            .map_err(|_| "`table_location` is not a valid local file URI".to_string())?;
        if url.scheme() != "file" {
            return Err("`table_location` must use the local file scheme".to_string());
        }
        Ok(url)
    } else {
        Url::from_directory_path(table_location)
            .map_err(|_| "`table_location` is not a valid absolute local path".to_string())
    }
}

pub(crate) fn cdf_reader(
    options: CdfReadOptions,
) -> Result<Box<dyn RecordBatchReader + Send>, String> {
    const CDF_COLUMNS: [&str; 3] = ["_change_type", "_commit_version", "_commit_timestamp"];

    let engine = default_engine(options.batch_size);
    let table_root = local_table_url(&options.table_location)?;
    let changes = Arc::new(
        TableChanges::try_new(
            table_root,
            engine.as_ref(),
            options.start_version,
            Some(options.end_version),
        )
        .map_err(|_| "Delta Kernel CDF preparation failed".to_string())?,
    );

    // Kernel needs all CDF metadata columns, even for a narrower projection.
    // Append any missing ones so the requested columns stay first and in order.
    let (scan_schema, output_columns) = if let Some(mut columns) = options.columns {
        let output_columns = columns.len();
        for cdf_column in CDF_COLUMNS {
            if !columns
                .iter()
                .any(|column| column.eq_ignore_ascii_case(cdf_column))
            {
                columns.push(cdf_column.to_string());
            }
        }
        let schema = changes
            .schema()
            .project(&columns)
            .map_err(|_| "Delta Kernel CDF projection validation failed".to_string())?;
        (schema, output_columns)
    } else {
        (
            Arc::new(changes.schema().clone()),
            changes.schema().num_fields(),
        )
    };

    let mut scan = changes
        .clone()
        .scan_builder()
        .with_schema(scan_schema)
        .build()
        .map_err(|_| "Delta Kernel CDF scan planning failed".to_string())?;
    // Inferred add/remove changes read Parquet without the CDF metadata
    // columns. Partition-only and metadata-only projections can therefore
    // have no physical fields. Find a real data column, as for snapshots,
    // and remove it again after Kernel reconstructs the logical batch.
    if scan.physical_schema().num_fields() == 0 {
        let physical_columns: Vec<String> = scan
            .logical_schema()
            .fields()
            .map(|field| field.name().to_string())
            .collect();
        let selected: HashSet<String> = physical_columns
            .iter()
            .map(|column| column.to_lowercase())
            .collect();
        let mut replacement = None;
        for field in changes.schema().fields() {
            if selected.contains(&field.name().to_lowercase()) {
                continue;
            }
            let mut candidate_columns = physical_columns.clone();
            candidate_columns.push(field.name().to_string());
            let candidate = changes
                .clone()
                .scan_builder()
                .with_schema(
                    changes
                        .schema()
                        .project(&candidate_columns)
                        .map_err(|_| "Delta Kernel CDF projection validation failed".to_string())?,
                )
                .build()
                .map_err(|_| "Delta Kernel CDF scan planning failed".to_string())?;
            if candidate.physical_schema().num_fields() > 0 {
                replacement = Some(candidate);
                break;
            }
        }
        scan = replacement.ok_or_else(|| {
            "Delta Kernel CDF projection requires one physical data column".to_string()
        })?;
    }
    let mut schema = BatchSchema::try_new(scan.logical_schema(), output_columns)?;
    // The metadata column can be omitted or placed anywhere by the projection.
    if !options.provider_versions.is_empty() {
        if let Ok(index) = schema.output.index_of("_commit_version") {
            schema.version_map = Some((index, options.provider_versions));
        }
    }
    let source = scan
        .execute(engine.clone())
        .map_err(|_| "Delta Kernel CDF scan initialization failed".to_string())?;

    Ok(Box::new(KernelRecordBatchReader {
        schema,
        source: Box::new(source),
        _engine: engine,
        _owner: KernelReadOwner::TableChanges { _changes: changes },
        pending: None,
        remaining: None,
        batch_size: options.batch_size,
    }))
}

type KernelDataIterator = Box<dyn Iterator<Item = DeltaResult<Box<dyn EngineData>>> + Send>;

enum KernelReadOwner {
    Snapshot { _snapshot: SnapshotRef },
    TableChanges { _changes: Arc<TableChanges> },
}

// Both readers append hidden columns when required by Kernel. Convert the
// scan schema once and use the same projection for the stream and its batches.
struct BatchSchema {
    scan: ArrowSchemaRef,
    output: ArrowSchemaRef,
    projection: Option<Vec<usize>>,
    version_map: Option<(usize, Vec<i64>)>,
}

impl BatchSchema {
    fn try_new(logical: &KernelSchema, output_columns: usize) -> Result<Self, String> {
        let schema: Schema = logical
            .try_into_arrow()
            .map_err(|_| "Delta Kernel logical schema conversion failed".to_string())?;
        let scan = Arc::new(schema);
        let projection = (output_columns != scan.fields().len())
            .then(|| (0..output_columns).collect::<Vec<_>>());
        let output = match &projection {
            Some(indices) => Arc::new(
                scan.project(indices)
                    .map_err(|_| "Delta Kernel output projection failed".to_string())?,
            ),
            None => scan.clone(),
        };
        Ok(Self {
            scan,
            output,
            projection,
            version_map: None,
        })
    }

    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch, ArrowError> {
        let batch = batch.with_schema(self.scan.clone()).map_err(|_| {
            ArrowError::SchemaError(
                "Delta Kernel returned a batch outside its logical schema".into(),
            )
        })?;
        let batch = match &self.projection {
            Some(indices) => batch.project(indices).map_err(|_| {
                ArrowError::SchemaError("Delta Kernel output projection failed".into())
            })?,
            None => batch,
        };
        let Some((index, versions)) = &self.version_map else {
            return Ok(batch);
        };
        let local = batch
            .column(*index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|v| v.null_count() == 0)
            .ok_or_else(|| ArrowError::SchemaError("Invalid CDF commit version column".into()))?;
        let mapped = local
            .values()
            .iter()
            .map(|&v| versions.get(v as usize).copied())
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| ArrowError::ComputeError("Unknown CDF commit version".into()))?;
        let mut columns = batch.columns().to_vec();
        columns[*index] = Arc::new(Int64Array::from(mapped));
        RecordBatch::try_new(self.output.clone(), columns)
    }
}

struct KernelRecordBatchReader {
    schema: BatchSchema,
    source: KernelDataIterator,
    _engine: Arc<dyn Engine>,
    _owner: KernelReadOwner,
    pending: Option<(RecordBatch, usize)>,
    remaining: Option<u64>,
    batch_size: usize,
}

impl KernelRecordBatchReader {
    fn next_non_empty_batch(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        for data in self.source.by_ref() {
            let data =
                data.map_err(|_| ArrowError::ComputeError("Delta Kernel data scan failed".into()))?;
            let batch = data.try_into_record_batch().map_err(|_| {
                ArrowError::ComputeError("Delta Kernel Arrow conversion failed".into())
            })?;
            if batch.num_rows() > 0 {
                return self.schema.apply(batch).map(Some);
            }
        }
        Ok(None)
    }
}

impl Iterator for KernelRecordBatchReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == Some(0) {
            return None;
        }

        let (batch, offset) = match self.pending.take() {
            Some(pending) => pending,
            None => match self.next_non_empty_batch().transpose()? {
                Ok(batch) => (batch, 0),
                Err(error) => {
                    self.remaining = Some(0);
                    return Some(Err(error));
                }
            },
        };
        let mut rows = (batch.num_rows() - offset).min(self.batch_size);
        if let Some(remaining) = self.remaining.as_mut() {
            rows = (*remaining).min(rows as u64) as usize;
            *remaining -= rows as u64;
        }
        if rows == batch.num_rows() {
            return Some(Ok(batch));
        }
        let output = batch.slice(offset, rows);
        if offset + rows < batch.num_rows() && self.remaining != Some(0) {
            self.pending = Some((batch, offset + rows));
        }
        Some(Ok(output))
    }
}

impl RecordBatchReader for KernelRecordBatchReader {
    fn schema(&self) -> ArrowSchemaRef {
        self.schema.output.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture_table(name: &str) -> String {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/testthat/fixtures/delta")
            .join(name);
        std::fs::canonicalize(path)
            .expect("committed Delta fixture must exist")
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn pinned_kernel_default_engine_constructs() {
        let store = Arc::new(delta_kernel::object_store::memory::InMemory::new());
        let _engine = DefaultEngineBuilder::new(store).build();
        let _snapshot_builder = Snapshot::builder_for("memory:///delta-sharing-r-smoke");
    }

    #[test]
    fn read_options_reject_non_local_or_ambiguous_inputs() {
        for location in ["", "relative/table", "https://example.com/table"] {
            assert!(SnapshotReadOptions::try_new(location.to_string(), None, None, 1_024).is_err());
        }
        assert!(SnapshotReadOptions::try_new(
            "/tmp/table".to_string(),
            Some(vec!["id".to_string(), "ID".to_string()]),
            None,
            1_024,
        )
        .is_err());
        assert!(CdfReadOptions::try_new("/tmp/table".to_string(), None, 2, 1, 1_024,).is_err());
    }

    #[test]
    fn read_options_do_not_impose_arbitrary_size_limits() {
        let columns = (0..10_001).map(|i| format!("column_{i}")).collect();
        assert!(validate_projection(Some(&columns)).is_ok());

        let long_local_path = format!("/{}", "a".repeat(32_768));
        assert!(validate_table_location(&long_local_path).is_ok());
    }

    #[test]
    fn snapshot_reader_preserves_projection_limit_and_batch_size() {
        let options = SnapshotReadOptions::try_new(
            fixture_table("local-table"),
            Some(vec!["group".to_string(), "id".to_string()]),
            Some(5),
            2,
        )
        .unwrap();
        let reader = snapshot_reader(options).unwrap();
        assert_eq!(reader.schema().field(0).name(), "group");
        assert_eq!(reader.schema().field(1).name(), "id");

        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
        assert!(batches.iter().all(|batch| batch.num_rows() <= 2));
    }

    #[test]
    fn compact_versions_must_be_ordered_whole_and_cover_both_bounds() {
        let mut options = CdfReadOptions::try_new(fixture_table("cdf"), None, 3, 80, 1024).unwrap();
        for invalid in [
            &[][..],
            &[0., 80.],
            &[3., 79.],
            &[3., 4., 4., 80.],
            &[3., 20., 5., 80.],
            &[3., 4.5, 80.],
            &[3., f64::NAN, 80.],
        ] {
            assert!(options.set_provider_versions(invalid).is_err());
        }
        options.set_provider_versions(&[3., 4., 80.]).unwrap();
        assert_eq!((options.start_version, options.end_version), (0, 2));
        assert_eq!(options.provider_versions, [3, 4, 80]);
    }

    #[test]
    fn cdf_reader_uses_inclusive_version_bounds() {
        let options = CdfReadOptions::try_new(
            fixture_table("cdf"),
            Some(vec![
                "id".to_string(),
                "_change_type".to_string(),
                "_commit_version".to_string(),
            ]),
            1,
            2,
            2,
        )
        .unwrap();
        let reader = cdf_reader(options).unwrap();
        let names = reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().to_string())
            .collect::<Vec<_>>();
        assert_eq!(names, ["id", "_change_type", "_commit_version"]);

        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
        assert!(batches.iter().all(|batch| batch.num_rows() <= 2));
        let versions = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert!(versions.contains(&1));
        assert!(versions.contains(&2));
        assert!(versions.iter().all(|version| (1..=2).contains(version)));
    }
}
