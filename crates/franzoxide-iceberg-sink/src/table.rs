//! One Iceberg table: buffered data files, commits carrying the Kafka
//! offsets, auto-creation and schema evolution.
//!
//! Exactly once: each commit stores, in the snapshot summary, the next
//! offset of every topic partition whose records it holds
//! (`franzoxide.kafka.offsets.<connector>`). Records below the offset
//! committed in the table are skipped, so records consumed again after a
//! failure (the Kafka offsets are committed after the tables) are not
//! written twice.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use franzoxide_arrow::Options;
use franzoxide_connect_data::{Schema, TopicPartition, Value};
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};
use iceberg::arrow::{
    RecordBatchPartitionSplitter, arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema,
};
use iceberg::spec::{
    DataFile, DataFileFormat, NestedFieldRef, PartitionSpec, Schema as IcebergSchema, Transform,
    Type, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::writer::partitioning::unpartitioned_writer::UnpartitionedWriter;
use iceberg::{NamespaceIdent, TableCreation, TableIdent};

use crate::catalog::{CatalogRef, iceberg_err};

/// Snapshot summary property holding the offsets of a connector.
pub fn offsets_property(connector: &str) -> String {
    format!("franzoxide.kafka.offsets.{connector}")
}

type FileBuilder =
    DataFileWriterBuilder<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

#[allow(clippy::large_enum_variant)] // One writer per table.
enum Writer {
    Unpartitioned(UnpartitionedWriter<FileBuilder>),
    Partitioned(FanoutWriter<FileBuilder>, RecordBatchPartitionSplitter),
}

impl Writer {
    async fn close(self) -> iceberg::Result<Vec<DataFile>> {
        match self {
            Writer::Unpartitioned(w) => w.close().await,
            Writer::Partitioned(w, _) => w.close().await,
        }
    }
}

/// How a table is created when missing.
#[derive(Debug, Clone, Default)]
pub struct CreateOptions {
    pub partition_by: Vec<String>,
    pub properties: HashMap<String, String>,
    pub force_optional: bool,
}

pub struct TableWriter {
    catalog: CatalogRef,
    table: Table,
    connector: String,
    evolve: bool,
    /// Arrow schema of the current table schema (with the field ids).
    arrow: ArrowSchemaRef,
    writer: Option<Writer>,
    files: Vec<DataFile>,
    /// Next offset of the records written since the last commit.
    pending: BTreeMap<TopicPartition, i64>,
    /// Next offset committed in the table, per partition (loaded lazily).
    committed: HashMap<TopicPartition, Option<i64>>,
    /// Connect schemas already checked against the table schema.
    known: Vec<Arc<Schema>>,
}

impl TableWriter {
    /// Loads the table, creating it from `schema` when missing and `create`
    /// is given.
    pub async fn open(
        catalog: CatalogRef,
        name: &str,
        connector: &str,
        evolve: bool,
        schema: Option<&Schema>,
        create: Option<&CreateOptions>,
    ) -> ConnectResult<Self> {
        let ident = table_ident(name)?;
        let exists = catalog
            .namespace_exists(ident.namespace())
            .await
            .map_err(iceberg_err)?
            && catalog.table_exists(&ident).await.map_err(iceberg_err)?;
        let table = if exists {
            catalog.load_table(&ident).await.map_err(iceberg_err)?
        } else {
            let (Some(create), Some(schema)) = (create, schema) else {
                return Err(match create {
                    None => ConnectError::new(format!(
                        "table {name} does not exist (set iceberg.tables.auto-create-enabled)"
                    )),
                    Some(_) => ConnectError::new(format!(
                        "cannot create table {name} from records without a schema"
                    )),
                });
            };
            create_table(&catalog, &ident, schema, create).await?
        };
        let arrow = Arc::new(table_arrow_schema(&table)?);
        Ok(TableWriter {
            catalog,
            table,
            connector: connector.to_owned(),
            evolve,
            arrow,
            writer: None,
            files: Vec::new(),
            pending: BTreeMap::new(),
            committed: HashMap::new(),
            known: Vec::new(),
        })
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Whether the record at `offset` of `tp` is already in the table.
    pub async fn is_committed(&mut self, tp: &TopicPartition, offset: i64) -> ConnectResult<bool> {
        if !self.committed.contains_key(tp) {
            let found = committed_offsets(&self.table, &self.connector, std::slice::from_ref(tp));
            self.committed.insert(tp.clone(), found.get(tp).copied());
        }
        Ok(matches!(self.committed[tp], Some(next) if offset < next))
    }

    /// Forgets the committed offsets of revoked partitions: another task may
    /// commit them before they come back.
    pub fn forget(&mut self, partitions: &[TopicPartition]) {
        for tp in partitions {
            self.committed.remove(tp);
        }
    }

    /// Writes values sharing one Connect schema (`None`: schemaless).
    /// `offsets` are the (partition, offset) of the values.
    pub async fn write(
        &mut self,
        schema: Option<&Arc<Schema>>,
        values: &[Value],
        offsets: &[(TopicPartition, i64)],
    ) -> ConnectResult<()> {
        if values.is_empty() {
            return Ok(());
        }
        if let Some(schema) = schema {
            self.check_schema(schema).await?;
        }
        let batch = match schema {
            Some(s) => franzoxide_arrow::record_batch(self.arrow.clone(), s, values),
            None => franzoxide_arrow::record_batch_schemaless(self.arrow.clone(), values),
        }
        .map_err(|e| {
            ConnectError::new(format!("{}: {e}", self.table.identifier()))
                .with_class("org.apache.kafka.connect.errors.DataException")
        })?;
        self.write_batch(batch).await?;
        for (tp, offset) in offsets {
            let next = self.pending.entry(tp.clone()).or_insert(offset + 1);
            *next = (*next).max(offset + 1);
        }
        Ok(())
    }

    async fn write_batch(&mut self, batch: RecordBatch) -> ConnectResult<()> {
        if self.writer.is_none() {
            self.writer = Some(self.new_writer()?);
        }
        match self.writer.as_mut().expect("writer") {
            Writer::Unpartitioned(w) => w.write(batch).await.map_err(iceberg_err),
            Writer::Partitioned(w, splitter) => {
                for (key, part) in splitter.split(&batch).map_err(iceberg_err)? {
                    w.write(key, part).await.map_err(iceberg_err)?;
                }
                Ok(())
            }
        }
    }

    fn new_writer(&self) -> ConnectResult<Writer> {
        let metadata = self.table.metadata();
        let schema = metadata.current_schema().clone();
        let parquet = ParquetWriterBuilder::from_table_properties(
            &metadata.table_properties(),
            schema.clone(),
        )
        .map_err(iceberg_err)?;
        let names = DefaultFileNameGenerator::new(
            format!("{}-{}", self.connector, uuid::Uuid::new_v4()),
            None,
            DataFileFormat::Parquet,
        );
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            parquet,
            self.table.file_io().clone(),
            DefaultLocationGenerator::new(metadata).map_err(iceberg_err)?,
            names,
        );
        let builder = DataFileWriterBuilder::new(rolling);
        let spec = metadata.default_partition_spec().clone();
        Ok(if spec.is_unpartitioned() {
            Writer::Unpartitioned(UnpartitionedWriter::new(builder))
        } else {
            let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(schema, spec)
                .map_err(iceberg_err)?;
            Writer::Partitioned(FanoutWriter::new(builder), splitter)
        })
    }

    async fn close_writer(&mut self) -> ConnectResult<()> {
        if let Some(w) = self.writer.take() {
            self.files.extend(w.close().await.map_err(iceberg_err)?);
        }
        Ok(())
    }

    /// Adds the fields of `schema` missing from the table (when schema
    /// evolution is on).
    async fn check_schema(&mut self, schema: &Arc<Schema>) -> ConnectResult<()> {
        if self
            .known
            .iter()
            .any(|k| Arc::ptr_eq(k, schema) || **k == **schema)
        {
            return Ok(());
        }
        if self.evolve {
            let incoming = iceberg_schema(schema, true)?;
            let mut columns = Vec::new();
            missing_columns(
                None,
                self.table.metadata().current_schema().as_struct().fields(),
                incoming.as_struct().fields(),
                &mut columns,
            );
            if !columns.is_empty() {
                // Files written so far keep the previous schema.
                self.close_writer().await?;
                tracing::info!(
                    table = %self.table.identifier(),
                    columns = ?columns.iter().map(|(p, f)| (p.clone(), f.name.clone())).collect::<Vec<_>>(),
                    "adding columns"
                );
                let tx = Transaction::new(&self.table);
                let mut action = tx.update_schema();
                for (parent, field) in columns {
                    let name = field.name.clone();
                    let ty = (*field.field_type).clone();
                    action = action.add_column(match parent {
                        Some(p) => AddColumn::builder()
                            .parent(p)
                            .name(name)
                            .field_type(ty)
                            .build(),
                        None => AddColumn::optional(name, ty),
                    });
                }
                let tx = action.apply(tx).map_err(iceberg_err)?;
                self.table = tx.commit(&*self.catalog).await.map_err(iceberg_err)?;
                self.arrow = Arc::new(table_arrow_schema(&self.table)?);
            }
        }
        self.known.push(schema.clone());
        Ok(())
    }

    /// Whether data files wait for a commit.
    pub fn has_pending(&self) -> bool {
        self.writer.is_some() || !self.files.is_empty()
    }

    /// Commits the data files written since the last commit, with their
    /// offsets. Returns the offsets committed.
    pub async fn commit(&mut self) -> ConnectResult<BTreeMap<TopicPartition, i64>> {
        self.close_writer().await?;
        if self.files.is_empty() {
            return Ok(BTreeMap::new());
        }
        let offsets: serde_json::Map<String, serde_json::Value> = self
            .pending
            .iter()
            .map(|(tp, o)| (format!("{}/{}", tp.topic, tp.partition), (*o).into()))
            .collect();
        let properties = HashMap::from([(
            offsets_property(&self.connector),
            serde_json::Value::Object(offsets).to_string(),
        )]);
        let count = self.files.len();
        let tx = Transaction::new(&self.table);
        let action = tx
            .fast_append()
            .add_data_files(self.files.clone())
            .set_snapshot_properties(properties);
        let tx = action.apply(tx).map_err(iceberg_err)?;
        self.table = tx.commit(&*self.catalog).await.map_err(iceberg_err)?;
        self.files.clear();
        let committed = std::mem::take(&mut self.pending);
        for (tp, o) in &committed {
            self.committed.insert(tp.clone(), Some(*o));
        }
        tracing::info!(table = %self.table.identifier(), files = count, "committed");
        Ok(committed)
    }

    /// Drops the uncommitted data (the records will be consumed again).
    pub fn abort(&mut self) {
        self.writer = None;
        self.files.clear();
        self.pending.clear();
    }
}

/// Offsets committed by `connector` for `partitions`, from the newest
/// snapshot to the oldest.
pub fn committed_offsets(
    table: &Table,
    connector: &str,
    partitions: &[TopicPartition],
) -> BTreeMap<TopicPartition, i64> {
    let key = offsets_property(connector);
    let mut found = BTreeMap::new();
    let metadata = table.metadata();
    let mut snapshot = metadata.current_snapshot().cloned();
    while let Some(s) = snapshot {
        if found.len() == partitions.len() {
            break;
        }
        if let Some(json) = s.summary().additional_properties.get(&key)
            && let Ok(serde_json::Value::Object(map)) = serde_json::from_str(json)
        {
            for tp in partitions {
                if found.contains_key(tp) {
                    continue;
                }
                if let Some(o) = map
                    .get(&format!("{}/{}", tp.topic, tp.partition))
                    .and_then(|v| v.as_i64())
                {
                    found.insert(tp.clone(), o);
                }
            }
        }
        snapshot = s
            .parent_snapshot_id()
            .and_then(|id| metadata.snapshot_by_id(id).cloned());
    }
    found
}

/// `db.table` or `ns1.ns2.table`.
pub fn table_ident(name: &str) -> ConnectResult<TableIdent> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() < 2 || parts.iter().any(|p| p.is_empty()) {
        return Err(ConnectError::new(format!(
            "invalid table name {name}, expected <namespace>.<table>"
        )));
    }
    TableIdent::from_strs(parts).map_err(iceberg_err)
}

fn table_arrow_schema(table: &Table) -> ConnectResult<ArrowSchema> {
    schema_to_arrow_schema(table.metadata().current_schema()).map_err(iceberg_err)
}

/// The Iceberg schema of a Connect schema, with fresh field ids.
pub fn iceberg_schema(schema: &Schema, force_optional: bool) -> ConnectResult<IcebergSchema> {
    if !schema.is_struct() {
        return Err(ConnectError::new(format!(
            "records must be structs to create or evolve tables, not {:?}",
            schema.schema_type
        )));
    }
    let mut arrow = franzoxide_arrow::arrow_schema(schema, &Options::ICEBERG);
    if force_optional {
        arrow = ArrowSchema::new(
            arrow
                .fields()
                .iter()
                .map(|f| nullable(f))
                .collect::<Vec<_>>(),
        );
    }
    arrow_schema_to_schema_auto_assign_ids(&arrow).map_err(iceberg_err)
}

fn nullable(field: &Field) -> Field {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(Fields::from(
            fields.iter().map(|f| nullable(f)).collect::<Vec<_>>(),
        )),
        DataType::List(item) => DataType::List(Arc::new(nullable(item))),
        other => other.clone(),
    };
    field.clone().with_data_type(data_type).with_nullable(true)
}

/// Fields of `incoming` missing from `current`, recursively in structs, as
/// (parent path, field).
fn missing_columns(
    parent: Option<&str>,
    current: &[NestedFieldRef],
    incoming: &[NestedFieldRef],
    out: &mut Vec<(Option<String>, NestedFieldRef)>,
) {
    for field in incoming {
        match current.iter().find(|f| f.name == field.name) {
            None => out.push((parent.map(str::to_owned), field.clone())),
            Some(existing) => {
                if let (Type::Struct(a), Type::Struct(b)) =
                    (&*existing.field_type, &*field.field_type)
                {
                    let path = match parent {
                        Some(p) => format!("{p}.{}", field.name),
                        None => field.name.clone(),
                    };
                    missing_columns(Some(&path), a.fields(), b.fields(), out);
                }
            }
        }
    }
}

async fn create_table(
    catalog: &CatalogRef,
    ident: &TableIdent,
    schema: &Schema,
    options: &CreateOptions,
) -> ConnectResult<Table> {
    let iceberg = iceberg_schema(schema, options.force_optional)?;
    let spec = partition_spec(&iceberg, &options.partition_by)?;
    let namespace: &NamespaceIdent = ident.namespace();
    if !catalog
        .namespace_exists(namespace)
        .await
        .map_err(iceberg_err)?
    {
        if let Err(e) = catalog.create_namespace(namespace, HashMap::new()).await {
            // Created meanwhile by another task.
            if !catalog
                .namespace_exists(namespace)
                .await
                .map_err(iceberg_err)?
            {
                return Err(iceberg_err(e));
            }
        }
    }
    let creation = TableCreation::builder()
        .name(ident.name().to_owned())
        .schema(iceberg)
        .partition_spec(spec)
        .properties(options.properties.clone())
        .build();
    tracing::info!(table = %ident, "creating table");
    match catalog.create_table(namespace, creation).await {
        Ok(t) => Ok(t),
        // Created meanwhile by another task.
        Err(e) => match catalog.table_exists(ident).await {
            Ok(true) => catalog.load_table(ident).await.map_err(iceberg_err),
            _ => Err(iceberg_err(e)),
        },
    }
}

/// Partition spec from the Java connector syntax: `col`, `identity(col)`,
/// `years(ts)`, `months(ts)`, `days(ts)`, `hours(ts)`, `bucket(16, id)` /
/// `bucket(id, 16)`, `truncate(10, s)` / `truncate(s, 10)`.
pub fn partition_spec(
    schema: &IcebergSchema,
    terms: &[String],
) -> ConnectResult<UnboundPartitionSpec> {
    // The Java REST catalogs require the spec id.
    let mut builder = UnboundPartitionSpec::builder().with_spec_id(0);
    for term in terms {
        let (column, transform, suffix) = parse_term(term)?;
        let field = schema.field_by_name(&column).ok_or_else(|| {
            ConnectError::new(format!("partition column {column} is not in the schema"))
        })?;
        let name = match suffix {
            None => column.replace('.', "_"),
            Some(s) => format!("{}_{s}", column.replace('.', "_")),
        };
        builder = builder
            .add_partition_field(field.id, name, transform)
            .map_err(iceberg_err)?;
    }
    let spec = builder.build();
    // Validates the transforms against the column types.
    PartitionSpec::builder(Arc::new(schema.clone()))
        .add_unbound_fields(spec.fields().iter().cloned())
        .and_then(|b| b.build())
        .map_err(|e| ConnectError::new(format!("invalid partition spec {terms:?}: {e}")))?;
    Ok(spec)
}

fn parse_term(term: &str) -> ConnectResult<(String, Transform, Option<&'static str>)> {
    let term = term.trim();
    let Some((func, rest)) = term.split_once('(') else {
        return Ok((term.to_owned(), Transform::Identity, None));
    };
    let args: Vec<&str> = rest
        .trim_end()
        .strip_suffix(')')
        .ok_or_else(|| ConnectError::new(format!("invalid partition term {term}")))?
        .split(',')
        .map(str::trim)
        .collect();
    let func = func.trim().to_ascii_lowercase();
    let one = |suffix| match args.as_slice() {
        [c] => Ok(((*c).to_owned(), suffix)),
        _ => Err(ConnectError::new(format!("invalid partition term {term}"))),
    };
    let with_width = || match args.as_slice() {
        [a, b] => match (a.parse::<u32>(), b.parse::<u32>()) {
            (Ok(n), Err(_)) => Ok(((*b).to_owned(), n)),
            (Err(_), Ok(n)) => Ok(((*a).to_owned(), n)),
            _ => Err(ConnectError::new(format!("invalid partition term {term}"))),
        },
        _ => Err(ConnectError::new(format!("invalid partition term {term}"))),
    };
    Ok(match func.as_str() {
        "identity" => {
            let (c, _) = one(None)?;
            (c, Transform::Identity, None)
        }
        "year" | "years" => {
            let (c, s) = one(Some("year"))?;
            (c, Transform::Year, s)
        }
        "month" | "months" => {
            let (c, s) = one(Some("month"))?;
            (c, Transform::Month, s)
        }
        "day" | "days" => {
            let (c, s) = one(Some("day"))?;
            (c, Transform::Day, s)
        }
        "hour" | "hours" => {
            let (c, s) = one(Some("hour"))?;
            (c, Transform::Hour, s)
        }
        "bucket" => {
            let (c, n) = with_width()?;
            (c, Transform::Bucket(n), Some("bucket"))
        }
        "truncate" => {
            let (c, n) = with_width()?;
            (c, Transform::Truncate(n), Some("trunc"))
        }
        other => {
            // Anything else iceberg-rust parses, e.g. `void(col)`.
            let t = Transform::from_str(other).map_err(|e| {
                ConnectError::new(format!("invalid partition transform {other}: {e}"))
            })?;
            let (c, _) = one(None)?;
            (c, t, None)
        }
    })
}
