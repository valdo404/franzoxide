//! `io.confluent.connect.protobuf.ProtobufConverter`: Confluent wire format
//! (magic byte, schema id, message indexes, Protobuf message) with `.proto`
//! schemas registered as `schemaType: PROTOBUF`, mapped to Connect schemas
//! like `ProtobufData`.
//!
//! Schemas are compiled at runtime with `protox` (imports come from the
//! registry references, the well-known types and the Confluent/Google
//! types bundled here) and messages are handled with `prost-reflect`.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{
    Schema, SchemaBuilder, SchemaRef, SchemaType, Struct, Value, logical,
};
use prost::Message as _;
use prost_reflect::{
    Cardinality, DescriptorPool, DynamicMessage, EnumDescriptor, FieldDescriptor, Kind, MapKey,
    MessageDescriptor, ReflectMessage as _, Value as PValue,
};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

use crate::registry::{
    RegisteredSchema, SchemaReference, SchemaRegistry, SchemaType as RegistryType, SerdeConfig,
    frame, unframe,
};
use crate::{Converter, ConverterError, Headers, Result, SchemaAndValue};

/// Parameter carrying the enum name of a `STRING` schema.
pub const ENUM: &str = "io.confluent.connect.protobuf.Enum";
/// Struct name of a `oneof`.
pub const UNION: &str = "io.confluent.connect.protobuf.Union";
/// Parameter carrying the original Protobuf scalar type (`uint32`, `sint64`...).
pub const PROTOBUF_TYPE: &str = "io.confluent.connect.protobuf.Type";
const MAIN_FILE: &str = "franzoxide_schema.proto";
const CACHE_LIMIT: usize = 1000;
const MAX_REFERENCE_DEPTH: usize = 32;

/// Known dependencies the registry does not need to hold (Confluent bundles
/// them in `ProtobufSchema`); the `google/protobuf` ones come from protox.
const BUNDLED: &[(&str, &str)] = &[
    (
        "google/type/date.proto",
        "syntax = \"proto3\";\npackage google.type;\nmessage Date { int32 year = 1; int32 month = 2; int32 day = 3; }\n",
    ),
    (
        "google/type/timeofday.proto",
        "syntax = \"proto3\";\npackage google.type;\nmessage TimeOfDay { int32 hours = 1; int32 minutes = 2; int32 seconds = 3; int32 nanos = 4; }\n",
    ),
    (
        "confluent/type/decimal.proto",
        "syntax = \"proto3\";\npackage confluent.type;\nmessage Decimal { bytes value = 1; uint32 precision = 2; int32 scale = 3; }\n",
    ),
    (
        "confluent/meta.proto",
        "syntax = \"proto3\";\npackage confluent;\nimport \"google/protobuf/descriptor.proto\";\nmessage Meta { string doc = 1; map<string, string> params = 2; repeated string tags = 3; }\nextend google.protobuf.FileOptions { Meta file_meta = 1088; }\nextend google.protobuf.MessageOptions { Meta message_meta = 1088; }\nextend google.protobuf.FieldOptions { Meta field_meta = 1088; }\nextend google.protobuf.EnumOptions { Meta enum_meta = 1088; }\nextend google.protobuf.EnumValueOptions { Meta enum_value_meta = 1088; }\n",
    ),
];

/// Sources by import name.
struct MemoryResolver(HashMap<String, String>);

impl FileResolver for MemoryResolver {
    fn open_file(&self, name: &str) -> std::result::Result<File, protox::Error> {
        match self.0.get(name) {
            Some(source) => File::from_source(name, source),
            None => Err(protox::Error::file_not_found(name)),
        }
    }
}

/// Compiles a main file and its imports into a descriptor pool.
fn compile(main: &str, imports: HashMap<String, String>) -> Result<DescriptorPool> {
    let mut files: HashMap<String, String> = BUNDLED
        .iter()
        .map(|(n, s)| ((*n).to_owned(), (*s).to_owned()))
        .collect();
    files.extend(imports);
    files.insert(MAIN_FILE.to_owned(), main.to_owned());
    let mut chain = ChainFileResolver::new();
    chain.add(MemoryResolver(files));
    chain.add(GoogleFileResolver::new());
    let mut compiler = protox::Compiler::with_file_resolver(chain);
    compiler.include_imports(true);
    compiler
        .open_file(MAIN_FILE)
        .map_err(|e| ConverterError::data(format!("invalid Protobuf schema: {e}")))?;
    Ok(compiler.descriptor_pool())
}

fn main_messages(pool: &DescriptorPool) -> Result<Vec<MessageDescriptor>> {
    let file = pool
        .get_file_by_name(MAIN_FILE)
        .ok_or_else(|| ConverterError::data("compiled schema has no main file"))?;
    Ok(file.messages().collect())
}

// ---------------------------------------------------------------------
// Message indexes
// ---------------------------------------------------------------------

fn write_varint(out: &mut Vec<u8>, v: i32) {
    let mut z = ((v << 1) ^ (v >> 31)) as u32;
    while z >= 0x80 {
        out.push((z as u8) | 0x80);
        z >>= 7;
    }
    out.push(z as u8);
}

fn read_varint(buf: &mut &[u8]) -> Result<i32> {
    let mut z: u32 = 0;
    for shift in (0..35).step_by(7) {
        let (&b, rest) = buf
            .split_first()
            .ok_or_else(|| ConverterError::data("truncated Protobuf message indexes"))?;
        *buf = rest;
        z |= u32::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(((z >> 1) as i32) ^ -((z & 1) as i32));
        }
    }
    Err(ConverterError::data(
        "invalid varint in Protobuf message indexes",
    ))
}

/// Confluent message indexes: `[0]` is written as a single `0`.
pub fn encode_indexes(indexes: &[i32]) -> Vec<u8> {
    let mut out = Vec::new();
    if indexes == [0] {
        out.push(0);
        return out;
    }
    write_varint(&mut out, indexes.len() as i32);
    for i in indexes {
        write_varint(&mut out, *i);
    }
    out
}

pub fn decode_indexes(buf: &mut &[u8]) -> Result<Vec<i32>> {
    let n = read_varint(buf)?;
    if n == 0 {
        return Ok(vec![0]);
    }
    if !(0..=100).contains(&n) {
        return Err(ConverterError::data(format!(
            "invalid message index count {n}"
        )));
    }
    (0..n).map(|_| read_varint(buf)).collect()
}

fn message_at(messages: &[MessageDescriptor], indexes: &[i32]) -> Result<MessageDescriptor> {
    let not_found = || ConverterError::data(format!("no message at indexes {indexes:?}"));
    let (first, rest) = indexes.split_first().ok_or_else(not_found)?;
    let mut msg = messages
        .get(*first as usize)
        .cloned()
        .ok_or_else(not_found)?;
    for i in rest {
        let child = msg.child_messages().nth(*i as usize);
        msg = child.ok_or_else(not_found)?;
    }
    Ok(msg)
}

// ---------------------------------------------------------------------
// Converter
// ---------------------------------------------------------------------

struct Reader {
    pool: DescriptorPool,
    messages: Vec<MessageDescriptor>,
    schemas: Mutex<HashMap<String, SchemaRef>>,
}

struct Writer {
    id: i32,
    descriptor: MessageDescriptor,
    schema: SchemaRef,
}

/// Protobuf converter backed by a Schema Registry.
pub struct ProtobufConverter {
    serde: SerdeConfig,
    readers: Mutex<HashMap<i32, Arc<Reader>>>,
    writers: Mutex<HashMap<(String, String), Arc<Writer>>>,
}

impl ProtobufConverter {
    pub fn configure(config: &ConfigMap, is_key: bool) -> Result<Self> {
        Ok(Self::new(SerdeConfig::parse(config, is_key)?))
    }

    pub fn with_registry(registry: Arc<dyn SchemaRegistry>, is_key: bool) -> Self {
        Self::new(SerdeConfig::with_registry(registry, is_key))
    }

    fn new(serde: SerdeConfig) -> Self {
        ProtobufConverter {
            serde,
            readers: Mutex::default(),
            writers: Mutex::default(),
        }
    }

    /// Fetches the sources of `references`, recursively.
    async fn imports(
        &self,
        references: &[SchemaReference],
        out: &mut HashMap<String, String>,
        depth: usize,
    ) -> Result<()> {
        if depth > MAX_REFERENCE_DEPTH {
            return Err(ConverterError::data(
                "Protobuf schema references nested too deeply",
            ));
        }
        for r in references {
            if out.contains_key(&r.name) {
                continue;
            }
            let (_, schema) = self.serde.registry.version(&r.subject, r.version).await?;
            out.insert(r.name.clone(), schema.schema.clone());
            Box::pin(self.imports(&schema.references, out, depth + 1)).await?;
        }
        Ok(())
    }

    async fn reader(&self, id: i32) -> Result<Arc<Reader>> {
        if let Some(r) = self.readers.lock().expect("protobuf cache").get(&id) {
            return Ok(r.clone());
        }
        let registered = self.serde.registry.schema_by_id(id).await?;
        if registered.schema_type != RegistryType::Protobuf {
            return Err(ConverterError::data(format!(
                "schema {id} is a {:?} schema, not Protobuf",
                registered.schema_type
            )));
        }
        let mut imports = HashMap::new();
        self.imports(&registered.references, &mut imports, 0)
            .await?;
        let pool = compile(&registered.schema, imports)?;
        let messages = main_messages(&pool)?;
        let r = Arc::new(Reader {
            pool,
            messages,
            schemas: Mutex::default(),
        });
        let mut cache = self.readers.lock().expect("protobuf cache");
        if cache.len() >= CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(id, r.clone());
        Ok(r)
    }

    async fn writer(&self, subject: &str, schema: &SchemaRef) -> Result<Arc<Writer>> {
        let proto = ProtoWriter::generate(schema)?;
        let key = (subject.to_owned(), proto.source.clone());
        if let Some(w) = self.writers.lock().expect("protobuf cache").get(&key) {
            return Ok(w.clone());
        }
        let pool = compile(&proto.source, HashMap::new())?;
        let descriptor = main_messages(&pool)?
            .into_iter()
            .next()
            .ok_or_else(|| ConverterError::data("generated schema has no message"))?;
        let mut registered = RegisteredSchema::new(RegistryType::Protobuf, proto.source.clone());
        // Bundled dependencies are known to the registry: no references.
        registered.references = Vec::new();
        let (id, latest) = self.serde.writer_id(subject, &registered).await?;
        let (descriptor, schema) = match latest {
            // use.latest.version: write with the registered schema.
            Some(latest) => {
                let mut imports = HashMap::new();
                self.imports(&latest.references, &mut imports, 0).await?;
                let pool = compile(&latest.schema, imports)?;
                let d = main_messages(&pool)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| ConverterError::data("latest schema has no message"))?;
                let s = message_schema(&d, &mut HashMap::new(), true)?;
                (d, s)
            }
            None => (descriptor, schema.clone()),
        };
        let w = Arc::new(Writer {
            id,
            descriptor,
            schema,
        });
        let mut cache = self.writers.lock().expect("protobuf cache");
        if cache.len() >= CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(key, w.clone());
        Ok(w)
    }
}

#[async_trait]
impl Converter for ProtobufConverter {
    async fn from_connect_data(
        &self,
        topic: &str,
        _headers: &Headers,
        schema: Option<&SchemaRef>,
        value: &Value,
    ) -> Result<Option<Vec<u8>>> {
        if value.is_null() {
            return Ok(None);
        }
        let schema = schema.ok_or_else(|| {
            ConverterError::data("ProtobufConverter requires a schema for non-null values")
        })?;
        if schema.schema_type != SchemaType::Struct {
            return Err(ConverterError::data(format!(
                "ProtobufConverter requires a struct, got {}",
                schema.schema_type
            )));
        }
        let subject = self.serde.subject(topic, schema.name.as_deref())?;
        let w = self.writer(&subject, schema).await?;
        let msg = to_message(&w.descriptor, &w.schema, value)?;
        Ok(Some(frame(
            w.id,
            &encode_indexes(&[0]),
            &msg.encode_to_vec(),
        )))
    }

    async fn to_connect_data(
        &self,
        topic: &str,
        _headers: &Headers,
        data: Option<&[u8]>,
    ) -> Result<SchemaAndValue> {
        let Some(bytes) = data else {
            return Ok(SchemaAndValue::null());
        };
        let (id, mut body) = unframe(topic, "Protobuf", bytes)?;
        let indexes = decode_indexes(&mut body)?;
        let reader = self.reader(id).await?;
        let descriptor = message_at(&reader.messages, &indexes)?;
        let msg = DynamicMessage::decode(descriptor.clone(), body).map_err(|e| {
            ConverterError::data(format!(
                "Failed to deserialize Protobuf data for topic {topic}: {e}"
            ))
        })?;
        let schema = {
            let mut cache = reader.schemas.lock().expect("protobuf cache");
            match cache.get(descriptor.full_name()) {
                Some(s) => s.clone(),
                None => {
                    let s = message_schema(&descriptor, &mut HashMap::new(), false)?;
                    cache.insert(descriptor.full_name().to_owned(), s.clone());
                    s
                }
            }
        };
        let _ = &reader.pool;
        let value = message_value(&schema, &msg)?;
        Ok(SchemaAndValue::new(Some(schema), value))
    }
}

// ---------------------------------------------------------------------
// Protobuf -> Connect schema
// ---------------------------------------------------------------------

fn wrapper_type(name: &str) -> Option<SchemaType> {
    Some(match name {
        "google.protobuf.DoubleValue" => SchemaType::Float64,
        "google.protobuf.FloatValue" => SchemaType::Float32,
        "google.protobuf.Int64Value"
        | "google.protobuf.UInt64Value"
        | "google.protobuf.UInt32Value" => SchemaType::Int64,
        "google.protobuf.Int32Value" => SchemaType::Int32,
        "google.protobuf.BoolValue" => SchemaType::Boolean,
        "google.protobuf.StringValue" => SchemaType::String,
        "google.protobuf.BytesValue" => SchemaType::Bytes,
        _ => return None,
    })
}

fn enum_schema(e: &EnumDescriptor) -> SchemaBuilder {
    let mut b = SchemaBuilder::new(SchemaType::String).parameter(ENUM, e.full_name());
    for v in e.values() {
        b = b.parameter(format!("{ENUM}.{}", v.name()), v.number().to_string());
    }
    b
}

/// Connect schema of a field kind (without cardinality).
fn kind_schema(
    kind: &Kind,
    seen: &mut HashMap<String, usize>,
    generated: bool,
) -> Result<SchemaBuilder> {
    let scalar = |t: SchemaType, proto: Option<&str>| {
        let b = SchemaBuilder::new(t);
        match proto {
            Some(p) if !generated => b.parameter(PROTOBUF_TYPE, p),
            _ => b,
        }
    };
    Ok(match kind {
        Kind::Double => scalar(SchemaType::Float64, None),
        Kind::Float => scalar(SchemaType::Float32, None),
        Kind::Int32 => scalar(SchemaType::Int32, None),
        Kind::Sint32 => scalar(SchemaType::Int32, Some("sint32")),
        Kind::Sfixed32 => scalar(SchemaType::Int32, Some("sfixed32")),
        Kind::Int64 => scalar(SchemaType::Int64, None),
        Kind::Sint64 => scalar(SchemaType::Int64, Some("sint64")),
        Kind::Sfixed64 => scalar(SchemaType::Int64, Some("sfixed64")),
        Kind::Uint32 => scalar(SchemaType::Int64, Some("uint32")),
        Kind::Fixed32 => scalar(SchemaType::Int64, Some("fixed32")),
        Kind::Uint64 => scalar(SchemaType::Int64, Some("uint64")),
        Kind::Fixed64 => scalar(SchemaType::Int64, Some("fixed64")),
        Kind::Bool => scalar(SchemaType::Boolean, None),
        Kind::String => scalar(SchemaType::String, None),
        Kind::Bytes => scalar(SchemaType::Bytes, None),
        Kind::Enum(e) => enum_schema(e),
        Kind::Message(m) => match m.full_name() {
            "google.protobuf.Timestamp" => logical::timestamp_builder(),
            "google.type.Date" => logical::date_builder(),
            "google.type.TimeOfDay" => logical::time_builder(),
            name => match wrapper_type(name) {
                Some(t) => SchemaBuilder::new(t),
                None => {
                    let s = message_schema(m, seen, generated)?;
                    return Ok(s.to_builder());
                }
            },
        },
    })
}

fn field_schema(
    f: &FieldDescriptor,
    seen: &mut HashMap<String, usize>,
    generated: bool,
) -> Result<SchemaRef> {
    if f.is_map() {
        let Kind::Message(entry) = f.kind() else {
            return Err(ConverterError::data("map field without entry message"));
        };
        let k = entry.map_entry_key_field();
        let v = entry.map_entry_value_field();
        let key = kind_schema(&k.kind(), seen, generated)?.build();
        let value = kind_schema(&v.kind(), seen, generated)?.optional().build();
        return Ok(SchemaBuilder::map(key, value).optional().build());
    }
    let item = kind_schema(&f.kind(), seen, generated)?;
    if f.is_list() {
        return Ok(SchemaBuilder::array(item.build()).optional().build());
    }
    Ok(item.optional().build())
}

/// Connect struct schema of a message; `oneof`s become `<name>_0` unions.
pub fn message_schema(
    m: &MessageDescriptor,
    seen: &mut HashMap<String, usize>,
    generated: bool,
) -> Result<SchemaRef> {
    let depth = seen.entry(m.full_name().to_owned()).or_insert(0);
    *depth += 1;
    if *depth > 1 {
        return Err(ConverterError::data(format!(
            "recursive Protobuf message {} cannot be mapped to a Connect schema",
            m.full_name()
        )));
    }
    let mut b = SchemaBuilder::struct_().name(m.full_name());
    let mut done_oneofs = BTreeSet::new();
    for f in m.fields() {
        match f.containing_oneof().filter(|o| !o.is_synthetic()) {
            Some(o) => {
                if !done_oneofs.insert(o.name().to_owned()) {
                    continue;
                }
                let mut u = SchemaBuilder::struct_().name(UNION).optional();
                for alt in o.fields() {
                    u = u.field(alt.name(), field_schema(&alt, seen, generated)?);
                }
                b = b.field(format!("{}_0", o.name()), u.build());
            }
            None => b = b.field(f.name(), field_schema(&f, seen, generated)?),
        }
    }
    if let Some(d) = seen.get_mut(m.full_name()) {
        *d -= 1;
    }
    Ok(b.build())
}

// ---------------------------------------------------------------------
// Protobuf -> Connect values
// ---------------------------------------------------------------------

fn message_value(schema: &SchemaRef, msg: &DynamicMessage) -> Result<Value> {
    let d = msg.descriptor();
    let mut s = Struct::new(schema.clone());
    for field in &schema.fields {
        if field.schema.name.as_deref() == Some(UNION) {
            let oneof = field.name.trim_end_matches("_0");
            let mut u = Struct::new(field.schema.clone());
            if let Some(o) = d.oneofs().find(|o| o.name() == oneof) {
                for alt in o.fields() {
                    if msg.has_field(&alt) {
                        let sch = field.schema.field(alt.name()).map(|f| &f.schema);
                        let v = field_value(sch, &alt, &msg.get_field(&alt))?;
                        u.put(alt.name(), v)?;
                    }
                }
            }
            s.put(&field.name, Value::Struct(u))?;
            continue;
        }
        let Some(fd) = d.get_field_by_name(&field.name) else {
            continue;
        };
        let present = msg.has_field(&fd)
            || !(fd.supports_presence() || matches!(fd.kind(), Kind::Message(_)));
        let v = if present || fd.is_list() || fd.is_map() {
            field_value(Some(&field.schema), &fd, &msg.get_field(&fd))?
        } else {
            Value::Null
        };
        s.put(&field.name, v)?;
    }
    Ok(Value::Struct(s))
}

fn field_value(schema: Option<&SchemaRef>, fd: &FieldDescriptor, v: &PValue) -> Result<Value> {
    let schema = schema.ok_or_else(|| ConverterError::data("missing field schema"))?;
    match v {
        PValue::List(items) => {
            let item_schema = schema.value_schema.as_ref();
            Ok(Value::Array(
                items
                    .iter()
                    .map(|i| scalar_value(item_schema, &fd.kind(), i))
                    .collect::<Result<_>>()?,
            ))
        }
        PValue::Map(entries) => {
            let Kind::Message(entry) = fd.kind() else {
                return Err(ConverterError::data("map field without entry message"));
            };
            let vk = entry.map_entry_value_field().kind();
            let mut out: Vec<(Value, Value)> = entries
                .iter()
                .map(|(k, v)| {
                    Ok((
                        map_key_value(k),
                        scalar_value(schema.value_schema.as_ref(), &vk, v)?,
                    ))
                })
                .collect::<Result<_>>()?;
            out.sort_by(|a, b| format!("{:?}", a.0).cmp(&format!("{:?}", b.0)));
            Ok(Value::Map(out))
        }
        other => scalar_value(Some(schema), &fd.kind(), other),
    }
}

fn map_key_value(k: &MapKey) -> Value {
    match k {
        MapKey::Bool(b) => Value::Boolean(*b),
        MapKey::I32(i) => Value::Int32(*i),
        MapKey::I64(i) => Value::Int64(*i),
        MapKey::U32(i) => Value::Int64(i64::from(*i)),
        MapKey::U64(i) => Value::Int64(*i as i64),
        MapKey::String(s) => Value::String(s.clone()),
    }
}

fn scalar_value(schema: Option<&SchemaRef>, kind: &Kind, v: &PValue) -> Result<Value> {
    Ok(match v {
        PValue::Bool(b) => Value::Boolean(*b),
        PValue::I32(i) => Value::Int32(*i),
        PValue::I64(i) => Value::Int64(*i),
        PValue::U32(i) => Value::Int64(i64::from(*i)),
        PValue::U64(i) => Value::Int64(*i as i64),
        PValue::F32(f) => Value::Float32(*f),
        PValue::F64(f) => Value::Float64(*f),
        PValue::String(s) => Value::String(s.clone()),
        PValue::Bytes(b) => Value::Bytes(b.to_vec()),
        PValue::EnumNumber(n) => match kind {
            Kind::Enum(e) => Value::String(
                e.get_value(*n)
                    .map_or_else(|| n.to_string(), |v| v.name().to_owned()),
            ),
            _ => Value::Int32(*n),
        },
        PValue::Message(m) => {
            let get = |name: &str| m.get_field_by_name(name).map(|v| v.into_owned());
            let int = |name: &str| match get(name) {
                Some(PValue::I32(i)) => i64::from(i),
                Some(PValue::I64(i)) => i,
                _ => 0,
            };
            match m.descriptor().full_name() {
                "google.protobuf.Timestamp" => {
                    Value::Int64(int("seconds") * 1000 + int("nanos") / 1_000_000)
                }
                "google.type.Date" => {
                    let date = chrono::NaiveDate::from_ymd_opt(
                        int("year") as i32,
                        int("month") as u32,
                        int("day") as u32,
                    )
                    .ok_or_else(|| ConverterError::data("invalid google.type.Date"))?;
                    logical::date_value(date)
                }
                "google.type.TimeOfDay" => Value::Int32(
                    (int("hours") * 3_600_000
                        + int("minutes") * 60_000
                        + int("seconds") * 1000
                        + int("nanos") / 1_000_000) as i32,
                ),
                name if wrapper_type(name).is_some() => match get("value") {
                    Some(inner) => scalar_value(schema, &Kind::Bool, &inner)?,
                    None => Value::Null,
                },
                _ => {
                    let schema =
                        schema.ok_or_else(|| ConverterError::data("missing message schema"))?;
                    message_value(schema, m)?
                }
            }
        }
        PValue::List(_) | PValue::Map(_) => {
            return Err(ConverterError::data(
                "nested repeated fields are not supported",
            ));
        }
    })
}

// ---------------------------------------------------------------------
// Connect schema -> .proto
// ---------------------------------------------------------------------

/// Generates a proto3 file for a Connect struct schema.
struct ProtoWriter {
    source: String,
    imports: BTreeSet<&'static str>,
}

fn proto_ident(s: &str) -> String {
    let mut out: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() || out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

fn message_name(schema: &Schema, fallback: &str) -> String {
    let base = schema
        .name
        .as_deref()
        .and_then(|n| n.rsplit('.').next())
        .unwrap_or(fallback);
    let mut name = proto_ident(base);
    if let Some(first) = name.get(..1) {
        name.replace_range(..1, &first.to_ascii_uppercase());
    }
    name
}

impl ProtoWriter {
    fn generate(schema: &Schema) -> Result<Self> {
        let mut w = ProtoWriter {
            source: String::new(),
            imports: BTreeSet::new(),
        };
        let name = message_name(schema, "ConnectDefault1");
        let mut body = String::new();
        w.message(schema, &name, 0, &mut body)?;
        let package = schema
            .name
            .as_deref()
            .and_then(|n| n.rsplit_once('.'))
            .map(|(p, _)| p.split('.').map(proto_ident).collect::<Vec<_>>().join("."));
        let mut out = String::from("syntax = \"proto3\";\n");
        if let Some(p) = package {
            out.push_str(&format!("package {p};\n"));
        }
        for i in &w.imports {
            out.push_str(&format!("import \"{i}\";\n"));
        }
        out.push('\n');
        out.push_str(&body);
        w.source = out;
        Ok(w)
    }

    fn message(
        &mut self,
        schema: &Schema,
        name: &str,
        depth: usize,
        out: &mut String,
    ) -> Result<()> {
        let pad = "  ".repeat(depth);
        out.push_str(&format!("{pad}message {name} {{\n"));
        let mut nested = String::new();
        let mut tag = 1;
        let mut names = BTreeSet::new();
        for f in &schema.fields {
            let fname = proto_ident(&f.name);
            if f.schema.schema_type == SchemaType::Struct && f.schema.name.as_deref() == Some(UNION)
            {
                out.push_str(&format!(
                    "{pad}  oneof {} {{\n",
                    fname.trim_end_matches("_0")
                ));
                for alt in &f.schema.fields {
                    let ty = self.field_type(
                        &alt.schema,
                        &alt.name,
                        depth + 1,
                        &mut nested,
                        &mut names,
                    )?;
                    out.push_str(&format!(
                        "{pad}    {ty} {} = {tag};\n",
                        proto_ident(&alt.name)
                    ));
                    tag += 1;
                }
                out.push_str(&format!("{pad}  }}\n"));
                continue;
            }
            let (label, ty) = match f.schema.schema_type {
                SchemaType::Array => {
                    let item = f
                        .schema
                        .value_schema
                        .as_ref()
                        .ok_or_else(|| ConverterError::data("array schema without items"))?;
                    if matches!(item.schema_type, SchemaType::Array | SchemaType::Map) {
                        return Err(ConverterError::data(format!(
                            "field {}: nested arrays and maps cannot be written as Protobuf",
                            f.name
                        )));
                    }
                    (
                        "repeated ",
                        self.field_type(item, &f.name, depth + 1, &mut nested, &mut names)?,
                    )
                }
                SchemaType::Map => {
                    let (k, v) = f
                        .schema
                        .key_schema
                        .as_ref()
                        .zip(f.schema.value_schema.as_ref())
                        .ok_or_else(|| ConverterError::data("map schema without key or value"))?;
                    let key = match k.schema_type {
                        SchemaType::Int8 | SchemaType::Int16 | SchemaType::Int32 => "int32",
                        SchemaType::Int64 => "int64",
                        SchemaType::Boolean => "bool",
                        SchemaType::String => "string",
                        other => {
                            return Err(ConverterError::data(format!(
                                "field {}: {other} map keys cannot be written as Protobuf",
                                f.name
                            )));
                        }
                    };
                    if matches!(v.schema_type, SchemaType::Array | SchemaType::Map) {
                        return Err(ConverterError::data(format!(
                            "field {}: nested arrays and maps cannot be written as Protobuf",
                            f.name
                        )));
                    }
                    let value = self.field_type(v, &f.name, depth + 1, &mut nested, &mut names)?;
                    ("", format!("map<{key}, {value}>"))
                }
                SchemaType::Struct => (
                    "",
                    self.field_type(&f.schema, &f.name, depth + 1, &mut nested, &mut names)?,
                ),
                _ => {
                    let ty =
                        self.field_type(&f.schema, &f.name, depth + 1, &mut nested, &mut names)?;
                    let scalar =
                        !ty.contains('.') && ty.chars().next().is_some_and(char::is_lowercase);
                    (
                        if f.schema.optional && scalar {
                            "optional "
                        } else {
                            ""
                        },
                        ty,
                    )
                }
            };
            out.push_str(&format!("{pad}  {label}{ty} {fname} = {tag};\n"));
            tag += 1;
        }
        out.push_str(&nested);
        out.push_str(&format!("{pad}}}\n"));
        Ok(())
    }

    fn field_type(
        &mut self,
        schema: &Schema,
        field: &str,
        depth: usize,
        nested: &mut String,
        names: &mut BTreeSet<String>,
    ) -> Result<String> {
        match logical::logical_name(schema) {
            Some(logical::TIMESTAMP) => {
                self.imports.insert("google/protobuf/timestamp.proto");
                return Ok("google.protobuf.Timestamp".into());
            }
            Some(logical::DATE) => {
                self.imports.insert("google/type/date.proto");
                return Ok("google.type.Date".into());
            }
            Some(logical::TIME) => {
                self.imports.insert("google/type/timeofday.proto");
                return Ok("google.type.TimeOfDay".into());
            }
            Some(logical::DECIMAL) => {
                self.imports.insert("confluent/type/decimal.proto");
                return Ok("confluent.type.Decimal".into());
            }
            _ => {}
        }
        let proto_type = schema.parameters.get(PROTOBUF_TYPE).map(String::as_str);
        Ok(match schema.schema_type {
            SchemaType::Int8 | SchemaType::Int16 | SchemaType::Int32 => {
                proto_type.unwrap_or("int32").to_owned()
            }
            SchemaType::Int64 => proto_type.unwrap_or("int64").to_owned(),
            SchemaType::Float32 => "float".into(),
            SchemaType::Float64 => "double".into(),
            SchemaType::Boolean => "bool".into(),
            SchemaType::String if schema.parameters.contains_key(ENUM) => {
                let name = {
                    let full = &schema.parameters[ENUM];
                    let base = proto_ident(full.rsplit('.').next().unwrap_or(full));
                    unique(names, base)
                };
                let pad = "  ".repeat(depth);
                nested.push_str(&format!("{pad}enum {name} {{\n"));
                let mut values: Vec<(i32, String)> = schema
                    .parameters
                    .iter()
                    .filter_map(|(k, v)| {
                        Some((
                            v.parse().ok()?,
                            k.strip_prefix(&format!("{ENUM}."))?.to_owned(),
                        ))
                    })
                    .collect();
                values.sort();
                if values.first().is_none_or(|(n, _)| *n != 0) {
                    values.insert(0, (0, format!("{}_UNSPECIFIED", name.to_ascii_uppercase())));
                }
                for (n, v) in values {
                    nested.push_str(&format!("{pad}  {} = {n};\n", proto_ident(&v)));
                }
                nested.push_str(&format!("{pad}}}\n"));
                name
            }
            SchemaType::String => "string".into(),
            SchemaType::Bytes => "bytes".into(),
            SchemaType::Struct => {
                let name = unique(names, message_name(schema, &camel(field)));
                self.message(schema, &name, depth, nested)?;
                name
            }
            SchemaType::Array | SchemaType::Map => {
                return Err(ConverterError::data(format!(
                    "field {field}: nested arrays and maps cannot be written as Protobuf"
                )));
            }
        })
    }
}

fn camel(s: &str) -> String {
    s.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|p| !p.is_empty())
        .map(|p| {
            let mut c = p.chars();
            c.next()
                .map(|f| f.to_ascii_uppercase().to_string() + c.as_str())
                .unwrap_or_default()
        })
        .collect()
}

fn unique(names: &mut BTreeSet<String>, base: String) -> String {
    let mut name = base.clone();
    let mut i = 1;
    while !names.insert(name.clone()) {
        i += 1;
        name = format!("{base}{i}");
    }
    name
}

// ---------------------------------------------------------------------
// Connect values -> Protobuf
// ---------------------------------------------------------------------

fn to_message(d: &MessageDescriptor, schema: &SchemaRef, value: &Value) -> Result<DynamicMessage> {
    let s = match value {
        Value::Struct(s) => s,
        other => {
            return Err(ConverterError::data(format!(
                "expected a struct for message {}, got {}",
                d.full_name(),
                other.type_name()
            )));
        }
    };
    let mut msg = DynamicMessage::new(d.clone());
    for (field, v) in schema.fields.iter().zip(s.values()) {
        if v.is_null() {
            continue;
        }
        if field.schema.name.as_deref() == Some(UNION) {
            if let Value::Struct(u) = v {
                for (alt, av) in field.schema.fields.iter().zip(u.values()) {
                    if av.is_null() {
                        continue;
                    }
                    let fd = d
                        .get_field_by_name(&proto_ident(&alt.name))
                        .ok_or_else(|| ConverterError::data(format!("no field {}", alt.name)))?;
                    msg.set_field(&fd, to_proto(&fd.kind(), &alt.schema, av)?);
                }
            }
            continue;
        }
        let fd = d
            .get_field_by_name(&proto_ident(&field.name))
            .ok_or_else(|| {
                ConverterError::data(format!("no field {} in {}", field.name, d.full_name()))
            })?;
        let pv = if fd.is_map() {
            let Kind::Message(entry) = fd.kind() else {
                return Err(ConverterError::data("map field without entry message"));
            };
            let vk = entry.map_entry_value_field().kind();
            let vs = field
                .schema
                .value_schema
                .as_ref()
                .ok_or_else(|| ConverterError::data("map without value schema"))?;
            let Value::Map(entries) = v else {
                return Err(ConverterError::data(format!(
                    "field {}: expected a map",
                    field.name
                )));
            };
            let mut m = HashMap::new();
            for (k, val) in entries {
                if val.is_null() {
                    continue;
                }
                m.insert(
                    to_map_key(&entry.map_entry_key_field().kind(), k)?,
                    to_proto(&vk, vs, val)?,
                );
            }
            PValue::Map(m)
        } else if fd.cardinality() == Cardinality::Repeated {
            let is = field
                .schema
                .value_schema
                .as_ref()
                .ok_or_else(|| ConverterError::data("array without item schema"))?;
            let Value::Array(items) = v else {
                return Err(ConverterError::data(format!(
                    "field {}: expected an array",
                    field.name
                )));
            };
            PValue::List(
                items
                    .iter()
                    .filter(|i| !i.is_null())
                    .map(|i| to_proto(&fd.kind(), is, i))
                    .collect::<Result<_>>()?,
            )
        } else {
            to_proto(&fd.kind(), &field.schema, v)?
        };
        msg.set_field(&fd, pv);
    }
    Ok(msg)
}

fn to_map_key(kind: &Kind, v: &Value) -> Result<MapKey> {
    Ok(match (kind, v) {
        (Kind::String, Value::String(s)) => MapKey::String(s.clone()),
        (Kind::Bool, Value::Boolean(b)) => MapKey::Bool(*b),
        (Kind::Int64 | Kind::Sint64 | Kind::Sfixed64, v) => {
            MapKey::I64(v.as_i64().ok_or_else(|| bad_value(kind, v))?)
        }
        (Kind::Int32 | Kind::Sint32 | Kind::Sfixed32, v) => {
            MapKey::I32(v.as_i64().ok_or_else(|| bad_value(kind, v))? as i32)
        }
        (Kind::Uint32 | Kind::Fixed32, v) => {
            MapKey::U32(v.as_i64().ok_or_else(|| bad_value(kind, v))? as u32)
        }
        (Kind::Uint64 | Kind::Fixed64, v) => {
            MapKey::U64(v.as_i64().ok_or_else(|| bad_value(kind, v))? as u64)
        }
        _ => return Err(bad_value(kind, v)),
    })
}

fn bad_value(kind: &Kind, v: &Value) -> ConverterError {
    ConverterError::data(format!(
        "cannot write a {} value as Protobuf {kind:?}",
        v.type_name()
    ))
}

fn to_proto(kind: &Kind, schema: &SchemaRef, v: &Value) -> Result<PValue> {
    let int = || v.as_i64().ok_or_else(|| bad_value(kind, v));
    Ok(match kind {
        Kind::Double => PValue::F64(v.as_f64().ok_or_else(|| bad_value(kind, v))?),
        Kind::Float => PValue::F32(v.as_f64().ok_or_else(|| bad_value(kind, v))? as f32),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => PValue::I32(int()? as i32),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => PValue::I64(int()?),
        Kind::Uint32 | Kind::Fixed32 => PValue::U32(int()? as u32),
        Kind::Uint64 | Kind::Fixed64 => PValue::U64(int()? as u64),
        Kind::Bool => match v {
            Value::Boolean(b) => PValue::Bool(*b),
            _ => return Err(bad_value(kind, v)),
        },
        Kind::String => PValue::String(v.as_str().ok_or_else(|| bad_value(kind, v))?.to_owned()),
        Kind::Bytes => match v {
            Value::Bytes(b) => PValue::Bytes(b.clone().into()),
            _ => return Err(bad_value(kind, v)),
        },
        Kind::Enum(e) => {
            let name = v.as_str().ok_or_else(|| bad_value(kind, v))?;
            PValue::EnumNumber(e.get_value_by_name(name).map(|ev| ev.number()).ok_or_else(
                || ConverterError::data(format!("unknown {} symbol {name}", e.full_name())),
            )?)
        }
        Kind::Message(m) => {
            let mut msg = DynamicMessage::new(m.clone());
            let mut set = |name: &str, pv: PValue| -> Result<()> {
                msg.try_set_field_by_name(name, pv)
                    .map_err(|e| ConverterError::data(e.to_string()))
            };
            match m.full_name() {
                "google.protobuf.Timestamp" => {
                    let ms = int()?;
                    set("seconds", PValue::I64(ms.div_euclid(1000)))?;
                    set(
                        "nanos",
                        PValue::I32((ms.rem_euclid(1000) * 1_000_000) as i32),
                    )?;
                }
                "google.type.Date" => {
                    let date = logical::date_to_naive(int()? as i32)
                        .ok_or_else(|| ConverterError::data("invalid date"))?;
                    use chrono::Datelike as _;
                    set("year", PValue::I32(date.year()))?;
                    set("month", PValue::I32(date.month() as i32))?;
                    set("day", PValue::I32(date.day() as i32))?;
                }
                "google.type.TimeOfDay" => {
                    let ms = int()?;
                    set("hours", PValue::I32((ms / 3_600_000) as i32))?;
                    set("minutes", PValue::I32((ms / 60_000 % 60) as i32))?;
                    set("seconds", PValue::I32((ms / 1000 % 60) as i32))?;
                    set("nanos", PValue::I32((ms % 1000 * 1_000_000) as i32))?;
                }
                "confluent.type.Decimal" => {
                    let Value::Bytes(b) = v else {
                        return Err(bad_value(kind, v));
                    };
                    let scale = logical::decimal_scale(schema)?;
                    set("value", PValue::Bytes(b.clone().into()))?;
                    set("scale", PValue::I32(scale))?;
                }
                name if wrapper_type(name).is_some() => {
                    let inner = m.get_field_by_name("value").expect("wrapper value field");
                    set("value", to_proto(&inner.kind(), schema, v)?)?;
                }
                _ => return Ok(PValue::Message(to_message(m, schema, v)?)),
            }
            PValue::Message(msg)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::MockSchemaRegistry;
    use franzoxide_connect_data::Schema as S;

    #[test]
    fn message_indexes() {
        assert_eq!(encode_indexes(&[0]), [0]);
        let bytes = encode_indexes(&[1, 2]);
        assert_eq!(bytes, [4, 2, 4]);
        assert_eq!(decode_indexes(&mut &bytes[..]).unwrap(), [1, 2]);
        assert_eq!(decode_indexes(&mut &[0u8][..]).unwrap(), [0]);
    }

    fn schema() -> SchemaRef {
        let address = SchemaBuilder::struct_()
            .name("shop.Address")
            .field("city", S::optional_string())
            .optional()
            .build();
        SchemaBuilder::struct_()
            .name("shop.Order")
            .field("id", S::int64())
            .field("note", S::optional_string())
            .field("tags", SchemaBuilder::array(S::string()).optional().build())
            .field(
                "attrs",
                SchemaBuilder::map(S::string(), S::int32())
                    .optional()
                    .build(),
            )
            .field("address", address)
            .field("at", logical::timestamp_builder().optional().build())
            .build()
    }

    fn value(schema: &SchemaRef) -> Value {
        let address = schema.field("address").unwrap().schema.clone();
        let mut a = Struct::new(address);
        a.put("city", Value::String("Paris".into())).unwrap();
        let mut s = Struct::new(schema.clone());
        s.put("id", Value::Int64(7)).unwrap();
        s.put("note", Value::Null).unwrap();
        s.put("tags", Value::Array(vec![Value::String("x".into())]))
            .unwrap();
        s.put(
            "attrs",
            Value::Map(vec![(Value::String("k".into()), Value::Int32(2))]),
        )
        .unwrap();
        s.put("address", Value::Struct(a)).unwrap();
        s.put("at", Value::Int64(1_700_000_000_123)).unwrap();
        Value::Struct(s)
    }

    #[tokio::test]
    async fn round_trip_through_the_registry() {
        let registry = MockSchemaRegistry::scope("protobuf-round-trip");
        let c = ProtobufConverter::with_registry(registry.clone(), false);
        let schema = schema();
        let v = value(&schema);
        let bytes = c
            .from_connect_data("orders", &Headers::new(), Some(&schema), &v)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes[..6], &[0, 0, 0, 0, 1, 0]);
        let (_, registered) = registry.latest("orders-value").await.unwrap();
        assert_eq!(registered.schema_type, RegistryType::Protobuf);
        assert!(
            registered.schema.contains("package shop;"),
            "{}",
            registered.schema
        );
        assert!(registered.schema.contains("optional string note = 2;"));
        assert!(registered.schema.contains("map<string, int32> attrs = 4;"));

        let back = c
            .to_connect_data("orders", &Headers::new(), Some(&bytes))
            .await
            .unwrap();
        let s = back.value.as_struct().unwrap();
        assert_eq!(back.schema.unwrap().name.as_deref(), Some("shop.Order"));
        assert_eq!(s.get("id").unwrap(), &Value::Int64(7));
        assert_eq!(s.get("note").unwrap(), &Value::Null);
        assert_eq!(
            s.get("tags").unwrap(),
            &Value::Array(vec![Value::String("x".into())])
        );
        assert_eq!(
            s.get("address")
                .unwrap()
                .as_struct()
                .unwrap()
                .get("city")
                .unwrap(),
            &Value::String("Paris".into())
        );
        assert_eq!(s.get("at").unwrap(), &Value::Int64(1_700_000_000_123));
    }

    /// A schema written by hand with an import, an enum, a oneof and a
    /// nested message, as `kafka-protobuf-console-producer` users do.
    #[tokio::test]
    async fn foreign_schema_with_references() {
        let registry = MockSchemaRegistry::scope("protobuf-foreign");
        let common = "syntax = \"proto3\";\npackage common;\nmessage Money { string currency = 1; int64 units = 2; }\n";
        registry
            .register(
                "common.proto",
                &RegisteredSchema::new(RegistryType::Protobuf, common),
            )
            .await
            .unwrap();
        let main = r#"
            syntax = "proto3";
            package shop;
            import "common.proto";
            import "google/protobuf/timestamp.proto";
            message Other { int32 x = 1; }
            message Payment {
              enum Status { UNKNOWN = 0; PAID = 1; }
              message Line { string sku = 1; uint32 qty = 2; }
              string id = 1;
              Status status = 2;
              common.Money total = 3;
              repeated Line lines = 4;
              google.protobuf.Timestamp at = 5;
              oneof method { string card = 6; string iban = 7; }
            }
        "#;
        let mut registered = RegisteredSchema::new(RegistryType::Protobuf, main);
        registered.references.push(SchemaReference {
            name: "common.proto".into(),
            subject: "common.proto".into(),
            version: 1,
        });
        let id = registry
            .register("payments-value", &registered)
            .await
            .unwrap();

        // Encode a Payment (second message: index [1]) with prost-reflect.
        let mut imports = HashMap::new();
        imports.insert("common.proto".to_owned(), common.to_owned());
        let pool = compile(main, imports).unwrap();
        let d = pool.get_message_by_name("shop.Payment").unwrap();
        let mut msg = DynamicMessage::new(d.clone());
        msg.set_field_by_name("id", PValue::String("p1".into()));
        msg.set_field_by_name("status", PValue::EnumNumber(1));
        let money = pool.get_message_by_name("common.Money").unwrap();
        let mut m = DynamicMessage::new(money);
        m.set_field_by_name("currency", PValue::String("EUR".into()));
        m.set_field_by_name("units", PValue::I64(12));
        msg.set_field_by_name("total", PValue::Message(m));
        let line = pool.get_message_by_name("shop.Payment.Line").unwrap();
        let mut l = DynamicMessage::new(line);
        l.set_field_by_name("sku", PValue::String("a".into()));
        l.set_field_by_name("qty", PValue::U32(2));
        msg.set_field_by_name("lines", PValue::List(vec![PValue::Message(l)]));
        msg.set_field_by_name("iban", PValue::String("FR76".into()));
        let bytes = frame(id, &encode_indexes(&[1]), &msg.encode_to_vec());

        let mut config = ConfigMap::new();
        config.insert("schema.registry.url", "mock://protobuf-foreign");
        let c = ProtobufConverter::configure(&config, false).unwrap();
        let back = c
            .to_connect_data("payments", &Headers::new(), Some(&bytes))
            .await
            .unwrap();
        let schema = back.schema.unwrap();
        assert_eq!(schema.name.as_deref(), Some("shop.Payment"));
        let s = back.value.as_struct().unwrap();
        assert_eq!(s.get("status").unwrap(), &Value::String("PAID".into()));
        assert_eq!(
            s.get("total")
                .unwrap()
                .as_struct()
                .unwrap()
                .get("units")
                .unwrap(),
            &Value::Int64(12)
        );
        let lines = match s.get("lines").unwrap() {
            Value::Array(l) => l,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            lines[0].as_struct().unwrap().get("qty").unwrap(),
            &Value::Int64(2)
        );
        assert_eq!(s.get("at").unwrap(), &Value::Null);
        let method = s.get("method_0").unwrap().as_struct().unwrap();
        assert_eq!(method.get("iban").unwrap(), &Value::String("FR76".into()));
        assert_eq!(method.get("card").unwrap(), &Value::Null);

        // The Connect value written back through a generated schema.
        let w = ProtobufConverter::with_registry(registry.clone(), false);
        let rewritten = w
            .from_connect_data("payments-copy", &Headers::new(), Some(&schema), &back.value)
            .await
            .unwrap()
            .unwrap();
        let again = w
            .to_connect_data("payments-copy", &Headers::new(), Some(&rewritten))
            .await
            .unwrap();
        let a = again.value.as_struct().unwrap();
        assert_eq!(a.get("status").unwrap(), &Value::String("PAID".into()));
        assert_eq!(
            a.get("method_0")
                .unwrap()
                .as_struct()
                .unwrap()
                .get("iban")
                .unwrap(),
            &Value::String("FR76".into())
        );
    }
}
