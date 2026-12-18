#include "iceberg_v2.hpp"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <random>

namespace iceberg_v2 {

namespace {

//===--------------------------------------------------------------------===//
// Identifiers, paths and JSON text
//===--------------------------------------------------------------------===//
uint64_t RandomBits() {
  static thread_local std::mt19937_64 engine(std::random_device{}());
  return engine();
}

std::string FieldIdLiteral(int32_t id, bool nullable) {
  return "{'__duckdb_field_id': " + std::to_string(id) +
         ", '__duckdb_nullable': " + (nullable ? "true" : "false") + "}";
}

std::string FieldIdsForMap(int32_t id, int32_t key_id, int32_t value_id) {
  return "{'__duckdb_field_id': " + std::to_string(id) +
         ", 'key': " + FieldIdLiteral(key_id, false) +
         ", 'value': " + FieldIdLiteral(value_id, false) + "}";
}

std::string FieldIdsForList(int32_t id, int32_t element_id) {
  return "{'list': " + FieldIdLiteral(element_id, false) +
         ", '__duckdb_field_id': " + std::to_string(id) + "}";
}

//===--------------------------------------------------------------------===//
// The schema of a new table
//===--------------------------------------------------------------------===//
struct TypeMapping {
  std::string iceberg_type;
  std::string duckdb_type;
  int32_t minimum_version = 1;
};

TypeMapping MapPrimitive(const LogicalType &type) {
  if (type.GetName() == "JSON") {
    throw InvalidInputException("Type JSON is not a valid Iceberg Type");
  }
  switch (type.GetTypeId()) {
  // Iceberg has no 8- or 16-bit integers: they are widened losslessly
  case LogicalTypeId::TINYINT:
  case LogicalTypeId::SMALLINT:
  case LogicalTypeId::UTINYINT:
  case LogicalTypeId::USMALLINT:
  case LogicalTypeId::INTEGER:
    return {"int", "INTEGER"};
  case LogicalTypeId::BOOLEAN:
    return {"boolean", "BOOLEAN"};
  case LogicalTypeId::VARCHAR:
    return {"string", "VARCHAR"};
  case LogicalTypeId::DATE:
    return {"date", "DATE"};
  case LogicalTypeId::UINTEGER:
  case LogicalTypeId::BIGINT:
    return {"long", "BIGINT"};
  case LogicalTypeId::HUGEINT:
    return {"decimal(38, 0)", "DECIMAL(38, 0)"};
  case LogicalTypeId::FLOAT:
    return {"float", "FLOAT"};
  case LogicalTypeId::DOUBLE:
    return {"double", "DOUBLE"};
  case LogicalTypeId::DECIMAL: {
    auto params = std::to_string(type.GetDecimalWidth()) + ", " +
                  std::to_string(type.GetDecimalScale());
    return {"decimal(" + params + ")", "DECIMAL(" + params + ")"};
  }
  case LogicalTypeId::UUID:
    return {"uuid", "UUID"};
  case LogicalTypeId::BLOB:
    return {"binary", "BLOB"};
  case LogicalTypeId::TIME:
    return {"time", "TIME"};
  case LogicalTypeId::TIMESTAMP:
    return {"timestamp", "TIMESTAMP"};
  case LogicalTypeId::TIMESTAMP_TZ:
    return {"timestamptz", "TIMESTAMPTZ"};
  case LogicalTypeId::TIMESTAMP_NS:
    return {"timestamp_ns", "TIMESTAMP_NS", 3};
  case LogicalTypeId::TIMESTAMP_TZ_NS:
    return {"timestamptz_ns", "TIMESTAMPTZ_NS", 3};
  case LogicalTypeId::VARIANT:
    return {"variant", "VARIANT", 3};
  case LogicalTypeId::SQLNULL:
    return {"unknown", "\"NULL\"", 3};
  default:
    throw InvalidInputException("Column type " + type.ToText() +
                                " is not a valid Iceberg Type.");
  }
}

IcebergColumn MakeColumn(const std::string &name, const LogicalType &type,
                         int32_t &next_id, int32_t &minimum) {
  IcebergColumn column;
  column.id = next_id++;
  column.name = name;
  switch (type.GetTypeId()) {
  case LogicalTypeId::STRUCT: {
    column.type = "struct";
    std::string children;
    for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
      column.children.push_back(MakeColumn(type.GetStructChildName(i),
                                           type.GetStructChildType(i), next_id,
                                           minimum));
      auto &child = column.children.back();
      children += (children.empty() ? "" : ", ") + SQLIdentifier(child.name) +
                  " " + child.duckdb_type;
    }
    column.duckdb_type = "STRUCT(" + children + ")";
    break;
  }
  case LogicalTypeId::LIST:
  case LogicalTypeId::ARRAY: {
    column.type = "list";
    auto child_type = type.GetTypeId() == LogicalTypeId::LIST
                          ? type.GetListChildType()
                          : type.GetArrayChildType();
    column.children.push_back(
        MakeColumn("element", child_type, next_id, minimum));
    column.duckdb_type = column.children[0].duckdb_type + "[]";
    break;
  }
  case LogicalTypeId::MAP: {
    column.type = "map";
    column.children.push_back(
        MakeColumn("key", type.GetMapKeyType(), next_id, minimum));
    column.children[0].required = true;
    column.children.push_back(
        MakeColumn("value", type.GetMapValueType(), next_id, minimum));
    column.duckdb_type = "MAP(" + column.children[0].duckdb_type + ", " +
                         column.children[1].duckdb_type + ")";
    break;
  }
  default: {
    auto mapping = MapPrimitive(type);
    column.type = mapping.iceberg_type;
    column.duckdb_type = mapping.duckdb_type;
    minimum = std::max(minimum, mapping.minimum_version);
    break;
  }
  }
  return column;
}

std::string FieldTypeJSON(const IcebergColumn &column);

std::string FieldJSON(const IcebergColumn &column) {
  return "{\"id\": " + std::to_string(column.id) +
         ", \"name\": " + JsonQuote(column.name) +
         ", \"required\": " + (column.required ? "true" : "false") +
         ", \"type\": " + FieldTypeJSON(column) + "}";
}

std::string FieldTypeJSON(const IcebergColumn &column) {
  if (column.type == "struct") {
    std::string fields;
    for (auto &child : column.children) {
      fields += (fields.empty() ? "" : ", ") + FieldJSON(child);
    }
    return "{\"type\": \"struct\", \"fields\": [" + fields + "]}";
  }
  if (column.type == "list") {
    auto &element = column.children[0];
    return "{\"type\": \"list\", \"element-id\": " +
           std::to_string(element.id) +
           ", \"element\": " + FieldTypeJSON(element) +
           ", \"element-required\": " + (element.required ? "true" : "false") +
           "}";
  }
  if (column.type == "map") {
    auto &key = column.children[0];
    auto &value = column.children[1];
    return "{\"type\": \"map\", \"key-id\": " + std::to_string(key.id) +
           ", \"key\": " + FieldTypeJSON(key) +
           ", \"value-id\": " + std::to_string(value.id) +
           ", \"value\": " + FieldTypeJSON(value) +
           ", \"value-required\": " + (value.required ? "true" : "false") + "}";
  }
  return JsonQuote(column.type);
}

std::string ColumnFieldIds(const IcebergColumn &column) {
  if (column.children.empty()) {
    return std::to_string(column.id);
  }
  std::string result = "{'__duckdb_field_id': " + std::to_string(column.id);
  for (auto &child : column.children) {
    result += ", " + SQLString(child.name) + ": " + ColumnFieldIds(child);
  }
  return result + "}";
}

//! A field whose metrics a manifest records: a primitive outside of lists and
//! maps
struct MetricsField {
  int32_t id;
  //! The key of the field in the column statistics of a parquet COPY ...
  //! (RETURN_STATS)
  std::string stats_key;
  bool floating;
  std::string mode;
};

void CollectMetricsFields(const IcebergColumn &column,
                          const std::string &stats_prefix,
                          const std::string &name_prefix,
                          const std::map<std::string, std::string> &properties,
                          const std::string &default_mode,
                          std::vector<MetricsField> &result) {
  auto stats_key = stats_prefix + SQLIdentifier(column.name);
  auto full_name = name_prefix + column.name;
  if (column.type == "list" || column.type == "map") {
    return;
  }
  if (column.type == "struct") {
    for (auto &child : column.children) {
      CollectMetricsFields(child, stats_key + ".", full_name + ".", properties,
                           default_mode, result);
    }
    return;
  }
  auto mode = default_mode;
  auto entry = properties.find("write.metadata.metrics.column." + full_name);
  if (entry != properties.end()) {
    mode = Lower(entry->second);
  }
  if (mode == "none") {
    return;
  }
  result.push_back({column.id, stats_key,
                    column.type == "float" || column.type == "double", mode});
}

//! A MAP(INTEGER, BIGINT) of a statistic of the fields, from the
//! column_statistics of a parquet COPY. A floating point field without NaNs has
//! an explicit NaN count of 0.
std::string MetricsMap(const std::vector<MetricsField> &fields,
                       const std::string &statistic) {
  auto nan_counts = statistic == "nan_count";
  std::string entries;
  for (auto &field : fields) {
    if (nan_counts && !field.floating) {
      continue;
    }
    auto value = "TRY_CAST(column_statistics[" + SQLString(field.stats_key) +
                 "][" + SQLString(statistic) + "] AS BIGINT)";
    if (nan_counts) {
      value = "COALESCE(" + value + ", 0)";
    }
    entries += (entries.empty() ? "" : ", ") + std::string("{'key': ") +
               std::to_string(field.id) + ", 'value': " + value + "}";
  }
  if (entries.empty()) {
    return "NULL::MAP(INTEGER, BIGINT)";
  }
  return "map_from_entries(list_filter([" + entries +
         "]::STRUCT(key INTEGER, value BIGINT)[], lambda e: e.value IS NOT "
         "NULL))";
}

int64_t NowMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

idx_t FileSize(Context &context, const std::string &path) {
  auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::READ});
  return handle.Size();
}

void WriteTextFile(Context &context, const std::string &path,
                   const std::string &contents) {
  auto handle = context.GetFileSystem().OpenFile(
      path, {FileFlags::WRITE, FileFlags::FILE_CREATE_NEW});
  handle.Write(contents.data(), contents.size());
}

//! Creates a file that must not exist yet: false when it does
bool CreateExclusive(Context &context, const std::string &path,
                     const std::string &contents) {
  auto fs = context.GetFileSystem();
  if (fs.Exists(path)) {
    return false;
  }
  try {
    auto handle = fs.OpenFile(path, {FileFlags::WRITE, FileFlags::FILE_CREATE,
                                     FileFlags::EXCLUSIVE_CREATE});
    handle.Write(contents.data(), contents.size());
  } catch (std::exception &) {
    if (fs.Exists(path)) {
      return false;
    }
    throw;
  }
  return true;
}

void RemoveFilesBestEffort(Context &context,
                           const std::vector<std::string> &files) {
  auto fs = context.GetFileSystem();
  for (auto &file : files) {
    try {
      fs.Remove(file);
    } catch (...) {
    }
  }
}

} // namespace

std::string JsonQuote(const std::string &text) {
  std::string result = "\"";
  for (unsigned char c : text) {
    switch (c) {
    case '"':
      result += "\\\"";
      break;
    case '\\':
      result += "\\\\";
      break;
    case '\n':
      result += "\\n";
      break;
    case '\r':
      result += "\\r";
      break;
    case '\t':
      result += "\\t";
      break;
    default:
      if (c < 0x20) {
        char buffer[8];
        snprintf(buffer, sizeof(buffer), "\\u%04x", c);
        result += buffer;
      } else {
        result += static_cast<char>(c);
      }
    }
  }
  return result + "\"";
}

//===--------------------------------------------------------------------===//
// Writing tables
//===--------------------------------------------------------------------===//
std::string WrittenFilePath(const std::string &directory,
                            const std::string &reported) {
  if (StartsWith(reported, directory)) {
    return reported;
  }
  auto slash = reported.find_last_of('/');
  return JoinPath(directory, slash == std::string::npos
                                 ? reported
                                 : reported.substr(slash + 1));
}

std::string GenerateUUID() {
  auto high = RandomBits();
  auto low = RandomBits();
  high = (high & ~0xF000ULL) | 0x4000ULL;
  low = (low & ~(0xC000000000000000ULL)) | 0x8000000000000000ULL;
  char buffer[40];
  snprintf(buffer, sizeof(buffer), "%08llx-%04llx-%04llx-%04llx-%012llx",
           static_cast<unsigned long long>(high >> 32),
           static_cast<unsigned long long>((high >> 16) & 0xFFFF),
           static_cast<unsigned long long>(high & 0xFFFF),
           static_cast<unsigned long long>(low >> 48),
           static_cast<unsigned long long>(low & 0xFFFFFFFFFFFFULL));
  return buffer;
}

int64_t GenerateSnapshotId() { return static_cast<int64_t>(RandomBits() >> 1); }

std::string QualifyTableLocation(Context &context,
                                 const std::string &raw_path) {
  auto fs = context.GetFileSystem();
  auto path = raw_path;
  if (fs.IsRemote(path)) {
    while (path.size() > 1 && path.back() == '/') {
      path.pop_back();
    }
    return path;
  }
  path = fs.Expand(path);
  if (StartsWith(path, "file://")) {
    path = path.substr(7);
  } else if (StartsWith(path, "file:")) {
    path = path.substr(5);
  }
  auto absolute = std::filesystem::absolute(std::filesystem::path(path))
                      .lexically_normal()
                      .generic_string();
  while (absolute.size() > 1 && absolute.back() == '/') {
    absolute.pop_back();
  }
  if (!StartsWith(absolute, "/")) {
    absolute = "/" + absolute;
  }
  return "file://" + absolute;
}

IcebergSchema BuildIcebergSchema(const std::vector<std::string> &names,
                                 const std::vector<LogicalType> &types,
                                 int32_t format_version,
                                 int32_t &last_column_id) {
  IcebergSchema schema;
  schema.schema_id = 0;
  int32_t next_id = 1;
  for (idx_t i = 0; i < names.size(); i++) {
    int32_t minimum = 1;
    schema.columns.push_back(MakeColumn(names[i], types[i], next_id, minimum));
    if (minimum > format_version) {
      throw InvalidInputException(
          "Column '" + names[i] + "' of type " + types[i].ToText() +
          " requires Iceberg format-version " + std::to_string(minimum) +
          ", the table uses " + std::to_string(format_version));
    }
  }
  last_column_id = next_id - 1;
  return schema;
}

std::string SchemaToJSON(const IcebergSchema &schema) {
  std::string fields;
  for (auto &column : schema.columns) {
    fields += (fields.empty() ? "" : ", ") + FieldJSON(column);
  }
  return "{\"type\": \"struct\", \"schema-id\": " +
         std::to_string(schema.schema_id) + ", \"fields\": [" + fields + "]}";
}

std::string ParquetFieldIds(const IcebergSchema &schema) {
  std::string result;
  for (auto &column : schema.columns) {
    result += (result.empty() ? "" : ", ") + SQLString(column.name) + ": " +
              ColumnFieldIds(column);
  }
  return "{" + result + "}";
}

Value ParquetFieldIdsValue(Factory &factory, const IcebergColumn &column) {
  if (column.children.empty()) {
    return Value::Create(factory, column.id);
  }
  std::vector<std::pair<std::string, Value>> fields;
  fields.emplace_back("__duckdb_field_id", Value::Create(factory, column.id));
  for (auto &child : column.children) {
    fields.emplace_back(child.name, ParquetFieldIdsValue(factory, child));
  }
  return Value::CreateStruct(factory, fields);
}

Value ParquetFieldIdsValue(Factory &factory, const IcebergSchema &schema) {
  std::vector<std::pair<std::string, Value>> fields;
  for (auto &column : schema.columns) {
    fields.emplace_back(column.name, ParquetFieldIdsValue(factory, column));
  }
  return Value::CreateStruct(factory, fields);
}

std::vector<std::pair<std::string, std::string>>
ParquetPropertyOptions(const IcebergSchema &schema,
                       const std::map<std::string, std::string> &properties) {
  static const std::pair<const char *, const char *> MAPPING[] = {
      {"write.parquet.compression-codec", "compression"},
      {"write.parquet.compression-level", "compression_level"},
      {"write.parquet.dict-size-bytes", "string_dictionary_page_size_limit"},
      {"write.parquet.row-group-size-bytes", "row_group_size_bytes"},
      {"write.parquet.row-group-size", "row_group_size"},
      {"write.parquet.row-groups-per-file", "row_groups_per_file"}};
  std::vector<std::pair<std::string, std::string>> result;
  for (auto &mapping : MAPPING) {
    auto entry = properties.find(mapping.first);
    if (entry != properties.end()) {
      result.emplace_back(mapping.second, entry->second);
    }
  }
  return result;
}

std::string
UnshreddedVariants(const IcebergSchema &schema,
                   const std::map<std::string, std::string> &properties) {
  auto shred = properties.find("write.parquet.shred-variants");
  auto shred_variants =
      shred != properties.end() &&
      (Lower(shred->second) == "true" || shred->second == "1");
  std::string unshredded;
  if (!shred_variants) {
    for (auto &column : schema.columns) {
      if (column.type == "variant") {
        unshredded += (unshredded.empty() ? "" : ", ") +
                      SQLString(column.name) + ": 'VARIANT'";
      }
    }
  }
  return unshredded.empty() ? std::string() : "{" + unshredded + "}";
}

std::string ColumnStatisticsSQL(
    const std::map<std::string, std::map<std::string, std::string>>
        &statistics) {
  std::string result;
  for (auto &column : statistics) {
    std::string values;
    for (auto &entry : column.second) {
      values += (values.empty() ? "" : ", ") + SQLString(entry.first) + ": " +
                SQLString(entry.second);
    }
    result += (result.empty() ? "" : ", ") + SQLString(column.first) +
              ": MAP {" + values + "}";
  }
  return "CAST(MAP {" + result + "} AS MAP(VARCHAR, MAP(VARCHAR, VARCHAR)))";
}

//! The partition tuple of a file written with the spec of a table, as SQL
std::string PartitionTupleSQL(const IcebergTableWrite &table,
                              const IcebergDataFileWritten &file) {
  if (table.spec.fields.empty()) {
    return "{'__duckdb_empty_struct_marker': NULL::INTEGER}";
  }
  if (file.partition.size() != table.spec.fields.size()) {
    throw InternalException("The data file " + file.path +
                            " has no value for every partition field");
  }
  std::string result;
  for (idx_t i = 0; i < table.spec.fields.size(); i++) {
    auto &field = table.spec.fields[i];
    auto &value = file.partition[i];
    result += (result.empty() ? "" : ", ") + SQLString(field.name) + ": CAST(" +
              (value ? SQLString(*value) : std::string("NULL")) + " AS " +
              PartitionResultType(field, table.schema) + ")";
  }
  return "{" + result + "}";
}

std::string
DataFilesRelation(const IcebergTableWrite &table,
                  const std::vector<IcebergDataFileWritten> &files) {
  std::string rows;
  for (auto &file : files) {
    rows += (rows.empty() ? "" : ", ") + std::string("(") +
            SQLString(file.path) + ", " + std::to_string(file.record_count) +
            ", " + std::to_string(file.file_size) + ", " +
            file.column_statistics + ", " + PartitionTupleSQL(table, file) +
            ")";
  }
  return "(SELECT * FROM (VALUES " + rows +
         ") t(file_path, record_count, file_size, column_statistics, "
         "partition_tuple))";
}

std::string
ParquetWriteOptions(const IcebergSchema &schema,
                    const std::map<std::string, std::string> &properties) {
  std::string result = "FORMAT parquet, FIELD_IDS " + ParquetFieldIds(schema);
  for (auto &option : ParquetPropertyOptions(schema, properties)) {
    result += ", " + option.first + " " + SQLString(option.second);
  }
  auto unshredded = UnshreddedVariants(schema, properties);
  if (!unshredded.empty()) {
    result += ", SHREDDING " + unshredded;
  }
  return result;
}

std::string CastToSchema(const IcebergSchema &schema) {
  std::string result;
  for (auto &column : schema.columns) {
    auto name = SQLIdentifier(column.name);
    result += (result.empty() ? "" : ", ") + std::string("CAST(") + name +
              " AS " + column.duckdb_type + ") AS " + name;
  }
  return result;
}

std::string ManifestEntriesQuery(const IcebergTableWrite &table,
                                 int64_t snapshot_id,
                                 const std::string &files) {
  std::vector<MetricsField> metrics;
  auto entry = table.properties.find("write.metadata.metrics.default");
  auto mode = entry != table.properties.end() ? Lower(entry->second)
                                              : std::string("truncate(16)");
  for (auto &column : table.schema.columns) {
    CollectMetricsFields(column, "", "", table.properties, mode, metrics);
  }
  std::string data_file =
      "{'file_path': file_path, 'file_format': 'PARQUET', 'partition': "
      "partition_tuple, "
      "'record_count': record_count::BIGINT, 'file_size_in_bytes': "
      "file_size::BIGINT";
  data_file += ", 'column_sizes': " + MetricsMap(metrics, "column_size_bytes");
  data_file += ", 'value_counts': " + MetricsMap(metrics, "num_values");
  data_file += ", 'null_value_counts': " + MetricsMap(metrics, "null_count");
  data_file += ", 'nan_value_counts': " + MetricsMap(metrics, "nan_count");
  data_file += ", 'lower_bounds': NULL::MAP(INTEGER, BLOB), 'upper_bounds': "
               "NULL::MAP(INTEGER, BLOB)"
               ", 'split_offsets': NULL::BIGINT[], 'equality_ids': "
               "NULL::INTEGER[], 'sort_order_id': 0"
               ", 'content': 0, 'referenced_data_file': NULL::VARCHAR";
  if (table.format_version >= 3) {
    data_file +=
        ", 'first_row_id': NULL::BIGINT, 'content_offset': NULL::BIGINT"
        ", 'content_size_in_bytes': NULL::BIGINT";
  }
  data_file += "}";
  return "SELECT 1::INTEGER AS status, " + std::to_string(snapshot_id) +
         "::BIGINT AS snapshot_id, NULL::BIGINT AS sequence_number, "
         "NULL::BIGINT AS file_sequence_number, " +
         data_file + " AS data_file FROM " + files;
}

//! The fields of a partition spec as the JSON array a manifest's metadata holds
std::string PartitionFieldsJSON(const IcebergPartitionSpec &spec) {
  auto json = PartitionSpecJSON(spec);
  auto start = json.find('[');
  return json.substr(start, json.rfind(']') - start + 1);
}

std::string ManifestCopyOptions(const IcebergTableWrite &table) {
  std::string partition_ids;
  for (auto &field : table.spec.fields) {
    partition_ids += SQLString(field.name) + ": " +
                     FieldIdLiteral(field.field_id, true) + ", ";
  }
  std::string data_file =
      "'file_path': " + FieldIdLiteral(100, false) +
      ", 'file_format': " + FieldIdLiteral(101, false) + ", 'partition': {" +
      partition_ids + "'__duckdb_field_id': 102, '__duckdb_nullable': false}" +
      ", 'record_count': " + FieldIdLiteral(103, false) +
      ", 'file_size_in_bytes': " + FieldIdLiteral(104, false) +
      ", 'column_sizes': " + FieldIdsForMap(108, 117, 118) +
      ", 'value_counts': " + FieldIdsForMap(109, 119, 120) +
      ", 'null_value_counts': " + FieldIdsForMap(110, 121, 122) +
      ", 'nan_value_counts': " + FieldIdsForMap(137, 138, 139) +
      ", 'lower_bounds': " + FieldIdsForMap(125, 126, 127) +
      ", 'upper_bounds': " + FieldIdsForMap(128, 129, 130) +
      ", 'split_offsets': " + FieldIdsForList(132, 133) +
      ", 'equality_ids': " + FieldIdsForList(135, 136) +
      ", 'sort_order_id': " + FieldIdLiteral(140, true) +
      ", 'content': " + FieldIdLiteral(134, false) +
      ", 'referenced_data_file': " + FieldIdLiteral(143, true);
  if (table.format_version >= 3) {
    data_file += ", 'first_row_id': " + FieldIdLiteral(142, true) +
                 ", 'content_offset': " + FieldIdLiteral(144, true) +
                 ", 'content_size_in_bytes': " + FieldIdLiteral(145, true);
  }
  auto field_ids = "{'status': " + FieldIdLiteral(0, false) +
                   ", 'snapshot_id': 1, 'sequence_number': 3" +
                   ", 'file_sequence_number': 4, 'data_file': {" + data_file +
                   ", '__duckdb_field_id': 2, '__duckdb_nullable': false}}";
  auto metadata =
      "{'schema': " + SQLString(SchemaToJSON(table.schema)) +
      ", 'schema-id': " + SQLString(std::to_string(table.schema.schema_id)) +
      ", 'partition-spec': " + SQLString(PartitionFieldsJSON(table.spec)) +
      ", 'partition-spec-id': " +
      SQLString(std::to_string(table.spec.spec_id)) +
      ", 'format-version': " + SQLString(std::to_string(table.format_version)) +
      ", 'content': 'data'}";
  return "FORMAT avro, ROOT_NAME 'manifest_entry', FIELD_IDS " + field_ids +
         ", METADATA " + metadata + ", SANITIZE_FIELD_NAMES true";
}

std::string
ManifestListQuery(const IcebergTableWrite &table,
                  const std::vector<IcebergWrittenManifest> &manifests,
                  const std::string &previous_list) {
  std::string rows;
  if (!previous_list.empty()) {
    // the manifests of the snapshot before stay in the new one
    static const std::pair<const char *, const char *> COLUMNS[] = {
        {"manifest_path", "VARCHAR"},
        {"manifest_length", "BIGINT"},
        {"partition_spec_id", "INTEGER"},
        {"added_snapshot_id", "BIGINT"},
        {"added_files_count", "INTEGER"},
        {"existing_files_count", "INTEGER"},
        {"deleted_files_count", "INTEGER"},
        {"added_rows_count", "BIGINT"},
        {"existing_rows_count", "BIGINT"},
        {"deleted_rows_count", "BIGINT"},
        {"partitions", "STRUCT(contains_null BOOLEAN, contains_nan BOOLEAN, "
                       "lower_bound BLOB, upper_bound BLOB)[]"},
        {"content", "INTEGER"},
        {"sequence_number", "BIGINT"},
        {"min_sequence_number", "BIGINT"},
        {"first_row_id", "BIGINT"}};
    for (auto &column : COLUMNS) {
      if (std::string(column.first) == "first_row_id" &&
          table.format_version < 3) {
        continue;
      }
      auto name = SQLIdentifier(column.first);
      rows += (rows.empty() ? "SELECT " : ", ") + std::string("CAST(") + name +
              " AS " + column.second + ") AS " + name;
    }
    rows += " FROM read_avro(" + SQLString(previous_list) + ")";
  }
  for (auto &manifest : manifests) {
    std::string row =
        "SELECT " + SQLString(manifest.path) + " AS manifest_path, " +
        std::to_string(manifest.length) + "::BIGINT AS manifest_length, " +
        std::to_string(manifest.partition_spec_id) +
        "::INTEGER AS partition_spec_id, " +
        std::to_string(manifest.snapshot_id) +
        "::BIGINT AS added_snapshot_id, " +
        std::to_string(manifest.added_files) +
        "::INTEGER AS added_files_count, " +
        std::to_string(manifest.existing_files) +
        "::INTEGER AS existing_files_count, " +
        std::to_string(manifest.deleted_files) +
        "::INTEGER AS deleted_files_count, " +
        std::to_string(manifest.added_rows) + "::BIGINT AS added_rows_count, " +
        std::to_string(manifest.existing_rows) +
        "::BIGINT AS existing_rows_count, " +
        std::to_string(manifest.deleted_rows) +
        "::BIGINT AS deleted_rows_count, "
        "NULL::STRUCT(contains_null BOOLEAN, contains_nan BOOLEAN, lower_bound "
        "BLOB, "
        "upper_bound BLOB)[] AS partitions, " +
        std::to_string(manifest.content) + "::INTEGER AS content, " +
        std::to_string(manifest.sequence_number) +
        "::BIGINT AS sequence_number, " +
        std::to_string(manifest.min_sequence_number) +
        "::BIGINT AS min_sequence_number";
    if (table.format_version >= 3) {
      row += ", " +
             (manifest.first_row_id ? std::to_string(*manifest.first_row_id)
                                    : std::string("NULL")) +
             "::BIGINT AS first_row_id";
    }
    rows += (rows.empty() ? "" : " UNION ALL ") + row;
  }
  return rows;
}

std::string ManifestListCopyOptions(const IcebergTableWrite &table) {
  auto partitions = "{'list': {'contains_null': " + FieldIdLiteral(509, false) +
                    ", 'contains_nan': " + FieldIdLiteral(518, true) +
                    ", 'lower_bound': " + FieldIdLiteral(510, true) +
                    ", 'upper_bound': " + FieldIdLiteral(511, true) +
                    ", '__duckdb_field_id': 508, '__duckdb_nullable': false}, "
                    "'__duckdb_field_id': 507}";
  auto counts_nullable = table.format_version == 1;
  std::string field_ids =
      "{'manifest_path': " + FieldIdLiteral(500, false) +
      ", 'manifest_length': " + FieldIdLiteral(501, false) +
      ", 'partition_spec_id': " + FieldIdLiteral(502, false) +
      ", 'added_snapshot_id': " + FieldIdLiteral(503, false) +
      ", 'added_files_count': " + FieldIdLiteral(504, counts_nullable) +
      ", 'existing_files_count': " + FieldIdLiteral(505, counts_nullable) +
      ", 'deleted_files_count': " + FieldIdLiteral(506, counts_nullable) +
      ", 'added_rows_count': " + FieldIdLiteral(512, counts_nullable) +
      ", 'existing_rows_count': " + FieldIdLiteral(513, counts_nullable) +
      ", 'deleted_rows_count': " + FieldIdLiteral(514, counts_nullable) +
      ", 'partitions': " + partitions +
      ", 'content': " + FieldIdLiteral(517, false) +
      ", 'sequence_number': " + FieldIdLiteral(515, false) +
      ", 'min_sequence_number': " + FieldIdLiteral(516, false);
  if (table.format_version >= 3) {
    field_ids += ", 'first_row_id': " + FieldIdLiteral(520, true);
  }
  field_ids += "}";
  return "FORMAT avro, ROOT_NAME 'manifest_file', FIELD_IDS " + field_ids +
         ", SANITIZE_FIELD_NAMES true";
}

std::string SnapshotJSON(const IcebergNewSnapshot &snapshot,
                         int32_t format_version) {
  std::string summary = "\"operation\": " + JsonQuote(snapshot.operation);
  for (auto &entry : snapshot.summary) {
    summary += ", " + JsonQuote(entry.first) + ": " + JsonQuote(entry.second);
  }
  std::string result =
      "{\"snapshot-id\": " + std::to_string(snapshot.snapshot_id);
  if (snapshot.parent_snapshot_id) {
    result += ", \"parent-snapshot-id\": " +
              std::to_string(*snapshot.parent_snapshot_id);
  }
  result +=
      ", \"sequence-number\": " + std::to_string(snapshot.sequence_number) +
      ", \"timestamp-ms\": " + std::to_string(snapshot.timestamp_ms) +
      ", \"manifest-list\": " + JsonQuote(snapshot.manifest_list) +
      ", \"summary\": {" + summary + "}" +
      ", \"schema-id\": " + std::to_string(snapshot.schema_id);
  if (format_version >= 3) {
    result += ", \"first-row-id\": " + std::to_string(snapshot.first_row_id) +
              ", \"added-rows\": " + std::to_string(snapshot.added_rows);
  }
  return result + "}";
}

IcebergWrittenManifest
WriteDataManifest(Context &context, Connection &connection,
                  const IcebergTableWrite &table, int64_t snapshot_id,
                  int64_t sequence_number, const std::string &files,
                  const ColumnDataCollection *collection,
                  const std::string &collection_name) {
  IcebergWrittenManifest result;
  result.path = JoinPath(JoinPath(table.location, "metadata"),
                         GenerateUUID() + "-m0.avro");
  auto sql = "COPY (" + ManifestEntriesQuery(table, snapshot_id, files) +
             ") TO " + SQLString(result.path) + " (" +
             ManifestCopyOptions(table) + ")";
  auto statements = connection.ParseSQL(sql);
  auto statement = statements.Next();
  if (collection) {
    statement.AddCollection(collection_name, *collection);
  }
  FetchAll(connection.Execute(statement));
  result.length = static_cast<int64_t>(FileSize(context, result.path));
  result.snapshot_id = snapshot_id;
  result.partition_spec_id = table.spec.spec_id;
  result.sequence_number = sequence_number;
  result.min_sequence_number = sequence_number;
  return result;
}

void WriteManifestList(Connection &connection, const IcebergTableWrite &table,
                       const std::vector<IcebergWrittenManifest> &manifests,
                       const std::string &path,
                       const std::string &previous_list) {
  auto sql = "COPY (" + ManifestListQuery(table, manifests, previous_list) +
             ") TO " + SQLString(path) + " (" + ManifestListCopyOptions(table) +
             ")";
  FetchAll(connection.Execute(sql));
}

std::string TableMetadataJSON(const IcebergTableWrite &table,
                              const std::vector<IcebergNewSnapshot> &snapshots,
                              int64_t last_updated_ms, int64_t next_row_id) {
  auto version = table.format_version;
  int64_t last_sequence_number = 0;
  for (auto &snapshot : snapshots) {
    last_sequence_number =
        std::max(last_sequence_number, snapshot.sequence_number);
  }
  std::string result = "{\"format-version\": " + std::to_string(version) +
                       ", \"table-uuid\": " + JsonQuote(table.table_uuid) +
                       ", \"location\": " + JsonQuote(table.location);
  if (version >= 2) {
    result +=
        ", \"last-sequence-number\": " + std::to_string(last_sequence_number);
  }
  result +=
      ", \"last-updated-ms\": " + std::to_string(last_updated_ms) +
      ", \"last-column-id\": " + std::to_string(table.last_column_id) +
      ", \"schemas\": [" + SchemaToJSON(table.schema) +
      "], \"current-schema-id\": " + std::to_string(table.schema.schema_id) +
      ", \"partition-specs\": [{\"spec-id\": 0, \"fields\": []}], "
      "\"default-spec-id\": 0" +
      ", \"last-partition-id\": 999";
  std::string properties;
  for (auto &property : table.properties) {
    properties += (properties.empty() ? "" : ", ") + JsonQuote(property.first) +
                  ": " + JsonQuote(property.second);
  }
  result += ", \"properties\": {" + properties + "}";
  std::string snapshot_list;
  std::string snapshot_log;
  for (auto &snapshot : snapshots) {
    snapshot_list +=
        (snapshot_list.empty() ? "" : ", ") + SnapshotJSON(snapshot, version);
    snapshot_log +=
        std::string(snapshot_log.empty() ? "" : ", ") +
        "{\"timestamp-ms\": " + std::to_string(snapshot.timestamp_ms) +
        ", \"snapshot-id\": " + std::to_string(snapshot.snapshot_id) + "}";
  }
  if (!snapshots.empty()) {
    auto current = std::to_string(snapshots.back().snapshot_id);
    result += ", \"current-snapshot-id\": " + current +
              ", \"refs\": {\"main\": {\"snapshot-id\": " + current +
              ", \"type\": \"branch\"}}";
  }
  result += ", \"snapshots\": [" + snapshot_list + "], \"snapshot-log\": [" +
            snapshot_log +
            "], \"metadata-log\": [], \"sort-orders\": [{\"order-id\": 0, "
            "\"fields\": []}]" +
            ", \"default-sort-order-id\": 0";
  if (version >= 3) {
    result += ", \"next-row-id\": " + std::to_string(next_row_id);
  }
  return result + "}";
}

//===--------------------------------------------------------------------===//
// COPY ... TO ... (FORMAT iceberg)
//===--------------------------------------------------------------------===//
namespace {

struct CopyBindData {
  std::string raw_path;
  IcebergTableWrite table;
};

struct CopyState {
  std::mutex lock;
  std::optional<ColumnDataCollection> rows;
};

[[noreturn]] void ThrowTableExists(const std::string &path) {
  throw IOException("Cannot COPY to \"" + path +
                    "\": an Iceberg table already exists at this location, and "
                    "COPY ... (FORMAT ICEBERG) only "
                    "creates new tables");
}

bool HasFiles(Context &context, const std::string &directory) {
  try {
    return !context.GetFileSystem().Glob(JoinPath(directory, "*")).empty();
  } catch (std::exception &) {
    return false;
  }
}

int32_t ParseFormatVersion(const Value &value) {
  int64_t version = 0;
  try {
    size_t end = 0;
    auto text = value.ToText();
    version = std::stoll(text, &end);
    if (end != text.size()) {
      throw std::invalid_argument(text);
    }
  } catch (std::exception &) {
    throw InvalidInputException("Can't cast COPY option \"format-version\" (" +
                                value.ToText() + ") to BIGINT");
  }
  if (version == 1) {
    throw NotImplementedException("Writing Iceberg tables with format-version "
                                  "1 is not supported, use 2 or 3");
  }
  if (version != 2 && version != 3) {
    throw InvalidInputException("\"format-version\" must be 2 or 3, got " +
                                std::to_string(version));
  }
  return static_cast<int32_t>(version);
}

void CopyBind(CopyFunction::CopyToBindInput &input) {
  auto &context = input.GetContext();
  CopyBindData data;
  data.raw_path = input.GetFilePath();
  auto &table = data.table;
  table.format_version = 2;
  for (idx_t i = 0; i < input.GetOptionCount(); i++) {
    auto name = input.GetOptionName(i);
    auto value = input.GetOptionValue(i);
    if (Lower(name) == "format-version") {
      table.format_version = ParseFormatVersion(value);
      continue;
    }
    if (value.IsNull()) {
      continue;
    }
    auto text = value.ToText();
    if (Lower(name) == "write.data.path" ||
        Lower(name) == "write.metadata.path") {
      text = QualifyTableLocation(context, text);
    }
    table.properties[name] = text;
  }
  table.properties.emplace("write.parquet.shred-variants", "true");
  std::vector<std::string> names;
  std::vector<LogicalType> types;
  for (idx_t i = 0; i < input.GetColumnCount(); i++) {
    names.push_back(input.GetColumnName(i));
    types.push_back(input.GetColumnType(i));
  }
  table.schema = BuildIcebergSchema(names, types, table.format_version,
                                    table.last_column_id);
  table.location = QualifyTableLocation(context, data.raw_path);
  table.table_uuid = GenerateUUID();
  // fail before any data is written; the commit checks again
  if (HasFiles(context, JoinPath(table.location, "metadata"))) {
    ThrowTableExists(data.raw_path);
  }
  input.SetBindData<CopyBindData>(std::move(data));
}

void CopyInit(CopyFunction::CopyToInitInput &input) {
  input.SetInitData<CopyState>();
}

void CopyBatch(CopyFunction::CopyToBatchInput &input) {
  input.SetBatchData<ColumnDataCollection>(input.TakeBatch());
}

void CopyFlush(CopyFunction::CopyToFlushInput &input) {
  auto &state = input.GetInitData<CopyState>();
  auto &batch = input.GetBatchData<ColumnDataCollection>();
  std::lock_guard<std::mutex> guard(state.lock);
  if (!state.rows) {
    state.rows.emplace(std::move(batch));
  } else {
    state.rows->Combine(std::move(batch));
  }
}

void CopyFinalize(CopyFunction::CopyToFinalizeInput &input) {
  auto &context = input.GetContext();
  auto &data = input.GetBindData<CopyBindData>();
  auto &state = input.GetInitData<CopyState>();
  auto &table = data.table;
  auto fs = context.GetFileSystem();
  auto metadata_dir = JoinPath(table.location, "metadata");
  auto data_dir = table.properties.count("write.data.path")
                      ? table.properties.at("write.data.path")
                      : JoinPath(table.location, "data");
  auto connection = context.ConnectInTransaction();

  std::vector<std::string> files_written;
  std::vector<IcebergNewSnapshot> snapshots;
  int64_t next_row_id = 0;
  auto row_count = state.rows ? state.rows->GetRowCount() : 0;
  int64_t data_file_count = 0;
  try {
    std::string files;
    int64_t file_size = 0;
    if (row_count > 0) {
      // with a target file size the data is rotated over files in the data
      // directory
      auto target_size = table.properties.find("write.target-file-size-bytes");
      std::string target;
      std::string options =
          ParquetWriteOptions(table.schema, table.properties) +
          ", RETURN_STATS";
      if (target_size != table.properties.end()) {
        target = data_dir;
        options += ", FILE_SIZE_BYTES " + SQLString(target_size->second) +
                   ", FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE true";
      } else {
        fs.CreateDirectory(data_dir);
        target = JoinPath(data_dir, GenerateUUID() + ".parquet");
        files_written.push_back(target);
      }
      auto sql = "COPY (SELECT " + CastToSchema(table.schema) +
                 " FROM __iceberg_rows) TO " + SQLString(target) + " (" +
                 options + ")";
      auto statements = connection.ParseSQL(sql);
      auto statement = statements.Next();
      std::vector<std::string> column_names;
      for (auto &column : table.schema.columns) {
        column_names.push_back(column.name);
      }
      statement.AddCollection("__iceberg_rows", *state.rows, column_names);
      std::vector<IcebergDataFileWritten> written;
      for (auto &stats : FetchAll(connection.Execute(statement))) {
        IcebergDataFileWritten file;
        // the copy reports local paths without their file:// scheme
        file.path = WrittenFilePath(data_dir, GetText(stats[0]));
        file.record_count = GetInt(stats[1]);
        file.file_size = GetInt(stats[2]);
        file.column_statistics = "CAST(" + stats[4].ToSQLString() +
                                 " AS MAP(VARCHAR, MAP(VARCHAR, VARCHAR)))";
        file_size += file.file_size;
        if (target_size != table.properties.end()) {
          files_written.push_back(file.path);
        }
        written.push_back(std::move(file));
      }
      data_file_count = static_cast<int64_t>(written.size());
      files = DataFilesRelation(table, written);
    }
    // a table may have been created at this location while the data was written
    if (HasFiles(context, metadata_dir)) {
      ThrowTableExists(data.raw_path);
    }
    fs.CreateDirectory(metadata_dir);
    auto timestamp_ms = NowMs();
    if (row_count > 0) {
      auto snapshot_id = GenerateSnapshotId();
      auto manifest = WriteDataManifest(context, connection, table, snapshot_id,
                                        1, files, nullptr, "");
      files_written.push_back(manifest.path);
      manifest.added_files = static_cast<int32_t>(data_file_count);
      manifest.added_rows = static_cast<int64_t>(row_count);
      if (table.format_version >= 3) {
        manifest.first_row_id = 0;
      }
      IcebergNewSnapshot snapshot;
      snapshot.snapshot_id = snapshot_id;
      snapshot.sequence_number = 1;
      snapshot.timestamp_ms = timestamp_ms;
      snapshot.operation = "append";
      snapshot.manifest_list =
          JoinPath(metadata_dir, "snap-" + std::to_string(snapshot_id) + "-1-" +
                                     GenerateUUID() + ".avro");
      snapshot.first_row_id = 0;
      snapshot.added_rows = static_cast<int64_t>(row_count);
      auto rows = std::to_string(row_count);
      auto size = std::to_string(file_size);
      auto file_count = std::to_string(data_file_count);
      snapshot.summary = {
          {"added-data-files", file_count}, {"added-records", rows},
          {"added-files-size", size},       {"changed-partition-count", "1"},
          {"total-data-files", file_count}, {"total-records", rows},
          {"total-files-size", size},       {"total-delete-files", "0"},
          {"total-position-deletes", "0"},  {"total-equality-deletes", "0"}};
      WriteManifestList(connection, table, {manifest}, snapshot.manifest_list,
                        "");
      files_written.push_back(snapshot.manifest_list);
      snapshots.push_back(std::move(snapshot));
      next_row_id = static_cast<int64_t>(row_count);
    }
    auto version_hint = GenerateUUID();
    auto metadata_path =
        JoinPath(metadata_dir, version_hint + ".metadata.json");
    WriteTextFile(
        context, metadata_path,
        TableMetadataJSON(table, snapshots, timestamp_ms, next_row_id));
    files_written.push_back(metadata_path);
    // the version hint commits the table: of two COPYs creating it, only one
    // creates the hint
    if (!CreateExclusive(context,
                         JoinPath(metadata_dir, DEFAULT_VERSION_HINT_FILE),
                         version_hint)) {
      ThrowTableExists(data.raw_path);
    }
  } catch (...) {
    RemoveFilesBestEffort(context, files_written);
    throw;
  }
}

} // namespace

void RegisterWriteFunctions(Extension &extension, Factory &factory) {
  auto copy = CopyFunction::Create(factory);
  copy.SetName("iceberg")
      .SetCopyToBindCallback(CopyBind)
      .SetCopyToInitCallback(CopyInit)
      .SetCopyToBatchCallback(CopyBatch)
      .SetCopyToFlushCallback(CopyFlush)
      .SetCopyToFinalizeCallback(CopyFinalize);
  extension.Register(copy);
}

} // namespace iceberg_v2
