#include "iceberg_v2.hpp"

#include "roaring/roaring.hh"
#include "yyjson.hpp"

#include <algorithm>
#include <cstring>

namespace iceberg_v2 {

//===--------------------------------------------------------------------===//
// The schema of the reader: the columns of a table by field id
//===--------------------------------------------------------------------===//
namespace {

idx_t SchemaDepth(const std::vector<IcebergColumn> &columns) {
	idx_t depth = 0;
	for (auto &column : columns) {
		if (!column.children.empty()) {
			depth = std::max<idx_t>(depth, 1 + SchemaDepth(column.children));
		}
	}
	return depth;
}

//! The type of a column definition of the schema option at a nesting level:
//! every level has one type
std::string SchemaEntryType(idx_t level, idx_t depth) {
	std::string result = "STRUCT(name VARCHAR, type VARCHAR, default_value VARCHAR";
	if (level < depth) {
		result += ", children MAP(INTEGER, " + SchemaEntryType(level + 1, depth) + ")";
	}
	return result + ")";
}

Value MakeSchemaMap(Factory &factory, const std::vector<IcebergColumn> &columns, idx_t level, idx_t depth) {
	std::vector<std::pair<Value, Value>> entries;
	auto varchar = factory.ParseType("VARCHAR");
	for (auto &column : columns) {
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("name", Value::Create(factory, varchar_t(column.name)));
		fields.emplace_back("type", Value::Create(factory, varchar_t(column.duckdb_type)));
		fields.emplace_back("default_value", column.initial_default
		                                         ? Value::Create(factory, varchar_t(*column.initial_default))
		                                         : Value::CreateNull(factory, varchar));
		if (level < depth) {
			auto children_type = "MAP(INTEGER, " + SchemaEntryType(level + 1, depth) + ")";
			fields.emplace_back("children", column.children.empty()
			                                    ? Value::CreateNull(factory, factory.ParseType(children_type))
			                                    : MakeSchemaMap(factory, column.children, level + 1, depth));
		}
		entries.emplace_back(Value::Create(factory, column.id), Value::CreateStruct(factory, fields));
	}
	return Value::CreateMap(factory, entries);
}

//! The SQL path of a field of a schema, e.g. "a"."b" for field b of struct a
bool FieldPath(const std::vector<IcebergColumn> &columns, int32_t field_id, std::string &path) {
	for (auto &column : columns) {
		if (column.id == field_id) {
			path = SQLIdentifier(column.name);
			return true;
		}
		if (column.type == "struct") {
			std::string child;
			if (FieldPath(column.children, field_id, child)) {
				path = SQLIdentifier(column.name) + "." + child;
				return true;
			}
		}
	}
	return false;
}

} // namespace

Value MakeReaderSchema(Factory &factory, const IcebergSchema &schema) {
	return MakeSchemaMap(factory, schema.columns, 0, SchemaDepth(schema.columns));
}

//===--------------------------------------------------------------------===//
// Planning: the data files of a snapshot and the deletes that apply to them
//===--------------------------------------------------------------------===//
namespace {

struct BoundEntry {
	const IcebergManifest *manifest;
	const IcebergManifestEntry *entry;
};

bool SamePartition(const IcebergDataFile &a, const IcebergDataFile &b) {
	return a.partition == b.partition;
}

bool DeleteApplies(const IcebergTableMetadata &metadata, const BoundEntry &deletes, const BoundEntry &data) {
	auto &delete_file = deletes.entry->data_file;
	auto &data_file = data.entry->data_file;
	if (delete_file.referenced_data_file && *delete_file.referenced_data_file != data_file.file_path) {
		return false;
	}
	auto delete_sequence_number = deletes.entry->sequence_number;
	auto data_sequence_number = data.entry->sequence_number;
	if (delete_file.content == FileContent::EQUALITY_DELETES) {
		if (delete_sequence_number <= data_sequence_number) {
			return false;
		}
	} else if (delete_sequence_number < data_sequence_number) {
		return false;
	}
	auto &spec = metadata.GetPartitionSpec(deletes.manifest->partition_spec_id);
	if (!spec.IsUnpartitioned()) {
		if (deletes.manifest->partition_spec_id != data.manifest->partition_spec_id) {
			return false;
		}
		if (!SamePartition(delete_file, data_file)) {
			return false;
		}
	}
	return true;
}

//! The values of the identity partition columns of a data file, which the file
//! does not need to store
std::vector<std::pair<std::string, std::optional<std::string>>>
IdentityValues(const IcebergTableMetadata &metadata, const IcebergSchema &schema, const BoundEntry &data) {
	std::vector<std::pair<std::string, std::optional<std::string>>> result;
	auto &file = data.entry->data_file;
	auto &spec = metadata.GetPartitionSpec(data.manifest->partition_spec_id);
	for (auto &field : spec.fields) {
		if (field.transform != "identity") {
			continue;
		}
		const IcebergColumn *source = nullptr;
		for (auto &column : schema.columns) {
			if (column.id == field.source_id) {
				source = &column;
			}
		}
		if (!source || !source->children.empty()) {
			continue;
		}
		for (auto &value : file.partition) {
			if (value.first == field.name) {
				result.emplace_back(source->name, value.second);
			}
		}
	}
	return result;
}

//! Whether DuckDB keeps min/max statistics for the Iceberg primitive type
bool HasNumericStatistics(const std::string &type) {
	static constexpr const char *TYPES[] = {"int",  "long",      "float",       "double",       "date",
	                                        "time", "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"};
	for (auto candidate : TYPES) {
		if (type == candidate) {
			return true;
		}
	}
	return StartsWith(type, "decimal");
}

//! The statistics of the top-level primitive columns of a data file, from the metrics its manifest entry records.
//! The scan skips the files they prove a filter false for.
std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>>
FileColumnStatistics(Factory &factory, const IcebergSchema &schema, const IcebergDataFile &file) {
	std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>> result;
	for (auto &column : schema.columns) {
		if (!column.children.empty() || column.type == "struct" || column.type == "list" || column.type == "map") {
			continue;
		}
		std::vector<std::pair<std::string, std::string>> stats;
		auto value_count = file.value_counts.find(column.id);
		auto null_count = file.null_value_counts.find(column.id);
		if (null_count != file.null_value_counts.end()) {
			stats.emplace_back("count", std::to_string(value_count != file.value_counts.end() ? value_count->second
			                                                                                  : file.record_count));
			stats.emplace_back("null_count", std::to_string(null_count->second));
		}
		if (HasNumericStatistics(column.type)) {
			auto lower = file.lower_bounds.find(column.id);
			auto upper = file.upper_bounds.find(column.id);
			// NaN sorts above every number in DuckDB, and Iceberg bounds leave it out
			bool may_have_nan = false;
			if (column.type == "float" || column.type == "double") {
				auto nan_count = file.nan_value_counts.find(column.id);
				may_have_nan = nan_count == file.nan_value_counts.end() || nan_count->second != 0;
			}
			if (lower != file.lower_bounds.end() && upper != file.upper_bounds.end() && !may_have_nan) {
				auto min = DecodeIcebergBound(factory, column, lower->second);
				auto max = DecodeIcebergBound(factory, column, upper->second);
				if (min && max) {
					stats.emplace_back("min", *min);
					stats.emplace_back("max", *max);
				}
			}
		}
		if (stats.empty()) {
			continue;
		}
		std::string key = "\"";
		for (auto c : column.name) {
			key += c == '"' ? std::string("\"\"") : std::string(1, c);
		}
		result.emplace_back(key + "\"", std::move(stats));
	}
	return result;
}

std::string DeletedPositionsQuery(const IcebergOptions &options, const std::string &table_location,
                                  const IcebergDataFile &data_file,
                                  const std::vector<const IcebergDataFile *> &deletes) {
	std::string positions;
	for (auto delete_file : deletes) {
		auto path = options.ResolvePath(table_location, delete_file->file_path);
		std::string source;
		if (Lower(delete_file->file_format) == "puffin") {
			if (!delete_file->content_offset || !delete_file->content_size_in_bytes) {
				throw InvalidConfigurationException("Deletion vector " + delete_file->file_path +
				                                    " has no content offset or size");
			}
			source = "SELECT pos FROM __iceberg_deletion_vector(" + SQLString(path) + ", " +
			         std::to_string(*delete_file->content_offset) + ", " +
			         std::to_string(*delete_file->content_size_in_bytes) + ")";
		} else {
			source = "SELECT pos FROM read_parquet(" + SQLString(path) +
			         ") WHERE file_path = " + SQLString(data_file.file_path);
		}
		positions += (positions.empty() ? "" : " UNION ") + source;
	}
	return positions;
}

} // namespace

IcebergScanPlan PlanScan(Context &context, const IcebergResolvedTable &table, const IcebergSnapshotScan &scan,
                         const IcebergOptions &options) {
	IcebergScanPlan plan;
	if (!scan.snapshot) {
		return plan;
	}
	auto &metadata = table.metadata;
	auto &schema = metadata.GetSchema(scan.schema_id);
	auto manifests = ReadSnapshotManifests(context, table, *scan.snapshot, options);
	std::vector<BoundEntry> data_entries;
	std::vector<BoundEntry> delete_entries;
	for (auto &manifest : manifests) {
		for (auto &entry : manifest.entries) {
			if (entry.status == EntryStatus::DELETED) {
				continue;
			}
			BoundEntry bound {&manifest.manifest, &entry};
			if (entry.data_file.content == FileContent::DATA) {
				if (Lower(entry.data_file.file_format) == "puffin") {
					continue;
				}
				data_entries.push_back(bound);
			} else {
				delete_entries.push_back(bound);
			}
		}
	}
	auto &factory = context.GetFactory();
	std::string reader_schema;
	for (auto &data : data_entries) {
		auto &data_file = data.entry->data_file;
		if (Lower(data_file.file_format) != "parquet") {
			throw NotImplementedException("Iceberg data files of format '" + data_file.file_format +
			                              "' are not supported");
		}
		IcebergScanFile file;
		file.path = options.ResolvePath(table.table_location, data_file.file_path);
		file.column_values = IdentityValues(metadata, schema, data);
		file.column_statistics = FileColumnStatistics(factory, schema, data_file);
		std::vector<const IcebergDataFile *> positional;
		std::vector<const IcebergDataFile *> equality;
		for (auto &deletes : delete_entries) {
			if (!DeleteApplies(metadata, deletes, data)) {
				continue;
			}
			auto &delete_file = deletes.entry->data_file;
			(delete_file.content == FileContent::EQUALITY_DELETES ? equality : positional).push_back(&delete_file);
		}
		auto positions = DeletedPositionsQuery(options, table.table_location, data_file, positional);
		if (!equality.empty()) {
			// The rows an equality delete removes are found by their values: the
			// filter query reads the data file to keep the rows no equality delete
			// matches
			if (reader_schema.empty()) {
				reader_schema = MakeReaderSchema(factory, schema).ToSQLString();
			}
			std::string conditions;
			for (idx_t i = 0; i < equality.size(); i++) {
				auto &delete_file = *equality[i];
				std::string matches;
				for (auto field_id : delete_file.equality_ids) {
					std::string path;
					if (!FieldPath(schema.columns, field_id, path)) {
						throw InvalidConfigurationException("Equality delete field id " + std::to_string(field_id) +
						                                    " is not a field of the table schema");
					}
					matches +=
					    (matches.empty() ? "" : " AND ") + std::string("e.") + path + " IS NOT DISTINCT FROM d." + path;
				}
				if (matches.empty()) {
					throw InvalidConfigurationException("Equality delete file " + delete_file.file_path +
					                                    " has no equality ids");
				}
				conditions += " AND NOT EXISTS (SELECT 1 FROM read_parquet(" +
				              SQLString(options.ResolvePath(table.table_location, delete_file.file_path)) +
				              ", schema = " + reader_schema + ") e WHERE " + matches + ")";
			}
			if (!positions.empty()) {
				conditions += " AND d.file_row_number NOT IN (" + positions + ")";
			}
			file.filter_query = "SELECT d.file_row_number AS row_start, "
			                    "d.file_row_number + 1 AS row_end, NULL::BIT "
			                    "AS bits FROM read_parquet(" +
			                    SQLString(file.path) + ", schema = " + reader_schema +
			                    ", file_row_number = true) d WHERE true" + conditions;
			plan.exact_count = false;
		} else if (!positions.empty()) {
			// The ranges between the deleted rows
			file.filter_query = "SELECT pos + 1 AS row_start, lead(pos) OVER (ORDER "
			                    "BY pos ASC) AS row_end, NULL::BIT "
			                    "AS bits FROM (SELECT -1::BIGINT AS pos UNION " +
			                    positions + ")";
			plan.exact_count = false;
		} else {
			file.row_count = data_file.record_count;
		}
		plan.cardinality += static_cast<idx_t>(std::max<int64_t>(data_file.record_count, 0));
		plan.files.push_back(std::move(file));
	}
	return plan;
}

//===--------------------------------------------------------------------===//
// The scan function: lists the data files for read_parquet
//===--------------------------------------------------------------------===//
namespace {

struct ScanData {
	std::vector<IcebergScanFile> files;
};

struct ScanState {
	idx_t next = 0;
};

constexpr const char *SCAN_FILE_TYPE = "STRUCT(filename VARCHAR, row_count UBIGINT, filter_query VARCHAR, "
                                       "column_values MAP(VARCHAR, VARCHAR), "
                                       "column_statistics MAP(VARCHAR, MAP(VARCHAR, VARCHAR)))";

void ScanInitGlobal(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<ScanState>();
}

void ScanExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<ScanData>();
	auto &state = input.GetGlobalState<ScanState>();
	auto &factory = input.GetContext().GetFactory();
	auto chunk = input.GetOutputChunk();
	auto files = chunk.GetVector(0);
	auto count = std::min<idx_t>(data.files.size() - state.next, chunk.GetCapacity());
	files.SetSize(count);
	auto varchar = factory.ParseType("VARCHAR");
	for (idx_t row = 0; row < count; row++) {
		auto &file = data.files[state.next++];
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("filename", Value::Create(factory, varchar_t(file.path)));
		fields.emplace_back("row_count", file.row_count ? Value::Create(factory, static_cast<uint64_t>(*file.row_count))
		                                                : Value::CreateNull(factory, factory.ParseType("UBIGINT")));
		fields.emplace_back("filter_query", file.filter_query ? Value::Create(factory, varchar_t(*file.filter_query))
		                                                      : Value::CreateNull(factory, varchar));
		if (file.column_values.empty()) {
			fields.emplace_back("column_values",
			                    Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, VARCHAR)")));
		} else {
			std::vector<std::pair<Value, Value>> values;
			for (auto &entry : file.column_values) {
				values.emplace_back(Value::Create(factory, varchar_t(entry.first)),
				                    entry.second ? Value::Create(factory, varchar_t(*entry.second))
				                                 : Value::CreateNull(factory, varchar));
			}
			fields.emplace_back("column_values", Value::CreateMap(factory, values));
		}
		if (file.column_statistics.empty()) {
			fields.emplace_back("column_statistics",
			                    Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, MAP(VARCHAR, VARCHAR))")));
		} else {
			std::vector<std::pair<Value, Value>> columns;
			for (auto &column : file.column_statistics) {
				std::vector<std::pair<Value, Value>> stats;
				for (auto &stat : column.second) {
					stats.emplace_back(Value::Create(factory, varchar_t(stat.first)),
					                   Value::Create(factory, varchar_t(stat.second)));
				}
				columns.emplace_back(Value::Create(factory, varchar_t(column.first)), Value::CreateMap(factory, stats));
			}
			fields.emplace_back("column_statistics", Value::CreateMap(factory, columns));
		}
		files.SetValue(row, Value::CreateStruct(factory, fields));
	}
}

std::string PathArgument(FunctionBindInput &input) {
	auto value = input.GetConstantArgument(0);
	if (value.IsNull()) {
		throw InvalidInputException("The Iceberg table path cannot be NULL");
	}
	return value.ToText();
}

void IcebergScanBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	BindScan(input, table, options);
}

//===--------------------------------------------------------------------===//
// Deletion vectors: the positions a deletion-vector-v1 blob of a puffin file
// deletes
//===--------------------------------------------------------------------===//
struct DeletionVectorData {
	std::vector<int64_t> positions;
};

struct DeletionVectorState {
	idx_t next = 0;
};

uint32_t LoadBigEndian32(const uint8_t *data) {
	return (uint32_t(data[0]) << 24) | (uint32_t(data[1]) << 16) | (uint32_t(data[2]) << 8) | uint32_t(data[3]);
}

uint32_t Crc32(const uint8_t *data, size_t length) {
	uint32_t crc = 0xFFFFFFFF;
	for (size_t i = 0; i < length; i++) {
		crc ^= data[i];
		for (int bit = 0; bit < 8; bit++) {
			crc = (crc & 1) ? (0xEDB88320 ^ (crc >> 1)) : (crc >> 1);
		}
	}
	return crc ^ 0xFFFFFFFF;
}

std::vector<int64_t> DecodeDeletionVector(const std::vector<uint8_t> &blob) {
	// https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type
	if (blob.size() < 12) {
		throw InvalidConfigurationException("Blob is too small (length of " + std::to_string(blob.size()) +
		                                    " bytes) to be a deletion-vector-v1");
	}
	auto data = blob.data();
	auto vector_size = LoadBigEndian32(data);
	static const uint8_t MAGIC[] = {0xD1, 0xD3, 0x39, 0x64};
	if (memcmp(data + 4, MAGIC, 4) != 0) {
		throw InvalidInputException("Magic bytes mismatch, deletion vector is corrupt!");
	}
	if (vector_size + 8 > blob.size()) {
		throw InvalidInputException("Deletion vector length exceeds its blob");
	}
	auto checksummed = data + 4;
	auto stored_checksum = LoadBigEndian32(data + 4 + vector_size);
	if (Crc32(checksummed, vector_size) != stored_checksum) {
		throw InvalidInputException("Stored checksum does not match computed "
		                            "checksum, the DeletionVector is corrupted");
	}
	auto pos = data + 8;
	auto end = data + 4 + vector_size;
	if (end - pos < 8) {
		throw InvalidInputException("Deletion vector is truncated");
	}
	int64_t bitmap_count;
	memcpy(&bitmap_count, pos, sizeof(int64_t));
	pos += sizeof(int64_t);
	std::vector<int64_t> positions;
	for (int64_t i = 0; i < bitmap_count; i++) {
		if (end - pos < 4) {
			throw InvalidInputException("Deletion vector is truncated");
		}
		uint32_t key;
		memcpy(&key, pos, sizeof(uint32_t));
		pos += sizeof(uint32_t);
		auto available = static_cast<size_t>(end - pos);
		auto size =
		    roaring::api::roaring_bitmap_portable_deserialize_size(reinterpret_cast<const char *>(pos), available);
		if (size == 0) {
			throw InvalidInputException("Deletion vector holds an invalid bitmap");
		}
		auto bitmap = roaring::Roaring::readSafe(reinterpret_cast<const char *>(pos), size);
		pos += size;
		auto high = static_cast<int64_t>(key) << 32;
		for (auto low : bitmap) {
			positions.push_back(high | static_cast<int64_t>(low));
		}
	}
	return positions;
}

void ReadExactly(FileHandle &handle, uint8_t *buffer, idx_t size, idx_t offset, const std::string &path) {
	idx_t read = 0;
	while (read < size) {
		auto bytes = handle.ReadAt(buffer + read, size - read, offset + read);
		if (bytes == 0) {
			throw IOException("Could not read the deletion vector of " + path);
		}
		read += bytes;
	}
}

//! Why the footer of a Puffin file does not list the deletion vector blob, or
//! empty when it does
std::string VerifyPuffinDeletionVector(FileHandle &handle, const std::string &path, int64_t offset, int64_t length) {
	using namespace duckdb_yyjson; // NOLINT
	static constexpr idx_t TRAILER = 12;
	auto size = handle.Size();
	if (size < 8 + TRAILER) {
		return "Puffin file '" + path + "' is too small to contain a footer";
	}
	uint8_t head[4];
	uint8_t trailer[TRAILER];
	ReadExactly(handle, head, 4, 0, path);
	ReadExactly(handle, trailer, TRAILER, size - TRAILER, path);
	if (memcmp(head, "PFA1", 4) != 0 || memcmp(trailer + 8, "PFA1", 4) != 0) {
		return "Puffin file '" + path + "' does not start and end with the Puffin magic";
	}
	uint32_t payload_size = 0;
	for (int i = 0; i < 4; i++) {
		payload_size |= static_cast<uint32_t>(trailer[i]) << (8 * i);
	}
	if ((trailer[4] & 1) != 0) {
		return "Compressed Puffin footers are not supported";
	}
	if (payload_size + TRAILER + 4 > size - 4) {
		return "Puffin file '" + path + "' has an invalid footer payload size";
	}
	std::string payload(payload_size, '\0');
	ReadExactly(handle, reinterpret_cast<uint8_t *>(&payload[0]), payload_size, size - TRAILER - payload_size, path);
	auto doc = yyjson_read(payload.data(), payload.size(), YYJSON_READ_NOFLAG);
	if (!doc) {
		return "Puffin file '" + path + "' has an invalid footer";
	}
	bool contains_blob = false;
	std::string error;
	size_t index, max;
	yyjson_val *blob;
	yyjson_arr_foreach(yyjson_obj_get(yyjson_doc_get_root(doc), "blobs"), index, max, blob) {
		auto type = yyjson_get_str(yyjson_obj_get(blob, "type"));
		if (!type || std::string(type) != "deletion-vector-v1") {
			error = "Deletion vector Puffin blob type mismatch: expected "
			        "deletion-vector-v1";
			break;
		}
		if (yyjson_get_sint(yyjson_obj_get(blob, "offset")) == offset &&
		    yyjson_get_sint(yyjson_obj_get(blob, "length")) == length) {
			contains_blob = true;
		}
	}
	yyjson_doc_free(doc);
	if (error.empty() && !contains_blob) {
		error = "Deletion vector blob with offset (" + std::to_string(offset) + ") and length (" +
		        std::to_string(length) + ") not found in Puffin file";
	}
	return error;
}

void DeletionVectorBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto path = PathArgument(input);
	auto offset = GetInt(input.GetConstantArgument(1));
	auto length = GetInt(input.GetConstantArgument(2));
	if (offset < 0 || length < 0) {
		throw InvalidInputException("Invalid deletion vector offset or length");
	}
	std::vector<uint8_t> blob(static_cast<size_t>(length));
	auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::READ});
	ReadExactly(handle, blob.data(), blob.size(), static_cast<idx_t>(offset), path);
	auto skip = context.GetConfig().TryGetOption(SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE);
	if (!skip || skip->value.IsNull() || !skip->value.Get<bool>()) {
		auto error = VerifyPuffinDeletionVector(handle, path, offset, length);
		if (!error.empty()) {
			throw InvalidConfigurationException(error +
			                                    ". Older versions of DuckDB wrote deletion vector files as bare "
			                                    "blobs. "
			                                    "To read those files, run \"SET " +
			                                    SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE + " = true\"");
		}
	}
	DeletionVectorData data;
	data.positions = DecodeDeletionVector(blob);
	input.SetBindData<DeletionVectorData>(std::move(data));
	input.AddResultColumn("pos", context.GetFactory().ParseType("BIGINT"));
}

void DeletionVectorInit(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<DeletionVectorState>();
}

void DeletionVectorExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<DeletionVectorData>();
	auto &state = input.GetGlobalState<DeletionVectorState>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	auto count = std::min<idx_t>(data.positions.size() - state.next, chunk.GetCapacity());
	auto out = vector.GetDataMutable<int64_t>();
	for (idx_t i = 0; i < count; i++) {
		out[i] = data.positions[state.next++];
	}
	vector.SetSize(count);
}

} // namespace

TableFunction MakeScanFunction(Factory &factory, const std::string &name) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.SetFileReader("read_parquet", factory.ParseType(SCAN_FILE_TYPE));
	function.SetInitGlobalCallback(ScanInitGlobal);
	function.SetExecCallback(ScanExec);
	return function;
}

template <class INPUT>
static void BindScanInternal(INPUT &input, const IcebergResolvedTable &table, const IcebergOptions &options) {
	auto &context = input.GetContext();
	auto scan = table.GetSnapshot(options);
	auto &schema = table.metadata.GetSchema(scan.schema_id);
	auto plan = PlanScan(context, table, scan, options);
	input.SetCardinality(plan.cardinality, plan.exact_count);
	input.SetReaderOption("schema", MakeReaderSchema(context.GetFactory(), schema));
	if (plan.files.empty()) {
		input.SetReaderOption("allow_empty", Value::Create(context.GetFactory(), true));
	}
	ScanData data;
	data.files = std::move(plan.files);
	input.template SetBindData<ScanData>(std::move(data));
}

void BindScan(TableFunction::BindInput &input, const IcebergResolvedTable &table, const IcebergOptions &options) {
	BindScanInternal(input, table, options);
}

void BindScan(VirtualTableEntry::ScanBindInput &input, const IcebergResolvedTable &table,
              const IcebergOptions &options) {
	BindScanInternal(input, table, options);
}

void RegisterScanFunctions(Extension &extension, Factory &factory) {
	auto scan = MakeScanFunction(factory, "iceberg_scan");
	scan.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		AddIcebergOptions(signature, factory, true);
	});
	scan.SetBindCallback(IcebergScanBind);
	extension.Register(scan);

	auto deletion_vector = TableFunction::Create(factory);
	deletion_vector.SetName("__iceberg_deletion_vector");
	deletion_vector.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("BIGINT"));
		signature.AddParameter(factory.ParseType("BIGINT"));
	});
	deletion_vector.SetBindCallback(DeletionVectorBind);
	deletion_vector.SetInitGlobalCallback(DeletionVectorInit);
	deletion_vector.SetExecCallback(DeletionVectorExec);
	extension.Register(deletion_vector);
}

} // namespace iceberg_v2
