#include "iceberg_v2.hpp"

#include "roaring/roaring.hh"
#include "yyjson.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <set>
#include <type_traits>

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
bool HasMinMaxStatistics(const std::string &type) {
	static constexpr const char *TYPES[] = {"int",          "long",   "float",         "double",
	                                        "date",         "time",   "timestamp",     "timestamptz",
	                                        "timestamp_ns", "string", "timestamptz_ns"};
	for (auto candidate : TYPES) {
		if (type == candidate) {
			return true;
		}
	}
	return StartsWith(type, "decimal");
}

//! Whether a float or double bound is NaN, which a writer that keeps NaN out of its bounds never writes
bool IsNaNBound(const std::string &bytes) {
	if (bytes.size() == sizeof(float)) {
		float value;
		std::memcpy(&value, bytes.data(), sizeof(float));
		return std::isnan(value);
	}
	if (bytes.size() == sizeof(double)) {
		double value;
		std::memcpy(&value, bytes.data(), sizeof(double));
		return std::isnan(value);
	}
	return false;
}

//! The key of a column or struct field in column_statistics: the quoted names of its path, joined by dots
std::string StatisticsKey(const std::string &prefix, const std::string &name) {
	std::string key = prefix.empty() ? "\"" : prefix + ".\"";
	for (auto c : name) {
		key += c == '"' ? std::string("\"\"") : std::string(1, c);
	}
	return key + "\"";
}

//! Adds the statistics of a primitive column or struct field, and those of the fields of a struct, under `prefix`.
//! The fields of a list or map have none: their bounds hold for the elements, not for a value per row.
void AddFileColumnStatistics(
    Factory &factory, const IcebergColumn &column, const IcebergDataFile &file,
    const std::optional<std::set<int32_t>> &mapped_ids, const std::string &prefix,
    std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>> &result) {
	if (column.type == "list" || column.type == "map") {
		return;
	}
	auto key = StatisticsKey(prefix, column.name);
	if (column.type == "struct") {
		for (auto &child : column.children) {
			AddFileColumnStatistics(factory, child, file, mapped_ids, key, result);
		}
		return;
	}
	if (!column.children.empty() || (mapped_ids && !mapped_ids->count(column.id))) {
		return;
	}
	std::vector<std::pair<std::string, std::string>> stats;
	auto value_count = file.value_counts.find(column.id);
	auto null_count = file.null_value_counts.find(column.id);
	if (null_count != file.null_value_counts.end()) {
		stats.emplace_back(
		    "count", std::to_string(value_count != file.value_counts.end() ? value_count->second : file.record_count));
		stats.emplace_back("null_count", std::to_string(null_count->second));
	}
	if (HasMinMaxStatistics(column.type)) {
		auto lower = file.lower_bounds.find(column.id);
		auto upper = file.upper_bounds.find(column.id);
		auto floating = column.type == "float" || column.type == "double";
		if (floating) {
			// Iceberg bounds leave NaN out: a file holds NaN unless its NaN count says it holds none
			auto nan_count = file.nan_value_counts.find(column.id);
			auto may_have_nan = nan_count == file.nan_value_counts.end() || nan_count->second != 0;
			stats.emplace_back("contains_nan", may_have_nan ? "true" : "false");
		}
		if (lower != file.lower_bounds.end() && upper != file.upper_bounds.end() &&
		    !(floating && IsNaNBound(lower->second))) {
			auto min = DecodeIcebergPruningBound(factory, column, lower->second, false);
			auto max = DecodeIcebergPruningBound(factory, column, upper->second, true);
			if (min && max) {
				stats.emplace_back("min", *min);
				stats.emplace_back("max", *max);
			}
		}
	}
	if (!stats.empty()) {
		result.emplace_back(key, std::move(stats));
	}
}

//! The statistics of the primitive columns and struct fields of a data file, from the metrics its manifest entry
//! records. The scan skips the files they prove a filter false for.
//! With a name mapping, only the columns it maps have statistics: a file without field ids has none of the others,
//! whatever its manifest entry recorded when it was mapped differently.
std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>>
FileColumnStatistics(Factory &factory, const IcebergSchema &schema, const IcebergDataFile &file,
                     const std::optional<std::set<int32_t>> &mapped_ids) {
	std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>> result;
	for (auto &column : schema.columns) {
		AddFileColumnStatistics(factory, column, file, mapped_ids, std::string(), result);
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

namespace {
std::vector<std::pair<std::string, int32_t>> NameMappingFieldIds(const IcebergTableMetadata &metadata);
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
	auto row_lineage = HasRowLineage(metadata, schema);
	std::optional<std::set<int32_t>> mapped_ids;
	if (metadata.properties.count("schema.name-mapping.default")) {
		mapped_ids.emplace();
		for (auto &entry : NameMappingFieldIds(metadata)) {
			mapped_ids->insert(entry.second);
		}
	}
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
	std::map<const IcebergManifest *, idx_t> manifest_indexes;
	for (auto &manifest : manifests) {
		if (manifest.manifest.content == ManifestContent::DATA) {
			manifest_indexes[&manifest.manifest] = plan.manifests.size();
			plan.manifests.push_back(manifest.manifest);
		}
	}
	for (auto &data : data_entries) {
		auto &data_file = data.entry->data_file;
		if (Lower(data_file.file_format) != "parquet") {
			throw NotImplementedException("Iceberg data files of format '" + data_file.file_format +
			                              "' are not supported");
		}
		IcebergScanFile file;
		file.path = options.ResolvePath(table.table_location, data_file.file_path);
		file.manifest_index = manifest_indexes[data.manifest];
		file.column_values = IdentityValues(metadata, schema, data);
		if (row_lineage) {
			// the bases of the row lineage columns, which the reader computes: a file of a snapshot the transaction
			// has not committed has no row ids or sequence number yet, only those its rows store
			bool pending = (data.entry->status == EntryStatus::ADDED &&
			                table.pending_snapshot_ids.count(data.entry->snapshot_id) > 0) ||
			               table.pending_row_id_manifests.count(data.manifest->manifest_path) > 0;
			if (!pending && data_file.first_row_id) {
				file.column_values.emplace_back(ROW_ID_COLUMN_NAME, std::to_string(*data_file.first_row_id));
				file.column_values.emplace_back(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME,
				                                std::to_string(data.entry->sequence_number));
			}
		}
		file.column_statistics = FileColumnStatistics(factory, schema, data_file, mapped_ids);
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
	std::vector<IcebergManifest> manifests;
	IcebergSchema schema;
	std::map<int32_t, IcebergPartitionSpec> specs;
	//! The field ids `schema.name-mapping.default` gives the columns of files written without them, by column path
	std::vector<std::pair<std::string, int32_t>> mapped_field_ids;
};

//! Adds the column paths and field ids of a list of name mappings to `result`
void CollectNameMapping(duckdb_yyjson::yyjson_val *fields, const std::string &prefix,
                        std::vector<std::pair<std::string, int32_t>> &result) {
	using namespace duckdb_yyjson; // NOLINT
	if (!yyjson_is_arr(fields)) {
		return;
	}
	size_t index, max;
	yyjson_val *field;
	yyjson_arr_foreach(fields, index, max, field) {
		auto field_id = yyjson_obj_get(field, "field-id");
		auto names = yyjson_obj_get(field, "names");
		size_t name_index, name_max;
		yyjson_val *name;
		yyjson_arr_foreach(names, name_index, name_max, name) {
			if (!yyjson_is_str(name)) {
				continue;
			}
			std::string text = yyjson_get_str(name);
			// writers name the elements of a list and the entries of a map differently, and the reader keeps their
			// names: a path the file does not have is ignored
			std::vector<std::string> paths;
			if (!prefix.empty() && text == "element") {
				for (auto alias : {"element", "list", "item", "array"}) {
					paths.push_back(prefix + SQLIdentifier(alias));
				}
			} else if (!prefix.empty() && (text == "key" || text == "value")) {
				paths.push_back(prefix + SQLIdentifier(text));
				paths.push_back(prefix + SQLIdentifier("key_value") + "." + SQLIdentifier(text));
			} else {
				paths.push_back(prefix + SQLIdentifier(text));
			}
			for (auto &path : paths) {
				if (yyjson_is_int(field_id)) {
					result.emplace_back(path, static_cast<int32_t>(yyjson_get_sint(field_id)));
				}
				CollectNameMapping(yyjson_obj_get(field, "fields"), path + ".", result);
			}
		}
	}
}

//! The field ids of the table's name mapping, by the column path the core reader names the columns of a file by
std::vector<std::pair<std::string, int32_t>> NameMappingFieldIds(const IcebergTableMetadata &metadata) {
	using namespace duckdb_yyjson; // NOLINT
	std::vector<std::pair<std::string, int32_t>> result;
	auto property = metadata.properties.find("schema.name-mapping.default");
	if (property == metadata.properties.end()) {
		return result;
	}
	auto doc = yyjson_read(property->second.data(), property->second.size(), YYJSON_READ_NOFLAG);
	if (!doc) {
		throw InvalidConfigurationException("The 'schema.name-mapping.default' of the table is not valid JSON");
	}
	CollectNameMapping(yyjson_doc_get_root(doc), "", result);
	yyjson_doc_free(doc);
	return result;
}

//===--------------------------------------------------------------------===//
// Manifest pruning: the partition summaries of a manifest bound the partition values of its files, so a filter on a
// partition source column may rule the whole manifest out
//===--------------------------------------------------------------------===//
struct ManifestPruner {
	Context &context;
	const ScanData &data;
	const TableFunction::FilterPushdownInput &input;

	//! The top-level column a column reference node refers to
	const IcebergColumn *Column(const Expression &expression) const {
		if (expression.GetType() != ExpressionType::BOUND_COLUMN_REF) {
			return nullptr;
		}
		auto index = input.GetColumnIndex(expression.GetColumnIndex());
		return index < data.schema.columns.size() ? &data.schema.columns[index] : nullptr;
	}

	//! SQL that is false only when no file of the manifest can hold a row `expression` keeps; empty when unknown
	std::string MayMatch(const IcebergManifest &manifest, const Expression &expression) const {
		auto type = expression.GetType();
		switch (type) {
		case ExpressionType::CONJUNCTION_AND:
		case ExpressionType::CONJUNCTION_OR: {
			std::string result;
			for (idx_t i = 0; i < expression.GetChildCount(); i++) {
				auto child = MayMatch(manifest, expression.GetChild(i));
				if (child.empty()) {
					if (type == ExpressionType::CONJUNCTION_OR) {
						return std::string();
					}
					continue;
				}
				result += (result.empty() ? "" : type == ExpressionType::CONJUNCTION_AND ? " AND " : " OR ") + child;
			}
			return result.empty() ? result : "(" + result + ")";
		}
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
			auto left = expression.GetChild(0);
			auto right = expression.GetChild(1);
			auto flipped = false;
			if (left.GetType() == ExpressionType::VALUE_CONSTANT) {
				std::swap(left, right);
				flipped = true;
			}
			if (right.GetType() != ExpressionType::VALUE_CONSTANT) {
				return std::string();
			}
			auto column = Column(left);
			if (!column) {
				return std::string();
			}
			if (flipped) {
				type =
				    type == ExpressionType::COMPARE_LESSTHAN            ? ExpressionType::COMPARE_GREATERTHAN
				    : type == ExpressionType::COMPARE_GREATERTHAN       ? ExpressionType::COMPARE_LESSTHAN
				    : type == ExpressionType::COMPARE_LESSTHANOREQUALTO ? ExpressionType::COMPARE_GREATERTHANOREQUALTO
				    : type == ExpressionType::COMPARE_GREATERTHANOREQUALTO ? ExpressionType::COMPARE_LESSTHANOREQUALTO
				                                                           : type;
			}
			return Compare(manifest, *column, type, right.GetConstantValue());
		}
		case ExpressionType::COMPARE_BETWEEN: {
			auto column = Column(expression.GetChild(0));
			auto lower = expression.GetChild(1);
			auto upper = expression.GetChild(2);
			if (!column || lower.GetType() != ExpressionType::VALUE_CONSTANT ||
			    upper.GetType() != ExpressionType::VALUE_CONSTANT) {
				return std::string();
			}
			auto low =
			    Compare(manifest, *column, ExpressionType::COMPARE_GREATERTHANOREQUALTO, lower.GetConstantValue());
			auto high = Compare(manifest, *column, ExpressionType::COMPARE_LESSTHANOREQUALTO, upper.GetConstantValue());
			if (low.empty() || high.empty()) {
				return low.empty() ? high : low;
			}
			return "(" + low + " AND " + high + ")";
		}
		case ExpressionType::COMPARE_IN: {
			auto column = Column(expression.GetChild(0));
			if (!column) {
				return std::string();
			}
			std::string result;
			for (idx_t i = 1; i < expression.GetChildCount(); i++) {
				auto candidate = expression.GetChild(i);
				if (candidate.GetType() != ExpressionType::VALUE_CONSTANT) {
					return std::string();
				}
				auto match = Compare(manifest, *column, ExpressionType::COMPARE_EQUAL, candidate.GetConstantValue());
				if (match.empty()) {
					return std::string();
				}
				result += (result.empty() ? "" : " OR ") + match;
			}
			return result.empty() ? result : "(" + result + ")";
		}
		case ExpressionType::OPERATOR_IS_NULL: {
			auto column = Column(expression.GetChild(0));
			if (!column) {
				return std::string();
			}
			auto &spec = data.specs.at(manifest.partition_spec_id);
			for (idx_t i = 0; i < spec.fields.size() && i < manifest.partitions.size(); i++) {
				auto &field = spec.fields[i];
				// every transform but void maps NULL to NULL, and only NULL to NULL
				if (field.source_id == column->id && field.transform != "void" &&
				    !manifest.partitions[i].contains_null) {
					return "false";
				}
			}
			return std::string();
		}
		default:
			return std::string();
		}
	}

	//! SQL that is false only when no file of the manifest holds a value of `column` that compares as `type` to
	//! `constant`
	std::string Compare(const IcebergManifest &manifest, const IcebergColumn &column, ExpressionType type,
	                    const Value &constant) const {
		if (constant.IsNull() || !column.children.empty()) {
			return std::string();
		}
		auto &spec = data.specs.at(manifest.partition_spec_id);
		std::string result;
		for (idx_t i = 0; i < spec.fields.size() && i < manifest.partitions.size(); i++) {
			auto &field = spec.fields[i];
			if (field.source_id != column.id) {
				continue;
			}
			auto &transform = field.transform;
			auto identity = transform == "identity";
			auto monotonic = identity || transform == "year" || transform == "month" || transform == "day" ||
			                 transform == "hour" || StartsWith(transform, "truncate");
			auto bucket = StartsWith(transform, "bucket");
			if (!monotonic && !(bucket && type == ExpressionType::COMPARE_EQUAL)) {
				continue;
			}
			auto &summary = manifest.partitions[i];
			auto result_type = PartitionResultIcebergType(field, data.schema);
			if (result_type == "uuid") {
				continue;
			}
			// floating bounds hold only when the manifest says that none of its values is NaN
			auto floating = result_type == "float" || result_type == "double";
			if (floating && (!identity || !summary.contains_nan || *summary.contains_nan)) {
				continue;
			}
			if (!summary.lower_bound || !summary.upper_bound) {
				// a manifest whose partition values are all NULL holds no value any comparison keeps
				if (!summary.contains_null || summary.lower_bound || summary.upper_bound) {
					continue;
				}
				return "false";
			}
			IcebergColumn bound_column;
			bound_column.type = result_type;
			auto lower = DecodeIcebergPruningBound(context.GetFactory(), bound_column, *summary.lower_bound, false);
			auto upper = DecodeIcebergPruningBound(context.GetFactory(), bound_column, *summary.upper_bound, true);
			if (!lower || !upper) {
				continue;
			}
			auto sql_type = PartitionResultType(field, data.schema);
			auto low = "CAST(" + SQLString(*lower) + " AS " + sql_type + ")";
			auto high = "CAST(" + SQLString(*upper) + " AS " + sql_type + ")";
			// the transform of the constant, as the writer computes it from a value of the column
			auto value = "(SELECT " + PartitionExpression(field, data.schema) + " FROM (SELECT CAST(" +
			             constant.ToSQLString() + " AS " + column.duckdb_type + ") AS " + SQLIdentifier(column.name) +
			             "))";
			std::string check;
			switch (type) {
			case ExpressionType::COMPARE_EQUAL:
				check = low + " <= " + value + " AND " + value + " <= " + high;
				break;
			case ExpressionType::COMPARE_LESSTHAN:
				check = low + (identity ? " < " : " <= ") + value;
				break;
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
				check = low + " <= " + value;
				break;
			case ExpressionType::COMPARE_GREATERTHAN:
				check = high + (identity ? " > " : " >= ") + value;
				break;
			case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
				check = high + " >= " + value;
				break;
			default:
				continue;
			}
			result += (result.empty() ? "" : " AND ") + std::string("coalesce(") + check + ", true)";
		}
		return result.empty() ? result : "(" + result + ")";
	}
};

void ScanFilterPushdown(TableFunction::FilterPushdownInput &input) {
	auto &data = input.GetBindData<ScanData>();
	if (data.files.empty() || data.manifests.empty()) {
		return;
	}
	auto &context = input.GetContext();
	ManifestPruner pruner {context, data, input};
	std::vector<idx_t> candidates;
	std::string select;
	for (idx_t m = 0; m < data.manifests.size(); m++) {
		auto &manifest = data.manifests[m];
		auto spec = data.specs.find(manifest.partition_spec_id);
		if (spec == data.specs.end() || spec->second.fields.empty() ||
		    manifest.partitions.size() != spec->second.fields.size()) {
			continue;
		}
		std::string conditions;
		for (idx_t f = 0; f < input.GetFilterCount(); f++) {
			auto condition = pruner.MayMatch(manifest, input.GetFilter(f));
			if (!condition.empty()) {
				conditions += (conditions.empty() ? "" : " AND ") + condition;
			}
		}
		if (conditions.empty()) {
			continue;
		}
		candidates.push_back(m);
		select += (select.empty() ? "" : ", ") + std::string("coalesce(") + conditions + ", true)";
	}
	if (candidates.empty()) {
		return;
	}
	std::vector<std::vector<Value>> rows;
	try {
		rows = QueryInTransaction(context, "SELECT " + select);
	} catch (std::exception &) {
		// the filter could not be translated for this table; the reader applies it to the rows
		return;
	}
	if (rows.empty()) {
		return;
	}
	std::set<idx_t> skipped;
	for (idx_t i = 0; i < candidates.size(); i++) {
		auto &match = rows[0][i];
		if (!match.IsNull() && !match.Get<bool>()) {
			auto &manifest = data.manifests[candidates[i]];
			skipped.insert(candidates[i]);
			context.Log(LogLevel::LOG_INFO,
			            "Iceberg Filter Pushdown, skipped 'manifest_file': '" + manifest.manifest_path +
			                "', its partition summaries did not match the filter",
			            "Iceberg");
		}
	}
	if (skipped.empty()) {
		return;
	}
	std::vector<IcebergScanFile> kept;
	for (auto &file : data.files) {
		if (!skipped.count(file.manifest_index)) {
			kept.push_back(std::move(file));
		}
	}
	data.files = std::move(kept);
}

struct ScanState {
	idx_t next = 0;
};

constexpr const char *SCAN_FILE_TYPE = "STRUCT(filename VARCHAR, row_count UBIGINT, filter_query VARCHAR, "
                                       "column_values MAP(VARCHAR, VARCHAR), "
                                       "column_statistics MAP(VARCHAR, MAP(VARCHAR, VARCHAR)), "
                                       "field_ids MAP(VARCHAR, INTEGER))";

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
		if (data.mapped_field_ids.empty()) {
			fields.emplace_back("field_ids", Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, INTEGER)")));
		} else {
			std::vector<std::pair<Value, Value>> field_ids;
			for (auto &entry : data.mapped_field_ids) {
				field_ids.emplace_back(Value::Create(factory, varchar_t(entry.first)),
				                       Value::Create(factory, entry.second));
			}
			fields.emplace_back("field_ids", Value::CreateMap(factory, field_ids));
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

std::vector<IcebergAppliedDelete> PositionalDeletesOf(const IcebergTableMetadata &metadata,
                                                      const std::vector<IcebergManifestWithEntries> &manifests,
                                                      const IcebergManifest &data_manifest,
                                                      const IcebergManifestEntry &data_entry) {
	std::vector<IcebergAppliedDelete> result;
	BoundEntry data {&data_manifest, &data_entry};
	for (auto &manifest : manifests) {
		if (manifest.manifest.content != ManifestContent::DELETES) {
			continue;
		}
		for (auto &entry : manifest.entries) {
			if (entry.status == EntryStatus::DELETED || entry.data_file.content != FileContent::POSITION_DELETES) {
				continue;
			}
			BoundEntry deletes {&manifest.manifest, &entry};
			if (DeleteApplies(metadata, deletes, data)) {
				result.push_back({&manifest.manifest, &entry});
			}
		}
	}
	return result;
}

std::string DeletedPositionsSQL(const IcebergOptions &options, const std::string &table_location,
                                const IcebergDataFile &data_file, const std::vector<const IcebergDataFile *> &deletes) {
	return DeletedPositionsQuery(options, table_location, data_file, deletes);
}

std::string EncodeDeletionVectorPuffin(const std::vector<int64_t> &positions, const std::string &referenced_data_file,
                                       int64_t &blob_size) {
	// https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type
	std::map<uint32_t, roaring::Roaring> bitmaps;
	for (auto position : positions) {
		bitmaps[static_cast<uint32_t>(position >> 32)].add(static_cast<uint32_t>(position & 0xFFFFFFFF));
	}
	std::string body;
	auto append = [&](const void *data, size_t size) {
		body.append(reinterpret_cast<const char *>(data), size);
	};
	static const uint8_t DV_MAGIC[] = {0xD1, 0xD3, 0x39, 0x64};
	append(DV_MAGIC, 4);
	uint64_t count = bitmaps.size();
	append(&count, sizeof(count));
	for (auto &entry : bitmaps) {
		auto key = entry.first;
		append(&key, sizeof(key));
		entry.second.runOptimize();
		std::string bitmap(entry.second.getSizeInBytes(true), '\0');
		entry.second.write(&bitmap[0], true);
		body += bitmap;
	}
	auto big_endian = [](uint32_t value) {
		std::string result(4, '\0');
		for (int i = 0; i < 4; i++) {
			result[i] = static_cast<char>((value >> (24 - 8 * i)) & 0xFF);
		}
		return result;
	};
	auto checksum = Crc32(reinterpret_cast<const uint8_t *>(body.data()), body.size());
	auto blob = big_endian(static_cast<uint32_t>(body.size())) + body + big_endian(checksum);
	blob_size = static_cast<int64_t>(blob.size());
	// https://iceberg.apache.org/puffin-spec/: Magic | Blob | Magic | FooterPayload | PayloadSize | Flags | Magic
	static const std::string PUFFIN_MAGIC = "PFA1";
	auto footer = "{\"blobs\":[{\"type\":\"deletion-vector-v1\",\"fields\":[],\"snapshot-id\":-1,"
	              "\"sequence-number\":-1,\"offset\":4,\"length\":" +
	              std::to_string(blob.size()) +
	              ",\"properties\":{\"referenced-data-file\":" + JsonQuote(referenced_data_file) +
	              ",\"cardinality\":\"" + std::to_string(positions.size()) + "\"}}]}";
	std::string little_endian(8, '\0');
	auto footer_size = static_cast<uint32_t>(footer.size());
	for (int i = 0; i < 4; i++) {
		little_endian[i] = static_cast<char>((footer_size >> (8 * i)) & 0xFF);
	}
	return PUFFIN_MAGIC + blob + PUFFIN_MAGIC + footer + little_endian + PUFFIN_MAGIC;
}

TableFunction MakeScanFunction(Factory &factory, const std::string &name) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.SetFileReader("read_parquet", factory.ParseType(SCAN_FILE_TYPE));
	function.SetInitGlobalCallback(ScanInitGlobal);
	function.SetExecCallback(ScanExec);
	function.SetFilterPushdownCallback(ScanFilterPushdown);
	return function;
}

bool HasRowLineage(const IcebergTableMetadata &metadata, const IcebergSchema &schema) {
	if (metadata.format_version < 3) {
		return false;
	}
	for (auto &column : schema.columns) {
		auto lower = Lower(column.name);
		if (lower == ROW_ID_COLUMN_NAME || lower == LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME) {
			return false;
		}
	}
	return true;
}

template <class INPUT>
static void BindScanInternal(INPUT &input, const IcebergResolvedTable &table, const IcebergOptions &options) {
	auto &context = input.GetContext();
	auto scan = table.GetSnapshot(options);
	auto &schema = table.metadata.GetSchema(scan.schema_id);
	auto plan = PlanScan(context, table, scan, options);
	input.SetCardinality(plan.cardinality, plan.exact_count);
	input.SetReaderOption("schema", MakeReaderSchema(context.GetFactory(), schema));
	// manifest pruning may leave no file
	input.SetReaderOption("allow_empty", Value::Create(context.GetFactory(), true));
	if (HasRowLineage(table.metadata, schema)) {
		auto &factory = context.GetFactory();
		if constexpr (std::is_same<INPUT, TableFunction::BindInput>::value) {
			// a catalog table declares them itself
			std::vector<std::pair<Value, Value>> declared;
			for (auto name : {ROW_ID_COLUMN_NAME, LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME}) {
				declared.emplace_back(Value::Create(factory, varchar_t(std::string(name))),
				                      Value::Create(factory, varchar_t(std::string("BIGINT"))));
			}
			input.SetReaderOption("virtual_columns", Value::CreateMap(factory, declared));
		}
		// a row id is the first row id of the file plus the position, and the sequence number that of the file, unless
		// the file stores them (rows an update rewrote)
		auto computed = [&](bool add_file_row_number, int32_t field_id) {
			std::vector<std::pair<std::string, Value>> fields;
			fields.emplace_back("add_file_row_number", Value::Create(factory, add_file_row_number));
			fields.emplace_back("file_field_id", Value::Create(factory, field_id));
			return Value::CreateStruct(factory, fields);
		};
		std::vector<std::pair<Value, Value>> columns;
		columns.emplace_back(Value::Create(factory, varchar_t(std::string(ROW_ID_COLUMN_NAME))),
		                     computed(true, ROW_ID_FIELD_ID));
		columns.emplace_back(Value::Create(factory, varchar_t(std::string(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME))),
		                     computed(false, LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID));
		input.SetReaderOption("computed_virtual_columns", Value::CreateMap(factory, columns));
	}
	ScanData data;
	data.files = std::move(plan.files);
	data.manifests = std::move(plan.manifests);
	data.schema = schema;
	data.specs = table.metadata.partition_specs;
	data.mapped_field_ids = NameMappingFieldIds(table.metadata);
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
