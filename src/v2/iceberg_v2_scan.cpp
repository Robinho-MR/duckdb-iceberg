#include "iceberg_v2.hpp"

#include "roaring/roaring.hh"
#include "yyjson.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <set>
#include <limits>
#include <type_traits>
#include <unordered_map>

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

//! The type of a column definition of the schema option at a nesting level: every level has one type. The column types
//! are TYPE values, or with `as_sql` their SQL.
std::string SchemaEntryType(idx_t level, idx_t depth, bool as_sql) {
	std::string result =
	    std::string("STRUCT(name VARCHAR, type ") + (as_sql ? "VARCHAR" : "TYPE") + ", default_value VARCHAR";
	if (level < depth) {
		result += ", children MAP(INTEGER, " + SchemaEntryType(level + 1, depth, as_sql) + ")";
	}
	return result + ")";
}

Value MakeSchemaMap(Factory &factory, const std::vector<IcebergColumn> &columns, idx_t level, idx_t depth, bool as_sql,
                    const std::map<int32_t, std::string> *sql_types = nullptr) {
	std::vector<std::pair<Value, Value>> entries;
	auto varchar = factory.ParseType("VARCHAR");
	for (auto &column : columns) {
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("name", Value::Create(factory, varchar_t(column.name)));
		auto sql_type = sql_types ? sql_types->find(column.id) : std::map<int32_t, std::string>::const_iterator();
		if (sql_types && sql_type != sql_types->end()) {
			fields.emplace_back("type", Value::Create(factory, varchar_t(sql_type->second)));
		} else {
			fields.emplace_back("type", as_sql ? Value::Create(factory, varchar_t(DuckDBTypeSQLWithoutCrs(column)))
			                                   : Value::Create(factory, DuckDBType(factory, column)));
		}
		fields.emplace_back("default_value", column.initial_default
		                                         ? Value::Create(factory, varchar_t(*column.initial_default))
		                                         : Value::CreateNull(factory, varchar));
		if (level < depth) {
			auto children_type = "MAP(INTEGER, " + SchemaEntryType(level + 1, depth, as_sql) + ")";
			fields.emplace_back("children",
			                    column.children.empty()
			                        ? Value::CreateNull(factory, factory.ParseType(children_type))
			                        : MakeSchemaMap(factory, column.children, level + 1, depth, as_sql, sql_types));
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

//! The reader schema of a delete file, with the SQL types of some fields replaced
std::string DeleteReaderSchemaSQL(Factory &factory, const IcebergSchema &schema,
                                  const std::map<int32_t, std::string> &sql_types) {
	return MakeSchemaMap(factory, schema.columns, 0, SchemaDepth(schema.columns), true, &sql_types).ToSQLString();
}

//! Whether a key matches a value exactly once the key is cast to the value's type, a NULL key matching a NULL value
std::string ExactKeyMatch(const std::string &key, const std::string &key_type, const std::string &value,
                          const std::string &value_type) {
	auto cast = "TRY_CAST(" + key + " AS " + value_type + ")";
	return "CASE WHEN " + key + " IS NULL THEN " + value + " IS NULL ELSE coalesce(" + cast + " = " + value +
	       " AND TRY_CAST(" + cast + " AS " + key_type + ") = " + key + ", false) END";
}

} // namespace

Value MakeReaderSchema(Factory &factory, const IcebergSchema &schema) {
	return MakeSchemaMap(factory, schema.columns, 0, SchemaDepth(schema.columns), false);
}

std::string MakeReaderSchemaSQL(Factory &factory, const IcebergSchema &schema) {
	return MakeSchemaMap(factory, schema.columns, 0, SchemaDepth(schema.columns), true).ToSQLString();
}

//! The field id of the file_path column of a position delete file
constexpr int32_t DELETE_FILE_PATH_FIELD_ID = 2147483546;

const std::string *SingleReferencedDataFile(const IcebergDataFile &delete_file) {
	if (delete_file.referenced_data_file) {
		return &*delete_file.referenced_data_file;
	}
	if (delete_file.content != FileContent::POSITION_DELETES) {
		return nullptr;
	}
	auto lower = delete_file.lower_bounds.find(DELETE_FILE_PATH_FIELD_ID);
	auto upper = delete_file.upper_bounds.find(DELETE_FILE_PATH_FIELD_ID);
	if (lower == delete_file.lower_bounds.end() || upper == delete_file.upper_bounds.end() ||
	    lower->second != upper->second) {
		return nullptr;
	}
	return &lower->second;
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

//! Whether a delete file applies to a data file of a spec and data sequence number; `qualify` compares paths as a V4
//! snapshot does
bool DeleteAppliesTo(const IcebergTableMetadata &metadata, const BoundEntry &deletes, const IcebergDataFile &data_file,
                     int32_t data_spec_id, int64_t data_sequence_number, bool qualify = false) {
	auto &delete_file = deletes.entry->data_file;
	auto referenced = SingleReferencedDataFile(delete_file);
	if (referenced && DeletePathKey(*referenced, qualify) != DeletePathKey(data_file.file_path, qualify)) {
		return false;
	}
	auto delete_sequence_number = deletes.entry->sequence_number;
	if (delete_file.content == FileContent::EQUALITY_DELETES) {
		if (delete_sequence_number <= data_sequence_number) {
			return false;
		}
	} else if (delete_sequence_number < data_sequence_number) {
		return false;
	}
	// equality deletes of an unpartitioned spec apply to every partition, position deletes to their own spec; a V4
	// data file without a spec has the partition of an unpartitioned delete
	auto delete_spec_id = EntrySpecId(*deletes.manifest, *deletes.entry);
	auto &spec = metadata.GetPartitionSpec(delete_spec_id);
	bool both_unpartitioned = spec.IsUnpartitioned() && data_spec_id == NO_SPEC_ID;
	if (!both_unpartitioned && (!spec.IsUnpartitioned() || delete_file.content != FileContent::EQUALITY_DELETES)) {
		if (delete_spec_id != data_spec_id) {
			return false;
		}
		if (!SamePartition(delete_file, data_file)) {
			return false;
		}
	}
	return true;
}

bool DeleteApplies(const IcebergTableMetadata &metadata, const BoundEntry &deletes, const BoundEntry &data,
                   bool qualify = false) {
	return DeleteAppliesTo(metadata, deletes, data.entry->data_file, EntrySpecId(*data.manifest, *data.entry),
	                       data.entry->sequence_number, qualify);
}

//! The live delete entries of a delete manifest by what a data file must share with them to be deleted from, as the
//! original's IcebergDeleteCandidateIndex: the data file an entry references, else the partition of the manifest's
//! spec. A lookup returns every entry DeleteAppliesTo can accept, and DeleteAppliesTo still decides.
class DeleteCandidateIndex {
public:
	DeleteCandidateIndex(const IcebergTableMetadata &metadata, const IcebergManifestWithEntries &manifest)
	    : spec_id(manifest.manifest.partition_spec_id),
	      partitioned(!metadata.GetPartitionSpec(manifest.manifest.partition_spec_id).IsUnpartitioned()) {
		for (idx_t i = 0; i < manifest.entries.size(); i++) {
			auto &entry = manifest.entries[i];
			if (entry.status == EntryStatus::DELETED || entry.data_file.content == FileContent::DATA) {
				continue;
			}
			if (auto referenced = SingleReferencedDataFile(entry.data_file)) {
				by_referenced_path[DeletePathKey(*referenced)].push_back(i);
				continue;
			}
			unreferenced.push_back(i);
			if (partitioned) {
				by_partition[PartitionKey(entry.data_file)].push_back(i);
			}
		}
	}

	//! The entries that may delete from a data file of a spec, in manifest order
	std::vector<idx_t> Lookup(const IcebergDataFile &data_file, int32_t data_spec_id) const {
		std::vector<idx_t> result;
		auto referenced = by_referenced_path.find(DeletePathKey(data_file.file_path));
		if (referenced != by_referenced_path.end()) {
			result = referenced->second;
		}
		// an unpartitioned spec's deletes are checked against every file, a partitioned spec's only against its own
		const std::vector<idx_t> *candidates = nullptr;
		if (!partitioned) {
			candidates = &unreferenced;
		} else if (data_spec_id == spec_id) {
			auto partition = by_partition.find(PartitionKey(data_file));
			if (partition != by_partition.end()) {
				candidates = &partition->second;
			}
		}
		if (candidates) {
			auto referenced_count = result.size();
			result.insert(result.end(), candidates->begin(), candidates->end());
			if (referenced_count > 0) {
				std::inplace_merge(result.begin(), result.begin() + referenced_count, result.end());
			}
		}
		return result;
	}

	idx_t EstimatedMemory() const {
		idx_t size = sizeof(*this) + unreferenced.capacity() * sizeof(idx_t);
		for (auto map : {&by_referenced_path, &by_partition}) {
			size += map->bucket_count() * sizeof(void *);
			for (auto &bucket : *map) {
				size += sizeof(bucket) + 3 * sizeof(void *) + bucket.first.capacity() + 1 +
				        bucket.second.capacity() * sizeof(idx_t);
			}
		}
		return size;
	}

private:
	//! The partition of a file as SamePartition compares it
	static std::string PartitionKey(const IcebergDataFile &file) {
		std::string key;
		for (auto &part : file.partition) {
			key += std::to_string(part.first.size()) + ":" + part.first;
			key += part.second ? std::to_string(part.second->size()) + ":" + *part.second : std::string("-");
		}
		return key;
	}

	int32_t spec_id;
	bool partitioned;
	std::unordered_map<std::string, std::vector<idx_t>> by_referenced_path;
	std::unordered_map<std::string, std::vector<idx_t>> by_partition;
	std::vector<idx_t> unreferenced;
};

//! The object cache entry type of the index of a delete manifest whose entries the manifest cache holds, keyed as they
//! are
constexpr const char *DELETE_CANDIDATE_INDEX_CACHE_TYPE = "iceberg_delete_candidate_index";

//! The index of a loaded delete manifest, reused across scans of the same cached entries; counts the builds
std::shared_ptr<const DeleteCandidateIndex> GetDeleteCandidateIndex(Context &context,
                                                                    const IcebergTableMetadata &metadata,
                                                                    const IcebergManifestWithEntries &manifest,
                                                                    idx_t &builds) {
	if (manifest.cache_key.empty()) {
		builds++;
		return std::make_shared<DeleteCandidateIndex>(metadata, manifest);
	}
	return context.GetObjectCache().GetOrCreate<DeleteCandidateIndex>(
	    DELETE_CANDIDATE_INDEX_CACHE_TYPE, manifest.cache_key, [&](idx_t &size_bytes) {
		    auto index = std::make_shared<DeleteCandidateIndex>(metadata, manifest);
		    size_bytes = 2 * manifest.cache_key.size() + index->EstimatedMemory();
		    builds++;
		    return index;
	    });
}

//! The values of the identity partition columns of a data file, which the file
//! does not need to store
std::vector<std::pair<std::string, std::optional<std::string>>>
IdentityValues(const IcebergTableMetadata &metadata, const IcebergSchema &schema, const BoundEntry &data) {
	std::vector<std::pair<std::string, std::optional<std::string>>> result;
	auto &file = data.entry->data_file;
	auto &spec = metadata.GetPartitionSpec(EntrySpecId(*data.manifest, *data.entry));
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
//! As the original: writers compare UUIDs as two signed longs (Iceberg Java) or as unsigned bytes (DuckDB). Bounds
//! whose high words are out of unsigned order are unusable; otherwise unequal high words widen the low words.
bool UsableUUIDBounds(std::string &lower, std::string &upper) {
	if (lower.size() != 16 || upper.size() != 16) {
		return false;
	}
	auto high_order = lower.compare(0, 8, upper, 0, 8);
	if (high_order > 0) {
		return false;
	}
	if (high_order != 0 || lower.compare(8, 8, upper, 8, 8) > 0) {
		lower.replace(8, 8, std::string(8, '\x00'));
		upper.replace(8, 8, std::string(8, '\xff'));
	}
	return true;
}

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
    Context &context, const IcebergColumn &column, const IcebergDataFile &file,
    const std::optional<std::set<int32_t>> &mapped_ids, const std::string &prefix,
    std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>> &result) {
	auto &factory = context.GetFactory();
	if (column.type == "list" || column.type == "map") {
		return;
	}
	auto key = StatisticsKey(prefix, column.name);
	if (column.type == "struct") {
		for (auto &child : column.children) {
			AddFileColumnStatistics(context, child, file, mapped_ids, key, result);
		}
		return;
	}
	if (!column.children.empty() || (mapped_ids && !mapped_ids->count(column.id))) {
		return;
	}
	std::vector<std::pair<std::string, std::string>> stats;
	auto value_count = file.value_counts.find(column.id);
	auto null_count = file.null_value_counts.find(column.id);
	// the null count of a VARIANT leaves out its variant nulls, which read as NULL
	if (null_count != file.null_value_counts.end() && column.type != "variant") {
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
			// bounds are optional: one that can't be read is left out, as the original logs it
			for (auto bound : {std::make_pair("lower", &min), std::make_pair("upper", &max)}) {
				if (!*bound.second) {
					context.Log(LogLevel::LOG_INFO,
					            std::string("Omitting invalid ") + bound.first + " bound for column '" + column.name +
					                "' of type " + DuckDBType(factory, column).ToText(),
					            "Iceberg");
				}
			}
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
FileColumnStatistics(Context &context, const IcebergSchema &schema, const IcebergDataFile &file,
                     const std::optional<std::set<int32_t>> &mapped_ids) {
	std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>> result;
	for (auto &column : schema.columns) {
		AddFileColumnStatistics(context, column, file, mapped_ids, std::string(), result);
	}
	return result;
}

std::string DeletedPositionsQuery(const IcebergOptions &options, const std::string &table_location,
                                  const IcebergDataFile &data_file, const std::vector<const IcebergDataFile *> &deletes,
                                  bool qualify = false) {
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
			// a V4 snapshot matches a bare absolute delete path as its local file URI
			auto key = qualify ? std::string("CASE WHEN starts_with(file_path, '/') THEN 'file://' || file_path ELSE "
			                                 "file_path END")
			                   : std::string("file_path");
			source = "SELECT pos FROM read_parquet(" + SQLString(path) + ") WHERE " + key + " = " +
			         SQLString(DeletePathKey(data_file.file_path, qualify));
		}
		positions += (positions.empty() ? "" : " UNION ") + source;
	}
	return positions;
}

bool IsDeletionVector(const IcebergDataFile &delete_file) {
	return delete_file.content == FileContent::POSITION_DELETES && Lower(delete_file.file_format) == "puffin";
}

//! As the original (execution/scan/deletes/iceberg_delete_file_scanner.cpp:692-705), a deletion vector supersedes the
//! position delete files of its data file: those are left out when one applies
void KeepDeletionVector(std::vector<const IcebergDataFile *> &positional) {
	if (std::none_of(positional.begin(), positional.end(),
	                 [](const IcebergDataFile *file) { return IsDeletionVector(*file); })) {
		return;
	}
	positional.erase(std::remove_if(positional.begin(), positional.end(),
	                                [](const IcebergDataFile *file) { return !IsDeletionVector(*file); }),
	                 positional.end());
}

//! The rows a scan reads from a data file, from the metadata of its live deletes, as the original
//! (planning/scan_plan/iceberg_scan_statistics.cpp:81-108) counts a task: nullopt unless every delete is a position
//! delete and one deletion vector with a known Puffin file size covers them
std::optional<int64_t> ExactFileRowCount(const IcebergDataFile &data_file,
                                         const std::vector<const IcebergDataFile *> &deletes) {
	if (Lower(data_file.file_format) != "parquet" || data_file.record_count < 0) {
		return std::nullopt;
	}
	if (deletes.empty()) {
		return data_file.record_count;
	}
	// one applicable vector covers every position delete of the file; counts of position delete files can overlap,
	// and equality delete keys do not tell how many rows they remove
	std::optional<int64_t> dv_count;
	for (auto file : deletes) {
		if (file->content != FileContent::POSITION_DELETES) {
			return std::nullopt;
		}
		auto format = Lower(file->file_format);
		if (format == "parquet") {
			continue;
		}
		// a colocated vector records no Puffin file size: the scan opens the file to check the blob range
		if (dv_count || format != "puffin" || file->file_size_unknown || !file->referenced_data_file ||
		    file->referenced_data_file->empty() || !file->content_offset || !file->content_size_in_bytes ||
		    *file->content_offset < 0 || *file->content_size_in_bytes < 12 ||
		    *file->content_offset > file->file_size_in_bytes ||
		    *file->content_size_in_bytes > file->file_size_in_bytes - *file->content_offset || file->record_count < 0 ||
		    file->record_count > data_file.record_count) {
			return std::nullopt;
		}
		dv_count = file->record_count;
	}
	if (!dv_count) {
		return std::nullopt;
	}
	return data_file.record_count - *dv_count;
}

//! Whether a delete file may delete from a scan file by what it references, as the original's
//! DeleteEntryMatchesDataFileReference (planning/deletes/iceberg_delete_planner.cpp:41-60): a colocated deletion
//! vector replaces the position delete files, and a delete file that references one data file applies to it only
bool DeleteMatchesDataFileReference(const IcebergDataFile &delete_file, const IcebergScanFile &file) {
	if (file.deletion_vector && delete_file.content == FileContent::POSITION_DELETES &&
	    !IsDeletionVector(delete_file)) {
		return false;
	}
	auto referenced = SingleReferencedDataFile(delete_file);
	return !referenced || DeletePathKey(*referenced, file.qualify_delete_paths) ==
	                          DeletePathKey(file.data_file->file_path, file.qualify_delete_paths);
}

//! Sets the defaults of the reader schema of a filter query: the file's identity partition constant of a column, or,
//! without one, its initial default when `keep_initial_defaults` and none otherwise
void SetFilterQueryDefaults(std::vector<IcebergColumn> &columns, const std::map<int32_t, std::string> &constants,
                            bool keep_initial_defaults) {
	for (auto &column : columns) {
		auto constant = constants.find(column.id);
		if (constant != constants.end()) {
			column.initial_default = constant->second;
		} else if (!keep_initial_defaults) {
			column.initial_default.reset();
		}
		SetFilterQueryDefaults(column.children, constants, keep_initial_defaults);
	}
}

//! The fields from a top-level column down to a field, through structs, lists and maps. `nested_in_collection` tells
//! whether a list or a map holds the field.
bool FieldChain(const std::vector<IcebergColumn> &columns, int32_t field_id, std::vector<const IcebergColumn *> &chain,
                bool &nested_in_collection) {
	for (auto &column : columns) {
		chain.push_back(&column);
		if (column.id == field_id) {
			return true;
		}
		auto collection = column.type == "list" || column.type == "map";
		if (FieldChain(column.children, field_id, chain, nested_in_collection)) {
			nested_in_collection = nested_in_collection || collection;
			return true;
		}
		chain.pop_back();
	}
	return false;
}

//! The struct fields from a top-level column down to an equality field, in the first schema of the scan's or the
//! table's that has it. Empty when no schema has it.
std::vector<const IcebergColumn *> EqualityFieldChain(const IcebergTableMetadata &metadata, const IcebergSchema &schema,
                                                      const IcebergDataFile &delete_file, int32_t field_id) {
	std::vector<const IcebergColumn *> chain;
	bool nested_in_collection = false;
	auto found = FieldChain(schema.columns, field_id, chain, nested_in_collection);
	// as the original (core/metadata/iceberg_table_metadata.cpp:43-55), a field the scan's schema lacks has its type
	// in the newest schema that has it
	for (auto it = metadata.schemas.rbegin(); !found && it != metadata.schemas.rend(); ++it) {
		chain.clear();
		found = FieldChain(it->second.columns, field_id, chain, nested_in_collection);
	}
	if (!found) {
		chain.clear();
	} else if (nested_in_collection) {
		throw InvalidConfigurationException("Equality-delete file '" + delete_file.file_path +
		                                    "' references field id " + std::to_string(field_id) +
		                                    ", which is inside a list or a map");
	}
	return chain;
}

//! Adds the fields of a chain that `columns` lacks, by field id; the names of the fields it adds are their ids, as
//! the names of dropped fields can repeat
void AddFieldChain(std::vector<IcebergColumn> &columns, const std::vector<const IcebergColumn *> &chain) {
	auto current = &columns;
	for (idx_t depth = 0; depth < chain.size(); depth++) {
		auto &field = *chain[depth];
		IcebergColumn *existing = nullptr;
		for (auto &column : *current) {
			if (column.id == field.id) {
				existing = &column;
			}
		}
		if (!existing) {
			IcebergColumn column = field;
			column.name = "r" + std::to_string(field.id);
			column.required = false;
			if (depth + 1 < chain.size()) {
				column.children.clear();
			}
			current->push_back(std::move(column));
			existing = &current->back();
		}
		current = &existing->children;
	}
}

//! The schema a filter query reads a data file and its equality deletes with: the scan's, with the fields of earlier
//! schemas that equality ids name but the scan's schema dropped
IcebergSchema FilterQuerySchema(const IcebergTableMetadata &metadata, const IcebergSchema &schema,
                                const std::vector<const IcebergDataFile *> &equality) {
	IcebergSchema result = schema;
	for (auto delete_file : equality) {
		for (auto field_id : delete_file->equality_ids) {
			if (result.FindColumn(field_id)) {
				continue;
			}
			auto chain = EqualityFieldChain(metadata, schema, *delete_file, field_id);
			if (!chain.empty()) {
				AddFieldChain(result.columns, chain);
			}
		}
	}
	return result;
}

//! Drops the defaults of fields, which read as NULL when a file lacks them
void ClearDefaults(std::vector<IcebergColumn> &columns) {
	for (auto &column : columns) {
		column.initial_default.reset();
		ClearDefaults(column.children);
	}
}

//! The filter query of a data file: the rows its deletes leave and, for a stored scan task, its row filter keeps.
//! Equality deletes match a field the file lacks as its identity partition constant, or else as NULL; the row
//! filter sees such a field as the constant, or else as its initial default.
void FoldDeletes(Factory &factory, const IcebergOptions &options, const std::string &table_location,
                 const IcebergTableMetadata &metadata, const IcebergSchema &schema, const IcebergDataFile &data_file,
                 const std::vector<const IcebergDataFile *> &positional,
                 const std::vector<const IcebergDataFile *> &equality, const std::string &row_filter,
                 const std::map<int32_t, std::string> &constants, IcebergScanFile &file, bool &exact_count,
                 bool qualify = false) {
	auto positions = DeletedPositionsQuery(options, table_location, data_file, positional, qualify);
	if (!equality.empty() || !row_filter.empty()) {
		auto filter_schema = FilterQuerySchema(metadata, schema, equality);
		auto row_filter_schema = filter_schema;
		SetFilterQueryDefaults(filter_schema.columns, constants, false);
		SetFilterQueryDefaults(row_filter_schema.columns, constants, true);
		auto equality_reader = MakeReaderSchemaSQL(factory, filter_schema);
		auto row_filter_reader = MakeReaderSchemaSQL(factory, row_filter_schema);
		// the rows an equality delete removes are found by their values: the filter query reads the data file to
		// keep the rows no equality delete matches
		std::string conditions;
		for (idx_t i = 0; i < equality.size(); i++) {
			auto &delete_file = *equality[i];
			// a delete file stores a nested equality field inside its structs, as Iceberg writers do, or as a
			// top-level column, as DuckDB's writer does: both are read, and the one the file lacks reads as NULL
			IcebergSchema delete_schema;
			std::map<int32_t, std::string> delete_types;
			std::string matches;
			for (auto field_id : delete_file.equality_ids) {
				std::string path;
				auto chain = EqualityFieldChain(metadata, filter_schema, delete_file, field_id);
				if (chain.empty() || !FieldPath(filter_schema.columns, field_id, path)) {
					// as the original (execution/scan/deletes/iceberg_delete_file_scanner.cpp:308-312)
					throw InvalidConfigurationException("Equality-delete file '" + delete_file.file_path +
					                                    "' references field id " + std::to_string(field_id) +
					                                    ", but no table schema contains that field");
				}
				// as the original, delete values have the field's newest type, and one the scan's type can't hold
				// matches nothing (iceberg_table_metadata.cpp:43-55, iceberg_multi_file_reader.cpp:555-563)
				auto stored_chain = EqualityFieldChain(metadata, IcebergSchema(), delete_file, field_id);
				if (stored_chain.size() != chain.size()) {
					stored_chain = chain;
				}
				AddFieldChain(delete_schema.columns, stored_chain);
				std::string stored;
				for (auto field : chain) {
					stored += "." + SQLIdentifier("r" + std::to_string(field->id));
				}
				stored = "e" + stored;
				if (chain.size() > 1) {
					AddFieldChain(delete_schema.columns, {stored_chain.back()});
					stored = "coalesce(" + stored + ", e." + SQLIdentifier("r" + std::to_string(field_id)) + ")";
				}
				auto &stored_type = stored_chain.back()->type;
				bool had_date = false;
				for (auto &entry : metadata.schemas) {
					auto field = entry.second.FindColumn(field_id);
					had_date |= field && field->type == "date";
				}
				if ((stored_type == "timestamp" || stored_type == "timestamp_ns") && had_date) {
					// as the original (execution/scan/deletes/iceberg_delete_file_scanner.cpp:213-226, 268-294), a
					// field promoted from DATE is read as UNION(date, timestamp): each delete file's keys keep the
					// type it wrote them in, and match only a value they equal exactly
					auto timestamp_type = DuckDBTypeSQLWithoutCrs(*stored_chain.back());
					delete_types[field_id] = "UNION(date DATE, \"timestamp\" " + timestamp_type + ")";
					auto value = "d." + path;
					auto value_type = DuckDBTypeSQLWithoutCrs(*chain.back());
					auto date_key = "union_extract(" + stored + ", 'date')";
					auto timestamp_key = "union_extract(" + stored + ", 'timestamp')";
					matches += (matches.empty() ? "" : " AND ") + std::string("(CASE WHEN ") + stored +
					           " IS NULL THEN " + value + " IS NULL WHEN union_tag(" + stored + ") = 'date' THEN " +
					           ExactKeyMatch(date_key, "DATE", value, value_type) + " ELSE " +
					           ExactKeyMatch(timestamp_key, timestamp_type, value, value_type) + " END)";
					continue;
				}
				matches += (matches.empty() ? "" : " AND ") + stored + " IS NOT DISTINCT FROM d." + path;
			}
			ClearDefaults(delete_schema.columns);
			if (matches.empty()) {
				throw InvalidConfigurationException("Equality delete file " + delete_file.file_path +
				                                    " has no equality ids");
			}
			conditions += " AND NOT EXISTS (SELECT 1 FROM read_parquet(" +
			              SQLString(options.ResolvePath(table_location, delete_file.file_path)) +
			              ", schema = " + DeleteReaderSchemaSQL(factory, delete_schema, delete_types) + ") e WHERE " +
			              matches + ")";
		}
		if (!positions.empty()) {
			conditions += " AND d.file_row_number NOT IN (" + positions + ")";
		}
		auto reader = equality.empty() ? row_filter_reader : equality_reader;
		if (!row_filter.empty()) {
			if (equality.empty()) {
				conditions += " AND (" + row_filter + ")";
			} else {
				conditions += " AND d.file_row_number IN (SELECT file_row_number FROM read_parquet(" +
				              SQLString(file.path) + ", schema = " + row_filter_reader +
				              ", file_row_number = true) WHERE " + row_filter + ")";
			}
		}
		file.filter_query = "SELECT d.file_row_number AS row_start, "
		                    "d.file_row_number + 1 AS row_end, NULL::BIT "
		                    "AS bits FROM read_parquet(" +
		                    SQLString(file.path) + ", schema = " + reader + ", file_row_number = true) d WHERE true" +
		                    conditions;
		exact_count = false;
	} else if (!positions.empty()) {
		// the ranges between the deleted rows; no row follows the largest position
		file.filter_query = "SELECT pos + 1 AS row_start, lead(pos) OVER (ORDER "
		                    "BY pos ASC) AS row_end, NULL::BIT "
		                    "AS bits FROM (SELECT -1::BIGINT AS pos UNION " +
		                    positions + ") WHERE pos < 9223372036854775807";
		exact_count = false;
	} else {
		file.row_count = data_file.record_count;
	}
}

//! The identity partition constants of a data file by source field id, for the top-level columns of the schema
std::map<int32_t, std::string> IdentityConstants(const IcebergTableMetadata &metadata, const IcebergSchema &schema,
                                                 const BoundEntry &data) {
	std::map<int32_t, std::string> result;
	auto &file = data.entry->data_file;
	auto &spec = metadata.GetPartitionSpec(EntrySpecId(*data.manifest, *data.entry));
	for (auto &field : spec.fields) {
		if (field.transform != "identity") {
			continue;
		}
		for (auto &column : schema.columns) {
			if (column.id != field.source_id || !column.children.empty()) {
				continue;
			}
			for (auto &value : file.partition) {
				if (value.first == field.name && value.second) {
					result[field.source_id] = *value.second;
				}
			}
		}
	}
	return result;
}

} // namespace

namespace {
std::vector<std::pair<std::string, int32_t>> NameMappingFieldIds(const IcebergTableMetadata &metadata);
} // namespace

//! Fails when the manifest-list counts of a data manifest declare more entries than a scan may reserve. Counts beyond
//! the length of the manifest, which has at least a byte per entry, are implausible and not reserved by.
void CheckReservedManifestEntries(Context &context, const IcebergManifest &manifest) {
	if (manifest.content != ManifestContent::DATA || !manifest.added_files_count || !manifest.existing_files_count ||
	    !manifest.deleted_files_count) {
		return;
	}
	uint64_t declared = 0;
	for (auto count : {*manifest.existing_files_count, *manifest.added_files_count, *manifest.deleted_files_count}) {
		declared += static_cast<uint64_t>(count);
	}
	if (manifest.manifest_length > 0 && declared > static_cast<uint64_t>(manifest.manifest_length)) {
		return;
	}
	uint64_t limit = DEFAULT_MAX_RESERVED_MANIFEST_ENTRIES;
	auto setting = context.GetConfig().TryGetOption(MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE);
	if (setting && !setting->value.IsNull()) {
		limit = setting->value.Get<uint64_t>();
	}
	if (declared > limit) {
		throw InvalidConfigurationException(
		    "Manifest '" + manifest.manifest_path + "' declares " + std::to_string(declared) +
		    " entries in the manifest list, which exceeds the current limit of " + std::to_string(limit) +
		    " entries reserved per manifest. Raise the limit with SET " +
		    MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE + " (the maximum is " +
		    std::to_string(MAX_MAX_RESERVED_MANIFEST_ENTRIES) + ")");
	}
}

//! Fails when a manifest of a scan names a partition spec the table metadata lacks
void CheckManifestSpec(const IcebergTableMetadata &metadata, const IcebergManifest &manifest) {
	// a V4 root may leave the spec to its entries, or to the header of an Avro manifest
	if (metadata.partition_specs.count(manifest.partition_spec_id) ||
	    (manifest.root_reference && manifest.partition_spec_id == NO_SPEC_ID)) {
		return;
	}
	// Matches the original: summary pruning reports it first, otherwise the entry read does
	if (!manifest.partitions.empty()) {
		throw InvalidInputException("Manifest " + manifest.manifest_path + " references 'partition_spec_id' " +
		                            std::to_string(manifest.partition_spec_id) + " which doesn't exist");
	}
	throw InvalidConfigurationException("Manifest refers to partition spec " +
	                                    std::to_string(manifest.partition_spec_id) +
	                                    ", which is not in the table's partition-specs");
}

namespace {

//! What a scan plan with deferred deletes leaves to the scan about its data manifests
struct DataManifestPlan {
	//! Whether the data manifests are left unread, for the scan to read the ones pruning keeps; the plan has no file
	//! then, and its estimate comes from the manifest list
	bool entries_deferred = false;
	//! The data manifests of the snapshot, also those without a live file
	idx_t total = 0;
};

//! The live rows the manifest list gives data manifests, nullopt when a manifest lacks them or the sum overflows
std::optional<idx_t> ManifestListRows(const std::vector<IcebergManifest> &manifests) {
	const uint64_t maximum = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
	uint64_t total = 0;
	for (auto &manifest : manifests) {
		for (auto rows : {manifest.added_rows_count, manifest.existing_rows_count}) {
			if (!rows || *rows < 0 || static_cast<uint64_t>(*rows) > maximum - total) {
				return std::nullopt;
			}
			total += static_cast<uint64_t>(*rows);
		}
	}
	return static_cast<idx_t>(total);
}

//! Adds the files of the data entries of `manifests` to `plan`. `indexes` gives each data manifest its index in
//! `plan.manifests`; with `deletes_deferred` each file is left for the scan to fold its deletes into.
void AddPlanFiles(Context &context, const IcebergResolvedTable &table, const IcebergSchema &schema,
                  const IcebergOptions &options, const std::vector<IcebergManifestWithEntries> &manifests,
                  const std::vector<idx_t> &indexes, bool deletes_deferred, IcebergScanPlan &plan,
                  bool qualify_delete_paths) {
	auto &metadata = table.metadata;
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
	std::map<const IcebergManifest *, idx_t> manifest_indexes;
	std::map<const IcebergDataFile *, std::shared_ptr<const IcebergDataFile>> shared_deletes;
	for (idx_t m = 0; m < manifests.size(); m++) {
		if (manifests[m].manifest.content == ManifestContent::DATA) {
			manifest_indexes[&manifests[m].manifest] = indexes[m];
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
		file.spec_id = EntrySpecId(*data.manifest, *data.entry);
		file.deletion_vector = data.entry->deletion_vector;
		file.qualify_delete_paths = qualify_delete_paths;
		file.data_file = std::make_shared<IcebergDataFile>(data_file);
		file.sequence_number = data.entry->sequence_number;
		// an identity partition value is the value of a column the file lacks; a file that has it is read as it is
		for (auto &value : IdentityValues(metadata, schema, data)) {
			if (value.second) {
				file.column_defaults.emplace_back(value.first, *value.second);
			}
		}
		// a file of a snapshot the transaction has not committed has no row ids or sequence number yet
		// a manifest the transaction rewrote lists such a file as EXISTING, with the snapshot that added it
		bool pending = table.pending_snapshot_ids.count(data.entry->snapshot_id) > 0 ||
		               table.pending_row_id_manifests.count(data.manifest->manifest_path) > 0;
		if (!pending) {
			file.first_row_id = data_file.first_row_id;
		}
		if (row_lineage) {
			// the bases of the row lineage columns, which the reader computes, unless the rows store them
			if (!pending && data_file.first_row_id) {
				file.column_values.emplace_back(ROW_ID_COLUMN_NAME, std::to_string(*data_file.first_row_id));
				file.column_values.emplace_back(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME,
				                                std::to_string(data.entry->sequence_number));
			}
		}
		file.column_statistics = FileColumnStatistics(context, schema, data_file, mapped_ids);
		if (deletes_deferred) {
			// the scan folds the deletes in once the file survives pruning
			file.deletes_deferred = true;
			file.identity_constants = IdentityConstants(metadata, schema, data);
			plan.exact_count = false;
			plan.cardinality += static_cast<idx_t>(std::max<int64_t>(data_file.record_count, 0));
			if (file.deletion_vector) {
				auto removed = static_cast<idx_t>(std::max<int64_t>(file.deletion_vector->record_count, 0));
				plan.cardinality -= std::min(plan.cardinality, removed);
			}
			plan.files.push_back(std::move(file));
			continue;
		}
		std::vector<const IcebergDataFile *> positional;
		std::vector<const IcebergDataFile *> equality;
		// a colocated deletion vector replaces the position deletes of the delete manifests
		auto &deletion_vector = data.entry->deletion_vector;
		if (deletion_vector) {
			positional.push_back(deletion_vector.get());
			file.delete_files.push_back(deletion_vector);
		}
		for (auto &deletes : delete_entries) {
			if (!DeleteApplies(metadata, deletes, data, qualify_delete_paths)) {
				continue;
			}
			auto &delete_file = deletes.entry->data_file;
			if (delete_file.content != FileContent::EQUALITY_DELETES && deletion_vector) {
				continue;
			}
			(delete_file.content == FileContent::EQUALITY_DELETES ? equality : positional).push_back(&delete_file);
			auto &shared = shared_deletes[&delete_file];
			if (!shared) {
				shared = std::make_shared<IcebergDataFile>(delete_file);
			}
			file.delete_files.push_back(shared);
		}
		KeepDeletionVector(positional);
		FoldDeletes(factory, options, table.table_location, metadata, schema, data_file, positional, equality,
		            std::string(), IdentityConstants(metadata, schema, data), file, plan.exact_count,
		            qualify_delete_paths);
		plan.cardinality += static_cast<idx_t>(std::max<int64_t>(data_file.record_count, 0));
		if (deletion_vector) {
			auto removed = static_cast<idx_t>(std::max<int64_t>(deletion_vector->record_count, 0));
			plan.cardinality -= std::min(plan.cardinality, removed);
		}
		plan.files.push_back(std::move(file));
	}
	for (auto &deletes : delete_entries) {
		auto removed = static_cast<idx_t>(std::max<int64_t>(deletes.entry->data_file.record_count, 0));
		plan.cardinality -= std::min(plan.cardinality, removed);
	}
}

//! The options of a scan of the table: V4 metadata resolves its files against the table location already
IcebergOptions TableScanOptions(const IcebergResolvedTable &table, const IcebergOptions &options) {
	auto result = options;
	if (table.metadata.format_version >= 4) {
		result.allow_moved_paths = false;
	}
	return result;
}

//! With `kept_manifests`, the manifests a V4 root references that are not in it are left out
IcebergScanPlan PlanScanInternal(Context &context, const IcebergResolvedTable &table, const IcebergSnapshotScan &scan,
                                 const IcebergOptions &input_options, bool defer_deletes, DataManifestPlan *lazy,
                                 const std::set<std::string> *kept_manifests = nullptr) {
	IcebergScanPlan plan;
	if (!scan.snapshot) {
		return plan;
	}
	auto options = TableScanOptions(table, input_options);
	auto left_out = [&](const IcebergManifest &manifest) {
		return kept_manifests && manifest.root_reference &&
		       manifest.root_reference->kind != IcebergRootReference::Kind::DIRECT &&
		       !kept_manifests->count(manifest.manifest_path);
	};
	auto &metadata = table.metadata;
	auto &schema = metadata.GetSchema(scan.schema_id);
	std::vector<IcebergManifestWithEntries> manifests;
	if (defer_deletes) {
		if (!scan.snapshot->sequence_number) {
			throw InvalidConfigurationException("snapshot.sequence_number is not set");
		}
		std::vector<IcebergManifest> data_manifests;
		for (auto &manifest : ReadSnapshotManifestList(context, table, *scan.snapshot, options)) {
			if (left_out(manifest)) {
				continue;
			}
			CheckManifestSpec(metadata, manifest);
			if (lazy && manifest.content != ManifestContent::DELETES) {
				lazy->total++;
			}
			// as Iceberg Java's ignoreDeleted: a manifest whose counts prove it holds only DELETED entries adds no
			// file to the scan, and is not read
			// a manifest a V4 root references is read to check its entry count; the root already left out those
			// without a live file
			if (!manifest.root_reference && manifest.added_files_count && manifest.existing_files_count &&
			    *manifest.added_files_count == 0 && *manifest.existing_files_count == 0) {
				continue;
			}
			if (manifest.content == ManifestContent::DELETES) {
				plan.delete_manifests.push_back(std::move(manifest));
			} else {
				CheckReservedManifestEntries(context, manifest);
				data_manifests.push_back(std::move(manifest));
			}
		}
		// as the original, a data manifest is read once it matches the filters, and the estimate comes from the
		// manifest list; a transaction's own snapshots and manifests without row counts are read now
		auto rows = ManifestListRows(data_manifests);
		if (lazy && rows && table.pending_snapshot_ids.empty() && table.pending_row_id_manifests.empty()) {
			lazy->entries_deferred = true;
			plan.manifests = std::move(data_manifests);
			plan.cardinality = *rows;
			plan.exact_count = plan.delete_manifests.empty();
		} else {
			for (auto &manifest : data_manifests) {
				manifests.push_back(ReadManifestWithEntries(context, table, std::move(manifest), options));
			}
		}
	} else if (kept_manifests) {
		if (!scan.snapshot->sequence_number) {
			throw InvalidConfigurationException("snapshot.sequence_number is not set");
		}
		for (auto &manifest : ReadSnapshotManifestList(context, table, *scan.snapshot, options)) {
			if (left_out(manifest)) {
				continue;
			}
			CheckManifestSpec(metadata, manifest);
			CheckReservedManifestEntries(context, manifest);
			manifests.push_back(ReadManifestWithEntries(context, table, std::move(manifest), options));
		}
	} else {
		manifests = ReadSnapshotManifests(context, table, *scan.snapshot, options);
		for (auto &manifest : manifests) {
			CheckManifestSpec(metadata, manifest.manifest);
			CheckReservedManifestEntries(context, manifest.manifest);
		}
	}
	if (!lazy || !lazy->entries_deferred) {
		std::vector<idx_t> indexes;
		for (auto &manifest : manifests) {
			indexes.push_back(plan.manifests.size());
			if (manifest.manifest.content == ManifestContent::DATA) {
				plan.manifests.push_back(manifest.manifest);
			}
		}
		AddPlanFiles(context, table, schema, options, manifests, indexes, !plan.delete_manifests.empty(), plan,
		             scan.snapshot->root_manifest.has_value());
	}
	// as upstream, the estimate of a V4 snapshot is not an upper bound
	if (scan.snapshot->root_manifest) {
		plan.exact_count = false;
	}
	// live delete files remove their rows from the estimate; they can overlap, so it stops at zero. Deferred delete
	// manifests count by the row counts of the manifest list, as the original estimates them.
	for (auto &manifest : plan.delete_manifests) {
		for (auto rows : {manifest.added_rows_count, manifest.existing_rows_count}) {
			plan.cardinality -= std::min(plan.cardinality, static_cast<idx_t>(std::max<int64_t>(rows.value_or(0), 0)));
		}
	}
	return plan;
}

} // namespace

IcebergScanPlan PlanScan(Context &context, const IcebergResolvedTable &table, const IcebergSnapshotScan &scan,
                         const IcebergOptions &options, bool defer_deletes) {
	return PlanScanInternal(context, table, scan, options, defer_deletes, nullptr);
}

//===--------------------------------------------------------------------===//
// The scan function: lists the data files for read_parquet
//===--------------------------------------------------------------------===//
namespace {

//! The width of an integer truncate whose keys can wrap at the signed minimum: a width that isn't a power of two
std::optional<int64_t> WrappingTruncateWidth(const IcebergPartitionField &field, const std::string &result_type) {
	if (!StartsWith(field.transform, "truncate") || (result_type != "int" && result_type != "long")) {
		return std::nullopt;
	}
	auto open = field.transform.find('[');
	if (open == std::string::npos) {
		return std::nullopt;
	}
	auto width = std::atoll(field.transform.c_str() + open + 1);
	if (width <= 0 || (width & (width - 1)) == 0) {
		return std::nullopt;
	}
	return width;
}

template <class T>
void IncludeWrappedPartition(int64_t width, int64_t first_key, int64_t last_key, int64_t &lower, int64_t &upper) {
	const int64_t minimum = std::numeric_limits<T>::min();
	using U = typename std::make_unsigned<T>::type;
	auto remainder = minimum % width;
	if (remainder < 0) {
		remainder += width;
	}
	auto wrapped = static_cast<int64_t>(static_cast<T>(static_cast<U>(minimum) - static_cast<U>(remainder)));
	if (wrapped < first_key || wrapped > last_key) {
		return;
	}
	lower = std::min<int64_t>(lower, minimum);
	if (first_key == last_key) {
		// this key represents only the partial partition below the first representable multiple of width
		upper = minimum - (minimum % width) - 1;
	}
}

//! As the original (planning/pruning/iceberg_predicate.cpp:760-818), the source values the integer truncate keys
//! first_key..last_key can represent: nullopt when they bound nothing
std::optional<std::pair<int64_t, int64_t>> IntegerTruncateSourceBounds(int64_t width, int64_t first_key,
                                                                       int64_t last_key, bool is_bigint) {
	const int64_t int_max = std::numeric_limits<int32_t>::max();
	if (width > (int64_t(1) << 30) && first_key <= int_max && last_key >= std::numeric_limits<int32_t>::min()) {
		// older int writers could also overflow (value % width) + width for positive inputs at these widths
		return std::nullopt;
	}
	auto maximum = is_bigint ? std::numeric_limits<int64_t>::max() : int_max;
	// an ordinary partition with key k contains values in [k, k + width - 1], clipped to the source type
	auto lower = first_key;
	auto upper = std::min<int64_t>(last_key, maximum - (width - 1)) + (width - 1);
	// a BIGINT partition tuple can still contain a wrapped INTEGER key after a column type promotion
	IncludeWrappedPartition<int32_t>(width, first_key, last_key, lower, upper);
	if (is_bigint) {
		IncludeWrappedPartition<int64_t>(width, first_key, last_key, lower, upper);
	}
	return std::make_pair(lower, upper);
}

//! The source bounds of integer truncate keys as BIGINT SQL, empty when they bound nothing; nullopt when the keys
//! can't wrap
std::optional<std::pair<std::string, std::string>> TruncateSourceBoundsSQL(const IcebergPartitionField &field,
                                                                           const std::string &result_type,
                                                                           const std::string &first_key,
                                                                           const std::string &last_key) {
	auto width = WrappingTruncateWidth(field, result_type);
	if (!width) {
		return std::nullopt;
	}
	int64_t first, last;
	try {
		size_t first_end, last_end;
		first = std::stoll(first_key, &first_end);
		last = std::stoll(last_key, &last_end);
		if (first_end != first_key.size() || last_end != last_key.size()) {
			return std::nullopt;
		}
	} catch (std::exception &) {
		return std::nullopt;
	}
	auto bounds = IntegerTruncateSourceBounds(*width, first, last, result_type == "long");
	if (!bounds) {
		return std::make_pair(std::string(), std::string());
	}
	return std::make_pair("CAST(" + std::to_string(bounds->first) + " AS BIGINT)",
	                      "CAST(" + std::to_string(bounds->second) + " AS BIGINT)");
}

//! Whether source values in low..high may compare as `type` to `value`
std::string SourceBoundsCheck(ExpressionType type, const std::string &low, const std::string &high,
                              const std::string &value) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "(" + low + " <= " + value + " AND " + value + " <= " + high + ")";
	case ExpressionType::COMPARE_LESSTHAN:
		return low + " < " + value;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return low + " <= " + value;
	case ExpressionType::COMPARE_GREATERTHAN:
		return high + " > " + value;
	default:
		return high + " >= " + value;
	}
}

//! The delete planning work of one listing of the files of a scan, as the original's planner view counts it
//! (planning/scan_plan/iceberg_scan_planner.cpp:34-41, 311, 501, 523): the files handed out as scan tasks, the delete
//! entries the index lookups of their files visited, and the delete entries matched against the filters of the scan
struct ScanDiagnostics {
	std::atomic<idx_t> scan_tasks {0};
	//! Guarded by the lock of the deferred deletes of the scan
	idx_t delete_candidate_visits = 0;
	idx_t delete_predicate_evaluations = 0;
	//! The files whose lookups were counted, as the original resolves the deletes of a task once
	std::set<std::string> visited_files;
	//! The delete entries matched against the filters, by manifest path and entry, as the original caches the answers
	std::set<std::pair<std::string, idx_t>> evaluated_entries;
};

//! Logs the delete planning work of the listings of a query's scans once the query ends, as the original logs that of a
//! planner view with scan tasks when the view is destroyed
class ScanDiagnosticsLog : public ContextState {
public:
	void OnQueryBegin(Context &) override {
		std::lock_guard<std::mutex> guard(lock);
		depth++;
	}
	void OnQueryEnd(Context &context, std::optional<std::string_view>) override {
		std::vector<std::shared_ptr<ScanDiagnostics>> ended;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (--depth > 0) {
				return;
			}
			depth = 0;
			ended.swap(listings);
		}
		for (auto &listing : ended) {
			auto scan_tasks = listing->scan_tasks.load();
			if (scan_tasks == 0) {
				continue;
			}
			try {
				context.Log(LogLevel::LOG_INFO,
				            "Iceberg metadata phase=delete_planning scope=planner_view scan_tasks=" +
				                std::to_string(scan_tasks) + " delete_candidate_visits=" +
				                std::to_string(listing->delete_candidate_visits) + " delete_predicate_evaluations=" +
				                std::to_string(listing->delete_predicate_evaluations),
				            "Iceberg");
			} catch (...) {
			}
		}
	}
	void Add(std::shared_ptr<ScanDiagnostics> listing) {
		std::lock_guard<std::mutex> guard(lock);
		listings.push_back(std::move(listing));
	}

private:
	std::mutex lock;
	//! Created within a query, which then ends
	int64_t depth = 1;
	std::vector<std::shared_ptr<ScanDiagnostics>> listings;
};

//! The deletes of a scan that the scan folds into the files pruning kept, as the original loads the delete manifests
//! that a remaining data file needs once it reads the file
struct DeferredDeletes {
	IcebergResolvedTable table;
	IcebergOptions options;
	IcebergSchema schema;
	std::vector<IcebergManifest> manifests;
	//! The entries of each delete manifest, once loaded
	std::vector<std::unique_ptr<IcebergManifestWithEntries>> loaded;
	//! The index of the entries of each loaded delete manifest
	std::vector<std::shared_ptr<const DeleteCandidateIndex>> indexes;
	//! The number of filters pushed into the scan
	idx_t filter_count = 0;
	//! iceberg_enable_manifest_cache of the scan, which the filter queries that load the deletes do not see
	bool manifest_cache = true;
	//! The files whose deletes are deferred, by path
	std::map<std::string, IcebergScanFile> files;
	//! The delete planning work of the current listing of the files
	std::shared_ptr<ScanDiagnostics> diagnostics;
	std::mutex lock;
};

//! The object cache entry type under which a running scan leaves its deferred deletes for the filter queries of its
//! files, keyed by the token of the scan
constexpr const char *DEFERRED_DELETES_CACHE_TYPE = "iceberg_deferred_deletes";

//! Deletes the deferred deletes, and the plans of iceberg_scan_plan, a query left in the object cache once the query
//! ends; a query of the connection run on behalf of another ends within it
class DeferredDeletesTokens : public ContextState {
public:
	void OnQueryBegin(Context &) override {
		std::lock_guard<std::mutex> guard(lock);
		depth++;
	}
	void OnQueryEnd(Context &context, std::optional<std::string_view>) override {
		std::set<std::pair<std::string, std::string>> ended;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (--depth > 0) {
				return;
			}
			depth = 0;
			ended.swap(tokens);
		}
		for (auto &token : ended) {
			try {
				context.GetObjectCache().Delete(token.first, token.second);
			} catch (...) {
			}
		}
	}
	void Add(const std::string &token, const char *type = DEFERRED_DELETES_CACHE_TYPE) {
		std::lock_guard<std::mutex> guard(lock);
		tokens.emplace(type, token);
	}

private:
	std::mutex lock;
	//! Created within a query, which then ends
	int64_t depth = 1;
	//! The cache type and token of each entry
	std::set<std::pair<std::string, std::string>> tokens;
};

//! What reading the data manifests of a scan needs, once pruning kept them
struct DataManifestSource {
	IcebergResolvedTable table;
	IcebergOptions options;
	IcebergSchema schema;
	//! Whether the snapshot is a V4 one, whose position deletes match qualified paths
	bool qualify_delete_paths = false;
};

//! The filter query and row count of a file whose deletes were folded in
struct FoldedFile {
	std::optional<int64_t> row_count;
	std::optional<std::string> filter_query;
	//! The rows the filter query leaves, when the metadata of the deletes tells them
	std::optional<int64_t> exact_row_count;
};

struct ScanData {
	std::vector<IcebergScanFile> files;
	std::vector<IcebergManifest> manifests;
	IcebergSchema schema;
	std::map<int32_t, IcebergPartitionSpec> specs;
	//! The field ids `schema.name-mapping.default` gives the columns of files written without them, by column path
	std::vector<std::pair<std::string, int32_t>> mapped_field_ids;
	//! Whether the table has a name mapping, which may map no field at all
	bool name_mapping = false;
	//! For the planning of iceberg_scan_plan: where the files filter pushdown leaves are recorded
	std::string capture_token;
	//! The deletes of the files, when they are folded in as the reader opens each file
	std::shared_ptr<DeferredDeletes> deferred;
	//! The key of `deferred` in the object cache while a query runs the scan
	std::string deferred_token;
	//! The data manifests whose entries are not read yet, by index into `manifests`
	std::set<idx_t> unread_manifests;
	//! What reading them needs
	std::shared_ptr<const DataManifestSource> source;
	//! The data manifests manifest pruning ruled out, by index into `manifests`
	std::set<idx_t> skipped_manifests;
	//! The data manifests of the snapshot, also those without a live file; none without a snapshot
	std::optional<idx_t> total_data_manifests;
	//! The number of filters pushed into the scan
	idx_t filter_count = 0;
	//! Whether an unfiltered scan counts the rows of a file with deletes from their metadata: for a V4 root manifest,
	//! or a V4 table the transaction changed
	bool exact_delete_counts = false;
	//! Whether the listings of the files log their delete planning work, as a scan of the original's planner does
	bool log_delete_planning = false;
};

//! The object cache entry type under which planning scans leave the files their filter pushdown kept
constexpr const char *PLAN_CAPTURE_CACHE_TYPE = "iceberg_plan_capture";

//! What the filter pushdown of a planning scan kept
struct PlanCapture {
	//! The paths of the files; nullopt for every file of the kept manifests, which are not read yet
	std::optional<std::vector<std::string>> files;
	//! The manifests a V4 root references that pruning kept
	std::set<std::string> manifests;
};

void RecordPlanCapture(Context &context, const ScanData &data) {
	if (data.capture_token.empty()) {
		return;
	}
	auto capture = std::make_shared<PlanCapture>();
	if (data.unread_manifests.empty()) {
		capture->files.emplace();
		for (auto &file : data.files) {
			capture->files->push_back(file.path);
		}
	}
	for (idx_t m = 0; m < data.manifests.size(); m++) {
		if (data.manifests[m].root_reference && !data.skipped_manifests.count(m)) {
			capture->manifests.insert(data.manifests[m].manifest_path);
		}
	}
	if (data.deferred) {
		for (auto &manifest : data.deferred->manifests) {
			if (manifest.root_reference) {
				capture->manifests.insert(manifest.manifest_path);
			}
		}
	}
	// pinned (size 0): the entry lives until iceberg_scan_plan deletes it after reading it
	context.GetObjectCache().Put(PLAN_CAPTURE_CACHE_TYPE, data.capture_token, std::move(capture));
}

//! The files of the data manifests of the scan that pruning kept and that are not read yet, as the original reads a
//! data manifest only once it matches the filters
std::vector<IcebergScanFile> ReadDataManifestFiles(Context &context, const ScanData &data) {
	if (data.unread_manifests.empty()) {
		return {};
	}
	auto &source = *data.source;
	std::vector<IcebergManifestWithEntries> manifests;
	std::vector<idx_t> indexes;
	for (auto m : data.unread_manifests) {
		indexes.push_back(m);
		manifests.push_back(ReadManifestWithEntries(context, source.table, data.manifests[m], source.options));
	}
	IcebergScanPlan plan;
	AddPlanFiles(context, source.table, source.schema, source.options, manifests, indexes, data.deferred != nullptr,
	             plan, source.qualify_delete_paths);
	if (data.deferred) {
		std::lock_guard<std::mutex> guard(data.deferred->lock);
		for (auto &file : plan.files) {
			if (file.deletes_deferred) {
				data.deferred->files.emplace(file.path, file);
			}
		}
	}
	return std::move(plan.files);
}

//! Adds the files of the data manifests pruning kept to the scan
void LoadDataManifests(Context &context, ScanData &data) {
	if (data.unread_manifests.empty()) {
		return;
	}
	auto files = ReadDataManifestFiles(context, data);
	data.unread_manifests.clear();
	for (auto &file : files) {
		data.files.push_back(std::move(file));
	}
	// as the original, the name mapping is only parsed to read files
	if (!data.files.empty() && data.mapped_field_ids.empty()) {
		data.mapped_field_ids = NameMappingFieldIds(data.source->table.metadata);
	}
}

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
//! The column or struct field a filter compares: a column reference, or struct fields extracted from one
struct FilterColumn {
	const IcebergColumn *column = nullptr;
	//! The structs the field is in, outermost first
	std::vector<const IcebergColumn *> parents;
	//! The path of the field, its names joined by dots
	std::string name;
};

bool ResolveFilterColumn(const ScanData &data, const TableFunction::FilterPushdownInput &input,
                         const Expression &expression, FilterColumn &result) {
	auto type = expression.GetType();
	if (type == ExpressionType::BOUND_COLUMN_REF) {
		auto index = input.GetColumnIndex(expression.GetColumnIndex());
		if (index >= data.schema.columns.size()) {
			return false;
		}
		result.column = &data.schema.columns[index];
		result.name = result.column->name;
		return true;
	}
	if (type != ExpressionType::BOUND_FUNCTION || expression.GetChildCount() != 2) {
		return false;
	}
	auto function = expression.GetFunctionName();
	if (function != "struct_extract" && function != "struct_extract_at") {
		return false;
	}
	auto key = expression.GetChild(1);
	if (key.GetType() != ExpressionType::VALUE_CONSTANT) {
		return false;
	}
	auto key_value = key.GetConstantValue();
	if (key_value.IsNull() || !ResolveFilterColumn(data, input, expression.GetChild(0), result) ||
	    result.column->type != "struct") {
		return false;
	}
	const IcebergColumn *field = nullptr;
	if (function == "struct_extract") {
		auto name = Lower(key_value.ToText());
		for (auto &child : result.column->children) {
			if (Lower(child.name) == name) {
				field = &child;
			}
		}
	} else {
		auto position = std::stoll(key_value.ToText());
		if (position >= 1 && static_cast<idx_t>(position) <= result.column->children.size()) {
			field = &result.column->children[position - 1];
		}
	}
	if (!field) {
		return false;
	}
	result.parents.push_back(result.column);
	result.column = field;
	result.name += "." + field->name;
	return true;
}

//! As the original fixes inclusive time projections: older writers put the values of a negative period into the
//! next partition, so the period after a negative one may also hold them
bool LegacyTimeProjection(const IcebergPartitionField &field, const IcebergSchema &schema) {
	auto &transform = field.transform;
	if (transform == "year" || transform == "month" || transform == "hour") {
		return true;
	}
	auto source = schema.FindColumn(field.source_id);
	return transform == "day" && source && source->type != "date";
}

//! `transformed`, the partition value of a constant, moved to the next period when it is negative
std::string NextPeriodIfNegative(const IcebergPartitionField &field, const std::string &transformed) {
	auto zero = field.transform == "day" ? std::string("DATE '1970-01-01'") : std::string("0");
	return "(CASE WHEN " + transformed + " < " + zero + " THEN " + transformed + " + 1 ELSE " + transformed + " END)";
}

struct ManifestPruner {
	Context &context;
	const ScanData &data;
	const TableFunction::FilterPushdownInput &input;

	//! The column or struct field a filter operand refers to
	const IcebergColumn *Column(const Expression &expression) const {
		FilterColumn column;
		return ResolveFilterColumn(data, input, expression, column) ? column.column : nullptr;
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
			return column ? IsNull(manifest, *column) : std::string();
		}
		case ExpressionType::COMPARE_NOTEQUAL: {
			auto left = expression.GetChild(0);
			auto right = expression.GetChild(1);
			if (left.GetType() == ExpressionType::VALUE_CONSTANT) {
				std::swap(left, right);
			}
			auto column = right.GetType() == ExpressionType::VALUE_CONSTANT ? Column(left) : nullptr;
			if (!column) {
				return std::string();
			}
			std::vector<Value> constants;
			constants.push_back(right.GetConstantValue());
			return Excludes(manifest, *column, constants);
		}
		case ExpressionType::OPERATOR_NOT:
			if (expression.GetChildCount() != 1 || expression.GetChild(0).GetType() != ExpressionType::COMPARE_IN) {
				return std::string();
			}
			return NotIn(manifest, expression.GetChild(0));
		case ExpressionType::COMPARE_NOT_IN:
			return NotIn(manifest, expression);
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM: {
			auto left = expression.GetChild(0);
			auto right = expression.GetChild(1);
			if (left.GetType() == ExpressionType::VALUE_CONSTANT) {
				std::swap(left, right);
			}
			auto column = right.GetType() == ExpressionType::VALUE_CONSTANT ? Column(left) : nullptr;
			if (!column) {
				return std::string();
			}
			auto constant = right.GetConstantValue();
			return constant.IsNull() ? IsNull(manifest, *column)
			                         : Compare(manifest, *column, ExpressionType::COMPARE_EQUAL, constant);
		}
		default:
			return std::string();
		}
	}

	//! As Excludes, for the candidates of an IN that a NOT negates
	std::string NotIn(const IcebergManifest &manifest, const Expression &in) const {
		auto column = in.GetChildCount() >= 2 ? Column(in.GetChild(0)) : nullptr;
		if (!column) {
			return std::string();
		}
		std::vector<Value> constants;
		for (idx_t i = 1; i < in.GetChildCount(); i++) {
			auto candidate = in.GetChild(i);
			if (candidate.GetType() != ExpressionType::VALUE_CONSTANT) {
				return std::string();
			}
			constants.push_back(candidate.GetConstantValue());
		}
		return Excludes(manifest, *column, constants);
	}

	//! SQL that is false only when every file of the manifest holds only one of `constants` in `column`, as an
	//! identity partition with equal bounds and no NULL or NaN says
	std::string Excludes(const IcebergManifest &manifest, const IcebergColumn &column,
	                     const std::vector<Value> &constants) const {
		if (!column.children.empty()) {
			return std::string();
		}
		for (auto &constant : constants) {
			if (constant.IsNull()) {
				// no row is unequal to NULL
				return "false";
			}
		}
		auto &spec = data.specs.at(manifest.partition_spec_id);
		std::string result;
		for (idx_t i = 0; i < spec.fields.size() && i < manifest.partitions.size(); i++) {
			auto &field = spec.fields[i];
			auto &summary = manifest.partitions[i];
			if (field.source_id != column.id || field.transform != "identity" || summary.contains_null ||
			    !summary.lower_bound || !summary.upper_bound) {
				continue;
			}
			auto result_type = PartitionResultIcebergType(field, data.schema);
			auto floating = result_type == "float" || result_type == "double";
			if (result_type == "uuid" || (floating && (!summary.contains_nan || *summary.contains_nan))) {
				continue;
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
			std::string excluded;
			for (auto &constant : constants) {
				auto value = "CAST(" + constant.ToSQLString() + " AS " + DuckDBTypeSQLWithoutCrs(column) + ")";
				excluded += (excluded.empty() ? "" : " OR ") + std::string("(") + low + " = " + value + " AND " + high +
				            " = " + value + ")";
			}
			result += (result.empty() ? "" : " AND ") + std::string("coalesce(NOT (") + excluded + "), true)";
		}
		return result.empty() ? result : "(" + result + ")";
	}

	//! "false" when no file of the manifest holds a NULL `column`
	std::string IsNull(const IcebergManifest &manifest, const IcebergColumn &column) const {
		auto &spec = data.specs.at(manifest.partition_spec_id);
		for (idx_t i = 0; i < spec.fields.size() && i < manifest.partitions.size(); i++) {
			auto &field = spec.fields[i];
			// every transform but void maps NULL to NULL, and only NULL to NULL
			if (field.source_id == column.id && field.transform != "void" && !manifest.partitions[i].contains_null) {
				return "false";
			}
		}
		return std::string();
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
			auto source_bounds = TruncateSourceBoundsSQL(field, result_type, *lower, *upper);
			if (source_bounds) {
				// as the original, a range of keys can reverse the order at the signed minimum: compare the source
				// values the keys represent with the constant itself
				if (source_bounds->first.empty() || type == ExpressionType::COMPARE_NOTEQUAL) {
					continue;
				}
				auto value = "CAST(" + constant.ToSQLString() + " AS " + DuckDBTypeSQLWithoutCrs(column) + ")";
				auto check = SourceBoundsCheck(type, source_bounds->first, source_bounds->second, value);
				result += (result.empty() ? "" : " AND ") + std::string("coalesce(") + check + ", true)";
				continue;
			}
			auto sql_type = PartitionResultType(field, data.schema);
			auto low = "CAST(" + SQLString(*lower) + " AS " + sql_type + ")";
			auto high = "CAST(" + SQLString(*upper) + " AS " + sql_type + ")";
			// the transform of the constant, as the writer computes it from a value of the column
			auto value = "(" +
			             PartitionTransformExpression(field, data.schema,
			                                          "CAST(" + constant.ToSQLString() + " AS " +
			                                              DuckDBTypeSQLWithoutCrs(column) + ")") +
			             ")";
			// as the original fixes inclusive time projections, the period after a negative one may hold its values
			auto next = LegacyTimeProjection(field, data.schema) ? NextPeriodIfNegative(field, value) : value;
			std::string check;
			switch (type) {
			case ExpressionType::COMPARE_EQUAL:
				check = low + " <= " + value + " AND " + value + " <= " + high;
				if (next != value) {
					check = "(" + check + ") OR (" + low + " <= " + next + " AND " + next + " <= " + high + ")";
				}
				break;
			case ExpressionType::COMPARE_LESSTHAN:
				check = low + (identity ? " < " : " <= ") + next;
				break;
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
				check = low + " <= " + next;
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

//===--------------------------------------------------------------------===//
// Data file pruning: the partition values and the column metrics of a data file
// may rule it out, as the IcebergFilePruner of the original extension does
//===--------------------------------------------------------------------===//

//! A comparison, IN, NOT IN, IS NULL or IS NOT NULL of a column or struct field that a filter requires, or an OR of
//! such conjunctions of one column
struct FilterAtom {
	ExpressionType type;
	FilterColumn column;
	//! The constant of a comparison, the candidates of an IN or NOT IN
	std::vector<Value> constants;
	std::string text;
	//! Of an OR: the conjuncts of each alternative
	std::vector<std::vector<FilterAtom>> alternatives;
	//! A comparison of the variant_comparator key of a VARIANT column, or of the fields `variant_path` extracts
	bool variant = false;
	std::vector<Value> variant_path;
	std::string variant_name;
	//! A function of one GEOMETRY or GEOGRAPHY column, checked against the bounding box of a file as the original does
	std::shared_ptr<Expression> geometry;
	std::shared_ptr<LogicalType> geometry_type;
};

ExpressionType FlipComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_LESSTHAN:
		return ExpressionType::COMPARE_GREATERTHAN;
	case ExpressionType::COMPARE_GREATERTHAN:
		return ExpressionType::COMPARE_LESSTHAN;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ExpressionType::COMPARE_LESSTHANOREQUALTO;
	default:
		return type;
	}
}

const char *ComparisonOperator(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "!=";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	default:
		return ">=";
	}
}

bool IsNaNConstant(const Value &constant) {
	auto type = constant.GetLogicalType().GetTypeId();
	if (type == LogicalTypeId::FLOAT) {
		return std::isnan(constant.Get<float>());
	}
	if (type == LogicalTypeId::DOUBLE) {
		return std::isnan(constant.Get<double>());
	}
	return false;
}

//! Whether NaN values, which Iceberg bounds leave out, may match a comparison with a floating constant
bool NaNMayMatch(const Value &constant, ExpressionType type, std::optional<bool> has_nan) {
	auto type_id = constant.GetLogicalType().GetTypeId();
	if ((has_nan && !*has_nan) || (type_id != LogicalTypeId::FLOAT && type_id != LogicalTypeId::DOUBLE)) {
		return false;
	}
	switch (type) {
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return true;
	case ExpressionType::COMPARE_EQUAL:
		return IsNaNConstant(constant);
	default:
		return false;
	}
}

//! variant_comparator of a VARIANT column, or of variant_extract calls on it, as the original prunes with its bounds
bool ResolveVariantReference(const ScanData &data, const TableFunction::FilterPushdownInput &input,
                             const Expression &expression, FilterAtom &atom) {
	if (expression.GetType() != ExpressionType::BOUND_FUNCTION || expression.GetChildCount() != 1 ||
	    expression.GetFunctionName() != "variant_comparator") {
		return false;
	}
	auto current = expression.GetChild(0);
	std::vector<Value> path;
	std::string text;
	while (current.GetType() == ExpressionType::BOUND_FUNCTION && current.GetFunctionName() == "variant_extract" &&
	       current.GetChildCount() == 2) {
		auto key = current.GetChild(1);
		if (key.GetType() != ExpressionType::VALUE_CONSTANT) {
			return false;
		}
		auto value = key.GetConstantValue();
		if (value.IsNull()) {
			return false;
		}
		text = ", " + value.ToSQLString() + ")" + text;
		path.push_back(std::move(value));
		auto child = current.GetChild(0);
		current = std::move(child);
	}
	if (current.GetType() != ExpressionType::BOUND_COLUMN_REF ||
	    !ResolveFilterColumn(data, input, current, atom.column) || atom.column.column->type != "variant") {
		return false;
	}
	std::reverse(path.begin(), path.end());
	// logged as the original names the extracted field, e.g. variant_comparator(v.a.b)
	atom.variant_name = atom.column.name;
	for (auto &step : path) {
		atom.variant_name += "." + step.ToText();
	}
	atom.text = "(variant_comparator(" + atom.variant_name + ")";
	atom.variant = true;
	atom.variant_path = std::move(path);
	return true;
}

//! Whether the column references of an expression are all one top-level GEOMETRY or GEOGRAPHY column
bool SingleGeometryColumn(const ScanData &data, const TableFunction::FilterPushdownInput &input,
                          const Expression &expression, FilterColumn &column, std::shared_ptr<LogicalType> &type) {
	if (expression.GetType() == ExpressionType::BOUND_COLUMN_REF) {
		FilterColumn reference;
		// as the original (iceberg_file_pruner.cpp:319), a GEOGRAPHY is pruned by its bounding box as a GEOMETRY is
		if (!ResolveFilterColumn(data, input, expression, reference) ||
		    (!StartsWith(reference.column->type, "geometry") && !StartsWith(reference.column->type, "geography")) ||
		    (column.column && column.column != reference.column)) {
			return false;
		}
		column = reference;
		type = std::make_shared<LogicalType>(expression.GetReturnType());
		return true;
	}
	for (idx_t i = 0; i < expression.GetChildCount(); i++) {
		if (!SingleGeometryColumn(data, input, expression.GetChild(i), column, type)) {
			return false;
		}
	}
	return true;
}

//! A filter as the original logs it, with the column references named
std::string FilterText(const Expression &expression, const std::string &column) {
	switch (expression.GetType()) {
	case ExpressionType::BOUND_COLUMN_REF:
		return column;
	case ExpressionType::VALUE_CONSTANT:
		return expression.GetConstantValue().ToSQLString();
	case ExpressionType::OPERATOR_CAST:
		return FilterText(expression.GetChild(0), column);
	case ExpressionType::BOUND_FUNCTION: {
		auto name = expression.GetFunctionName();
		if (expression.GetChildCount() == 2 && !name.empty() && !std::isalpha(static_cast<unsigned char>(name[0]))) {
			return "(" + FilterText(expression.GetChild(0), column) + " " + name + " " +
			       FilterText(expression.GetChild(1), column) + ")";
		}
		std::string arguments;
		for (idx_t i = 0; i < expression.GetChildCount(); i++) {
			arguments += (i ? ", " : "") + FilterText(expression.GetChild(i), column);
		}
		return name + "(" + arguments + ")";
	}
	default:
		return "?";
	}
}

void CollectFilterAtoms(const ScanData &data, const TableFunction::FilterPushdownInput &input, Expression expression,
                        std::vector<FilterAtom> &result);

//! A NOT IN of a column or struct field and constants
void CollectNotIn(const ScanData &data, const TableFunction::FilterPushdownInput &input, const Expression &in,
                  std::vector<FilterAtom> &result) {
	FilterAtom atom {ExpressionType::COMPARE_NOT_IN, {}, {}, {}};
	if (in.GetChildCount() < 2 || !ResolveFilterColumn(data, input, in.GetChild(0), atom.column)) {
		return;
	}
	std::string candidates;
	for (idx_t i = 1; i < in.GetChildCount(); i++) {
		auto candidate = in.GetChild(i);
		if (candidate.GetType() != ExpressionType::VALUE_CONSTANT) {
			return;
		}
		atom.constants.push_back(candidate.GetConstantValue());
		candidates += (candidates.empty() ? "" : ", ") + atom.constants.back().ToSQLString();
	}
	atom.text = atom.column.name + " NOT IN (" + candidates + ")";
	result.push_back(std::move(atom));
}

//! An OR whose alternatives are conjunctions of atoms of one column, as the original prunes the filter of a column
void CollectDisjunction(const ScanData &data, const TableFunction::FilterPushdownInput &input,
                        const Expression &expression, std::vector<FilterAtom> &result) {
	FilterAtom atom {ExpressionType::CONJUNCTION_OR, {}, {}, {}};
	for (idx_t i = 0; i < expression.GetChildCount(); i++) {
		std::vector<FilterAtom> conjuncts;
		CollectFilterAtoms(data, input, expression.GetChild(i), conjuncts);
		if (conjuncts.empty()) {
			// an alternative the pruner cannot judge may hold for any file
			return;
		}
		std::string text;
		for (auto &conjunct : conjuncts) {
			if (!atom.column.column) {
				atom.column = conjunct.column;
			} else if (atom.column.column != conjunct.column.column) {
				return;
			}
			text += (text.empty() ? "" : " AND ") + conjunct.text;
		}
		if (conjuncts.size() > 1) {
			text = "(" + text + ")";
		}
		atom.text += (atom.text.empty() ? "" : " OR ") + text;
		atom.alternatives.push_back(std::move(conjuncts));
	}
	if (!atom.column.column) {
		return;
	}
	atom.text = "(" + atom.text + ")";
	result.push_back(std::move(atom));
}

//! The conjuncts of a filter the pruner understands
void CollectFilterAtoms(const ScanData &data, const TableFunction::FilterPushdownInput &input, Expression expression,
                        std::vector<FilterAtom> &result) {
	auto type = expression.GetType();
	switch (type) {
	case ExpressionType::CONJUNCTION_AND:
		for (idx_t i = 0; i < expression.GetChildCount(); i++) {
			CollectFilterAtoms(data, input, expression.GetChild(i), result);
		}
		return;
	case ExpressionType::CONJUNCTION_OR:
		CollectDisjunction(data, input, expression, result);
		return;
	case ExpressionType::COMPARE_NOT_IN:
		CollectNotIn(data, input, expression, result);
		return;
	case ExpressionType::OPERATOR_NOT: {
		if (expression.GetChildCount() == 1 && expression.GetChild(0).GetType() == ExpressionType::COMPARE_IN) {
			CollectNotIn(data, input, expression.GetChild(0), result);
		}
		return;
	}
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
		auto left = expression.GetChild(0);
		auto right = expression.GetChild(1);
		if (left.GetType() == ExpressionType::VALUE_CONSTANT) {
			std::swap(left, right);
			type = FlipComparison(type);
		}
		FilterAtom atom {type, {}, {}, {}};
		if (right.GetType() != ExpressionType::VALUE_CONSTANT) {
			return;
		}
		if (ResolveVariantReference(data, input, left, atom)) {
			// the bounds of a scalar also bound the elements of an array, which sorts after every primitive
			if (type == ExpressionType::COMPARE_GREATERTHAN || type == ExpressionType::COMPARE_GREATERTHANOREQUALTO ||
			    type == ExpressionType::COMPARE_NOTEQUAL) {
				return;
			}
			atom.constants.push_back(right.GetConstantValue());
			atom.text += " " + std::string(ComparisonOperator(type)) + " " + atom.constants[0].ToSQLString() + ")";
			result.push_back(std::move(atom));
			return;
		}
		if (!ResolveFilterColumn(data, input, left, atom.column)) {
			return;
		}
		atom.constants.push_back(right.GetConstantValue());
		atom.text = atom.column.name + " " + ComparisonOperator(type) + " " + atom.constants[0].ToSQLString();
		result.push_back(std::move(atom));
		return;
	}
	case ExpressionType::COMPARE_DISTINCT_FROM:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM: {
		auto left = expression.GetChild(0);
		auto right = expression.GetChild(1);
		if (left.GetType() == ExpressionType::VALUE_CONSTANT) {
			std::swap(left, right);
		}
		FilterAtom atom {type, {}, {}, {}};
		if (right.GetType() != ExpressionType::VALUE_CONSTANT || !ResolveFilterColumn(data, input, left, atom.column)) {
			return;
		}
		auto constant = right.GetConstantValue();
		auto distinct = type == ExpressionType::COMPARE_DISTINCT_FROM;
		atom.text =
		    atom.column.name + (distinct ? " IS DISTINCT FROM " : " IS NOT DISTINCT FROM ") + constant.ToSQLString();
		if (constant.IsNull()) {
			// a NULL test: IS DISTINCT FROM NULL keeps the values, IS NOT DISTINCT FROM NULL the NULLs
			atom.type = distinct ? ExpressionType::OPERATOR_IS_NOT_NULL : ExpressionType::OPERATOR_IS_NULL;
		} else if (distinct) {
			// NULLs and every other value match it
			return;
		} else {
			atom.type = ExpressionType::COMPARE_EQUAL;
			atom.constants.push_back(std::move(constant));
		}
		result.push_back(std::move(atom));
		return;
	}
	case ExpressionType::COMPARE_BETWEEN: {
		FilterColumn column;
		auto lower = expression.GetChild(1);
		auto upper = expression.GetChild(2);
		if (lower.GetType() != ExpressionType::VALUE_CONSTANT || upper.GetType() != ExpressionType::VALUE_CONSTANT ||
		    !ResolveFilterColumn(data, input, expression.GetChild(0), column)) {
			return;
		}
		for (auto bound : {ExpressionType::COMPARE_GREATERTHANOREQUALTO, ExpressionType::COMPARE_LESSTHANOREQUALTO}) {
			auto constant = bound == ExpressionType::COMPARE_LESSTHANOREQUALTO ? upper.GetConstantValue()
			                                                                   : lower.GetConstantValue();
			auto text = column.name + " " + ComparisonOperator(bound) + " " + constant.ToSQLString();
			FilterAtom atom {bound, column, {}, std::move(text)};
			atom.constants.push_back(std::move(constant));
			result.push_back(std::move(atom));
		}
		return;
	}
	case ExpressionType::COMPARE_IN: {
		FilterAtom atom {type, {}, {}, {}};
		if (!ResolveFilterColumn(data, input, expression.GetChild(0), atom.column)) {
			return;
		}
		std::string candidates;
		for (idx_t i = 1; i < expression.GetChildCount(); i++) {
			auto candidate = expression.GetChild(i);
			if (candidate.GetType() != ExpressionType::VALUE_CONSTANT) {
				return;
			}
			atom.constants.push_back(candidate.GetConstantValue());
			candidates += (candidates.empty() ? "" : ", ") + atom.constants.back().ToSQLString();
		}
		atom.text = atom.column.name + " IN (" + candidates + ")";
		result.push_back(std::move(atom));
		return;
	}
	case ExpressionType::OPERATOR_IS_NULL:
	case ExpressionType::OPERATOR_IS_NOT_NULL: {
		FilterAtom atom {type, {}, {}, {}};
		// only a column or struct field itself, not an expression of it, as in the original
		if (!ResolveFilterColumn(data, input, expression.GetChild(0), atom.column)) {
			return;
		}
		atom.text = atom.column.name + (type == ExpressionType::OPERATOR_IS_NULL ? " IS NULL" : " IS NOT NULL");
		result.push_back(std::move(atom));
		return;
	}
	case ExpressionType::BOUND_FUNCTION: {
		FilterAtom atom {type, {}, {}, {}};
		if (!SingleGeometryColumn(data, input, expression, atom.column, atom.geometry_type) || !atom.column.column) {
			return;
		}
		atom.text = FilterText(expression, atom.column.name);
		atom.geometry = std::make_shared<Expression>(std::move(expression));
		result.push_back(std::move(atom));
		return;
	}
	default:
		return;
	}
}

//! Whether a data file may hold NULL and non-NULL values of a field, from the
//! counts of its manifest entry. A field is NULL wherever a struct it is in is NULL.
void FieldNullCounts(const IcebergDataFile &file, const FilterColumn &column, bool &has_null, bool &has_not_null) {
	auto counts = [&](int32_t id, bool &may_be_null, bool &may_be_valid) {
		auto value_count = file.value_counts.find(id);
		auto null_count = file.null_value_counts.find(id);
		auto known_values = value_count != file.value_counts.end();
		if (null_count != file.null_value_counts.end()) {
			may_be_null = null_count->second > 0;
			may_be_valid = known_values ? value_count->second - null_count->second > 0 : true;
		} else {
			may_be_null = true;
			may_be_valid = known_values ? value_count->second > 0 : true;
		}
	};
	counts(column.column->id, has_null, has_not_null);
	for (auto parent : column.parents) {
		bool parent_null, parent_valid;
		counts(parent->id, parent_null, parent_valid);
		has_null |= parent_null;
		has_not_null &= parent_valid;
	}
}

//! A partition value as the original logs it after applying the transform
std::string TransformedPartitionValue(const std::string &transform, const std::string &value) {
	if (transform != "month" && transform != "year" && transform != "hour") {
		return value;
	}
	int64_t number;
	try {
		number = std::stoll(value);
	} catch (std::exception &) {
		return value;
	}
	auto floor_div = [](int64_t a, int64_t b) {
		return a / b - ((a % b != 0) && ((a < 0) != (b < 0)) ? 1 : 0);
	};
	char buffer[64];
	if (transform == "year") {
		return std::to_string(1970 + number);
	}
	if (transform == "month") {
		auto year = 1970 + floor_div(number, 12);
		auto month = number - floor_div(number, 12) * 12 + 1;
		snprintf(buffer, sizeof(buffer), "%04lld-%02lld", static_cast<long long>(year), static_cast<long long>(month));
		return buffer;
	}
	// the civil date of a day count, after Howard Hinnant's days_from_civil inverse
	auto days = floor_div(number, 24);
	auto hour = number - days * 24;
	auto z = days + 719468;
	auto era = floor_div(z, 146097);
	auto doe = z - era * 146097;
	auto yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
	auto doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	auto mp = (5 * doy + 2) / 153;
	auto day = doy - (153 * mp + 2) / 5 + 1;
	auto month = mp < 10 ? mp + 3 : mp - 9;
	auto year = yoe + era * 400 + (month <= 2 ? 1 : 0);
	snprintf(buffer, sizeof(buffer), "%04lld-%02lld-%02lld %02lld:00:00", static_cast<long long>(year),
	         static_cast<long long>(month), static_cast<long long>(day), static_cast<long long>(hour));
	return buffer;
}

std::string BytesLiteral(const std::string &bytes) {
	static constexpr const char *DIGITS = "0123456789ABCDEF";
	std::string result = "'";
	for (auto c : bytes) {
		auto byte = static_cast<uint8_t>(c);
		result += "\\x";
		result += DIGITS[byte >> 4];
		result += DIGITS[byte & 15];
	}
	return result + "'::BLOB";
}

//! A bounds object of a VARIANT, flat by JSON path ($['a']['b']), nested by its path segments
struct VariantBoundNode {
	std::optional<std::string> leaf_sql;
	std::string leaf_text;
	std::vector<std::pair<std::string, std::unique_ptr<VariantBoundNode>>> children;

	VariantBoundNode &Child(const std::string &key) {
		for (auto &entry : children) {
			if (entry.first == key) {
				return *entry.second;
			}
		}
		children.emplace_back(key, std::make_unique<VariantBoundNode>());
		return *children.back().second;
	}

	std::string SQL() const {
		if (leaf_sql || children.empty()) {
			return leaf_sql ? *leaf_sql : std::string("NULL");
		}
		std::string result;
		for (auto &entry : children) {
			result += (result.empty() ? "" : ", ") + SQLString(entry.first) + ": " + entry.second->SQL();
		}
		return "{" + result + "}";
	}

	std::string Text() const {
		if (leaf_sql || children.empty()) {
			return leaf_sql ? leaf_text : std::string("NULL");
		}
		std::string result;
		for (auto &entry : children) {
			std::string key;
			for (auto c : entry.first) {
				key += c == '\'' ? std::string("\\'") : std::string(1, c);
			}
			result += (result.empty() ? "" : ", ") + std::string("'") + key + "': " + entry.second->Text();
		}
		return "{" + result + "}";
	}
};

std::vector<std::string> JsonPathSegments(const std::string &path) {
	std::vector<std::string> segments;
	size_t pos = 0;
	while ((pos = path.find("['", pos)) != std::string::npos) {
		pos += 2;
		auto end = path.find("']", pos);
		if (end == std::string::npos) {
			break;
		}
		segments.push_back(path.substr(pos, end - pos));
		pos = end + 2;
	}
	return segments;
}

//! The nested VARIANT SQL literal and the text of a decoded bounds object, as the original rekeys it
std::optional<std::pair<std::string, std::shared_ptr<VariantBoundNode>>> NestVariantBounds(const Value &decoded) {
	if (decoded.IsNull()) {
		return std::nullopt;
	}
	auto object = decoded.VariantToValue();
	auto type = object.GetLogicalType();
	if (object.IsNull() || type.GetTypeId() != LogicalTypeId::STRUCT) {
		return std::nullopt;
	}
	auto root_pointer = std::make_shared<VariantBoundNode>();
	auto &root = *root_pointer;
	for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
		auto leaf = object.GetChild(i);
		auto leaf_type = leaf.GetLogicalType();
		auto node = &root;
		for (auto &segment : JsonPathSegments(type.GetStructChildName(i))) {
			node = &node->Child(segment);
		}
		auto id = leaf_type.GetTypeId();
		if (id == LogicalTypeId::VARIANT || id == LogicalTypeId::STRUCT || id == LogicalTypeId::LIST) {
			return std::nullopt;
		}
		node->leaf_sql =
		    leaf.IsNull() ? std::string("NULL") : "CAST(" + leaf.ToSQLString() + " AS " + leaf_type.ToText() + ")";
		node->leaf_text = leaf.IsNull() ? std::string("NULL") : leaf.ToText();
	}
	if (root.children.empty()) {
		return std::nullopt;
	}
	return std::make_pair("(" + root.SQL() + ")::VARIANT", root_pointer);
}

//! One reason a data file may be ruled out: SQL false when no row of the file can match, or no SQL when it is known
struct FileCheck {
	idx_t file;
	std::string sql;
	std::string message;
};

struct DataFilePruner {
	Context &context;
	const ScanData &data;
	const std::vector<FilterAtom> &atoms;
	std::optional<std::set<int32_t>> mapped_ids;
	//! The bounds objects of VARIANT columns by their bytes: as a nested VARIANT SQL literal and as text
	std::map<std::string, std::optional<std::pair<std::string, std::shared_ptr<VariantBoundNode>>>> variant_bounds;

	//! The text of the bounds of the field a comparison extracts, as the original logs them
	static std::string VariantBoundsText(const VariantBoundNode &root, const FilterAtom &atom) {
		auto node = &root;
		for (auto &step : atom.variant_path) {
			auto key = step.ToText();
			const VariantBoundNode *child = nullptr;
			for (auto &entry : node->children) {
				if (entry.first == key) {
					child = entry.second.get();
				}
			}
			if (!child) {
				return "N/A";
			}
			node = child;
		}
		return node->Text();
	}

	//! Whether the bounds of a VARIANT rule out a comparison of the key of the field it extracts, as the original:
	//! only bounds of a scalar of the type rank of the constant say anything about it
	std::optional<std::string> VariantCheck(const FilterAtom &atom, const IcebergDataFile &file,
	                                        std::string &lower_text, std::string &upper_text) const {
		auto id = atom.column.column->id;
		auto lower = file.lower_bounds.find(id);
		auto upper = file.upper_bounds.find(id);
		if (lower == file.lower_bounds.end() || upper == file.upper_bounds.end() || atom.constants.empty() ||
		    atom.constants[0].IsNull() || atom.constants[0].GetLogicalType().GetTypeId() != LogicalTypeId::BLOB) {
			return std::nullopt;
		}
		auto low = variant_bounds.find(lower->second);
		auto high = variant_bounds.find(upper->second);
		if (low == variant_bounds.end() || high == variant_bounds.end() || !low->second || !high->second) {
			return std::nullopt;
		}
		auto key = atom.constants[0].Get<blob_t>();
		std::string constant(key.data(), key.size());
		if (constant.empty()) {
			return std::nullopt;
		}
		lower_text = VariantBoundsText(*low->second->second, atom);
		upper_text = VariantBoundsText(*high->second->second, atom);
		auto extract = [&](const std::string &bounds) {
			auto result = "(" + bounds + ")";
			for (auto &step : atom.variant_path) {
				result = "variant_extract(" + result + ", " + step.ToSQLString() + ")";
			}
			return result;
		};
		auto rank = static_cast<uint8_t>(constant[0]);
		auto same_rank = [&](const std::string &comparator) {
			auto result = comparator + " >= " + BytesLiteral(std::string(1, static_cast<char>(rank)));
			if (rank < 0xFF) {
				result += " AND " + comparator + " < " + BytesLiteral(std::string(1, static_cast<char>(rank + 1)));
			}
			return result;
		};
		auto scalar = [&](const std::string &value) {
			return "(" + value + " IS NOT NULL AND variant_typeof(" + value +
			       ") <> 'VARIANT_NULL' AND NOT starts_with(" + "variant_typeof(" + value +
			       "), 'OBJECT') AND NOT starts_with(variant_typeof(" + value + "), 'ARRAY'))";
		};
		auto low_value = extract(low->second->first);
		auto high_value = extract(high->second->first);
		auto low_key = "variant_comparator(" + low_value + ")";
		auto high_key = "variant_comparator(" + high_value + ")";
		auto known = scalar(low_value) + " AND " + scalar(high_value) + " AND " + same_rank(low_key) + " AND " +
		             same_rank(high_key);
		return "(NOT (" + known + ") OR " + CompareBounds(atom.type, true, low_key, high_key, BytesLiteral(constant)) +
		       ")";
	}

	//! SQL comparing `low` and `high`, the bounds of the values of a file, to
	//! `value`; transforms other than identity lose order within a partition value, so their comparisons include it
	static std::string CompareBounds(ExpressionType type, bool identity, const std::string &low,
	                                 const std::string &high, const std::string &value) {
		switch (type) {
		case ExpressionType::COMPARE_EQUAL:
			return "(" + low + " <= " + value + " AND " + value + " <= " + high + ")";
		case ExpressionType::COMPARE_LESSTHAN:
			return low + (identity ? " < " : " <= ") + value;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			return low + " <= " + value;
		case ExpressionType::COMPARE_GREATERTHAN:
			return high + (identity ? " > " : " >= ") + value;
		default:
			return high + " >= " + value;
		}
	}

	static std::optional<bool> HasNaN(const IcebergDataFile &file, int32_t id) {
		auto nan_count = file.nan_value_counts.find(id);
		if (nan_count == file.nan_value_counts.end()) {
			return std::nullopt;
		}
		return nan_count->second != 0;
	}

	//! Whether an OR rules a file out, from what `check` says of each conjunct of its alternatives
	template <class CHECK>
	static std::optional<std::string> DisjunctionCheck(const FilterAtom &atom, CHECK &&check) {
		std::string result;
		for (auto &alternative : atom.alternatives) {
			std::string conjunction;
			bool known = false;
			bool ruled_out = false;
			for (auto &conjunct : alternative) {
				auto sql = check(conjunct);
				if (!sql) {
					continue;
				}
				known = true;
				if (*sql == "false") {
					ruled_out = true;
					break;
				}
				conjunction += (conjunction.empty() ? "" : " AND ") + std::string("coalesce(") + *sql + ", true)";
			}
			if (!known) {
				return std::nullopt;
			}
			if (!ruled_out) {
				result += (result.empty() ? "" : " OR ") + std::string("(") + conjunction + ")";
			}
		}
		return result.empty() ? std::string("false") : "(" + result + ")";
	}

	//! Whether the partition value of the file rules it out for `atom`: false
	//! when it does, SQL when a query decides it, nullopt when it does not
	std::optional<std::string> PartitionCheck(const FilterAtom &atom, const IcebergPartitionField &field,
	                                          const std::optional<std::string> &value,
	                                          const IcebergDataFile &file) const {
		if (atom.type == ExpressionType::CONJUNCTION_OR) {
			return DisjunctionCheck(
			    atom, [&](const FilterAtom &conjunct) { return PartitionCheck(conjunct, field, value, file); });
		}
		if (atom.geometry || atom.variant) {
			return std::nullopt;
		}
		auto &transform = field.transform;
		if (atom.type == ExpressionType::OPERATOR_IS_NULL) {
			// every transform but void maps NULL to NULL, and only NULL to NULL
			return value ? std::optional<std::string>("false") : std::nullopt;
		}
		if (atom.type == ExpressionType::OPERATOR_IS_NOT_NULL) {
			return value ? std::nullopt : std::optional<std::string>("false");
		}
		if (!value) {
			// no comparison keeps a NULL
			return std::string("false");
		}
		auto identity = transform == "identity";
		auto &column = *atom.column.column;
		auto partition = "TRY_CAST(" + SQLString(*value) + " AS " + PartitionResultType(field, data.schema) + ")";
		if (atom.type == ExpressionType::COMPARE_NOTEQUAL || atom.type == ExpressionType::COMPARE_NOT_IN) {
			// every row of an identity partition holds its value, which may be an excluded one
			if (!identity) {
				return std::nullopt;
			}
			std::string excluded;
			for (auto &constant : atom.constants) {
				if (constant.IsNull()) {
					// no row is unequal to NULL
					return std::string("false");
				}
				excluded += (excluded.empty() ? "" : " OR ") + partition + " = CAST(" + constant.ToSQLString() +
				            " AS " + DuckDBTypeSQLWithoutCrs(column) + ")";
			}
			return "NOT (" + excluded + ")";
		}
		auto monotonic = identity || transform == "year" || transform == "month" || transform == "day" ||
		                 transform == "hour" || StartsWith(transform, "truncate");
		auto bucket = StartsWith(transform, "bucket");
		auto equality = atom.type == ExpressionType::COMPARE_EQUAL || atom.type == ExpressionType::COMPARE_IN;
		if (!monotonic && !(bucket && equality)) {
			return std::nullopt;
		}
		auto source_bounds =
		    TruncateSourceBoundsSQL(field, PartitionResultIcebergType(field, data.schema), *value, *value);
		if (source_bounds) {
			// as the original, compare the source values the key represents with the constants themselves
			if (source_bounds->first.empty()) {
				return std::nullopt;
			}
			std::string result;
			for (auto &constant : atom.constants) {
				if (constant.IsNull()) {
					continue;
				}
				auto type = atom.type == ExpressionType::COMPARE_IN ? ExpressionType::COMPARE_EQUAL : atom.type;
				auto source = "CAST(" + constant.ToSQLString() + " AS " + DuckDBTypeSQLWithoutCrs(column) + ")";
				result += (result.empty() ? "" : " OR ") +
				          SourceBoundsCheck(type, source_bounds->first, source_bounds->second, source);
			}
			return result.empty() ? std::string("false") : "(" + result + ")";
		}
		auto has_nan = HasNaN(file, field.source_id);
		auto legacy = LegacyTimeProjection(field, data.schema);
		std::string result;
		for (auto &constant : atom.constants) {
			if (constant.IsNull()) {
				continue;
			}
			auto type = atom.type == ExpressionType::COMPARE_IN ? ExpressionType::COMPARE_EQUAL : atom.type;
			if (NaNMayMatch(constant, type, has_nan)) {
				return std::nullopt;
			}
			auto transformed = "(" +
			                   PartitionTransformExpression(field, data.schema,
			                                                "CAST(" + constant.ToSQLString() + " AS " +
			                                                    DuckDBTypeSQLWithoutCrs(column) + ")") +
			                   ")";
			auto check = CompareBounds(type, identity, partition, partition, transformed);
			if (legacy && type == ExpressionType::COMPARE_EQUAL) {
				auto next = NextPeriodIfNegative(field, transformed);
				check = "(" + check + " OR " + CompareBounds(type, identity, partition, partition, next) + ")";
			} else if (legacy && (type == ExpressionType::COMPARE_LESSTHAN ||
			                      type == ExpressionType::COMPARE_LESSTHANOREQUALTO)) {
				check = CompareBounds(type, identity, partition, partition, NextPeriodIfNegative(field, transformed));
			}
			result += (result.empty() ? "" : " OR ") + check;
		}
		return result.empty() ? std::string("false") : "(" + result + ")";
	}

	//! Whether the bounding box and counts of the file rule out a GEOMETRY function: the bounds hold the x, y and
	//! optionally z and m of the corners as little-endian doubles
	std::optional<std::string> GeometryCheck(const FilterAtom &atom, const IcebergDataFile &file) const {
		bool has_null, has_not_null;
		FieldNullCounts(file, atom.column, has_null, has_not_null);
		auto &factory = context.GetFactory();
		try {
			auto stats = Stats::Create(factory, *atom.geometry_type);
			auto id = atom.column.column->id;
			auto lower = file.lower_bounds.find(id);
			auto upper = file.upper_bounds.find(id);
			if (lower != file.lower_bounds.end() && upper != file.upper_bounds.end()) {
				auto dimensions = std::min(lower->second.size(), upper->second.size()) / sizeof(double);
				static const char *const AXES[] = {"x", "y", "z", "m"};
				std::vector<std::pair<std::string, Value>> extent;
				for (idx_t axis = 0; dimensions >= 2 && axis < std::min<idx_t>(dimensions, 4); axis++) {
					double low, high;
					std::memcpy(&low, lower->second.data() + axis * sizeof(double), sizeof(double));
					std::memcpy(&high, upper->second.data() + axis * sizeof(double), sizeof(double));
					// the NaN z of an XYM box is no bound
					if (std::isnan(low) || std::isnan(high)) {
						low = -std::numeric_limits<double>::infinity();
						high = std::numeric_limits<double>::infinity();
					}
					extent.emplace_back(std::string(AXES[axis]) + "_min", Value::Create(factory, low));
					extent.emplace_back(std::string(AXES[axis]) + "_max", Value::Create(factory, high));
				}
				if (!extent.empty()) {
					std::vector<std::pair<std::string, Value>> fields;
					fields.emplace_back("extent", Value::CreateStruct(factory, extent));
					stats.SetValue(Value::CreateStruct(factory, fields));
				}
			}
			stats.SetCanHaveNull(has_null);
			stats.SetCanHaveValid(has_not_null);
			if (atom.geometry->CheckStatistics(context, stats) == FilterPropagateResult::ALWAYS_FALSE) {
				return std::string("false");
			}
		} catch (std::exception &) {
			// a filter the statistics cannot decide keeps the file
		}
		return std::nullopt;
	}

	//! Whether the metrics of the file rule it out for `atom`, as PartitionCheck
	std::optional<std::string> BoundsCheck(const FilterAtom &atom, const IcebergDataFile &file, std::string &lower_text,
	                                       std::string &upper_text) const {
		if (atom.type == ExpressionType::CONJUNCTION_OR) {
			return DisjunctionCheck(
			    atom, [&](const FilterAtom &conjunct) { return BoundsCheck(conjunct, file, lower_text, upper_text); });
		}
		auto &column = *atom.column.column;
		auto &type = column.type;
		if (mapped_ids && !mapped_ids->count(column.id)) {
			return std::nullopt;
		}
		if (atom.variant) {
			return VariantCheck(atom, file, lower_text, upper_text);
		}
		if (atom.geometry) {
			return GeometryCheck(atom, file);
		}
		// as the original, a VARIANT without both bounds is kept whatever its counts
		if (type == "variant" && (!file.lower_bounds.count(column.id) || !file.upper_bounds.count(column.id))) {
			return std::nullopt;
		}
		bool has_null, has_not_null;
		FieldNullCounts(file, atom.column, has_null, has_not_null);
		if (atom.type == ExpressionType::OPERATOR_IS_NULL) {
			// the null count of a VARIANT leaves out its variant nulls, which read as NULL
			return has_null || type == "variant" ? std::nullopt : std::optional<std::string>("false");
		}
		if (atom.type == ExpressionType::OPERATOR_IS_NOT_NULL) {
			return has_not_null ? std::nullopt : std::optional<std::string>("false");
		}
		// GEOMETRY and VARIANT bounds are not single values
		if (!column.children.empty() || type == "struct" || type == "list" || type == "map" || type == "variant" ||
		    StartsWith(type, "geometry") || StartsWith(type, "geography") || type.empty()) {
			return std::nullopt;
		}
		if (!has_not_null) {
			// every value is NULL, which no comparison keeps
			return std::string("false");
		}
		auto lower = file.lower_bounds.find(column.id);
		auto upper = file.upper_bounds.find(column.id);
		auto floating = type == "float" || type == "double";
		if (lower == file.lower_bounds.end() || upper == file.upper_bounds.end() ||
		    (floating && (IsNaNBound(lower->second) || IsNaNBound(upper->second)))) {
			return std::nullopt;
		}
		auto &factory = context.GetFactory();
		auto lower_bytes = lower->second;
		auto upper_bytes = upper->second;
		if (type == "uuid" && !UsableUUIDBounds(lower_bytes, upper_bytes)) {
			return std::nullopt;
		}
		auto low = DecodeIcebergPruningBound(factory, column, lower_bytes, false);
		auto high = DecodeIcebergPruningBound(factory, column, upper_bytes, true);
		if (!low || !high) {
			return std::nullopt;
		}
		lower_text = *low;
		upper_text = *high;
		auto has_nan = floating ? HasNaN(file, column.id) : std::optional<bool>(false);
		auto sql_type = DuckDBTypeSQLWithoutCrs(column);
		auto low_sql = "TRY_CAST(" + SQLString(*low) + " AS " + sql_type + ")";
		auto high_sql = "TRY_CAST(" + SQLString(*high) + " AS " + sql_type + ")";
		if (atom.type == ExpressionType::COMPARE_NOTEQUAL || atom.type == ExpressionType::COMPARE_NOT_IN) {
			// equal bounds without NULLs or NaNs mean that every row holds that value
			if (has_null || !has_nan || *has_nan) {
				return std::nullopt;
			}
			std::string excluded;
			for (auto &constant : atom.constants) {
				if (constant.IsNull()) {
					return std::string("false");
				}
				auto value = "CAST(" + constant.ToSQLString() + " AS " + sql_type + ")";
				excluded += (excluded.empty() ? "" : " OR ") + std::string("(") + low_sql + " = " + value + " AND " +
				            high_sql + " = " + value + ")";
			}
			return "NOT (" + excluded + ")";
		}
		std::string result;
		for (auto &constant : atom.constants) {
			if (constant.IsNull()) {
				continue;
			}
			auto compare = atom.type == ExpressionType::COMPARE_IN ? ExpressionType::COMPARE_EQUAL : atom.type;
			if (NaNMayMatch(constant, compare, has_nan)) {
				return std::nullopt;
			}
			auto value = "CAST(" + constant.ToSQLString() + " AS " + sql_type + ")";
			result += (result.empty() ? "" : " OR ") + CompareBounds(compare, true, low_sql, high_sql, value);
		}
		return result.empty() ? std::string("false") : "(" + result + ")";
	}

	//! The checks of a file, in the order the original applies them: partition
	//! values first, then the metrics. Stops at a check that rules the file out without a query.
	void AddChecks(idx_t index, const IcebergScanFile &scan_file, std::vector<FileCheck> &result) const {
		auto &file = *scan_file.data_file;
		auto spec = data.specs.find(scan_file.spec_id);
		if (spec != data.specs.end()) {
			for (auto &field : spec->second.fields) {
				if (field.transform == "void") {
					continue;
				}
				auto value = std::find_if(file.partition.begin(), file.partition.end(),
				                          [&](const std::pair<std::string, std::optional<std::string>> &entry) {
					                          return entry.first == field.name;
				                          });
				if (value == file.partition.end()) {
					continue;
				}
				for (auto &atom : atoms) {
					if (atom.column.column->id != field.source_id || atom.geometry) {
						continue;
					}
					auto check = PartitionCheck(atom, field, value->second, file);
					if (!check) {
						continue;
					}
					auto raw = value->second ? *value->second : std::string("NULL");
					auto transformed = value->second ? TransformedPartitionValue(field.transform, raw) : raw;
					auto message = "Iceberg Filter Pushdown, skipped 'data_file': '" + file.file_path +
					               "', partition column '" + atom.column.column->name + "' has raw value " + raw +
					               " with transform '" + field.transform + "'. '" + field.transform + "(" + raw +
					               ")=" + transformed + "' does not match filter: " + atom.text;
					result.push_back(FileCheck {index, *check == "false" ? std::string() : *check, message});
					if (*check == "false") {
						return;
					}
				}
			}
		}
		for (auto &atom : atoms) {
			std::string lower = "N/A";
			std::string upper = "N/A";
			auto check = BoundsCheck(atom, file, lower, upper);
			if (!check) {
				continue;
			}
			auto message = "Iceberg Filter Pushdown, skipped 'data_file': '" + file.file_path + "', column '" +
			               (atom.variant ? atom.variant_name : atom.column.name) + "' with bounds [" + lower + ", " +
			               upper + "] did not match filter: " + atom.text;
			result.push_back(FileCheck {index, *check == "false" ? std::string() : *check, message});
			if (*check == "false") {
				return;
			}
		}
	}
};

//! The files of `files` the filters rule out by their metadata; `log` logs each
std::set<idx_t> RuledOutFiles(TableFunction::FilterPushdownInput &input, const ScanData &data,
                              const std::vector<IcebergScanFile> &files, bool log) {
	std::vector<FilterAtom> atoms;
	for (idx_t f = 0; f < input.GetFilterCount(); f++) {
		CollectFilterAtoms(data, input, input.GetFilter(f), atoms);
	}
	if (atoms.empty() || files.empty()) {
		return {};
	}
	auto &context = input.GetContext();
	DataFilePruner pruner {context, data, atoms, std::nullopt};
	if (data.name_mapping) {
		pruner.mapped_ids.emplace();
		for (auto &entry : data.mapped_field_ids) {
			pruner.mapped_ids->insert(entry.second);
		}
	}
	// decode the bounds of the VARIANT columns that comparisons use, batched as the checks
	std::set<int32_t> variant_ids;
	for (auto &atom : atoms) {
		if (atom.variant) {
			variant_ids.insert(atom.column.column->id);
		}
	}
	if (!variant_ids.empty()) {
		std::vector<std::string> blobs;
		for (auto &file : files) {
			if (!file.data_file) {
				continue;
			}
			for (auto id : variant_ids) {
				for (auto bounds : {&file.data_file->lower_bounds, &file.data_file->upper_bounds}) {
					auto bound = bounds->find(id);
					if (bound != bounds->end() && pruner.variant_bounds.emplace(bound->second, std::nullopt).second) {
						blobs.push_back(bound->second);
					}
				}
			}
		}
		static constexpr idx_t BOUNDS_PER_QUERY = 500;
		for (idx_t start = 0; start < blobs.size(); start += BOUNDS_PER_QUERY) {
			auto end = std::min<idx_t>(blobs.size(), start + BOUNDS_PER_QUERY);
			std::string select;
			for (idx_t i = start; i < end; i++) {
				select += (select.empty() ? "" : ", ") + std::string("TRY(variant_bytes_to_variant(") +
				          BytesLiteral(blobs[i]) + "))";
			}
			try {
				auto rows = QueryInTransaction(context, "SELECT " + select);
				for (idx_t i = start; !rows.empty() && i < end && i - start < rows[0].size(); i++) {
					try {
						pruner.variant_bounds[blobs[i]] = NestVariantBounds(rows[0][i - start]);
					} catch (std::exception &) {
						// bounds that do not decode say nothing about the file
					}
				}
			} catch (std::exception &) {
				// bounds that do not decode say nothing about the files
			}
		}
	}
	std::vector<FileCheck> checks;
	for (idx_t i = 0; i < files.size(); i++) {
		if (files[i].data_file) {
			pruner.AddChecks(i, files[i], checks);
		}
	}
	// whether each check rules its file out
	std::vector<bool> rules_out(checks.size(), false);
	static constexpr idx_t CHECKS_PER_QUERY = 500;
	std::vector<idx_t> pending;
	auto evaluate = [&]() {
		if (pending.empty()) {
			return;
		}
		std::string select;
		for (auto index : pending) {
			select += (select.empty() ? "" : ", ") + std::string("coalesce(") + checks[index].sql + ", true)";
		}
		try {
			auto rows = QueryInTransaction(context, "SELECT " + select);
			for (idx_t i = 0; !rows.empty() && i < pending.size() && i < rows[0].size(); i++) {
				auto &match = rows[0][i];
				rules_out[pending[i]] = !match.IsNull() && !match.Get<bool>();
			}
		} catch (std::exception &) {
			// a check the table's types do not support keeps its files; the reader applies the filter to the rows
		}
		pending.clear();
	};
	for (idx_t i = 0; i < checks.size(); i++) {
		if (checks[i].sql.empty()) {
			rules_out[i] = true;
			continue;
		}
		pending.push_back(i);
		if (pending.size() == CHECKS_PER_QUERY) {
			evaluate();
		}
	}
	evaluate();
	std::set<idx_t> skipped;
	for (idx_t i = 0; i < checks.size(); i++) {
		if (rules_out[i] && skipped.insert(checks[i].file).second && log) {
			context.Log(LogLevel::LOG_INFO, checks[i].message, "Iceberg");
		}
	}
	return skipped;
}

void PruneDataFiles(TableFunction::FilterPushdownInput &input, ScanData &data) {
	auto skipped = RuledOutFiles(input, data, data.files, true);
	if (skipped.empty()) {
		return;
	}
	std::vector<IcebergScanFile> kept;
	for (idx_t i = 0; i < data.files.size(); i++) {
		if (!skipped.count(i)) {
			kept.push_back(std::move(data.files[i]));
		}
	}
	data.files = std::move(kept);
}

void PruneManifests(TableFunction::FilterPushdownInput &input, ScanData &data) {
	if ((data.files.empty() && data.unread_manifests.empty()) || data.manifests.empty()) {
		return;
	}
	auto &context = input.GetContext();
	ManifestPruner pruner {context, data, input};
	// a manifest whose files are all ruled out already, also by an earlier call, is not checked again
	std::set<idx_t> listed = data.unread_manifests;
	for (auto &file : data.files) {
		listed.insert(file.manifest_index);
	}
	std::vector<idx_t> candidates;
	std::string select;
	for (idx_t m = 0; m < data.manifests.size(); m++) {
		if (!listed.count(m)) {
			continue;
		}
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
	for (auto m : skipped) {
		data.unread_manifests.erase(m);
		data.skipped_manifests.insert(m);
	}
	std::vector<IcebergScanFile> kept;
	for (auto &file : data.files) {
		if (!skipped.count(file.manifest_index)) {
			kept.push_back(std::move(file));
		}
	}
	data.files = std::move(kept);
}

//! Rules out the unread manifests a V4 root references, and the delete manifests whose deletes are deferred, by the
//! content statistics the root records for them
void PruneRootReferences(TableFunction::FilterPushdownInput &input, ScanData &data) {
	std::vector<IcebergScanFile> references;
	std::vector<std::pair<bool, idx_t>> owners;
	auto add = [&](const IcebergManifest &manifest, bool deletes, idx_t index) {
		if (!manifest.root_reference || !manifest.root_reference->stats ||
		    manifest.root_reference->kind == IcebergRootReference::Kind::DIRECT) {
			return;
		}
		IcebergScanFile reference;
		reference.path = manifest.manifest_path;
		reference.spec_id = NO_SPEC_ID;
		reference.data_file = manifest.root_reference->stats;
		references.push_back(std::move(reference));
		owners.emplace_back(deletes, index);
	};
	for (auto m : data.unread_manifests) {
		add(data.manifests[m], false, m);
	}
	if (data.deferred) {
		for (idx_t m = 0; m < data.deferred->manifests.size(); m++) {
			if (!data.deferred->loaded[m]) {
				add(data.deferred->manifests[m], true, m);
			}
		}
	}
	auto ruled_out = RuledOutFiles(input, data, references, false);
	std::set<idx_t> deletes;
	for (auto r : ruled_out) {
		if (owners[r].first) {
			deletes.insert(owners[r].second);
			continue;
		}
		data.unread_manifests.erase(owners[r].second);
		data.skipped_manifests.insert(owners[r].second);
	}
	if (deletes.empty()) {
		return;
	}
	auto &deferred = *data.deferred;
	std::lock_guard<std::mutex> guard(deferred.lock);
	idx_t kept = 0;
	for (idx_t m = 0; m < deferred.manifests.size(); m++) {
		if (deletes.count(m)) {
			continue;
		}
		deferred.manifests[kept] = std::move(deferred.manifests[m]);
		deferred.loaded[kept] = std::move(deferred.loaded[m]);
		deferred.indexes[kept] = std::move(deferred.indexes[m]);
		kept++;
	}
	deferred.manifests.resize(kept);
	deferred.loaded.resize(kept);
	deferred.indexes.resize(kept);
}

//! As the original estimates a scan once its filters pruned it: the live rows of the data manifests pruning kept, by
//! their counts, and of the root's own data files that it kept, less the rows of the delete manifests. Only for a scan
//! that read no manifest at bind; nullopt where the original gives no estimate.
std::optional<idx_t> PrunedCardinality(const ScanData &data) {
	if (!data.source || data.source->table.metadata.format_version == 1) {
		return std::nullopt;
	}
	const uint64_t maximum = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
	uint64_t total = 0;
	auto add = [&](std::optional<int64_t> rows) {
		if (!rows || *rows < 0 || static_cast<uint64_t>(*rows) > maximum - total) {
			return false;
		}
		total += static_cast<uint64_t>(*rows);
		return true;
	};
	auto is_direct = [&](idx_t m) {
		auto &reference = data.manifests[m].root_reference;
		return reference && reference->kind == IcebergRootReference::Kind::DIRECT;
	};
	for (idx_t m = 0; m < data.manifests.size(); m++) {
		if (data.skipped_manifests.count(m) || is_direct(m)) {
			continue;
		}
		if (!add(data.manifests[m].added_rows_count) || !add(data.manifests[m].existing_rows_count)) {
			return std::nullopt;
		}
	}
	for (auto &file : data.files) {
		if (!is_direct(file.manifest_index)) {
			continue;
		}
		auto rows = std::max<int64_t>(file.data_file->record_count, 0);
		if (file.deletion_vector) {
			rows -= std::min(rows, std::max<int64_t>(file.deletion_vector->record_count, 0));
		}
		if (!add(rows)) {
			return std::nullopt;
		}
	}
	auto cardinality = static_cast<idx_t>(total);
	if (data.deferred) {
		std::lock_guard<std::mutex> guard(data.deferred->lock);
		for (auto &manifest : data.deferred->manifests) {
			for (auto rows : {manifest.added_rows_count, manifest.existing_rows_count}) {
				if (!rows) {
					return std::nullopt;
				}
				// deletes can overlap, so the estimate stops at zero
				cardinality -= std::min(cardinality, static_cast<idx_t>(std::max<int64_t>(*rows, 0)));
			}
		}
	}
	return cardinality;
}

void ScanFilterPushdown(TableFunction::FilterPushdownInput &input) {
	auto &data = input.GetBindData<ScanData>();
	data.filter_count = input.GetFilterCount();
	auto disabled = input.GetContext().GetConfig().TryGetOption("iceberg_test_disable_file_pruning");
	if (disabled && !disabled->value.IsNull() && disabled->value.Get<bool>()) {
		return;
	}
	if (data.deferred) {
		data.deferred->filter_count = input.GetFilterCount();
	}
	PruneManifests(input, data);
	PruneRootReferences(input, data);
	LoadDataManifests(input.GetContext(), data);
	PruneDataFiles(input, data);
	if (auto cardinality = PrunedCardinality(data)) {
		// as upstream, the estimate of a V4 snapshot is not an upper bound
		bool root = data.source->qualify_delete_paths;
		input.SetCardinality(*cardinality, !root && (!data.deferred || data.deferred->manifests.empty()));
	}
	RecordPlanCapture(input.GetContext(), data);
}

struct ScanState {
	idx_t next = 0;
	//! Whether the scan read the data manifests itself, without filter pushdown: then it lists `files`
	bool read_manifests = false;
	std::vector<IcebergScanFile> files;
	std::vector<std::pair<std::string, int32_t>> mapped_field_ids;
	//! The delete planning work of this listing
	std::shared_ptr<ScanDiagnostics> diagnostics;
};

constexpr const char *SCAN_FILE_TYPE = "STRUCT(filename VARCHAR, row_count UBIGINT, filter_query VARCHAR, "
                                       "column_values MAP(VARCHAR, VARCHAR), column_defaults MAP(VARCHAR, VARCHAR), "
                                       "column_statistics MAP(VARCHAR, MAP(VARCHAR, VARCHAR)), "
                                       "field_ids MAP(VARCHAR, INTEGER))";

void ScanInitGlobal(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<ScanData>();
	auto &context = input.GetContext();
	// without filter pushdown, the scan reads every data manifest
	ScanState state;
	if (!data.unread_manifests.empty()) {
		state.read_manifests = true;
		state.files = ReadDataManifestFiles(context, data);
		if (!state.files.empty()) {
			state.mapped_field_ids = NameMappingFieldIds(data.source->table.metadata);
		}
	}
	if (data.total_data_manifests) {
		context.Log(LogLevel::LOG_INFO,
		            "Iceberg metadata phase=data_manifest_scan_started selected_data_manifests=" +
		                std::to_string(data.manifests.size() - data.skipped_manifests.size()) +
		                " total_data_manifests=" + std::to_string(*data.total_data_manifests) +
		                " filters=" + std::to_string(data.filter_count),
		            "Iceberg");
	}
	if (data.deferred) {
		// the filter queries of the files find the deferred deletes until the query ends
		context.GetObjectCache().Put(DEFERRED_DELETES_CACHE_TYPE, data.deferred_token, data.deferred);
		context
		    .GetOrCreateState<DeferredDeletesTokens>(
		        "iceberg_deferred_deletes", [](Context &) { return std::make_unique<DeferredDeletesTokens>(); })
		    .Add(data.deferred_token);
	}
	if (data.log_delete_planning) {
		// each listing is a view of its own, with its own counts
		state.diagnostics = std::make_shared<ScanDiagnostics>();
		context
		    .GetOrCreateState<ScanDiagnosticsLog>("iceberg_scan_diagnostics",
		                                          [](Context &) { return std::make_unique<ScanDiagnosticsLog>(); })
		    .Add(state.diagnostics);
		if (data.deferred) {
			std::lock_guard<std::mutex> guard(data.deferred->lock);
			data.deferred->diagnostics = state.diagnostics;
		}
	}
	input.SetGlobalState<ScanState>(std::move(state));
}

//! SQL that is false only when the partition summaries of a delete manifest rule out every delete of the partition of a
//! data file of the same spec; empty when they tell nothing
std::string DeleteManifestMayMatch(Factory &factory, const IcebergSchema &schema, const IcebergPartitionSpec &spec,
                                   const IcebergManifest &manifest, const IcebergDataFile &data_file) {
	std::string result;
	for (idx_t i = 0; i < spec.fields.size() && i < manifest.partitions.size(); i++) {
		auto &field = spec.fields[i];
		if (field.transform == "void") {
			continue;
		}
		auto value = std::find_if(
		    data_file.partition.begin(), data_file.partition.end(),
		    [&](const std::pair<std::string, std::optional<std::string>> &entry) { return entry.first == field.name; });
		if (value == data_file.partition.end()) {
			continue;
		}
		auto &summary = manifest.partitions[i];
		if (!value->second) {
			if (!summary.contains_null) {
				return "false";
			}
			continue;
		}
		if (!schema.FindColumn(field.source_id)) {
			continue;
		}
		auto result_type = PartitionResultIcebergType(field, schema);
		if (result_type == "float" || result_type == "double") {
			// the summary bounds leave NaN out, so a NaN partition is matched by contains_nan instead
			auto number = std::strtod(value->second->c_str(), nullptr);
			if (std::isnan(number)) {
				if (summary.contains_nan && !*summary.contains_nan) {
					return "false";
				}
				continue;
			}
		}
		if (result_type == "uuid" || !summary.lower_bound || !summary.upper_bound) {
			continue;
		}
		IcebergColumn bound_column;
		bound_column.type = result_type;
		auto lower = DecodeIcebergPruningBound(factory, bound_column, *summary.lower_bound, false);
		auto upper = DecodeIcebergPruningBound(factory, bound_column, *summary.upper_bound, true);
		if (!lower || !upper) {
			continue;
		}
		auto sql_type = PartitionResultType(field, schema);
		auto cast = [&](const std::string &text) {
			return "TRY_CAST(" + SQLString(text) + " AS " + sql_type + ")";
		};
		result += (result.empty() ? "" : " AND ") + std::string("coalesce(") + cast(*lower) +
		          " <= " + cast(*value->second) + " AND " + cast(*value->second) + " <= " + cast(*upper) + ", true)";
	}
	return result;
}

//! Folds the deletes into the files of a batch the scan hands out. Loads the delete manifests a file of the batch needs
//! and has not been loaded, as the original does, by sequence number, spec and partition summaries.
std::vector<FoldedFile> FoldDeferredDeletes(Context &context, DeferredDeletes &deferred,
                                            const std::vector<const IcebergScanFile *> &files) {
	std::lock_guard<std::mutex> guard(deferred.lock);
	auto &factory = context.GetFactory();
	auto &metadata = deferred.table.metadata;
	std::vector<std::vector<idx_t>> candidates(files.size());
	std::vector<std::pair<idx_t, idx_t>> checks;
	std::string select;
	for (idx_t f = 0; f < files.size(); f++) {
		auto &file = *files[f];
		for (idx_t m = 0; m < deferred.manifests.size(); m++) {
			auto &manifest = deferred.manifests[m];
			if (manifest.sequence_number < file.sequence_number) {
				continue;
			}
			auto &spec = metadata.GetPartitionSpec(manifest.partition_spec_id);
			if (!spec.IsUnpartitioned()) {
				if (manifest.partition_spec_id != file.spec_id) {
					continue;
				}
				auto condition = DeleteManifestMayMatch(factory, deferred.schema, spec, manifest, *file.data_file);
				if (condition == "false") {
					continue;
				}
				if (!condition.empty()) {
					checks.emplace_back(f, m);
					select += (select.empty() ? "" : ", ") + condition;
					continue;
				}
			}
			candidates[f].push_back(m);
		}
	}
	if (!checks.empty()) {
		std::vector<std::vector<Value>> rows;
		try {
			rows = QueryInTransaction(context, "SELECT " + select);
		} catch (std::exception &) {
			rows.clear();
		}
		for (idx_t i = 0; i < checks.size(); i++) {
			auto keep = rows.empty() || rows[0][i].IsNull() || rows[0][i].Get<bool>();
			if (keep) {
				candidates[checks[i].first].push_back(checks[i].second);
			}
		}
		for (auto &list : candidates) {
			std::sort(list.begin(), list.end());
		}
	}
	std::set<idx_t> load;
	for (auto &list : candidates) {
		for (auto m : list) {
			if (!deferred.loaded[m]) {
				load.insert(m);
			}
		}
	}
	if (!load.empty()) {
		context.Log(LogLevel::LOG_INFO,
		            "Iceberg metadata phase=delete_manifest_scan_started selected_delete_manifests=" +
		                std::to_string(load.size()) + " total_delete_manifests=" +
		                std::to_string(deferred.manifests.size()) + " filters=" + std::to_string(deferred.filter_count),
		            "Iceberg");
		std::vector<std::unique_ptr<IcebergManifestWithEntries>> manifests;
		for (auto m : load) {
			manifests.push_back(std::make_unique<IcebergManifestWithEntries>(ReadManifestWithEntries(
			    context, deferred.table, deferred.manifests[m], deferred.options, nullptr, deferred.manifest_cache)));
		}
		// as the original, the whole load is indexed before any of it is used
		std::vector<std::shared_ptr<const DeleteCandidateIndex>> indexes;
		idx_t builds = 0;
		for (auto &manifest : manifests) {
			indexes.push_back(GetDeleteCandidateIndex(context, metadata, *manifest, builds));
		}
		idx_t i = 0;
		for (auto m : load) {
			deferred.loaded[m] = std::move(manifests[i]);
			deferred.indexes[m] = std::move(indexes[i]);
			i++;
		}
		context.Log(LogLevel::LOG_INFO,
		            "Iceberg metadata phase=delete_candidate_index scope=manifest_load delete_index_builds=" +
		                std::to_string(builds),
		            "Iceberg");
	}
	std::vector<FoldedFile> result(files.size());
	for (idx_t f = 0; f < files.size(); f++) {
		auto &file = *files[f];
		auto &data_file = *file.data_file;
		std::vector<const IcebergDataFile *> positional;
		std::vector<const IcebergDataFile *> equality;
		// a colocated deletion vector replaces the position deletes of the delete manifests
		if (file.deletion_vector) {
			positional.push_back(file.deletion_vector.get());
		}
		auto diagnostics = deferred.diagnostics.get();
		bool count_visits = diagnostics && diagnostics->visited_files.insert(file.path).second;
		for (auto m : candidates[f]) {
			auto &manifest = *deferred.loaded[m];
			auto lookup = deferred.indexes[m]->Lookup(data_file, file.spec_id);
			if (count_visits) {
				diagnostics->delete_candidate_visits += lookup.size();
			}
			for (auto entry_index : lookup) {
				auto &entry = manifest.entries[entry_index];
				BoundEntry deletes {&manifest.manifest, &entry};
				if (diagnostics && deferred.filter_count > 0 && DeleteMatchesDataFileReference(entry.data_file, file) &&
				    diagnostics->evaluated_entries.emplace(manifest.manifest.manifest_path, entry_index).second) {
					// as the original (iceberg_scan_planner.cpp:478-484, 509-525), an entry that references the file
					// is matched against the filters of the scan once
					diagnostics->delete_predicate_evaluations++;
				}
				if (!DeleteAppliesTo(metadata, deletes, data_file, file.spec_id, file.sequence_number,
				                     file.qualify_delete_paths)) {
					continue;
				}
				auto &delete_file = entry.data_file;
				if (delete_file.content == FileContent::EQUALITY_DELETES) {
					equality.push_back(&delete_file);
					continue;
				}
				if (file.deletion_vector) {
					continue;
				}
				positional.push_back(&delete_file);
				context.Log(LogLevel::LOG_INFO,
				            "Iceberg Delete Scan, read 'positional_delete_file': '" + delete_file.file_path +
				                "', referencing 'data_file': '" + data_file.file_path + "'",
				            "Iceberg");
			}
		}
		KeepDeletionVector(positional);
		IcebergScanFile folded;
		folded.path = file.path;
		bool exact_count = true;
		FoldDeletes(factory, deferred.options, deferred.table.table_location, metadata, deferred.schema, data_file,
		            positional, equality, std::string(), file.identity_constants, folded, exact_count,
		            file.qualify_delete_paths);
		result[f].row_count = folded.row_count;
		result[f].filter_query = folded.filter_query;
		auto deletes = positional;
		deletes.insert(deletes.end(), equality.begin(), equality.end());
		result[f].exact_row_count = ExactFileRowCount(data_file, deletes);
	}
	return result;
}

void ScanExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<ScanData>();
	auto &state = input.GetGlobalState<ScanState>();
	auto &factory = input.GetContext().GetFactory();
	auto chunk = input.GetOutputChunk();
	auto &scan_files = state.read_manifests ? state.files : data.files;
	auto &mapped_field_ids = state.read_manifests ? state.mapped_field_ids : data.mapped_field_ids;
	auto files = chunk.GetVector(0);
	auto count = std::min<idx_t>(scan_files.size() - state.next, chunk.GetCapacity());
	files.SetSize(count);
	// as the original (planning/scan_plan/iceberg_scan_planner.cpp:391-426), an unfiltered scan gives the exact row
	// counts of files with deletes, so that count(*) does not read them
	std::vector<std::optional<int64_t>> exact_row_counts(count);
	if (data.exact_delete_counts && data.filter_count == 0) {
		std::vector<const IcebergScanFile *> deferred_files;
		std::vector<idx_t> deferred_rows;
		for (idx_t row = 0; row < count; row++) {
			auto &file = scan_files[state.next + row];
			if (file.deletes_deferred && data.deferred) {
				deferred_files.push_back(&file);
				deferred_rows.push_back(row);
			} else if (!file.row_count && !file.delete_files.empty()) {
				std::vector<const IcebergDataFile *> deletes;
				for (auto &delete_file : file.delete_files) {
					deletes.push_back(delete_file.get());
				}
				exact_row_counts[row] = ExactFileRowCount(*file.data_file, deletes);
			}
		}
		if (!deferred_files.empty()) {
			auto folded = FoldDeferredDeletes(input.GetContext(), *data.deferred, deferred_files);
			for (idx_t i = 0; i < folded.size(); i++) {
				exact_row_counts[deferred_rows[i]] = folded[i].exact_row_count;
			}
		}
	}
	auto varchar = factory.ParseType("VARCHAR");
	// as the original (planning/iceberg_multi_file_reader.cpp ResolveFieldIds), the name mapping applies only to a
	// file that has no field id in its whole schema
	std::set<std::string> files_with_ids;
	if (!mapped_field_ids.empty() && count > 0) {
		std::string paths;
		for (idx_t row = 0; row < count; row++) {
			paths += (row == 0 ? "" : ", ") + SQLString(scan_files[state.next + row].path);
		}
		for (auto &row : QueryInTransaction(input.GetContext(), "SELECT DISTINCT file_name FROM parquet_schema([" +
		                                                            paths + "]) WHERE field_id IS NOT NULL")) {
			files_with_ids.insert(row[0].ToText());
		}
	}
	for (idx_t row = 0; row < count; row++) {
		auto &file = scan_files[state.next++];
		auto row_count = file.row_count ? file.row_count : exact_row_counts[row];
		auto filter_query = file.filter_query;
		if (file.deletes_deferred && data.deferred) {
			// the deletes are folded in once the reader opens the file, as the original loads them
			row_count = exact_row_counts[row];
			filter_query = "SELECT * FROM __iceberg_deferred_deletes(" + SQLString(data.deferred_token) + ", " +
			               SQLString(file.path) + ")";
		}
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("filename", Value::Create(factory, varchar_t(file.path)));
		fields.emplace_back("row_count", row_count ? Value::Create(factory, static_cast<uint64_t>(*row_count))
		                                           : Value::CreateNull(factory, factory.ParseType("UBIGINT")));
		fields.emplace_back("filter_query", filter_query ? Value::Create(factory, varchar_t(*filter_query))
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
		if (file.column_defaults.empty()) {
			fields.emplace_back("column_defaults",
			                    Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, VARCHAR)")));
		} else {
			std::vector<std::pair<Value, Value>> defaults;
			for (auto &entry : file.column_defaults) {
				defaults.emplace_back(Value::Create(factory, varchar_t(entry.first)),
				                      Value::Create(factory, varchar_t(entry.second)));
			}
			fields.emplace_back("column_defaults", Value::CreateMap(factory, defaults));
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
		if (mapped_field_ids.empty() || files_with_ids.count(file.path)) {
			fields.emplace_back("field_ids", Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, INTEGER)")));
		} else {
			std::vector<std::pair<Value, Value>> field_ids;
			for (auto &entry : mapped_field_ids) {
				field_ids.emplace_back(Value::Create(factory, varchar_t(entry.first)),
				                       Value::Create(factory, entry.second));
			}
			fields.emplace_back("field_ids", Value::CreateMap(factory, field_ids));
		}
		files.SetValue(row, Value::CreateStruct(factory, fields));
	}
	if (state.diagnostics) {
		state.diagnostics->scan_tasks += count;
	}
}

std::string PathArgument(FunctionBindInput &input) {
	auto value = input.GetConstantArgument(0);
	if (value.IsNull()) {
		throw InvalidInputException("The Iceberg table path cannot be NULL");
	}
	return value.ToText();
}

//! The file_row_number option adds the position of each row in its data file as a column, as read_parquet's does
static void ForwardFileRowNumber(TableFunction::BindInput &input) {
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		if (Lower(input.GetArgName(i)) != "file_row_number") {
			continue;
		}
		auto value = input.GetConstantArgument(i);
		if (!value.IsNull() && value.Get<bool>()) {
			input.SetReaderOption("file_row_number", value);
		}
	}
}

void IcebergScanBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	BindScan(input, table, options);
	ForwardFileRowNumber(input);
}

//===--------------------------------------------------------------------===//
// Stored scan tasks: iceberg_scan_plan lists the files of a scan with what reading them needs, iceberg_scan_tasks
// reads such a list back
//===--------------------------------------------------------------------===//
constexpr const char *DELETE_FILE_TYPE = "STRUCT(file_path VARCHAR, file_format VARCHAR, content INTEGER, "
                                         "file_size_in_bytes BIGINT, record_count BIGINT, equality_ids INTEGER[], "
                                         "referenced_data_file VARCHAR, content_offset BIGINT, "
                                         "content_size_in_bytes BIGINT)";

//! The columns of a scan task, in the order iceberg_scan_plan returns them; a type of nullptr is any STRUCT
constexpr const char *TASK_COLUMNS[][2] = {{"file_path", "VARCHAR"},
                                           {"file_format", "VARCHAR"},
                                           {"file_size_in_bytes", "BIGINT"},
                                           {"record_count", "BIGINT"},
                                           {"sequence_number", "BIGINT"},
                                           {"first_row_id", "BIGINT"},
                                           {"partition_spec_id", "INTEGER"},
                                           {"partition_constants", nullptr},
                                           {"delete_files", nullptr},
                                           {"snapshot_id", "BIGINT"},
                                           {"schema_id", "INTEGER"},
                                           {"metadata", "VARIANT"},
                                           {"schema", nullptr},
                                           {"row_filter", "VARCHAR"},
                                           {"partition_values", nullptr},
                                           {"qualify_delete_paths", "BOOLEAN"}};
constexpr idx_t NO_TASK_FIELD = static_cast<idx_t>(-1);

enum TaskColumn : idx_t {
	TASK_FILE_PATH,
	TASK_FILE_FORMAT,
	TASK_FILE_SIZE,
	TASK_RECORD_COUNT,
	TASK_SEQUENCE_NUMBER,
	TASK_FIRST_ROW_ID,
	TASK_PARTITION_SPEC_ID,
	TASK_PARTITION_CONSTANTS,
	TASK_DELETE_FILES,
	TASK_SNAPSHOT_ID,
	TASK_SCHEMA_ID,
	TASK_METADATA,
	TASK_SCHEMA,
	TASK_ROW_FILTER,
	TASK_PARTITION_VALUES,
	TASK_QUALIFY_DELETE_PATHS,
	TASK_COLUMN_COUNT
};

//! The STRUCT type of the rows of a schema, as SQL; it carries the schema to iceberg_scan_tasks, which reads no file
//! with it, so a coordinate system SQL can't spell is left out
std::string SchemaStructSQL(const IcebergSchema &schema) {
	std::string fields;
	for (auto &column : schema.columns) {
		fields += (fields.empty() ? "" : ", ") + SQLIdentifier(column.name) + " " + DuckDBTypeSQLWithoutCrs(column);
	}
	return "STRUCT(" + fields + ")";
}

//! Checks that a row filter is one Boolean expression of comparisons, Boolean operators, IN and null checks
void ValidateRowFilter(Context &context, const std::string &row_filter) {
	using namespace duckdb_yyjson; // NOLINT
	auto rows =
	    QueryInTransaction(context, "SELECT json_serialize_sql(" + SQLString("SELECT " + row_filter) + ")::VARCHAR");
	if (rows.empty() || rows[0].empty() || rows[0][0].IsNull()) {
		return;
	}
	auto text = rows[0][0].ToText();
	auto doc = yyjson_read(text.data(), text.size(), YYJSON_READ_NOFLAG);
	if (!doc) {
		return;
	}
	std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> owned(doc, yyjson_doc_free);
	auto root = yyjson_doc_get_root(doc);
	if (yyjson_get_bool(yyjson_obj_get(root, "error"))) {
		// the scan of the filter reports the parser error
		return;
	}
	static constexpr const char *UNSUPPORTED =
	    "Iceberg row_filter supports comparisons, Boolean operators, IN and null checks; subqueries, parameters and "
	    "function calls are not supported";
	auto statements = yyjson_obj_get(root, "statements");
	auto node = yyjson_obj_get(yyjson_arr_get_first(statements), "node");
	auto select_list = yyjson_obj_get(node, "select_list");
	if (yyjson_arr_size(statements) != 1 || yyjson_arr_size(select_list) != 1) {
		throw BinderException("Iceberg row_filter requires exactly one Boolean expression");
	}
	// a filter that is more than an expression, e.g. that ends a FROM clause, is no row filter
	auto node_type = yyjson_get_str(yyjson_obj_get(node, "type"));
	auto from_type = yyjson_get_str(yyjson_obj_get(yyjson_obj_get(node, "from_table"), "type"));
	auto is_set = [&](const char *key) {
		auto value = yyjson_obj_get(node, key);
		return value && !yyjson_is_null(value) && !(yyjson_is_arr(value) && yyjson_arr_size(value) == 0);
	};
	auto cte_map = yyjson_obj_get(yyjson_obj_get(node, "cte_map"), "map");
	if (!node_type || std::string(node_type) != "SELECT_NODE" || !from_type || std::string(from_type) != "EMPTY" ||
	    is_set("where_clause") || is_set("group_expressions") || is_set("having") || is_set("qualify") ||
	    is_set("sample") || is_set("modifiers") || yyjson_arr_size(cte_map) != 0) {
		throw BinderException(UNSUPPORTED);
	}
	// the target of a CAST is a TYPE expression
	static constexpr const char *ALLOWED[] = {"COLUMN_REF",  "CONSTANT", "CAST",     "COMPARISON",
	                                          "CONJUNCTION", "BETWEEN",  "OPERATOR", "TYPE"};
	std::vector<yyjson_val *> pending {yyjson_arr_get_first(select_list)};
	while (!pending.empty()) {
		auto val = pending.back();
		pending.pop_back();
		if (yyjson_is_arr(val)) {
			size_t idx, max;
			yyjson_val *child;
			yyjson_arr_foreach(val, idx, max, child) {
				pending.push_back(child);
			}
		} else if (yyjson_is_obj(val)) {
			size_t idx, max;
			yyjson_val *key, *child;
			yyjson_obj_foreach(val, idx, max, key, child) {
				if (std::string(yyjson_get_str(key)) == "class") {
					auto expression_class = yyjson_get_str(child);
					bool allowed = false;
					for (auto candidate : ALLOWED) {
						allowed = allowed || (expression_class && std::string(expression_class) == candidate);
					}
					if (!allowed) {
						throw BinderException(UNSUPPORTED);
					}
				} else if (std::string(yyjson_get_str(key)) != "value") {
					// the value of a constant is data, not an expression
					pending.push_back(child);
				}
			}
		}
	}
}

//! The SQL literal of a nullable string
std::string OptionalLiteral(const std::optional<std::string> &value) {
	return value ? SQLString(*value) : std::string("NULL");
}

std::string OptionalLiteral(const std::optional<int64_t> &value) {
	return value ? std::to_string(*value) : std::string("NULL");
}

std::string DeleteFileLiteral(const IcebergDataFile &file) {
	std::string ids;
	for (auto id : file.equality_ids) {
		ids += (ids.empty() ? "" : ", ") + std::to_string(id);
	}
	return "{'file_path': " + SQLString(file.file_path) + ", 'file_format': " + SQLString(file.file_format) +
	       ", 'content': " + std::to_string(static_cast<int32_t>(file.content)) + ", 'file_size_in_bytes': " +
	       (file.file_size_unknown ? std::string("NULL::BIGINT") : std::to_string(file.file_size_in_bytes)) +
	       ", 'record_count': " + std::to_string(file.record_count) + ", 'equality_ids': [" + ids +
	       "]::INTEGER[], 'referenced_data_file': " + OptionalLiteral(file.referenced_data_file) +
	       ", 'content_offset': " + OptionalLiteral(file.content_offset) +
	       ", 'content_size_in_bytes': " + OptionalLiteral(file.content_size_in_bytes) + "}";
}

//! The column of a schema of the table that a partition field takes its values from: in the selected schema, or in
//! an earlier one
const IcebergColumn *PartitionSource(const IcebergTableMetadata &metadata, const IcebergSchema &schema,
                                     int32_t source_id) {
	if (auto column = schema.FindColumn(source_id)) {
		return column;
	}
	for (auto &candidate : metadata.schemas) {
		if (auto column = candidate.second.FindColumn(source_id)) {
			return column;
		}
	}
	return nullptr;
}

//! Fails when the name refers to a table that is not one of an Iceberg catalog
void CheckNotOtherTable(Context &context, const std::string &name) {
	auto parts = ParseQualifiedName(name);
	if (parts.size() < 2 || parts.size() > 3 || name.find('/') != std::string::npos) {
		return;
	}
	std::string qualified;
	for (auto &part : parts) {
		qualified += (qualified.empty() ? "" : ".") + SQLIdentifier(part);
	}
	try {
		QueryInTransaction(context, "SELECT 1 FROM " + qualified + " LIMIT 0");
	} catch (std::exception &) {
		// not a table: a table location
		return;
	}
	throw InvalidInputException("Table '" + name + "' is not an Iceberg REST catalog table");
}

//! The columns of the files iceberg_scan_plan lists, before the ones of the table it adds
constexpr const char *SCAN_PLAN_FILE_COLUMNS[] = {"file_path",         "file_format",         "file_size_in_bytes",
                                                  "record_count",      "sequence_number",     "first_row_id",
                                                  "partition_spec_id", "partition_constants", "delete_files",
                                                  "snapshot_id",       "schema_id",           "partition_values"};

std::string ScanPlanFileColumns() {
	std::string result;
	for (auto column : SCAN_PLAN_FILE_COLUMNS) {
		result += (result.empty() ? "" : ", ") + std::string(column);
	}
	return result;
}

//! The rows iceberg_scan_plan lists the files of a scan with, as SQL literals of SCAN_PLAN_FILE_COLUMNS
class ScanPlanRows {
public:
	ScanPlanRows(const IcebergTableMetadata &metadata, const IcebergSchema &schema, const IcebergSnapshotScan &scan,
	             bool produce_sequence_number)
	    : specs(metadata.partition_specs), schema_id(scan.schema_id), produce_sequence_number(produce_sequence_number),
	      snapshot_id(scan.snapshot ? std::to_string(scan.snapshot->snapshot_id) : std::string("NULL")) {
		// the identity partition sources of every spec, also those the selected schema does not have
		for (auto &spec : metadata.partition_specs) {
			for (auto &field : spec.second.fields) {
				auto source = PartitionSource(metadata, schema, field.source_id);
				if (field.transform == "identity" && source && source->children.empty()) {
					sources.emplace(field.source_id, DuckDBTypeSQLWithoutCrs(*source));
				}
			}
		}
		// the partition tuple by partition field id, as the scan reads it: one type per field id over every spec, the
		// live field's over a void one, and none where specs disagree
		for (auto &spec : metadata.partition_specs) {
			for (auto &field : spec.second.fields) {
				auto source = PartitionSource(metadata, schema, field.source_id);
				if (!source) {
					continue;
				}
				bool is_void = field.transform == "void";
				bool keeps_type = field.transform == "identity" || StartsWith(field.transform, "truncate") || is_void;
				PartitionValueField value_field {keeps_type ? DuckDBTypeSQLWithoutCrs(*source) : "INTEGER", is_void,
				                                 false, field.transform == "day"};
				auto entry = value_fields.emplace(field.field_id, value_field);
				auto &existing = entry.first->second;
				if (existing.is_void && !is_void) {
					existing = value_field;
				} else if (existing.is_void == is_void && existing.type != value_field.type) {
					existing.conflict = true;
				}
			}
		}
	}

	std::string Row(const IcebergScanFile &file) const {
		auto &data_file = *file.data_file;
		std::string deletes;
		for (auto &delete_file : file.delete_files) {
			deletes += (deletes.empty() ? "" : ", ") + DeleteFileLiteral(*delete_file);
		}
		return "(" + SQLString(data_file.file_path) + ", " + SQLString(data_file.file_format) + ", " +
		       std::to_string(data_file.file_size_in_bytes) + "::BIGINT, " + std::to_string(data_file.record_count) +
		       "::BIGINT, " + (produce_sequence_number ? std::to_string(file.sequence_number) : std::string("NULL")) +
		       "::BIGINT, " + OptionalLiteral(file.first_row_id) + "::BIGINT, " +
		       (file.spec_id == NO_SPEC_ID ? std::string("NULL") : std::to_string(file.spec_id)) + "::INTEGER, {" +
		       PartitionConstants(&data_file, file.spec_id) + "}, CAST([" + deletes + "] AS " + DELETE_FILE_TYPE +
		       "[]), " + snapshot_id + "::BIGINT, " + std::to_string(schema_id) + "::INTEGER, " +
		       PartitionValues(&data_file, file.spec_id) + ")";
	}

	//! A row of the types, which no row passes
	std::string EmptyRow() const {
		return "(NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, "
		       "NULL::INTEGER, {" +
		       PartitionConstants(nullptr, -1) + "}, CAST([] AS " + DELETE_FILE_TYPE +
		       "[]), NULL::BIGINT, NULL::INTEGER, " + PartitionValues(nullptr, -1) + ")";
	}

private:
	struct PartitionValueField {
		std::string type;
		bool is_void = false;
		bool conflict = false;
		//! a day value is a date, which partition_values holds as days since 1970-01-01
		bool is_day = false;
	};

	std::string PartitionConstants(const IcebergDataFile *data_file, int32_t spec_id) const {
		auto spec = specs.find(spec_id);
		std::string constants;
		for (auto &source : sources) {
			std::optional<std::string> value;
			if (data_file && spec != specs.end()) {
				for (auto &field : spec->second.fields) {
					if (field.transform != "identity" || field.source_id != source.first) {
						continue;
					}
					for (auto &partition_value : data_file->partition) {
						if (partition_value.first == field.name) {
							value = partition_value.second;
						}
					}
				}
			}
			constants += (constants.empty() ? "" : ", ") + SQLString(std::to_string(source.first)) + ": CAST(" +
			             OptionalLiteral(value) + " AS " + source.second + ")";
		}
		return constants;
	}

	std::string PartitionValues(const IcebergDataFile *data_file, int32_t spec_id) const {
		auto spec = specs.find(spec_id);
		std::string result;
		for (auto &value_field : value_fields) {
			if (value_field.second.conflict) {
				continue;
			}
			std::optional<std::string> value;
			if (data_file && spec != specs.end()) {
				for (auto &field : spec->second.fields) {
					if (field.field_id != value_field.first) {
						continue;
					}
					for (auto &partition_value : data_file->partition) {
						if (partition_value.first == field.name) {
							value = partition_value.second;
						}
					}
				}
			}
			auto literal = OptionalLiteral(value);
			if (value_field.second.is_day && value && value->find('-', 1) != std::string::npos) {
				literal = "(CAST(" + literal + " AS DATE) - DATE '1970-01-01')";
			}
			result += (result.empty() ? "" : ", ") + SQLString(std::to_string(value_field.first)) + ": CAST(" +
			          literal + " AS " + value_field.second.type + ")";
		}
		return "{" + result + "}";
	}

	std::map<int32_t, IcebergPartitionSpec> specs;
	//! The type of the identity partition source of each field id
	std::map<int32_t, std::string> sources;
	std::map<int32_t, PartitionValueField> value_fields;
	int32_t schema_id;
	bool produce_sequence_number;
	std::string snapshot_id;
};

//! The object cache entry type under which iceberg_scan_plan leaves the plan of a V4 root, whose files
//! __iceberg_scan_plan_files lists as it reads the leaf manifests, keyed by a token
constexpr const char *SCAN_PLAN_STREAM_CACHE_TYPE = "iceberg_scan_plan_stream";

//! What listing the files of a V4 root as its manifests are read needs
struct ScanPlanStream {
	explicit ScanPlanStream(ScanPlanRows rows_p) : rows(std::move(rows_p)) {
	}
	ScanPlanRows rows;
	IcebergResolvedTable table;
	IcebergOptions options;
	IcebergSchema schema;
	//! The data manifests, read one at a time
	std::vector<IcebergManifest> data_manifests;
	//! The delete manifests, read at bind as every data manifest needs them
	std::vector<IcebergManifestWithEntries> delete_manifests;
	//! The paths of the files a row filter keeps, if it gives them
	std::optional<std::set<std::string>> matching;
	std::vector<LogicalType> types;
};

void ScanPlanBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto first = input.GetConstantArgument(0);
	if (first.IsNull()) {
		throw InvalidInputException("Expected a table name (catalog.schema.table) or a table location, got NULL");
	}
	std::optional<std::string> row_filter;
	bool produce_sequence_number = false;
	std::string scan_options;
	for (idx_t i = 1; i < input.GetArgCount(); i++) {
		auto name = Lower(input.GetArgName(i));
		auto value = input.GetConstantArgument(i);
		if (value.IsNull()) {
			if (name == "row_filter") {
				throw InvalidInputException("iceberg_scan_plan row_filter cannot be NULL");
			}
			if (name == "produce_sequence_number") {
				throw InvalidInputException("iceberg_scan_plan produce_sequence_number cannot be NULL");
			}
			throw InvalidInputException("iceberg_scan_plan snapshot arguments cannot be NULL");
		}
		if (name == "row_filter") {
			row_filter = value.ToText();
		} else if (name == "produce_sequence_number") {
			produce_sequence_number = value.Get<bool>();
		} else if (!name.empty()) {
			scan_options += ", " + SQLIdentifier(name) + " = " + value.ToSQLString();
		}
	}
	auto options = IcebergOptions::FromArguments(input);
	auto name = first.ToText();
	auto catalog_table = ResolveCatalogTable(context, name);
	if (!catalog_table) {
		CheckNotOtherTable(context, name);
	}
	auto table = catalog_table ? std::move(*catalog_table) : ResolveTableMetadata(context, name, options);
	auto &metadata = table.metadata;
	auto scan = table.GetSnapshot(options);
	auto &schema = metadata.GetSchema(scan.schema_id);

	// a row filter keeps the files its pushdown into a scan of the table does not rule out by their metadata: the
	// pushdown of a plan of that scan records them, and no data is read
	std::optional<std::set<std::string>> matching;
	std::optional<std::set<std::string>> kept_manifests;
	if (row_filter) {
		ValidateRowFilter(context, *row_filter);
		static std::atomic<uint64_t> next_token {0};
		auto token = std::to_string(reinterpret_cast<uintptr_t>(&table)) + "-" + std::to_string(++next_token);
		// the nested connection of the EXPLAIN shares the database, and so its object cache
		struct CaptureCleanup {
			ObjectCache cache;
			std::string token;
			~CaptureCleanup() {
				try {
					cache.Delete(PLAN_CAPTURE_CACHE_TYPE, token);
				} catch (...) {
				}
			}
		} cleanup {context.GetObjectCache(), token};
		auto rows = QueryInTransaction(context, "EXPLAIN SELECT 1 FROM __iceberg_plan_capture(" + SQLString(name) +
		                                            ", " + SQLString(token) + scan_options + ") WHERE " + *row_filter);
		bool empty_result = false;
		for (auto &row : rows) {
			for (auto &value : row) {
				auto text = value.IsNull() ? std::string() : value.ToText();
				empty_result = empty_result || text.find("EMPTY_RESULT") != std::string::npos ||
				               text.find("Empty Result") != std::string::npos;
			}
		}
		matching.emplace();
		kept_manifests.emplace();
		if (!empty_result) {
			auto capture = cleanup.cache.Get<PlanCapture>(PLAN_CAPTURE_CACHE_TYPE, token);
			if (!capture) {
				matching.reset();
				kept_manifests.reset();
			} else {
				kept_manifests = capture->manifests;
				if (capture->files) {
					matching->insert(capture->files->begin(), capture->files->end());
				} else {
					matching.reset();
				}
			}
		}
	}
	ScanPlanRows assembler(metadata, schema, scan, produce_sequence_number);
	auto plan_query = [&](const std::string &files, const std::string &where) {
		return "SELECT t.* EXCLUDE (partition_values), m.metadata, CAST(NULL AS " + SchemaStructSQL(schema) +
		       ") AS \"schema\", CAST(" + OptionalLiteral(row_filter) +
		       " AS VARCHAR) AS row_filter, t.partition_values" +
		       (metadata.format_version >= 4
		            ? std::string(", ") + (scan.snapshot && scan.snapshot->root_manifest ? "true" : "false") +
		                  " AS qualify_delete_paths"
		            : std::string()) +
		       " FROM " + files + ", (SELECT CAST(CAST(" + SQLString(metadata.metadata_json) +
		       " AS JSON) AS VARIANT) AS metadata) m" + where;
	};
	auto columns = ScanPlanFileColumns();
	// a V4 root lists the files of its manifests as the query reads them, which opens a manifest only once the files
	// of those before it are used up
	if (scan.snapshot && scan.snapshot->root_manifest) {
		if (!scan.snapshot->sequence_number) {
			throw InvalidConfigurationException("snapshot.sequence_number is not set");
		}
		auto stream = std::make_shared<ScanPlanStream>(assembler);
		stream->table = table;
		stream->options = TableScanOptions(table, options);
		stream->schema = schema;
		stream->matching = matching;
		for (auto &manifest : ReadSnapshotManifestList(context, table, *scan.snapshot, stream->options)) {
			// the manifests of a V4 root the pushdown ruled out are not opened
			if (kept_manifests && manifest.root_reference &&
			    manifest.root_reference->kind != IcebergRootReference::Kind::DIRECT &&
			    !kept_manifests->count(manifest.manifest_path)) {
				continue;
			}
			CheckManifestSpec(metadata, manifest);
			CheckReservedManifestEntries(context, manifest);
			if (manifest.content == ManifestContent::DELETES) {
				stream->delete_manifests.push_back(
				    ReadManifestWithEntries(context, table, std::move(manifest), stream->options));
			} else {
				stream->data_manifests.push_back(std::move(manifest));
			}
		}
		auto connection = context.ConnectInTransaction();
		auto result =
		    connection.Execute("SELECT * FROM (VALUES " + assembler.EmptyRow() + ") t(" + columns + ") WHERE false");
		auto result_schema = result.GetSchema();
		for (idx_t i = 0; i < result_schema.GetFieldCount(); i++) {
			stream->types.push_back(result_schema.GetFieldType(i));
		}
		FetchAll(std::move(result));
		static std::atomic<uint64_t> next_stream {0};
		auto token = std::to_string(reinterpret_cast<uintptr_t>(stream.get())) + "-" + std::to_string(++next_stream);
		context.GetObjectCache().Put(SCAN_PLAN_STREAM_CACHE_TYPE, token, stream);
		context
		    .GetOrCreateState<DeferredDeletesTokens>(
		        "iceberg_deferred_deletes", [](Context &) { return std::make_unique<DeferredDeletesTokens>(); })
		    .Add(token, SCAN_PLAN_STREAM_CACHE_TYPE);
		input.ReplaceWithQuery(plan_query("__iceberg_scan_plan_files(" + SQLString(token) + ") t", std::string()));
		return;
	}
	auto plan = PlanScanInternal(context, table, scan, options, false, nullptr,
	                             kept_manifests && metadata.format_version >= 4 ? &*kept_manifests : nullptr);
	std::vector<std::string> rows;
	for (auto &file : plan.files) {
		if (matching && !matching->count(file.path)) {
			continue;
		}
		rows.push_back(assembler.Row(file));
	}
	std::string where;
	if (rows.empty()) {
		rows.push_back(assembler.EmptyRow());
		where = " WHERE false";
	}
	std::string values;
	for (auto &row : rows) {
		values += (values.empty() ? "" : ", ") + row;
	}
	input.ReplaceWithQuery(plan_query("(VALUES " + values + ") t(" + columns + ")", where));
}

struct ScanPlanFilesData {
	std::shared_ptr<const ScanPlanStream> stream;
};

struct ScanPlanFilesState {
	idx_t next_manifest = 0;
	//! The rows of the files of the manifest read last, and the next one to list
	std::vector<std::vector<Value>> rows;
	idx_t next_row = 0;
	//! The delete manifests, then the data manifest being read
	std::vector<IcebergManifestWithEntries> manifests;
};

//! The files of a V4 root iceberg_scan_plan lists, by the token of its plan
void ScanPlanFilesBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto token = input.GetConstantArgument(0);
	std::shared_ptr<ScanPlanStream> stream;
	if (!token.IsNull()) {
		stream = context.GetObjectCache().Get<ScanPlanStream>(SCAN_PLAN_STREAM_CACHE_TYPE, token.ToText());
	}
	if (!stream) {
		throw InvalidInputException(
		    "__iceberg_scan_plan_files is internal to iceberg_scan_plan: no plan has the token '" +
		    (token.IsNull() ? std::string("NULL") : token.ToText()) + "'");
	}
	for (idx_t i = 0; i < stream->types.size(); i++) {
		input.AddResultColumn(SCAN_PLAN_FILE_COLUMNS[i], stream->types[i]);
	}
	// the files the manifests count, so that the plan streams the files rather than collecting them
	idx_t files = 0;
	for (auto &manifest : stream->data_manifests) {
		for (auto count : {manifest.added_files_count, manifest.existing_files_count}) {
			files += static_cast<idx_t>(std::max<int64_t>(count.value_or(0), 0));
		}
	}
	input.SetCardinality(files, false);
	input.SetBindData<ScanPlanFilesData>(ScanPlanFilesData {std::move(stream)});
}

void ScanPlanFilesInit(TableFunction::InitGlobalInput &input) {
	ScanPlanFilesState state;
	state.manifests = input.GetBindData<ScanPlanFilesData>().stream->delete_manifests;
	input.SetGlobalState<ScanPlanFilesState>(std::move(state));
}

void ScanPlanFilesExec(TableFunction::ExecInput &input) {
	auto &stream = *input.GetBindData<ScanPlanFilesData>().stream;
	auto &state = input.GetGlobalState<ScanPlanFilesState>();
	auto &context = input.GetContext();
	while (state.next_row >= state.rows.size() && state.next_manifest < stream.data_manifests.size()) {
		state.manifests.push_back(ReadManifestWithEntries(
		    context, stream.table, stream.data_manifests[state.next_manifest++], stream.options));
		IcebergScanPlan plan;
		std::vector<idx_t> indexes(state.manifests.size(), 0);
		AddPlanFiles(context, stream.table, stream.schema, stream.options, state.manifests, indexes, false, plan, true);
		state.manifests.pop_back();
		std::string values;
		for (auto &file : plan.files) {
			if (!stream.matching || stream.matching->count(file.path)) {
				values += (values.empty() ? "" : ", ") + stream.rows.Row(file);
			}
		}
		state.rows.clear();
		state.next_row = 0;
		if (!values.empty()) {
			// the same literals as the rows of a plan listed at bind, so the same values
			state.rows =
			    QueryInTransaction(context, "SELECT * FROM (VALUES " + values + ") t(" + ScanPlanFileColumns() + ")");
		}
	}
	auto chunk = input.GetOutputChunk();
	auto count = std::min<idx_t>(state.rows.size() - state.next_row, chunk.GetCapacity());
	for (idx_t c = 0; c < stream.types.size(); c++) {
		auto vector = chunk.GetVector(c);
		vector.SetSize(count);
		for (idx_t r = 0; r < count; r++) {
			vector.SetValue(r, state.rows[state.next_row + r][c]);
		}
	}
	state.next_row += count;
}

//! Where the columns of a scan task are in the task structs of a call
struct TaskLayout {
	//! The field of each column, NO_TASK_FIELD for a row_filter it lacks
	std::vector<idx_t> fields;
	std::optional<LogicalType> schema_type;
	//! The field ids the partition constants are named by
	std::vector<int32_t> partition_ids;
};

//! Whether a task column is part of the shared context, which the call may give once instead of in each row
bool IsTaskContextColumn(idx_t column) {
	return column == TASK_SNAPSHOT_ID || column == TASK_SCHEMA_ID || column == TASK_METADATA || column == TASK_SCHEMA;
}

TaskLayout BindTaskLayout(Factory &factory, const LogicalType &task_type, bool call_context) {
	TaskLayout result;
	std::map<std::string, idx_t> indexes;
	for (idx_t i = 0; i < task_type.GetStructChildCount(); i++) {
		auto name = task_type.GetStructChildName(i);
		if (!indexes.emplace(Lower(name), i).second) {
			throw BinderException("iceberg_scan_tasks input contains duplicate column " + name);
		}
	}
	auto delete_files_type = std::string(DELETE_FILE_TYPE) + "[]";
	for (idx_t c = 0; c < TASK_COLUMN_COUNT; c++) {
		std::string name = TASK_COLUMNS[c][0];
		auto entry = indexes.find(name);
		if (entry == indexes.end()) {
			if (c == TASK_ROW_FILTER || c == TASK_PARTITION_VALUES || c == TASK_QUALIFY_DELETE_PATHS ||
			    (call_context && IsTaskContextColumn(c))) {
				result.fields.push_back(NO_TASK_FIELD);
				continue;
			}
			throw BinderException("iceberg_scan_tasks missing required input column '" + name + "'");
		}
		auto type = task_type.GetStructChildType(entry->second);
		std::string expected = c == TASK_DELETE_FILES ? delete_files_type
		                       : TASK_COLUMNS[c][1]   ? std::string(TASK_COLUMNS[c][1])
		                                              : std::string("STRUCT");
		bool valid = TASK_COLUMNS[c][1] || c == TASK_DELETE_FILES ? type == factory.ParseType(expected)
		                                                          : type.GetTypeId() == LogicalTypeId::STRUCT;
		if (!valid) {
			throw BinderException("iceberg_scan_tasks input column '" + name + "' has unexpected type " +
			                      type.ToText() + " (expected " + factory.ParseType(expected).ToText() + ")");
		}
		result.fields.push_back(entry->second);
	}
	if (result.fields[TASK_SCHEMA] != NO_TASK_FIELD) {
		result.schema_type.emplace(task_type.GetStructChildType(result.fields[TASK_SCHEMA]));
		if (result.schema_type->GetStructChildCount() == 0) {
			throw BinderException("iceberg_scan_tasks schema must contain at least one column");
		}
	}
	auto partition_type = task_type.GetStructChildType(result.fields[TASK_PARTITION_CONSTANTS]);
	std::set<int32_t> ids;
	for (idx_t i = 0; i < partition_type.GetStructChildCount(); i++) {
		auto name = partition_type.GetStructChildName(i);
		int32_t id = 0;
		bool numeric = !name.empty() && name.size() < 10 && name.find_first_not_of("0123456789") == std::string::npos;
		if (numeric) {
			id = std::stoi(name);
		}
		if (!numeric || id <= 0 || !ids.insert(id).second) {
			throw BinderException("iceberg_scan_tasks partition constant names must be distinct positive field IDs");
		}
		result.partition_ids.push_back(id);
	}
	return result;
}

//! A column of a task, which only the optional columns may leave NULL
Value TaskValue(Factory &factory, const Value &task, const TaskLayout &layout, TaskColumn column,
                bool nullable = false) {
	if (layout.fields[column] == NO_TASK_FIELD) {
		return Value::CreateNull(factory, factory.ParseType("VARCHAR"));
	}
	auto value = task.GetChild(layout.fields[column]);
	if (!nullable && value.IsNull()) {
		throw InvalidInputException(std::string("iceberg_scan_tasks input column '") + TASK_COLUMNS[column][0] +
		                            "' cannot be NULL");
	}
	return value;
}

//! The metadata of the tasks of a call, which they all share
struct TaskMetadata {
	std::string json;
	std::string schema_id;
	std::string snapshot_id;
	IcebergTableMetadata metadata;
	const IcebergSchema *schema = nullptr;
};

void ReadTaskMetadata(Factory &factory, const std::string &json, const Value &schema_id, const Value &snapshot_id,
                      const std::optional<LogicalType> &schema_type, TaskMetadata &result) {
	using namespace duckdb_yyjson; // NOLINT
	auto doc = yyjson_read(json.data(), json.size(), YYJSON_READ_NOFLAG);
	if (doc) {
		std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> owned(doc, yyjson_doc_free);
		auto root = yyjson_doc_get_root(doc);
		auto present = [](yyjson_val *obj, const char *key) {
			auto value = yyjson_obj_get(obj, key);
			return value && !yyjson_is_null(value);
		};
		if (!present(root, "location") || !present(root, "last-updated-ms")) {
			throw InvalidInputException("iceberg_scan_tasks metadata requires location and last-updated-ms");
		}
		size_t idx, max;
		yyjson_val *item;
		yyjson_arr_foreach(yyjson_obj_get(root, "schemas"), idx, max, item) {
			if (!present(item, "schema-id")) {
				throw InvalidInputException("iceberg_scan_tasks metadata schema requires schema-id");
			}
		}
		yyjson_arr_foreach(yyjson_obj_get(root, "partition-specs"), idx, max, item) {
			if (!present(item, "spec-id")) {
				throw InvalidInputException("iceberg_scan_tasks metadata partition spec requires spec-id");
			}
		}
	}
	result.metadata = ParseTableMetadata(json);
	auto schema = result.metadata.schemas.find(static_cast<int32_t>(GetInt(schema_id, 0)));
	if (schema == result.metadata.schemas.end()) {
		throw InvalidInputException("iceberg_scan_tasks schema_id is absent from the metadata");
	}
	result.schema = &schema->second;
	if (schema_type && factory.ParseType(SchemaStructSQL(*result.schema)) != *schema_type) {
		throw InvalidInputException("iceberg_scan_tasks schema column does not match the selected metadata schema");
	}
	if (!snapshot_id.IsNull() && !result.metadata.FindSnapshot(GetInt(snapshot_id, 0))) {
		throw InvalidInputException("iceberg_scan_tasks snapshot_id is absent from the metadata");
	}
}

IcebergDataFile ReadDeleteDescriptor(Factory &factory, const Value &descriptor, int32_t format_version) {
	static constexpr const char *FIELDS[] = {"file_path",          "file_format",  "content",
	                                         "file_size_in_bytes", "record_count", "equality_ids"};
	if (descriptor.IsNull() || descriptor.GetLogicalType() != factory.ParseType(DELETE_FILE_TYPE)) {
		throw InvalidInputException("iceberg_scan_tasks requires non-NULL delete descriptors of the scan-plan type");
	}
	for (idx_t i : {0, 1, 2, 4, 5}) {
		if (descriptor.GetChild(i).IsNull()) {
			throw InvalidInputException(std::string("iceberg_scan_tasks delete descriptor ") + FIELDS[i] +
			                            " cannot be NULL");
		}
	}
	IcebergDataFile file;
	file.file_path = descriptor.GetChild(0).ToText();
	file.file_format = descriptor.GetChild(1).ToText();
	auto content = descriptor.GetChild(2).Get<int32_t>();
	if (content != 1 && content != 2) {
		throw InvalidInputException("iceberg_scan_tasks invalid delete content " + std::to_string(content));
	}
	file.content = static_cast<FileContent>(content);
	auto is_puffin = Lower(file.file_format) == "puffin";
	// a V4 deletion vector does not record the size of its Puffin file
	if (!descriptor.GetChild(3).IsNull()) {
		file.file_size_in_bytes = descriptor.GetChild(3).Get<int64_t>();
	} else if (!is_puffin || format_version < 4) {
		throw InvalidInputException("iceberg_scan_tasks delete descriptor file_size_in_bytes cannot be NULL");
	} else {
		file.file_size_unknown = true;
	}
	file.record_count = descriptor.GetChild(4).Get<int64_t>();
	if (file.file_path.empty() || file.file_size_in_bytes < 0 || file.record_count < 0) {
		throw InvalidInputException(
		    "iceberg_scan_tasks delete file requires a path and nonnegative size and record count");
	}
	auto ids = descriptor.GetChild(5);
	std::set<int32_t> seen;
	for (idx_t i = 0; i < ids.GetChildCount(); i++) {
		auto id = ids.GetChild(i);
		if (id.IsNull() || id.Get<int32_t>() <= 0 || !seen.insert(id.Get<int32_t>()).second) {
			throw InvalidInputException("iceberg_scan_tasks equality_ids must contain distinct positive field IDs");
		}
		file.equality_ids.push_back(id.Get<int32_t>());
	}
	if (content == 2 && file.equality_ids.empty()) {
		throw InvalidInputException("iceberg_scan_tasks equality delete requires equality_ids");
	}
	if (!descriptor.GetChild(6).IsNull()) {
		file.referenced_data_file = descriptor.GetChild(6).ToText();
	}
	if (!descriptor.GetChild(7).IsNull()) {
		file.content_offset = descriptor.GetChild(7).Get<int64_t>();
	}
	if (!descriptor.GetChild(8).IsNull()) {
		file.content_size_in_bytes = descriptor.GetChild(8).Get<int64_t>();
	}
	auto format = Lower(file.file_format);
	if (format == "puffin") {
		if (content != 1 || !file.referenced_data_file || file.referenced_data_file->empty() || !file.content_offset ||
		    !file.content_size_in_bytes || *file.content_offset < 0 || *file.content_size_in_bytes < 12 ||
		    (!file.file_size_unknown &&
		     (*file.content_offset > file.file_size_in_bytes ||
		      *file.content_size_in_bytes > file.file_size_in_bytes - *file.content_offset))) {
			throw InvalidInputException("iceberg_scan_tasks invalid Puffin deletion-vector descriptor");
		}
	} else if (format != "parquet") {
		throw NotImplementedException("File format '" + file.file_format + "' not supported for deletes");
	}
	return file;
}

void ScanTasksBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto list_type = input.GetArgType(0);
	if (list_type.GetTypeId() != LogicalTypeId::LIST ||
	    list_type.GetListChildType().GetTypeId() != LogicalTypeId::STRUCT) {
		throw BinderException("iceberg_scan_tasks requires a list of task structs");
	}
	// the shared context of the tasks, which the call may give once instead of in each row
	std::optional<Value> call_metadata, call_schema_id, call_snapshot_id;
	std::optional<LogicalType> call_schema_type;
	for (idx_t i = 1; i < input.GetArgCount(); i++) {
		auto name = Lower(input.GetArgName(i));
		if (name == "metadata") {
			call_metadata = input.GetConstantArgument(i);
		} else if (name == "schema_id") {
			call_schema_id = input.GetConstantArgument(i);
		} else if (name == "snapshot_id") {
			call_snapshot_id = input.GetConstantArgument(i);
		} else if (name == "schema") {
			call_schema_type = input.GetArgType(i);
			if (call_schema_type->GetTypeId() != LogicalTypeId::STRUCT) {
				throw BinderException("iceberg_scan_tasks schema must be a STRUCT value");
			}
		}
	}
	bool call_context = call_metadata || call_schema_id || call_snapshot_id || call_schema_type;
	if (call_context && (!call_metadata || !call_schema_id || call_metadata->IsNull() || call_schema_id->IsNull())) {
		throw InvalidInputException("iceberg_scan_tasks call context requires non-NULL metadata and schema_id");
	}
	auto layout = BindTaskLayout(factory, list_type.GetListChildType(), call_context);
	auto tasks = input.GetConstantArgument(0);
	auto task_count = tasks.IsNull() ? 0 : tasks.GetChildCount();

	std::optional<TaskMetadata> shared;
	auto json_type = factory.ParseType("JSON");
	if (call_context) {
		auto json = call_metadata->Cast(factory, json_type).ToText();
		auto snapshot_id =
		    call_snapshot_id ? std::move(*call_snapshot_id) : Value::CreateNull(factory, factory.ParseType("BIGINT"));
		shared.emplace();
		ReadTaskMetadata(factory, json, *call_schema_id, snapshot_id, call_schema_type, *shared);
		shared->json = std::move(json);
		shared->snapshot_id = snapshot_id.IsNull() ? std::string() : snapshot_id.ToText();
		if (call_schema_type) {
			layout.schema_type.emplace(std::move(*call_schema_type));
		} else {
			layout.schema_type.emplace(factory.ParseType(SchemaStructSQL(*shared->schema)));
		}
	}
	std::map<std::string, bool> validated_filters;
	IcebergOptions options;
	bool exact_count = true;
	idx_t cardinality = 0;
	ScanData data;
	for (idx_t t = 0; t < task_count; t++) {
		auto task = tasks.GetChild(t);
		if (task.IsNull()) {
			throw InvalidInputException("iceberg_scan_tasks requires non-NULL task structs");
		}
		if (!call_context) {
			auto schema_id = TaskValue(factory, task, layout, TASK_SCHEMA_ID, true);
			auto snapshot_id = TaskValue(factory, task, layout, TASK_SNAPSHOT_ID, true);
			auto metadata_value = TaskValue(factory, task, layout, TASK_METADATA, true);
			if (metadata_value.IsNull() || schema_id.IsNull()) {
				throw InvalidInputException("iceberg_scan_tasks metadata and schema_id cannot be NULL");
			}
			auto json = metadata_value.Cast(factory, json_type).ToText();
			auto snapshot_text = snapshot_id.IsNull() ? std::string() : snapshot_id.ToText();
			if (shared) {
				if (json != shared->json || schema_id.ToText() != shared->schema_id ||
				    snapshot_text != shared->snapshot_id) {
					throw InvalidInputException(
					    "iceberg_scan_tasks requires one metadata document, schema ID, and snapshot ID");
				}
			} else {
				shared.emplace();
				ReadTaskMetadata(factory, json, schema_id, snapshot_id, layout.schema_type, *shared);
				shared->json = std::move(json);
				shared->schema_id = schema_id.ToText();
				shared->snapshot_id = snapshot_text;
			}
		}
		auto &metadata = shared->metadata;
		auto &schema = *shared->schema;
		auto path = TaskValue(factory, task, layout, TASK_FILE_PATH);
		auto format = TaskValue(factory, task, layout, TASK_FILE_FORMAT);
		auto size = TaskValue(factory, task, layout, TASK_FILE_SIZE);
		auto count = TaskValue(factory, task, layout, TASK_RECORD_COUNT);
		if (count.Get<int64_t>() < 0) {
			throw InvalidInputException("iceberg_scan_tasks record_count cannot be negative");
		}
		// a V4 data file may record no spec
		auto spec_value = TaskValue(factory, task, layout, TASK_PARTITION_SPEC_ID, metadata.format_version >= 4);
		auto spec_id = spec_value.IsNull() ? NO_SPEC_ID : spec_value.Get<int32_t>();
		auto spec = metadata.partition_specs.find(spec_id);
		if ((spec == metadata.partition_specs.end() && !spec_value.IsNull()) || (!spec_value.IsNull() && spec_id < 0)) {
			throw InvalidInputException("iceberg_scan_tasks partition_spec_id is absent from the metadata");
		}
		IcebergDataFile data_file;
		data_file.file_path = path.ToText();
		data_file.file_format = format.ToText();
		data_file.file_size_in_bytes = size.Get<int64_t>();
		data_file.record_count = count.Get<int64_t>();

		IcebergScanFile file;
		file.path = data_file.file_path;
		file.spec_id = spec_id;
		auto partition_constants = TaskValue(factory, task, layout, TASK_PARTITION_CONSTANTS);
		std::map<int32_t, std::string> constants;
		for (idx_t i = 0; i < layout.partition_ids.size(); i++) {
			auto id = layout.partition_ids[i];
			auto value = partition_constants.GetChild(i);
			auto source = PartitionSource(metadata, schema, id);
			if (!source || DuckDBType(factory, *source) != value.GetLogicalType()) {
				throw InvalidInputException("iceberg_scan_tasks partition constant " + std::to_string(id) +
				                            " does not match the table schemas");
			}
			// the constants of the identity sources of the other specs are no values of this file
			bool identity = false;
			if (spec != metadata.partition_specs.end()) {
				for (auto &field : spec->second.fields) {
					identity = identity || (field.transform == "identity" && field.source_id == id);
				}
			}
			const IcebergColumn *column = nullptr;
			for (auto &candidate : schema.columns) {
				if (candidate.id == id) {
					column = &candidate;
				}
			}
			// a NULL constant leaves a column the file lacks its default
			if (identity && column && !value.IsNull()) {
				file.column_defaults.emplace_back(column->name, value.ToText());
				constants[id] = value.ToText();
			}
		}
		std::vector<IcebergDataFile> delete_files;
		auto deletes = TaskValue(factory, task, layout, TASK_DELETE_FILES);
		for (idx_t i = 0; i < deletes.GetChildCount(); i++) {
			delete_files.push_back(ReadDeleteDescriptor(factory, deletes.GetChild(i), metadata.format_version));
		}
		if (Lower(data_file.file_format) != "parquet") {
			throw NotImplementedException("File format '" + data_file.file_format +
			                              "' not supported, only supports 'parquet' currently");
		}
		if (data_file.file_path.empty() || data_file.file_size_in_bytes < 0) {
			throw InvalidInputException("Iceberg data file requires a path and nonnegative size");
		}
		std::vector<const IcebergDataFile *> positional;
		std::vector<const IcebergDataFile *> equality;
		for (auto &delete_file : delete_files) {
			(delete_file.content == FileContent::EQUALITY_DELETES ? equality : positional).push_back(&delete_file);
		}
		auto filter = TaskValue(factory, task, layout, TASK_ROW_FILTER, true);
		std::string row_filter = filter.IsNull() ? std::string() : filter.ToText();
		if (!row_filter.empty() && !validated_filters.count(row_filter)) {
			ValidateRowFilter(context, row_filter);
			validated_filters[row_filter] = true;
		}
		// a V4 snapshot matches position deletes by qualified paths; a task without the column uses the snapshot's
		bool qualify_delete_paths = false;
		if (!delete_files.empty() && metadata.format_version >= 4) {
			auto qualify = TaskValue(factory, task, layout, TASK_QUALIFY_DELETE_PATHS, true);
			if (!qualify.IsNull()) {
				qualify_delete_paths = qualify.Get<bool>();
			} else {
				const IcebergSnapshot *snapshot = nullptr;
				if (!shared->snapshot_id.empty()) {
					snapshot = metadata.FindSnapshot(std::stoll(shared->snapshot_id));
				} else if (metadata.current_snapshot_id) {
					snapshot = metadata.FindSnapshot(*metadata.current_snapshot_id);
				}
				qualify_delete_paths = !snapshot || snapshot->root_manifest.has_value();
			}
		}
		KeepDeletionVector(positional);
		FoldDeletes(factory, options, metadata.location, metadata, schema, data_file, positional, equality, row_filter,
		            constants, file, exact_count, qualify_delete_paths);
		// the counts of a task are its caller's: summed up to the largest BIGINT, and never an upper bound
		auto max_count = static_cast<idx_t>(std::numeric_limits<int64_t>::max());
		auto file_count = static_cast<idx_t>(std::max<int64_t>(data_file.record_count, 0));
		cardinality = file_count > max_count - cardinality ? max_count : cardinality + file_count;
		data.files.push_back(std::move(file));
	}
	if (shared) {
		data.schema = *shared->schema;
		data.specs = shared->metadata.partition_specs;
		if (!data.files.empty()) {
			data.mapped_field_ids = NameMappingFieldIds(shared->metadata);
		}
		data.name_mapping = shared->metadata.properties.count("schema.name-mapping.default") > 0;
	} else {
		// no task: the columns of the schema column, which no file is read with
		auto count = static_cast<int32_t>(layout.schema_type->GetStructChildCount());
		// nested fields get ids after the top-level ones
		auto last_column_id = count;
		for (int32_t i = 0; i < count; i++) {
			auto column =
			    MakeIcebergColumn(layout.schema_type->GetStructChildName(i), layout.schema_type->GetStructChildType(i),
			                      MAX_ICEBERG_FORMAT_VERSION, last_column_id);
			column.id = i + 1;
			data.schema.columns.push_back(std::move(column));
		}
	}
	input.SetCardinality(cardinality, false);
	input.SetReaderOption("schema", MakeReaderSchema(factory, data.schema));
	input.SetReaderOption("allow_empty", Value::Create(factory, true));
	input.SetBindData<ScanData>(std::move(data));
}

//! The filter query of a file of a running scan whose deletes are deferred: folds them in as the reader opens the file
void DeferredDeletesBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto token = input.GetConstantArgument(0);
	auto path = input.GetConstantArgument(1);
	if (token.IsNull() || path.IsNull()) {
		throw InvalidInputException("__iceberg_deferred_deletes is internal to Iceberg scans: it needs the token of a "
		                            "running scan and a file path");
	}
	auto deferred = context.GetObjectCache().Get<DeferredDeletes>(DEFERRED_DELETES_CACHE_TYPE, token.ToText());
	if (!deferred) {
		throw InvalidInputException("__iceberg_deferred_deletes is internal to Iceberg scans: no running scan has the "
		                            "token '" +
		                            token.ToText() + "'");
	}
	auto file = deferred->files.find(path.ToText());
	if (file == deferred->files.end()) {
		throw InvalidInputException("__iceberg_deferred_deletes: the scan with token '" + token.ToText() +
		                            "' defers the deletes of no file '" + path.ToText() + "'");
	}
	auto folded = FoldDeferredDeletes(context, *deferred, {&file->second});
	// without deletes, one range from the first row to the end of the file
	input.ReplaceWithQuery(folded[0].filter_query ? *folded[0].filter_query
	                                              : std::string("SELECT 0::BIGINT AS row_start, NULL::BIGINT AS "
	                                                            "row_end, NULL::BIT AS bits"));
}

void DeferredDeletesUnreachableBind(TableFunction::BindInput &) {
	throw InvalidInputException("__iceberg_deferred_deletes is replaced by a query before it is bound");
}

void ScanPlanUnreachableBind(TableFunction::BindInput &) {
	throw InvalidInputException("iceberg_scan_plan is replaced by a query before it is bound");
}

void ScanPlanUnreachableExec(TableFunction::ExecInput &) {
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
	// https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type: a length field, the magic bytes, the
	// bitmaps and a checksum. Every read is checked against the blob length first.
	constexpr size_t MIN_BLOB_LENGTH = sizeof(uint32_t) + 4 + sizeof(int64_t) + sizeof(uint32_t);
	auto blob_length = blob.size();
	if (blob_length < MIN_BLOB_LENGTH) {
		throw InvalidInputException("Blob is too small (length of " + std::to_string(blob_length) +
		                            " bytes) to be a deletion-vector-v1");
	}
	auto data = blob.data();
	// the length field covers the magic bytes and the bitmaps, as Iceberg Java requires
	auto vector_size = LoadBigEndian32(data);
	auto expected_vector_size = blob_length - 2 * sizeof(uint32_t);
	if (vector_size != expected_vector_size) {
		throw InvalidInputException("Invalid bitmap data length (" + std::to_string(vector_size) +
		                            ") in deletion vector of " + std::to_string(blob_length) + " bytes, expected " +
		                            std::to_string(expected_vector_size) + ", the DeletionVector is corrupted");
	}
	auto checksummed = data + 4;
	auto end = checksummed + vector_size;
	static const uint8_t MAGIC[] = {0xD1, 0xD3, 0x39, 0x64};
	if (memcmp(checksummed, MAGIC, 4) != 0) {
		throw InvalidInputException("Magic bytes mismatch, deletion vector is corrupt!");
	}
	auto pos = checksummed + 4;
	int64_t bitmap_count;
	memcpy(&bitmap_count, pos, sizeof(int64_t));
	pos += sizeof(int64_t);
	// every bitmap takes at least its key
	auto remaining = static_cast<size_t>(end - pos);
	if (bitmap_count < 0 || static_cast<uint64_t>(bitmap_count) > remaining / sizeof(int32_t)) {
		throw InvalidInputException("Invalid bitmap count (" + std::to_string(bitmap_count) +
		                            ") in deletion vector of " + std::to_string(blob_length) +
		                            " bytes, the DeletionVector is corrupted");
	}
	std::vector<int64_t> positions;
	for (int64_t i = 0; i < bitmap_count; i++) {
		if (static_cast<size_t>(end - pos) < sizeof(int32_t)) {
			throw InvalidInputException("Deletion vector is truncated, the DeletionVector is corrupted");
		}
		uint32_t key;
		memcpy(&key, pos, sizeof(uint32_t));
		pos += sizeof(uint32_t);
		auto available = static_cast<size_t>(end - pos);
		auto size =
		    roaring::api::roaring_bitmap_portable_deserialize_size(reinterpret_cast<const char *>(pos), available);
		if (size == 0) {
			throw InvalidInputException("Invalid bitmap in deletion vector, the DeletionVector is corrupted");
		}
		// readSafe throws a plain std::runtime_error, the C function returns NULL
		auto bitmap_p =
		    roaring::api::roaring_bitmap_portable_deserialize_safe(reinterpret_cast<const char *>(pos), size);
		if (!bitmap_p) {
			throw InvalidInputException("Invalid bitmap in deletion vector, the DeletionVector is corrupted");
		}
		roaring::Roaring bitmap(bitmap_p);
		pos += size;
		auto high = static_cast<int64_t>(key) << 32;
		for (auto low : bitmap) {
			positions.push_back(high | static_cast<int64_t>(low));
		}
	}
	if (pos != end) {
		throw InvalidInputException("Deletion vector has " + std::to_string(end - pos) +
		                            " bytes after its bitmaps, the DeletionVector is corrupted");
	}
	auto stored_checksum = LoadBigEndian32(end);
	auto checksum = Crc32(checksummed, vector_size);
	if (checksum != stored_checksum) {
		throw InvalidInputException("Stored checksum (" + std::to_string(stored_checksum) +
		                            ") does not match computed checksum (" + std::to_string(checksum) +
		                            "), the DeletionVector is corrupted");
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
	auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::READ});
	auto file_size = static_cast<int64_t>(handle.Size());
	if (offset > file_size || length > file_size - offset) {
		throw InvalidInputException("Invalid deletion vector blob range (offset " + std::to_string(offset) +
		                            ", length " + std::to_string(length) + ") in '" + path + "' (" +
		                            std::to_string(file_size) + " bytes)");
	}
	std::vector<uint8_t> blob(static_cast<size_t>(length));
	ReadExactly(handle, blob.data(), blob.size(), static_cast<idx_t>(offset), path);
	auto skip = context.GetConfig().TryGetOption(SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE);
	// skipped by default: the manifest's offset and length are trusted
	if (skip && !skip->value.IsNull() && !skip->value.Get<bool>()) {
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

bool DeleteFileAppliesTo(const IcebergTableMetadata &metadata, const IcebergManifest &delete_manifest,
                         const IcebergManifestEntry &delete_entry, const IcebergManifest &data_manifest,
                         const IcebergManifestEntry &data_entry) {
	return DeleteApplies(metadata, BoundEntry {&delete_manifest, &delete_entry},
	                     BoundEntry {&data_manifest, &data_entry});
}

std::string DeletedPositionsSQL(const IcebergOptions &options, const std::string &table_location,
                                const IcebergDataFile &data_file, const std::vector<const IcebergDataFile *> &deletes) {
	return DeletedPositionsQuery(options, table_location, data_file, deletes);
}

namespace {
//! The deletion-vector-v1 blob of sorted positions: its length, magic, bitmaps and checksum
std::string DeletionVectorBlob(const std::vector<int64_t> &positions) {
	// https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type
	std::map<uint32_t, roaring::Roaring> bitmaps;
	for (auto position : positions) {
		bitmaps[static_cast<uint32_t>(position >> 32)].add(static_cast<uint32_t>(position & 0xFFFFFFFF));
	}
	std::string body;
	auto append = [&](const void *data, size_t size) {
		body.append(reinterpret_cast<const char *>(data), size);
	};
	static constexpr uint8_t DV_MAGIC[] = {0xD1, 0xD3, 0x39, 0x64};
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
	return big_endian(static_cast<uint32_t>(body.size())) + body + big_endian(checksum);
}
} // namespace

std::string EncodeDeletionVectorsPuffin(std::vector<PuffinDeletionVector> &vectors) {
	// https://iceberg.apache.org/puffin-spec/: Magic | Blob... | Magic | FooterPayload | PayloadSize | Flags | Magic
	static constexpr const char *PUFFIN_MAGIC = "PFA1";
	std::string result = PUFFIN_MAGIC;
	std::string blobs;
	for (auto &vector : vectors) {
		auto blob = DeletionVectorBlob(vector.positions);
		vector.offset = static_cast<int64_t>(result.size());
		vector.length = static_cast<int64_t>(blob.size());
		result += blob;
		blobs +=
		    std::string(blobs.empty() ? "" : ",") +
		    "{\"type\":\"deletion-vector-v1\",\"fields\":[],\"snapshot-id\":-1,\"sequence-number\":-1,\"offset\":" +
		    std::to_string(vector.offset) + ",\"length\":" + std::to_string(vector.length) +
		    ",\"properties\":{\"referenced-data-file\":" + JsonQuote(vector.referenced_data_file) +
		    ",\"cardinality\":\"" + std::to_string(vector.positions.size()) + "\"}}";
	}
	auto footer = "{\"blobs\":[" + blobs + "]}";
	std::string little_endian(8, '\0');
	auto footer_size = static_cast<uint32_t>(footer.size());
	for (int i = 0; i < 4; i++) {
		little_endian[i] = static_cast<char>((footer_size >> (8 * i)) & 0xFF);
	}
	return result + PUFFIN_MAGIC + footer + little_endian + PUFFIN_MAGIC;
}

std::string EncodeDeletionVectorPuffin(const std::vector<int64_t> &positions, const std::string &referenced_data_file,
                                       int64_t &blob_size) {
	std::vector<PuffinDeletionVector> vectors(1);
	vectors[0].positions = positions;
	vectors[0].referenced_data_file = referenced_data_file;
	auto puffin = EncodeDeletionVectorsPuffin(vectors);
	blob_size = vectors[0].length;
	return puffin;
}

std::string RemovedFileKey(const IcebergDataFile &file) {
	if (Lower(file.file_format) == "puffin" && file.content_offset) {
		return file.file_path + "\x1F" + std::to_string(*file.content_offset);
	}
	return file.file_path;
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

//! The distinct counts the table statistics file of the scanned snapshot records, as the column_statistics of the
//! reader (IcebergScanPlanner::GetColumnStatistics); nullopt when there are none
std::optional<Value> TableStatisticsOption(Context &context, const IcebergResolvedTable &table,
                                           const IcebergSnapshotScan &scan, const IcebergSchema &schema) {
	using namespace duckdb_yyjson; // NOLINT
	// changes made earlier in this transaction are not in any statistics file
	if (!scan.snapshot || table.changed_in_transaction || !table.pending_snapshot_ids.empty()) {
		return std::nullopt;
	}
	auto setting = context.GetConfig().TryGetOption(ENABLE_TABLE_STATISTICS_CONFIG_VARIABLE);
	if (setting && !setting->value.IsNull() && !setting->value.Get<bool>()) {
		return std::nullopt;
	}
	auto &json = table.metadata.metadata_json;
	auto doc = yyjson_read(json.data(), json.size(), YYJSON_READ_NOFLAG);
	if (!doc) {
		return std::nullopt;
	}
	std::map<int32_t, int64_t> counts;
	size_t index, max;
	yyjson_val *file;
	yyjson_arr_foreach(yyjson_obj_get(yyjson_doc_get_root(doc), "statistics"), index, max, file) {
		auto snapshot = yyjson_obj_get(file, "snapshot-id");
		if (!yyjson_is_int(snapshot) || yyjson_get_sint(snapshot) != scan.snapshot->snapshot_id) {
			continue;
		}
		size_t b_index, b_max;
		yyjson_val *blob;
		yyjson_arr_foreach(yyjson_obj_get(file, "blob-metadata"), b_index, b_max, blob) {
			// a theta sketch of one field records its estimate in the 'ndv' property
			auto type = yyjson_obj_get(blob, "type");
			auto fields = yyjson_obj_get(blob, "fields");
			if (!yyjson_is_str(type) || std::string(yyjson_get_str(type)) != "apache-datasketches-theta-v1" ||
			    yyjson_arr_size(fields) != 1 || !yyjson_is_int(yyjson_arr_get(fields, 0))) {
				continue;
			}
			auto field_id = static_cast<int32_t>(yyjson_get_sint(yyjson_arr_get(fields, 0)));
			auto ndv = yyjson_obj_get(yyjson_obj_get(blob, "properties"), "ndv");
			if (counts.count(field_id) || !yyjson_is_str(ndv)) {
				continue;
			}
			std::string text = yyjson_get_str(ndv);
			if (text.empty() || text.size() > 18 || text.find_first_not_of("0123456789") != std::string::npos) {
				continue;
			}
			counts[field_id] = std::stoll(text);
		}
		break;
	}
	yyjson_doc_free(doc);
	auto &factory = context.GetFactory();
	std::vector<std::pair<Value, Value>> columns;
	for (auto &column : schema.columns) {
		auto count = counts.find(column.id);
		if (count == counts.end() || count->second == 0) {
			continue;
		}
		std::vector<std::pair<Value, Value>> stats;
		stats.emplace_back(Value::Create(factory, varchar_t(std::string("distinct_count"))),
		                   Value::Create(factory, varchar_t(std::to_string(count->second))));
		columns.emplace_back(Value::Create(factory, varchar_t(SQLIdentifier(column.name))),
		                     Value::CreateMap(factory, stats));
	}
	if (columns.empty()) {
		return std::nullopt;
	}
	return Value::CreateMap(factory, columns);
}

template <class INPUT>
static void BindScanInternal(INPUT &input, const IcebergResolvedTable &table, const IcebergOptions &options,
                             const std::string &capture_token = std::string()) {
	auto &context = input.GetContext();
	auto scan = table.GetSnapshot(options);
	auto &schema = table.metadata.GetSchema(scan.schema_id);
	DataManifestPlan manifest_plan;
	auto plan = PlanScanInternal(context, table, scan, options, true, &manifest_plan);
	input.SetCardinality(plan.cardinality, plan.exact_count);
	input.SetReaderOption("schema", MakeReaderSchema(context.GetFactory(), schema));
	// manifest pruning may leave no file
	input.SetReaderOption("allow_empty", Value::Create(context.GetFactory(), true));
	if (auto statistics = TableStatisticsOption(context, table, scan, schema)) {
		input.SetReaderOption("column_statistics", *statistics);
	}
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
	if (manifest_plan.entries_deferred) {
		for (idx_t m = 0; m < data.manifests.size(); m++) {
			data.unread_manifests.insert(m);
		}
		auto source = std::make_shared<DataManifestSource>();
		source->table = table;
		source->options = TableScanOptions(table, options);
		source->qualify_delete_paths = scan.snapshot && scan.snapshot->root_manifest.has_value();
		source->schema = schema;
		data.source = std::move(source);
	}
	if (scan.snapshot) {
		data.total_data_manifests = manifest_plan.total;
		data.exact_delete_counts = scan.snapshot->root_manifest.has_value() ||
		                           (table.metadata.format_version >= 4 && table.changed_in_transaction);
	}
	data.schema = schema;
	data.specs = table.metadata.partition_specs;
	// as the original, the name mapping is only parsed to read files: a table without any binds with an invalid one
	if (!data.files.empty()) {
		data.mapped_field_ids = NameMappingFieldIds(table.metadata);
	}
	data.name_mapping = table.metadata.properties.count("schema.name-mapping.default") > 0;
	data.capture_token = capture_token;
	data.log_delete_planning = true;
	if (!plan.delete_manifests.empty()) {
		auto deferred = std::make_shared<DeferredDeletes>();
		deferred->table = table;
		deferred->options = TableScanOptions(table, options);
		deferred->schema = schema;
		deferred->manifest_cache = ManifestCacheEnabled(context);
		deferred->loaded.resize(plan.delete_manifests.size());
		deferred->indexes.resize(plan.delete_manifests.size());
		deferred->manifests = std::move(plan.delete_manifests);
		for (auto &file : data.files) {
			if (file.deletes_deferred) {
				deferred->files.emplace(file.path, file);
			}
		}
		static std::atomic<uint64_t> next_token {0};
		data.deferred_token =
		    std::to_string(reinterpret_cast<uintptr_t>(deferred.get())) + "-" + std::to_string(++next_token);
		data.deferred = std::move(deferred);
	}
	// iceberg_scan_plan reads the files a scan without filter pushdown records here; it reads the manifests of a V4
	// root it keeps itself
	if (!capture_token.empty() && table.metadata.format_version < 4) {
		LoadDataManifests(context, data);
	}
	RecordPlanCapture(context, data);
	input.template SetBindData<ScanData>(std::move(data));
}

void BindScan(TableFunction::BindInput &input, const IcebergResolvedTable &table, const IcebergOptions &options) {
	BindScanInternal(input, table, options);
}

void BindScan(VirtualTableEntry::ScanBindInput &input, const IcebergResolvedTable &table,
              const IcebergOptions &options) {
	BindScanInternal(input, table, options);
}

//! The scan iceberg_scan_plan plans a row filter with: it records the files the pushdown of the filter leaves
static void PlanCaptureBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	BindScanInternal(input, table, options, input.GetConstantArgument(1).ToText());
}

void RegisterScanFunctions(Extension &extension, Factory &factory) {
	auto scan = MakeScanFunction(factory, "iceberg_scan");
	scan.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		AddIcebergOptions(signature, factory, true);
		signature.AddTypedKwarg("options", "file_row_number", factory.ParseType("BOOLEAN"));
	});
	scan.SetBindCallback(IcebergScanBind);
	extension.Register(scan);

	auto plan_capture = MakeScanFunction(factory, "__iceberg_plan_capture");
	plan_capture.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("VARCHAR"));
		AddIcebergOptions(signature, factory, true);
	});
	plan_capture.SetBindCallback(PlanCaptureBind);
	extension.Register(plan_capture);

	auto scan_tasks = MakeScanFunction(factory, "iceberg_scan_tasks");
	scan_tasks.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.CreateType(LogicalTypeId::ANY));
		// the shared context of tasks that do not carry it in their rows
		signature.AddTypedKwarg("options", "snapshot_id", factory.ParseType("BIGINT"));
		signature.AddTypedKwarg("options", "schema_id", factory.ParseType("INTEGER"));
		signature.AddTypedKwarg("options", "metadata", factory.CreateType(LogicalTypeId::ANY));
		signature.AddTypedKwarg("options", "schema", factory.CreateType(LogicalTypeId::ANY));
	});
	scan_tasks.SetBindCallback(ScanTasksBind);
	extension.Register(scan_tasks);

	auto scan_plan = TableFunction::Create(factory);
	scan_plan.SetName("iceberg_scan_plan");
	scan_plan.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		AddIcebergOptions(signature, factory, true);
		signature.AddTypedKwarg("options", "row_filter", factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "produce_sequence_number", factory.ParseType("BOOLEAN"));
	});
	scan_plan.SetBindReplaceCallback(ScanPlanBindReplace);
	scan_plan.SetBindCallback(ScanPlanUnreachableBind);
	scan_plan.SetExecCallback(ScanPlanUnreachableExec);
	extension.Register(scan_plan);

	auto scan_plan_files = TableFunction::Create(factory);
	scan_plan_files.SetName("__iceberg_scan_plan_files");
	scan_plan_files.WithSignature(
	    [&](FunctionSignature &signature) { signature.AddParameter(factory.ParseType("VARCHAR")); });
	scan_plan_files.SetBindCallback(ScanPlanFilesBind);
	scan_plan_files.SetInitGlobalCallback(ScanPlanFilesInit);
	scan_plan_files.SetExecCallback(ScanPlanFilesExec);
	extension.Register(scan_plan_files);

	auto deferred_deletes = TableFunction::Create(factory);
	deferred_deletes.SetName("__iceberg_deferred_deletes");
	deferred_deletes.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("VARCHAR"));
	});
	deferred_deletes.SetBindReplaceCallback(DeferredDeletesBindReplace);
	deferred_deletes.SetBindCallback(DeferredDeletesUnreachableBind);
	deferred_deletes.SetExecCallback(ScanPlanUnreachableExec);
	extension.Register(deferred_deletes);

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
