#include "iceberg_v2.hpp"

#include <cmath>
#include <cstring>
#include <cstdlib>

namespace iceberg_v2 {

std::string ManifestContentToString(ManifestContent content) {
	return content == ManifestContent::DATA ? "DATA" : "DELETE";
}

std::string EntryStatusToString(EntryStatus status) {
	switch (status) {
	case EntryStatus::EXISTING:
		return "EXISTING";
	case EntryStatus::ADDED:
		return "ADDED";
	default:
		return "DELETED";
	}
}

std::string FileContentToString(FileContent content) {
	switch (content) {
	case FileContent::DATA:
		return "DATA";
	case FileContent::POSITION_DELETES:
		return "POSITION_DELETES";
	default:
		return "EQUALITY_DELETES";
	}
}

namespace {

using NamedRows = IcebergNamedRows;

//! Whether a file starts with the magic of an encrypted Iceberg file, as the original's IsEncryptedFile
//! (storage/metadata/avro/iceberg_avro_multi_file_reader.cpp:575-610)
bool IsEncryptedFile(Context &context, const std::string &path) {
	static constexpr const char ENCRYPTED_MAGIC[] = "AGS1";
	static constexpr idx_t MAGIC_SIZE = sizeof(ENCRYPTED_MAGIC) - 1;
	auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::READ});
	if (handle.Size() < MAGIC_SIZE) {
		return false;
	}
	char magic[MAGIC_SIZE];
	if (handle.Read(magic, MAGIC_SIZE) != MAGIC_SIZE) {
		return false;
	}
	return std::memcmp(magic, ENCRYPTED_MAGIC, MAGIC_SIZE) == 0;
}

//! Reads with `connection` when given: a commit has no transaction to read in. As the original, a file the Avro reader
//! rejects is checked for encryption only then, and an encrypted manifest (list) can't be decrypted.
NamedRows ReadAvro(Context &context, const std::string &path, Connection *connection = nullptr,
                   bool manifest_list = false) {
	std::optional<Connection> own;
	if (!connection) {
		own.emplace(context.ConnectInTransaction());
		connection = &*own;
	}
	NamedRows rows;
	try {
		auto result = connection->Execute("SELECT * FROM read_avro(" + SQLString(path) + ")");
		auto schema = result.GetSchema();
		for (idx_t i = 0; i < schema.GetFieldCount(); i++) {
			rows.names.emplace_back(schema.GetFieldName(i));
			rows.types.push_back(schema.GetFieldType(i));
		}
		rows.rows = FetchAll(std::move(result));
	} catch (InvalidInputException &) {
		bool encrypted = false;
		try {
			encrypted = IsEncryptedFile(context, path);
		} catch (std::exception &) {
		}
		if (!encrypted) {
			throw;
		}
		throw InvalidConfigurationException(
		    std::string(manifest_list ? "Cannot decrypt manifest list: " : "Cannot decrypt manifest: ") + path);
	}
	return rows;
}

} // namespace

//! A partition value as text, nullopt for NULL. Every NaN encoding is the same Iceberg partition.
std::optional<std::string> PartitionValueText(const Value &value) {
	if (value.IsNull()) {
		return std::nullopt;
	}
	auto type = value.GetLogicalType().GetTypeId();
	if (type == LogicalTypeId::FLOAT) {
		return FloatPartitionText(value.Get<float>());
	}
	if (type == LogicalTypeId::DOUBLE && std::isnan(value.Get<double>())) {
		return std::string("nan");
	}
	return value.ToText();
}

namespace {

std::optional<int64_t> OptInt(const Value &value) {
	if (value.IsNull()) {
		return std::nullopt;
	}
	return GetInt(value);
}

std::optional<int64_t> OptInt(const std::optional<Value> &value) {
	if (!value) {
		return std::nullopt;
	}
	return OptInt(*value);
}

std::string OptText(const std::optional<Value> &value) {
	return value ? GetText(*value) : std::string();
}

std::optional<int64_t> RowInt(const NamedRows &rows, idx_t row, const std::string &name) {
	auto column = rows.Find(name);
	if (!column) {
		return std::nullopt;
	}
	return OptInt(rows.rows[row][*column]);
}

//! Whether two specs have the same fields, with the same partition field ids
bool SamePartitionSpecFields(const IcebergPartitionSpec &a, const IcebergPartitionSpec &b) {
	if (a.fields.size() != b.fields.size()) {
		return false;
	}
	for (idx_t i = 0; i < a.fields.size(); i++) {
		auto &left = a.fields[i];
		auto &right = b.fields[i];
		if (left.source_id != right.source_id || left.transform != right.transform || left.name != right.name ||
		    left.field_id != right.field_id) {
			return false;
		}
	}
	return true;
}

//! A v1 manifest may lack 'format-version' and 'partition-spec-id': it is read with the spec of the table whose fields
//! match its own 'partition-spec', normally the spec the manifest list records for it
void ResolveV1ManifestSpec(Context &context, const IcebergTableMetadata &metadata, const std::string &path,
                           IcebergManifest &manifest) {
	auto connection = context.ConnectInTransaction();
	std::map<std::string, std::string> keys;
	for (auto &row : FetchAll(
	         connection.Execute("SELECT key::VARCHAR, value::VARCHAR FROM avro_metadata(" + SQLString(path) + ")"))) {
		if (!row[0].IsNull() && !row[1].IsNull()) {
			keys[row[0].ToText()] = row[1].ToText();
		}
	}
	auto format_version = keys.find("format-version");
	auto prefix = "Manifest '" + manifest.manifest_path + "'";
	if (!keys.count("schema-id")) {
		// as the original (storage/metadata/avro/iceberg_avro_manifest_schema.cpp:268-273)
		auto schema = keys.find("schema");
		if (schema == keys.end()) {
			throw InvalidConfigurationException(prefix + " is missing required Avro key-value metadata field 'schema'");
		}
		CheckManifestWriterSchema(schema->second, prefix,
		                          format_version == keys.end() ? 1 : std::atoll(format_version->second.c_str()));
	}
	if (format_version != keys.end() && format_version->second != "1") {
		if (std::atoll(format_version->second.c_str()) <= metadata.format_version) {
			return;
		}
		// the entries are read by the table's format version, which lacks the fields of a newer manifest
		throw InvalidConfigurationException("Manifest file has format-version " + format_version->second +
		                                    ", which is newer than the table's format-version " +
		                                    std::to_string(metadata.format_version));
	}
	if (keys.count("partition-spec-id")) {
		return;
	}
	auto spec_json = keys.find("partition-spec");
	if (spec_json == keys.end()) {
		throw InvalidConfigurationException(prefix +
		                                    " has invalid Avro key-value metadata, 'partition-spec' is missing");
	}
	auto manifest_spec = ParsePartitionSpecFields(spec_json->second);
	if (!manifest_spec) {
		throw InvalidConfigurationException(
		    prefix +
		    " has Avro key-value metadata field 'partition-spec' that is not a JSON array of partition fields");
	}
	auto listed = metadata.partition_specs.find(manifest.partition_spec_id);
	if (listed != metadata.partition_specs.end() && SamePartitionSpecFields(*manifest_spec, listed->second)) {
		return;
	}
	std::optional<int32_t> matching;
	for (auto &entry : metadata.partition_specs) {
		if (!SamePartitionSpecFields(*manifest_spec, entry.second)) {
			continue;
		}
		if (matching) {
			throw InvalidConfigurationException(prefix + " has no 'partition-spec-id', and its 'partition-spec' "
			                                             "matches more than one partition spec of the table");
		}
		matching = entry.first;
	}
	if (!matching) {
		throw InvalidConfigurationException(
		    prefix +
		    " has no 'partition-spec-id', and its 'partition-spec' doesn't match any partition spec of the table");
	}
	manifest.partition_spec_id = *matching;
}

std::vector<IcebergManifest> ReadManifestList(Context &context, const IcebergResolvedTable &table,
                                              const IcebergSnapshot &snapshot, const IcebergOptions &options,
                                              IcebergManifestListCache *lists = nullptr) {
	auto &metadata = table.metadata;
	std::vector<IcebergManifest> result;
	if (!snapshot.manifests.empty()) {
		// A v1 snapshot that lists its manifests itself
		for (auto &path : snapshot.manifests) {
			IcebergManifest manifest;
			manifest.manifest_path = path;
			manifest.partition_spec_id = metadata.default_spec_id;
			manifest.added_snapshot_id = snapshot.snapshot_id;
			ResolveV1ManifestSpec(context, metadata, options.ResolvePath(table.table_location, path), manifest);
			result.push_back(std::move(manifest));
		}
		return result;
	}
	auto list = ReadManifestListRows(context, table, snapshot, options, lists);
	auto &rows = *list;
	auto path_column = rows.Find("manifest_path");
	if (!path_column) {
		throw InvalidConfigurationException("Manifest list " + snapshot.manifest_list + " has no 'manifest_path'");
	}
	for (idx_t r = 0; r < rows.rows.size(); r++) {
		IcebergManifest manifest;
		manifest.manifest_path = GetText(rows.rows[r][*path_column]);
		manifest.manifest_length = RowInt(rows, r, "manifest_length").value_or(0);
		manifest.partition_spec_id = static_cast<int32_t>(RowInt(rows, r, "partition_spec_id").value_or(0));
		auto content = RowInt(rows, r, "content").value_or(0);
		if (metadata.format_version >= 2 && content != 0 && content != 1) {
			// as the original (storage/metadata/avro/iceberg_manifest_list_reader.cpp:124-128)
			throw InvalidConfigurationException("Manifest list entry for '" + manifest.manifest_path +
			                                    "' has invalid content " + std::to_string(content));
		}
		manifest.content = content == 1 ? ManifestContent::DELETES : ManifestContent::DATA;
		// A v1 manifest list, which a table upgraded to v2 or v3 may still
		// reference, has no sequence numbers
		if (rows.Find("sequence_number")) {
			auto sequence_number = RowInt(rows, r, "sequence_number");
			if (!sequence_number) {
				throw InvalidConfigurationException("required field 'sequence_number' is NULL!");
			}
			manifest.sequence_number = *sequence_number;
			manifest.min_sequence_number = RowInt(rows, r, "min_sequence_number").value_or(*sequence_number);
		}
		manifest.added_snapshot_id = RowInt(rows, r, "added_snapshot_id").value_or(snapshot.snapshot_id);
		auto count = [&](const char *name, const char *v1_name) {
			auto value = RowInt(rows, r, name);
			return value ? value : RowInt(rows, r, v1_name);
		};
		manifest.added_files_count = count("added_files_count", "added_data_files_count");
		manifest.existing_files_count = count("existing_files_count", "existing_data_files_count");
		manifest.deleted_files_count = count("deleted_files_count", "deleted_data_files_count");
		manifest.added_rows_count = RowInt(rows, r, "added_rows_count");
		manifest.existing_rows_count = RowInt(rows, r, "existing_rows_count");
		manifest.deleted_rows_count = RowInt(rows, r, "deleted_rows_count");
		manifest.first_row_id = RowInt(rows, r, "first_row_id");
		auto partitions_column = rows.Find("partitions");
		if (partitions_column) {
			auto &partitions = rows.rows[r][*partitions_column];
			for (idx_t i = 0; !partitions.IsNull() && i < partitions.GetChildCount(); i++) {
				auto field = partitions.GetChild(i);
				IcebergPartitionSummary summary;
				auto contains_null = StructGet(field, "contains_null");
				summary.contains_null = contains_null && !contains_null->IsNull() && contains_null->Get<bool>();
				auto contains_nan = StructGet(field, "contains_nan");
				if (contains_nan && !contains_nan->IsNull()) {
					summary.contains_nan = contains_nan->Get<bool>();
				}
				for (auto bound : {std::make_pair("lower_bound", &summary.lower_bound),
				                   std::make_pair("upper_bound", &summary.upper_bound)}) {
					auto value = StructGet(field, bound.first);
					if (value && !value->IsNull()) {
						*bound.second = std::string(value->Get<blob_t>());
					}
				}
				manifest.partitions.push_back(std::move(summary));
			}
		}
		// a v1 list, or any list of a v1 table, is checked against the table's format version
		if (!rows.Find("sequence_number") || metadata.format_version < 2) {
			ResolveV1ManifestSpec(context, metadata, options.ResolvePath(table.table_location, manifest.manifest_path),
			                      manifest);
		}
		result.push_back(std::move(manifest));
	}
	return result;
}

FileContent ParseFileContent(int64_t content) {
	switch (content) {
	case 0:
		return FileContent::DATA;
	case 1:
		return FileContent::POSITION_DELETES;
	case 2:
		return FileContent::EQUALITY_DELETES;
	default:
		throw InvalidConfigurationException("Unexpected manifest entry content type: " + std::to_string(content));
	}
}

//! Calls `callback` with the field id and the non-NULL value of each entry of a metric map of a data file
template <class CALLBACK>
void ForEachMetric(const std::optional<Value> &metric, CALLBACK &&callback) {
	if (!metric || metric->IsNull()) {
		return;
	}
	// a MAP has its keys and values as alternating children, a LIST its key-value structs
	auto is_map = metric->GetLogicalType().GetTypeId() == LogicalTypeId::MAP;
	for (idx_t i = 0; i < metric->GetChildCount(); i += is_map ? 2 : 1) {
		auto key = is_map ? metric->GetChild(i) : metric->GetChild(i).GetChild(0);
		auto value = is_map ? metric->GetChild(i + 1) : metric->GetChild(i).GetChild(1);
		if (!key.IsNull() && !value.IsNull()) {
			callback(static_cast<int32_t>(GetInt(key)), value);
		}
	}
}

constexpr const char *PARSED_MANIFEST_CACHE_TYPE = "iceberg_parsed_manifest";

//! A decoded manifest, shared by every connection of the database (the original's IcebergParsedManifest)
struct ParsedManifest {
	std::vector<IcebergManifestEntry> entries;
	std::vector<std::pair<std::string, LogicalTypeId>> fields;
};

bool ManifestCacheEnabled(Context &context) {
	auto setting = context.GetConfig().TryGetOption("iceberg_enable_manifest_cache");
	return setting && !setting->value.IsNull() && setting->value.Get<bool>();
}

void CacheKeyPart(std::string &key, const std::string &part) {
	key += std::to_string(part.size()) + ":" + part;
}

//! As the original (ManifestCacheKey): the access scope, the table, the resolved file and its length, and what decoding
//! depends on. The port's entries also inherit sequence numbers, snapshot ids and row ids from the descriptor.
std::string ManifestCacheKey(Context &context, const IcebergResolvedTable &table, const IcebergManifest &manifest,
                             const std::string &path) {
	std::string scope;
	if (path.find("://") != std::string::npos) {
		for (auto type : {"s3", "r2", "gcs", "aws", "http"}) {
			if (auto secret = context.LookupSecret(path, type)) {
				scope = secret->GetStorage() + "." + secret->GetName();
				break;
			}
		}
	}
	auto &metadata = table.metadata;
	std::string key;
	CacheKeyPart(key, scope);
	CacheKeyPart(key, metadata.table_uuid);
	CacheKeyPart(key, table.table_location);
	CacheKeyPart(key, path);
	CacheKeyPart(key, std::to_string(manifest.manifest_length));
	CacheKeyPart(key, std::to_string(manifest.partition_spec_id));
	CacheKeyPart(key, std::to_string(static_cast<int32_t>(manifest.content)));
	CacheKeyPart(key, std::to_string(metadata.format_version));
	CacheKeyPart(key, std::to_string(manifest.sequence_number));
	CacheKeyPart(key, std::to_string(manifest.added_snapshot_id));
	CacheKeyPart(key, manifest.first_row_id ? std::to_string(*manifest.first_row_id) : std::string());
	CacheKeyPart(key, "specs");
	for (auto &spec : metadata.partition_specs) {
		CacheKeyPart(key, std::to_string(spec.first));
		for (auto &field : spec.second.fields) {
			CacheKeyPart(key, std::to_string(field.source_id) + "/" + std::to_string(field.field_id) + "/" +
			                      field.name + "/" + field.transform);
		}
	}
	return key;
}

idx_t EstimateManifestEntries(const std::vector<IcebergManifestEntry> &entries) {
	idx_t size = sizeof(entries) + entries.capacity() * sizeof(IcebergManifestEntry);
	for (auto &entry : entries) {
		auto &file = entry.data_file;
		size += file.file_path.capacity() + file.file_format.capacity() + 2;
		if (file.referenced_data_file) {
			size += file.referenced_data_file->capacity() + 1;
		}
		for (auto &part : file.partition) {
			size += sizeof(part) + part.first.capacity() + (part.second ? part.second->capacity() : 0) + 2;
		}
		size += file.equality_ids.capacity() * sizeof(int32_t) + file.split_offsets.capacity() * sizeof(int64_t);
		constexpr idx_t NODE = 4 * sizeof(void *) + sizeof(int32_t) + sizeof(int64_t);
		size += NODE * (file.column_sizes.size() + file.value_counts.size() + file.null_value_counts.size() +
		                file.nan_value_counts.size());
		for (auto bounds : {&file.lower_bounds, &file.upper_bounds}) {
			for (auto &bound : *bounds) {
				size += NODE + sizeof(std::string) + bound.second.capacity() + 1;
			}
		}
	}
	return size;
}

void LogManifestRead(Context &context, idx_t parses, idx_t entries, idx_t hits, idx_t misses) {
	context.Log(LogLevel::LOG_INFO,
	            "Iceberg metadata phase=manifest_parse scope=avro_scan manifest_parses=" + std::to_string(parses) +
	                " manifest_entries_converted=" + std::to_string(entries),
	            "Iceberg");
	context.Log(LogLevel::LOG_INFO,
	            "Iceberg metadata phase=manifest_cache scope=avro_scan parsed_manifest_hits=" + std::to_string(hits) +
	                " parsed_manifest_misses=" + std::to_string(misses),
	            "Iceberg");
}

std::vector<IcebergManifestEntry> ReadManifest(Context &context, const IcebergResolvedTable &table,
                                               const IcebergManifest &manifest, const IcebergOptions &options,
                                               std::vector<std::pair<std::string, LogicalTypeId>> *fields = nullptr,
                                               Connection *connection = nullptr, std::string *key = nullptr) {
	auto path = options.ResolvePath(table.table_location, manifest.manifest_path);
	// as the original (AvroManifestCache), a manifest file is immutable: a decoded one is reused across queries
	// a read with its own connection runs outside the context's transaction (a commit): it is not cached
	auto cache_enabled = !connection && ManifestCacheEnabled(context);
	std::string cache_key;
	if (cache_enabled) {
		cache_key = ManifestCacheKey(context, table, manifest, path);
		if (key) {
			*key = cache_key;
		}
		if (auto cached = context.GetObjectCache().Get<ParsedManifest>(PARSED_MANIFEST_CACHE_TYPE, cache_key)) {
			LogManifestRead(context, 0, 0, 1, 0);
			if (fields) {
				*fields = cached->fields;
			}
			return cached->entries;
		}
	}
	auto rows = ReadAvro(context, path, connection);
	auto data_file_column = rows.Find("data_file");
	if (!data_file_column) {
		throw InvalidConfigurationException("Manifest " + manifest.manifest_path + " has no 'data_file'");
	}
	auto format_version = table.metadata.format_version;
	std::vector<IcebergManifestEntry> result;
	std::vector<std::pair<std::string, LogicalTypeId>> parsed_fields;
	auto next_row_id = manifest.content == ManifestContent::DATA ? manifest.first_row_id : std::nullopt;
	for (idx_t r = 0; r < rows.rows.size(); r++) {
		if (r == 0) {
			auto type = rows.rows[r][*data_file_column].GetLogicalType();
			for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
				parsed_fields.emplace_back(type.GetStructChildName(i), type.GetStructChildType(i).GetTypeId());
			}
		}
		IcebergManifestEntry entry;
		auto status_value = RowInt(rows, r, "status");
		if (!status_value && rows.Find("status")) {
			throw InvalidConfigurationException("required field 'status' is NULL!");
		}
		auto status = status_value.value_or(1);
		if (status < 0 || status > 2) {
			throw InvalidConfigurationException("Invalid manifest entry status: " + std::to_string(status));
		}
		entry.status = status == 0 ? EntryStatus::EXISTING : status == 2 ? EntryStatus::DELETED : EntryStatus::ADDED;
		entry.snapshot_id = RowInt(rows, r, "snapshot_id").value_or(manifest.added_snapshot_id);
		if (format_version >= 2) {
			// Null sequence numbers are inherited from the manifest
			auto sequence_number = RowInt(rows, r, "sequence_number");
			auto file_sequence_number = RowInt(rows, r, "file_sequence_number");
			entry.sequence_number = sequence_number.value_or(manifest.sequence_number);
			entry.file_sequence_number = file_sequence_number.value_or(manifest.sequence_number);
			entry.sequence_number_missing = !sequence_number && entry.status != EntryStatus::ADDED;
			entry.file_sequence_number_missing = !file_sequence_number && entry.status != EntryStatus::ADDED;
		}
		auto &data_file = rows.rows[r][*data_file_column];
		auto &file = entry.data_file;
		file.content = ParseFileContent(OptInt(StructGet(data_file, "content")).value_or(0));
		file.file_path = OptText(StructGet(data_file, "file_path"));
		file.file_format = OptText(StructGet(data_file, "file_format"));
		auto partition = StructGet(data_file, "partition");
		if (partition && !partition->IsNull() && partition->GetLogicalType().GetTypeId() == LogicalTypeId::STRUCT) {
			auto type = partition->GetLogicalType();
			// Avro names are sanitized, e.g. 'lhs.id' is written 'lhs_x2Eid': the fields follow the spec's order
			auto spec = table.metadata.partition_specs.find(manifest.partition_spec_id);
			auto by_position = spec != table.metadata.partition_specs.end() &&
			                   spec->second.fields.size() == type.GetStructChildCount();
			for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
				auto value = partition->GetChild(i);
				auto name = by_position ? spec->second.fields[i].name : type.GetStructChildName(i);
				file.partition.emplace_back(std::move(name), PartitionValueText(value));
			}
		}
		file.record_count = OptInt(StructGet(data_file, "record_count")).value_or(0);
		file.file_size_in_bytes = OptInt(StructGet(data_file, "file_size_in_bytes")).value_or(0);
		auto equality_ids = StructGet(data_file, "equality_ids");
		if (equality_ids && !equality_ids->IsNull()) {
			for (idx_t i = 0; i < equality_ids->GetChildCount(); i++) {
				file.equality_ids.push_back(static_cast<int32_t>(GetInt(equality_ids->GetChild(i))));
			}
		}
		auto referenced = StructGet(data_file, "referenced_data_file");
		if (referenced && !referenced->IsNull()) {
			file.referenced_data_file = referenced->ToText();
		}
		file.content_offset = OptInt(StructGet(data_file, "content_offset"));
		file.content_size_in_bytes = OptInt(StructGet(data_file, "content_size_in_bytes"));
		file.first_row_id = OptInt(StructGet(data_file, "first_row_id"));
		auto split_offsets = StructGet(data_file, "split_offsets");
		if (split_offsets && !split_offsets->IsNull()) {
			for (idx_t i = 0; i < split_offsets->GetChildCount(); i++) {
				if (!split_offsets->GetChild(i).IsNull()) {
					file.split_offsets.push_back(GetInt(split_offsets->GetChild(i)));
				}
			}
		}
		if (auto sort_order_id = OptInt(StructGet(data_file, "sort_order_id"))) {
			file.sort_order_id = static_cast<int32_t>(*sort_order_id);
		}
		// tombstones never received row ids; the other files inherit theirs in manifest order
		if (!file.first_row_id && next_row_id && entry.status != EntryStatus::DELETED) {
			file.first_row_id = *next_row_id;
			next_row_id = *next_row_id + file.record_count;
		}
		for (auto metric :
		     {std::make_pair("column_sizes", &file.column_sizes), std::make_pair("value_counts", &file.value_counts),
		      std::make_pair("null_value_counts", &file.null_value_counts),
		      std::make_pair("nan_value_counts", &file.nan_value_counts)}) {
			ForEachMetric(StructGet(data_file, metric.first),
			              [&](int32_t field_id, const Value &value) { (*metric.second)[field_id] = GetInt(value); });
		}
		for (auto bound :
		     {std::make_pair("lower_bounds", &file.lower_bounds), std::make_pair("upper_bounds", &file.upper_bounds)}) {
			ForEachMetric(StructGet(data_file, bound.first), [&](int32_t field_id, const Value &value) {
				(*bound.second)[field_id] = std::string(value.Get<blob_t>());
			});
		}
		// as the original, a manifest entry is checked before anything plans with its counts
		if (file.file_path.empty()) {
			throw InvalidConfigurationException("Manifest entry in " + manifest.manifest_path +
			                                    " has an empty file_path");
		}
		if (file.record_count < 0 || file.file_size_in_bytes < 0) {
			throw InvalidConfigurationException("Manifest entry for " + file.file_path +
			                                    " has a negative record_count or file_size_in_bytes");
		}
		for (auto metric : {&file.column_sizes, &file.value_counts, &file.null_value_counts, &file.nan_value_counts}) {
			for (auto &count : *metric) {
				if (count.second < 0) {
					throw InvalidConfigurationException("Manifest entry for " + file.file_path +
					                                    " has a negative count for field " +
					                                    std::to_string(count.first));
				}
			}
		}
		result.push_back(std::move(entry));
	}
	LogManifestRead(context, 1, result.size(), 0, cache_enabled ? 1 : 0);
	if (fields) {
		fields->insert(fields->end(), parsed_fields.begin(), parsed_fields.end());
	}
	if (cache_enabled) {
		auto parsed = std::make_shared<ParsedManifest>();
		parsed->entries = result;
		parsed->fields = std::move(parsed_fields);
		auto size = sizeof(ParsedManifest) + 2 * cache_key.size() + EstimateManifestEntries(parsed->entries);
		context.GetObjectCache().Put(PARSED_MANIFEST_CACHE_TYPE, cache_key, std::move(parsed), size);
	}
	return result;
}

} // namespace

std::shared_ptr<const IcebergNamedRows> ReadManifestListRows(Context &context, const IcebergResolvedTable &table,
                                                             const IcebergSnapshot &snapshot,
                                                             const IcebergOptions &options,
                                                             IcebergManifestListCache *lists) {
	if (snapshot.manifest_list.empty()) {
		throw InvalidConfigurationException("Snapshot must contain either 'manifest-list' or 'manifests'");
	}
	if (lists) {
		if (auto found = lists->Get(snapshot.manifest_list)) {
			return found;
		}
	}
	auto rows = std::make_shared<const IcebergNamedRows>(
	    ReadAvro(context, options.ResolvePath(table.table_location, snapshot.manifest_list), nullptr, true));
	if (lists) {
		lists->Put(snapshot.manifest_list, rows);
	}
	return rows;
}

std::vector<IcebergManifest> ReadSnapshotManifestList(Context &context, const IcebergResolvedTable &table,
                                                      const IcebergSnapshot &snapshot, const IcebergOptions &options,
                                                      IcebergManifestListCache *lists) {
	return ReadManifestList(context, table, snapshot, options, lists);
}

IcebergManifestWithEntries ReadManifestWithEntries(Context &context, const IcebergResolvedTable &table,
                                                   IcebergManifest manifest, const IcebergOptions &options,
                                                   Connection *connection) {
	IcebergManifestWithEntries result;
	result.entries =
	    ReadManifest(context, table, manifest, options, &result.data_file_fields, connection, &result.cache_key);
	result.manifest = std::move(manifest);
	return result;
}

std::vector<IcebergManifestWithEntries> ReadSnapshotManifests(Context &context, const IcebergResolvedTable &table,
                                                              const IcebergSnapshot &snapshot,
                                                              const IcebergOptions &options) {
	if (!snapshot.sequence_number) {
		throw InvalidConfigurationException("snapshot.sequence_number is not set");
	}
	std::vector<IcebergManifestWithEntries> result;
	for (auto &manifest : ReadManifestList(context, table, snapshot, options)) {
		IcebergManifestWithEntries entry;
		entry.entries = ReadManifest(context, table, manifest, options, &entry.data_file_fields);
		entry.manifest = std::move(manifest);
		result.push_back(std::move(entry));
	}
	return result;
}

} // namespace iceberg_v2
