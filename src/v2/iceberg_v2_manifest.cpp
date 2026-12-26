#include "iceberg_v2.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <limits>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <mutex>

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
                           IcebergManifest &manifest, Connection *connection = nullptr) {
	std::optional<Connection> own;
	if (!connection) {
		own.emplace(context.ConnectInTransaction());
		connection = &*own;
	}
	std::map<std::string, std::string> keys;
	for (auto &row : FetchAll(
	         connection->Execute("SELECT key::VARCHAR, value::VARCHAR FROM avro_metadata(" + SQLString(path) + ")"))) {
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
                                              IcebergManifestListCache *lists = nullptr,
                                              Connection *connection = nullptr) {
	auto &metadata = table.metadata;
	std::vector<IcebergManifest> result;
	if (!snapshot.manifests.empty()) {
		// A v1 snapshot that lists its manifests itself
		for (auto &path : snapshot.manifests) {
			IcebergManifest manifest;
			manifest.manifest_path = path;
			manifest.partition_spec_id = metadata.default_spec_id;
			manifest.added_snapshot_id = snapshot.snapshot_id;
			ResolveV1ManifestSpec(context, metadata, options.ResolvePath(table.table_location, path), manifest,
			                      connection);
			result.push_back(std::move(manifest));
		}
		return result;
	}
	auto list = ReadManifestListRows(context, table, snapshot, options, lists, connection);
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
			                      manifest, connection);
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

} // namespace

//===--------------------------------------------------------------------===//
// V4: Mumbling bitmaps (https://iceberg.apache.org/mumbling-spec/)
//===--------------------------------------------------------------------===//
namespace {

constexpr uint32_t MUMBLING_CONTAINER_BITS = 256;
constexpr uint8_t MUMBLING_DENSE_BYTES = MUMBLING_CONTAINER_BITS / 8;
constexpr idx_t MUMBLING_MAX_CONTAINERS = MUMBLING_MAX_POSITIONS / MUMBLING_CONTAINER_BITS;
constexpr idx_t MUMBLING_PFOR_CHUNK_SIZE = 256;

struct BitmapBytes {
	const uint8_t *data;
	idx_t size;

	const uint8_t *Read(idx_t count) {
		if (count > size) {
			throw InvalidInputException("Truncated Mumbling bitmap");
		}
		auto result = data;
		data += count;
		size -= count;
		return result;
	}
};

idx_t PackedSize(idx_t count, uint8_t width) {
	return (count * width + 7) / 8;
}

//! Reads values of a bit width, most significant bit first
struct PackedReader {
	const uint8_t *data;
	idx_t bit = 0;

	uint8_t Read(uint8_t width) {
		uint32_t value = 0;
		for (uint8_t i = 0; i < width; i++, bit++) {
			value = (value << 1) | ((data[bit / 8] >> (7 - bit % 8)) & 1);
		}
		return static_cast<uint8_t>(value);
	}
};

//! Each PFOR chunk stores the low bits of all descriptors, then the offsets and high bits of exceptions
void ReadDescriptorChunk(BitmapBytes &input, uint8_t *lengths, idx_t count) {
	auto header = input.Read(3);
	const uint8_t low_width = header[0] & 0x0f;
	const uint8_t high_width = header[0] >> 4;
	const auto exceptions = header[1];
	const auto base = header[2];
	if (low_width + high_width > 8 || exceptions > count || (exceptions && !high_width)) {
		throw InvalidInputException("Invalid PFOR chunk header in Mumbling bitmap");
	}
	PackedReader low_bits {input.Read(PackedSize(count, low_width))};
	for (idx_t i = 0; i < count; i++) {
		lengths[i] = low_bits.Read(low_width);
	}
	auto offsets = input.Read(exceptions);
	PackedReader high_bits {input.Read(PackedSize(exceptions, high_width))};
	for (idx_t e = 0; e < exceptions; e++) {
		auto offset = offsets[e];
		auto high = high_bits.Read(high_width);
		if (offset >= count || !high || (lengths[offset] >> low_width) != 0) {
			throw InvalidInputException("Invalid PFOR exception in Mumbling bitmap");
		}
		lengths[offset] |= static_cast<uint8_t>(high << low_width);
	}
	for (idx_t i = 0; i < count; i++) {
		const int descriptor = base + lengths[i];
		if (descriptor >= 2 * MUMBLING_DENSE_BYTES) {
			throw InvalidInputException("Unknown Mumbling bitmap container descriptor " + std::to_string(descriptor));
		}
		// the low five bits of a dense descriptor are ignored
		lengths[i] = static_cast<uint8_t>(std::min<int>(descriptor, MUMBLING_DENSE_BYTES));
	}
}

void ReadContainer(BitmapBytes &input, uint32_t first_position, uint8_t length, std::vector<uint32_t> &result) {
	auto container = input.Read(length);
	if (length == MUMBLING_DENSE_BYTES) {
		idx_t count = 0;
		for (uint32_t bit = 0; bit < MUMBLING_CONTAINER_BITS; bit++) {
			if (container[bit / 8] & (0x80 >> (bit % 8))) {
				result.push_back(first_position + bit);
				count++;
			}
		}
		if (count < MUMBLING_DENSE_BYTES) {
			throw InvalidInputException("Dense Mumbling bitmap container has fewer than 32 set bits");
		}
		return;
	}
	for (idx_t i = 0; i < length; i++) {
		if (i && container[i] <= container[i - 1]) {
			throw InvalidInputException("Mumbling bitmap sparse positions must be strictly increasing");
		}
		result.push_back(first_position + container[i]);
	}
}

//! Appends the low `width` bits of each value, most significant bit first, padding the last byte with zeros
void WritePacked(std::string &output, const uint8_t *values, idx_t count, uint8_t width) {
	if (!width) {
		return;
	}
	const unsigned mask = (1U << width) - 1;
	unsigned pending = 0;
	unsigned bits = 0;
	for (idx_t i = 0; i < count; i++) {
		pending = (pending << width) | (values[i] & mask);
		bits += width;
		if (bits >= 8) {
			bits -= 8;
			output.push_back(static_cast<char>(pending >> bits));
		}
	}
	if (bits) {
		output.push_back(static_cast<char>(pending << (8 - bits)));
	}
}

uint8_t BitWidth(uint8_t value) {
	uint8_t width = 0;
	while (value) {
		width++;
		value >>= 1;
	}
	return width;
}

void WriteDescriptorChunk(std::string &output, const uint8_t *lengths, idx_t count) {
	auto bounds = std::minmax_element(lengths, lengths + count);
	const auto base = *bounds.first;
	const auto max_width = BitWidth(static_cast<uint8_t>(*bounds.second - base));
	uint8_t values[MUMBLING_PFOR_CHUNK_SIZE];
	for (idx_t i = 0; i < count; i++) {
		values[i] = static_cast<uint8_t>(lengths[i] - base);
	}
	// minimize the combined primary, exception offset and exception value arrays; like Iceberg Java, prefer the wider
	// primary on a tie
	uint8_t low_width = 0;
	idx_t best_size = std::numeric_limits<idx_t>::max();
	for (uint8_t width = 0; width <= max_width; width++) {
		const idx_t exceptions = static_cast<idx_t>(
		    std::count_if(values, values + count, [width](uint8_t v) { return v >= (1U << width); }));
		const auto size = PackedSize(count, width) + exceptions + PackedSize(exceptions, max_width - width);
		if (size <= best_size) {
			best_size = size;
			low_width = width;
		}
	}
	const uint8_t high_width = max_width - low_width;
	uint8_t offsets[MUMBLING_PFOR_CHUNK_SIZE];
	uint8_t high_bits[MUMBLING_PFOR_CHUNK_SIZE];
	idx_t exceptions = 0;
	for (idx_t i = 0; i < count; i++) {
		if (values[i] >> low_width) {
			offsets[exceptions] = static_cast<uint8_t>(i);
			high_bits[exceptions++] = static_cast<uint8_t>(values[i] >> low_width);
		}
	}
	output.push_back(static_cast<char>((high_width << 4) | low_width));
	output.push_back(static_cast<char>(exceptions));
	output.push_back(static_cast<char>(base));
	WritePacked(output, values, count, low_width);
	output.append(reinterpret_cast<const char *>(offsets), exceptions);
	WritePacked(output, high_bits, exceptions, high_width);
}

} // namespace

std::vector<uint32_t> DecodeMumblingBitmap(const std::string &bytes) {
	BitmapBytes input {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()};
	auto header = input.Read(6);
	if (header[0] != 1) {
		throw InvalidInputException("Unsupported Mumbling bitmap version " + std::to_string(header[0]));
	}
	const uint32_t cardinality = header[1] | (header[2] << 8) | (header[3] << 16);
	const uint32_t container_count = header[4] | (header[5] << 8);
	if (container_count > MUMBLING_MAX_CONTAINERS || cardinality > container_count * MUMBLING_CONTAINER_BITS) {
		throw InvalidInputException("Invalid Mumbling bitmap header (" + std::to_string(container_count) +
		                            " containers, cardinality " + std::to_string(cardinality) + ")");
	}
	std::vector<uint8_t> lengths(container_count);
	for (idx_t i = 0; i < lengths.size(); i += MUMBLING_PFOR_CHUNK_SIZE) {
		ReadDescriptorChunk(input, lengths.data() + i, std::min<idx_t>(MUMBLING_PFOR_CHUNK_SIZE, lengths.size() - i));
	}
	std::vector<uint32_t> result;
	for (uint32_t i = 0; i < container_count; i++) {
		if (lengths[i]) {
			ReadContainer(input, i * MUMBLING_CONTAINER_BITS, lengths[i], result);
		}
	}
	if (input.size != 0) {
		throw InvalidInputException("Trailing bytes in Mumbling bitmap");
	}
	if (result.size() != cardinality) {
		throw InvalidInputException("Mumbling bitmap cardinality does not match its containers");
	}
	return result;
}

std::string EncodeMumblingBitmap(const std::vector<uint32_t> &positions) {
	if (!positions.empty() && positions.back() >= MUMBLING_MAX_POSITIONS) {
		throw InvalidInputException("Mumbling bitmap positions must be between 0 and " +
		                            std::to_string(MUMBLING_MAX_POSITIONS - 1));
	}
	const uint32_t container_count = positions.empty() ? 0 : positions.back() / MUMBLING_CONTAINER_BITS + 1;
	const auto cardinality = static_cast<uint32_t>(positions.size());
	std::string output {1,
	                    static_cast<char>(cardinality),
	                    static_cast<char>(cardinality >> 8),
	                    static_cast<char>(cardinality >> 16),
	                    static_cast<char>(container_count),
	                    static_cast<char>(container_count >> 8)};
	std::vector<uint8_t> lengths(container_count);
	std::string payload;
	idx_t next = 0;
	for (uint32_t i = 0; i < container_count; i++) {
		uint8_t offsets[MUMBLING_CONTAINER_BITS];
		idx_t count = 0;
		while (next < positions.size() && positions[next] / MUMBLING_CONTAINER_BITS == i) {
			offsets[count++] = static_cast<uint8_t>(positions[next++]);
		}
		if (count < MUMBLING_DENSE_BYTES) {
			lengths[i] = static_cast<uint8_t>(count);
			payload.append(reinterpret_cast<const char *>(offsets), count);
		} else {
			lengths[i] = MUMBLING_DENSE_BYTES;
			uint8_t dense[MUMBLING_DENSE_BYTES] {};
			for (idx_t j = 0; j < count; j++) {
				dense[offsets[j] / 8] |= static_cast<uint8_t>(0x80 >> (offsets[j] % 8));
			}
			payload.append(reinterpret_cast<const char *>(dense), MUMBLING_DENSE_BYTES);
		}
	}
	for (idx_t i = 0; i < lengths.size(); i += MUMBLING_PFOR_CHUNK_SIZE) {
		WriteDescriptorChunk(output, lengths.data() + i, std::min<idx_t>(MUMBLING_PFOR_CHUNK_SIZE, lengths.size() - i));
	}
	output += payload;
	return output;
}

bool IcebergRootReference::IsMasked(idx_t position) const {
	return position < MUMBLING_MAX_POSITIONS &&
	       std::binary_search(masked_positions.begin(), masked_positions.end(), static_cast<uint32_t>(position));
}

//===--------------------------------------------------------------------===//
// V4: Parquet manifests, read by Iceberg field ID
//===--------------------------------------------------------------------===//
namespace {

namespace tracked_file {
constexpr int32_t CONTENT_TYPE = 134;
constexpr int32_t TRACKING = 147;
constexpr int32_t LOCATION = 100;
constexpr int32_t FILE_FORMAT = 101;
constexpr int32_t FILE_SIZE = 104;
constexpr int32_t RECORD_COUNT = 103;
constexpr int32_t KEY_METADATA = 131;
constexpr int32_t SPLIT_OFFSETS = 132;
constexpr int32_t SPEC_ID = 141;
constexpr int32_t PARTITION = 102;
constexpr int32_t SORT_ORDER_ID = 140;
constexpr int32_t CONTENT_STATS = 146;
constexpr int32_t TIGHT_STATS = 151;
constexpr int32_t MANIFEST_INFO = 150;
constexpr int32_t DELETION_VECTOR = 148;
constexpr int32_t COLUMN_FILES = 158;
//! Within the tracking struct
constexpr int32_t STATUS = 0;
constexpr int32_t SNAPSHOT_ID = 1;
constexpr int32_t SEQUENCE_NUMBER = 3;
constexpr int32_t FILE_SEQUENCE_NUMBER = 4;
constexpr int32_t FIRST_ROW_ID = 142;
constexpr int32_t SNAPSHOT_TIMESTAMP = 8;
//! content_type
constexpr int32_t DATA = 0;
constexpr int32_t DATA_MANIFEST = 3;
constexpr int32_t DELETE_MANIFEST = 4;
} // namespace tracked_file

constexpr int32_t PARQUET_MANIFEST_FORMAT_VERSION = 4;
constexpr int32_t AVRO_MANIFEST_INFO_FORMAT_VERSION = 0;

enum class TrackingStatus : uint8_t { EXISTING = 0, ADDED = 1, DELETED = 2, REPLACED = 3, MODIFIED = 4 };

const char *TypeIdName(LogicalTypeId type) {
	switch (type) {
	case LogicalTypeId::INTEGER:
		return "INTEGER";
	case LogicalTypeId::BIGINT:
		return "BIGINT";
	case LogicalTypeId::VARCHAR:
		return "VARCHAR";
	case LogicalTypeId::BLOB:
		return "BLOB";
	case LogicalTypeId::BOOLEAN:
		return "BOOLEAN";
	case LogicalTypeId::DOUBLE:
		return "DOUBLE";
	case LogicalTypeId::STRUCT:
		return "STRUCT";
	case LogicalTypeId::LIST:
		return "LIST";
	case LogicalTypeId::TIMESTAMP_TZ:
		return "TIMESTAMP WITH TIME ZONE";
	default:
		return "UNKNOWN";
	}
}

//! The Parquet field IDs of one struct, or of the element of a list
struct FieldSchema {
	std::unordered_map<int32_t, idx_t> indexes;
	std::vector<FieldSchema> children;
	//! The children, also those without a field ID
	idx_t child_count = 0;
};

//! A struct and its physical schema: all accesses, also nested stats and list elements, use Iceberg field IDs
struct Record {
	const FieldSchema *schema;
	std::vector<Value> values;

	const Value *Find(int32_t id) const {
		auto entry = schema->indexes.find(id);
		return entry == schema->indexes.end() ? nullptr : &values[entry->second];
	}
	bool IsNull(int32_t id) const {
		auto value = Find(id);
		return !value || value->IsNull();
	}
	static void CheckType(const Value *value, int32_t id, LogicalTypeId type) {
		if (!value || value->IsNull() || value->GetLogicalType().GetTypeId() != type) {
			throw InvalidInputException("Parquet manifest field " + std::to_string(id) + " requires a non-null " +
			                            TypeIdName(type));
		}
	}
	int32_t RequiredInt(int32_t id) const {
		auto value = Find(id);
		CheckType(value, id, LogicalTypeId::INTEGER);
		return value->Get<int32_t>();
	}
	int64_t RequiredBigint(int32_t id) const {
		auto value = Find(id);
		CheckType(value, id, LogicalTypeId::BIGINT);
		return value->Get<int64_t>();
	}
	std::string RequiredString(int32_t id) const {
		auto value = Find(id);
		CheckType(value, id, LogicalTypeId::VARCHAR);
		return value->ToText();
	}
	std::optional<int32_t> OptionalInt(int32_t id) const {
		return IsNull(id) ? std::nullopt : std::optional<int32_t>(RequiredInt(id));
	}
	std::optional<int64_t> OptionalBigint(int32_t id) const {
		return IsNull(id) ? std::nullopt : std::optional<int64_t>(RequiredBigint(id));
	}
	std::optional<bool> OptionalBool(int32_t id) const {
		if (IsNull(id)) {
			return std::nullopt;
		}
		auto value = Find(id);
		CheckType(value, id, LogicalTypeId::BOOLEAN);
		return value->Get<bool>();
	}
	template <class T>
	T Count(int32_t id) const {
		int64_t value;
		if (std::is_same<T, int32_t>::value) {
			value = RequiredInt(id);
		} else {
			value = RequiredBigint(id);
		}
		if (value < 0) {
			throw InvalidInputException("Negative count in Parquet manifest field " + std::to_string(id));
		}
		return static_cast<T>(value);
	}
	bool HasBytes(int32_t id) const {
		if (IsNull(id)) {
			return false;
		}
		CheckType(Find(id), id, LogicalTypeId::BLOB);
		return true;
	}
	std::optional<std::vector<uint32_t>> Positions(int32_t id, int64_t record_count) const {
		if (!HasBytes(id)) {
			return std::nullopt;
		}
		auto bitmap = DecodeMumblingBitmap(std::string(Find(id)->Get<blob_t>()));
		if (!bitmap.empty() && static_cast<int64_t>(bitmap.back()) >= record_count) {
			throw InvalidInputException("Position " + std::to_string(bitmap.back()) + " in manifest field " +
			                            std::to_string(id) + " exceeds the last entry (record_count " +
			                            std::to_string(record_count) + ")");
		}
		return bitmap;
	}
	const FieldSchema &ChildSchema(int32_t id) const {
		return schema->children[schema->indexes.at(id)];
	}
	static std::vector<Value> Children(const Value &value) {
		std::vector<Value> result;
		for (idx_t i = 0; i < value.GetChildCount(); i++) {
			result.push_back(value.GetChild(i));
		}
		return result;
	}
	Record Struct(int32_t id) const {
		auto value = Find(id);
		CheckType(value, id, LogicalTypeId::STRUCT);
		return {&ChildSchema(id), Children(*value)};
	}
	template <class FUNC>
	void ForEachElement(int32_t list_id, int32_t element_id, LogicalTypeId type, FUNC read) const {
		auto list = Find(list_id);
		CheckType(list, list_id, LogicalTypeId::LIST);
		auto &elements = ChildSchema(list_id);
		auto element = elements.indexes.find(element_id);
		if (element == elements.indexes.end()) {
			throw InvalidInputException("Parquet manifest list " + std::to_string(list_id) +
			                            " requires element field ID " + std::to_string(element_id));
		}
		auto &element_schema = elements.children[element->second];
		for (idx_t i = 0; i < list->GetChildCount(); i++) {
			auto value = list->GetChild(i);
			CheckType(&value, element_id, type);
			read(value, element_schema);
		}
	}
};

//! A bound in the binary single-value serialization of its own type
struct TypedBound {
	LogicalTypeId type;
	std::string bytes;
};

//! The decoded content statistics of one field
struct FieldStats {
	std::optional<TypedBound> lower_bound;
	std::optional<TypedBound> upper_bound;
	std::optional<int64_t> value_count;
	std::optional<int64_t> null_value_count;
	std::optional<int64_t> nan_value_count;
};

struct Tracking {
	bool IsLive() const {
		return status != TrackingStatus::DELETED && status != TrackingStatus::REPLACED;
	}
	TrackingStatus status = TrackingStatus::EXISTING;
	std::optional<int64_t> snapshot_id;
	std::optional<int64_t> sequence_number;
	std::optional<int64_t> file_sequence_number;
	std::optional<int64_t> first_row_id;
};

struct ManifestInfo {
	std::vector<uint32_t> dv;
	int32_t format_version = 0;
	int32_t added_files_count = 0;
	int32_t existing_files_count = 0;
	int32_t modified_files_count = 0;
	int32_t deleted_files_count = 0;
	int32_t replaced_files_count = 0;
	int64_t added_rows_count = 0;
	int64_t existing_rows_count = 0;
	int64_t modified_rows_count = 0;
	int64_t deleted_rows_count = 0;
	int64_t replaced_rows_count = 0;
	int64_t min_sequence_number = 0;
};

//! One tracked_file of a root or leaf manifest, as stored
struct TrackedFile {
	int32_t content = tracked_file::DATA;
	std::string location;
	std::string file_format;
	int64_t file_size_in_bytes = 0;
	int64_t record_count = 0;
	bool encrypted = false;
	std::optional<std::vector<int64_t>> split_offsets;
	std::optional<int32_t> spec_id;
	//! By partition field ID: the value as text, and the days of a DATE
	struct PartitionValue {
		int32_t field_id = 0;
		std::optional<std::string> text;
		std::optional<int32_t> date_days;
	};
	std::optional<std::vector<PartitionValue>> partition;
	std::optional<int32_t> sort_order_id;
	//! By table field ID
	std::optional<std::map<int32_t, FieldStats>> content_stats;
	std::optional<bool> tight_stats;
	Tracking tracking;
	//! DATA: the colocated deletion vector
	bool has_deletion_vector = false;
	std::string dv_location;
	int64_t dv_offset = 0;
	int64_t dv_size_in_bytes = 0;
	int64_t dv_cardinality = 0;
	bool dv_encrypted = false;
	bool has_column_files = false;
	//! Manifest references
	ManifestInfo manifest_info;
	bool parquet_target = false;
};

struct ParsedV4Manifest {
	int32_t schema_id = 0;
	std::vector<TrackedFile> entries;
};

std::optional<int32_t> StatsFieldId(int32_t base) {
	if (base == 9000) {
		return LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID;
	}
	if (base == 9200) {
		return ROW_ID_FIELD_ID;
	}
	if (base >= 10000 && base < 200000000 && (base - 10000) % 200 == 0) {
		return (base - 10000) / 200;
	}
	return std::nullopt;
}

template <class T>
std::string LittleEndianBytes(T value) {
	std::string bytes(sizeof(T), '\0');
	std::memcpy(&bytes[0], &value, sizeof(T));
	return bytes;
}

//! A bound value in the binary single-value serialization of its type, nullopt for a type the port does not prune by
std::optional<std::string> SerializeBound(const Value &value) {
	switch (value.GetLogicalType().GetTypeId()) {
	case LogicalTypeId::BOOLEAN:
		return std::string(1, value.Get<bool>() ? '\1' : '\0');
	case LogicalTypeId::INTEGER:
		return LittleEndianBytes<int32_t>(value.Get<int32_t>());
	case LogicalTypeId::BIGINT:
		return LittleEndianBytes<int64_t>(value.Get<int64_t>());
	case LogicalTypeId::FLOAT: {
		auto number = value.Get<float>();
		return std::isnan(number) ? std::nullopt : std::optional<std::string>(LittleEndianBytes<float>(number));
	}
	case LogicalTypeId::DOUBLE: {
		auto number = value.Get<double>();
		return std::isnan(number) ? std::nullopt : std::optional<std::string>(LittleEndianBytes<double>(number));
	}
	case LogicalTypeId::DATE:
		return LittleEndianBytes<int32_t>(value.Get<date_t>().days);
	case LogicalTypeId::TIME:
		return LittleEndianBytes<int64_t>(value.Get<dtime_t>().micros);
	case LogicalTypeId::TIMESTAMP:
		return LittleEndianBytes<int64_t>(value.Get<timestamp_t>().micros);
	case LogicalTypeId::TIMESTAMP_TZ:
		return LittleEndianBytes<int64_t>(value.Get<timestamp_tz_t>().micros);
	case LogicalTypeId::TIMESTAMP_NS:
		return LittleEndianBytes<int64_t>(value.Get<timestamp_ns_t>().nanos);
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return LittleEndianBytes<int64_t>(value.Get<timestamp_tz_ns_t>().nanos);
	case LogicalTypeId::VARCHAR:
		return value.ToText();
	case LogicalTypeId::BLOB:
		return std::string(value.Get<blob_t>());
	default:
		return std::nullopt;
	}
}

std::optional<TypedBound> ReadBound(const Record &stats, int32_t id, int32_t first_coordinate) {
	auto bound = stats.Find(id);
	if (!bound || bound->IsNull()) {
		return std::nullopt;
	}
	auto type = bound->GetLogicalType().GetTypeId();
	if (type != LogicalTypeId::STRUCT) {
		auto bytes = SerializeBound(*bound);
		return bytes ? std::optional<TypedBound>(TypedBound {type, std::move(*bytes)}) : std::nullopt;
	}
	// geo bounds are structs of coordinates; they are validated, but bound nothing the port prunes by
	auto geo = stats.Struct(id);
	for (int32_t i = 0; i < 4; i++) {
		auto coordinate = geo.Find(first_coordinate + i);
		if (i < 2 || (coordinate && !coordinate->IsNull())) {
			Record::CheckType(coordinate, first_coordinate + i, LogicalTypeId::DOUBLE);
		}
	}
	return std::nullopt;
}

void ReadStats(const Record &stats, std::map<int32_t, FieldStats> &result) {
	for (auto &column : stats.schema->indexes) {
		auto base = column.first;
		auto field_id = StatsFieldId(base);
		if (!field_id || stats.IsNull(base)) {
			continue;
		}
		auto field = stats.Struct(base);
		auto &out = result[*field_id];
		out.lower_bound = ReadBound(field, base + 1, base + 10);
		out.upper_bound = ReadBound(field, base + 2, base + 14);
		out.value_count = field.OptionalBigint(base + 3);
		out.null_value_count = field.OptionalBigint(base + 4);
		out.nan_value_count = field.OptionalBigint(base + 5);
		(void)field.OptionalBigint(base + 6);
	}
}

void ReadFields(const Record &row, TrackedFile &out) {
	using namespace tracked_file;
	out.location = row.RequiredString(LOCATION);
	out.file_format = row.RequiredString(FILE_FORMAT);
	out.file_size_in_bytes = row.Count<int64_t>(FILE_SIZE);
	out.record_count = row.Count<int64_t>(RECORD_COUNT);
	out.encrypted = row.HasBytes(KEY_METADATA);
	if (!row.IsNull(SPLIT_OFFSETS)) {
		auto &offsets = out.split_offsets.emplace();
		row.ForEachElement(SPLIT_OFFSETS, 133, LogicalTypeId::BIGINT, [&](const Value &element, const FieldSchema &) {
			auto offset = element.Get<int64_t>();
			if (offset < 0 || (!offsets.empty() && offset < offsets.back())) {
				throw InvalidInputException("Invalid split_offsets in Parquet manifest");
			}
			offsets.push_back(offset);
		});
	}
	out.spec_id = row.OptionalInt(SPEC_ID);
	if (!row.IsNull(PARTITION)) {
		auto partition = row.Struct(PARTITION);
		if (partition.schema->indexes.size() != partition.values.size()) {
			throw InvalidInputException("Missing partition field ID in Parquet manifest");
		}
		std::vector<TrackedFile::PartitionValue> fields(partition.values.size());
		for (auto &field : partition.schema->indexes) {
			auto &value = partition.values[field.second];
			auto &out_field = fields[field.second];
			out_field.field_id = field.first;
			out_field.text = PartitionValueText(value);
			if (!value.IsNull() && value.GetLogicalType().GetTypeId() == LogicalTypeId::DATE) {
				out_field.date_days = value.Get<date_t>().days;
			}
		}
		out.partition = std::move(fields);
	}
	out.sort_order_id = row.OptionalInt(SORT_ORDER_ID);
	if (!row.IsNull(CONTENT_STATS)) {
		ReadStats(row.Struct(CONTENT_STATS), out.content_stats.emplace());
	}
	out.tight_stats = row.OptionalBool(TIGHT_STATS);
}

Tracking ReadTracking(const Record &tracking, bool root, bool needs_row_id) {
	using namespace tracked_file;
	Tracking result;
	auto status = tracking.RequiredInt(STATUS);
	if (status < 0 || status > static_cast<int32_t>(TrackingStatus::MODIFIED)) {
		throw InvalidInputException("Unknown Parquet manifest tracking status " + std::to_string(status));
	}
	result.status = static_cast<TrackingStatus>(status);
	result.snapshot_id = tracking.OptionalBigint(SNAPSHOT_ID);
	(void)tracking.OptionalBigint(5);
	result.sequence_number = tracking.OptionalBigint(SEQUENCE_NUMBER);
	result.file_sequence_number = tracking.OptionalBigint(FILE_SEQUENCE_NUMBER);
	result.first_row_id = tracking.OptionalBigint(FIRST_ROW_ID);
	if (!tracking.IsNull(SNAPSHOT_TIMESTAMP)) {
		Record::CheckType(tracking.Find(SNAPSHOT_TIMESTAMP), SNAPSHOT_TIMESTAMP, LogicalTypeId::TIMESTAMP_TZ);
	}
	if (result.sequence_number.value_or(0) < 0 || result.file_sequence_number.value_or(0) < 0 ||
	    result.first_row_id.value_or(0) < 0) {
		throw InvalidInputException("Parquet manifest tracking requires nonnegative sequence numbers and first_row_id");
	}
	if (root && (!result.snapshot_id || !result.sequence_number || !result.file_sequence_number ||
	             (needs_row_id && !result.first_row_id))) {
		throw InvalidInputException("Missing tracking identity in Parquet root manifest");
	}
	return result;
}

//! Whether the entry carries column files, which are checked as they are read
bool ReadColumnFiles(const Record &row) {
	using namespace tracked_file;
	if (row.IsNull(COLUMN_FILES)) {
		return false;
	}
	bool any = false;
	std::unordered_map<int32_t, idx_t> field_owners;
	idx_t file_index = 0;
	row.ForEachElement(COLUMN_FILES, 159, LogicalTypeId::STRUCT, [&](const Value &element, const FieldSchema &schema) {
		Record column {&schema, Record::Children(element)};
		(void)column.RequiredString(160);
		column.ForEachElement(161, 162, LogicalTypeId::INTEGER, [&](const Value &id, const FieldSchema &) {
			auto field_id = id.Get<int32_t>();
			auto owner = field_owners.emplace(field_id, file_index);
			if (!owner.second && owner.first->second != file_index) {
				throw InvalidInputException("Field ID " + std::to_string(field_id) +
				                            " belongs to multiple column files in Parquet manifest");
			}
		});
		(void)column.RequiredString(163);
		(void)column.Count<int64_t>(164);
		(void)column.HasBytes(165);
		file_index++;
		any = true;
	});
	return any;
}

TrackedFile ReadDataFile(const Record &row, bool root) {
	using namespace tracked_file;
	TrackedFile file;
	auto tracking = row.Struct(TRACKING);
	if (!row.IsNull(MANIFEST_INFO) || !tracking.IsNull(6) || !tracking.IsNull(7)) {
		throw InvalidInputException("Parquet manifest data entry carries manifest-only metadata");
	}
	ReadFields(row, file);
	file.tracking = ReadTracking(tracking, root, true);
	if (!row.IsNull(DELETION_VECTOR)) {
		auto dv = row.Struct(DELETION_VECTOR);
		file.has_deletion_vector = true;
		file.dv_location = dv.RequiredString(155);
		file.dv_offset = dv.Count<int64_t>(144);
		file.dv_size_in_bytes = dv.Count<int64_t>(145);
		file.dv_cardinality = dv.Count<int64_t>(156);
		file.dv_encrypted = dv.HasBytes(149);
	}
	file.has_column_files = ReadColumnFiles(row);
	return file;
}

bool Overlaps(const std::vector<uint32_t> &a, const std::vector<uint32_t> &b) {
	idx_t i = 0, j = 0;
	while (i < a.size() && j < b.size()) {
		if (a[i] == b[j]) {
			return true;
		}
		if (a[i] < b[j]) {
			i++;
		} else {
			j++;
		}
	}
	return false;
}

void ReadManifestRef(const Record &row, const Record &info, bool data_manifest, TrackedFile &ref) {
	using namespace tracked_file;
	if (!row.IsNull(DELETION_VECTOR)) {
		throw InvalidInputException("A manifest reference cannot carry a row deletion vector");
	}
	ReadFields(row, ref);
	auto tracking = row.Struct(TRACKING);
	ref.tracking = ReadTracking(tracking, true, data_manifest);
	if (!data_manifest && ref.tracking.first_row_id) {
		throw InvalidInputException("Delete manifest '" + ref.location + "' must have a null first_row_id");
	}
	auto deleted = tracking.Positions(6, ref.record_count);
	auto replaced = tracking.Positions(7, ref.record_count);
	auto &out = ref.manifest_info;
	auto dv = info.Positions(522, ref.record_count);
	if (dv) {
		out.dv = std::move(*dv);
	}
	if (deleted && replaced && Overlaps(*deleted, *replaced)) {
		throw InvalidInputException("Manifest deleted_positions and replaced_positions overlap in '" + ref.location +
		                            "'");
	}
	auto covered_by_dv = [&](const std::optional<std::vector<uint32_t>> &positions) {
		return !positions || positions->empty() ||
		       std::includes(out.dv.begin(), out.dv.end(), positions->begin(), positions->end());
	};
	if (!covered_by_dv(deleted) || !covered_by_dv(replaced)) {
		throw InvalidInputException("Manifest changed positions must be present in manifest_info.dv for '" +
		                            ref.location + "'");
	}
	out.added_files_count = info.Count<int32_t>(504);
	out.existing_files_count = info.Count<int32_t>(505);
	out.modified_files_count = info.Count<int32_t>(525);
	out.deleted_files_count = info.Count<int32_t>(506);
	out.replaced_files_count = info.Count<int32_t>(523);
	if (int64_t(out.added_files_count) + out.existing_files_count + out.modified_files_count + out.deleted_files_count +
	        out.replaced_files_count !=
	    ref.record_count) {
		throw InvalidInputException("Parquet manifest file counts do not sum to record_count for '" + ref.location +
		                            "'");
	}
	out.added_rows_count = info.Count<int64_t>(512);
	out.existing_rows_count = info.Count<int64_t>(513);
	out.modified_rows_count = info.Count<int64_t>(526);
	out.deleted_rows_count = info.Count<int64_t>(514);
	out.replaced_rows_count = info.Count<int64_t>(524);
	out.min_sequence_number = info.Count<int64_t>(516);
}

TrackedFile ReadRootEntry(const Record &row) {
	using namespace tracked_file;
	auto content = row.RequiredInt(CONTENT_TYPE);
	if (content == DATA) {
		return ReadDataFile(row, true);
	}
	if (content != DATA_MANIFEST && content != DELETE_MANIFEST) {
		throw InvalidInputException("Unknown Parquet root manifest content_type " + std::to_string(content));
	}
	auto info = row.Struct(MANIFEST_INFO);
	auto version = info.RequiredInt(521);
	auto format = row.RequiredString(FILE_FORMAT);
	bool parquet = version == PARQUET_MANIFEST_FORMAT_VERSION && Lower(format) == "parquet" && content == DATA_MANIFEST;
	bool avro = version == AVRO_MANIFEST_INFO_FORMAT_VERSION && Lower(format) == "avro";
	if (!parquet && !avro) {
		throw InvalidInputException("Invalid manifest reference with content_type " + std::to_string(content) +
		                            ", format_version " + std::to_string(version) + " and format '" + format + "'");
	}
	if (avro && !row.IsNull(COLUMN_FILES)) {
		throw InvalidInputException("An Avro manifest reference cannot carry column files");
	}
	TrackedFile ref;
	ref.content = content;
	ReadManifestRef(row, info, content == DATA_MANIFEST, ref);
	ref.manifest_info.format_version = version;
	ref.parquet_target = parquet;
	if (parquet) {
		ref.has_column_files = ReadColumnFiles(row);
	}
	return ref;
}

TrackedFile ReadLeafEntry(const Record &row) {
	auto content = row.RequiredInt(tracked_file::CONTENT_TYPE);
	if (content != tracked_file::DATA) {
		throw InvalidInputException("Parquet leaf manifest requires DATA entries, found content_type " +
		                            std::to_string(content));
	}
	return ReadDataFile(row, false);
}

//! A node of the result of parquet_schema
struct ParquetSchemaNode {
	std::string name;
	std::optional<int32_t> field_id;
	bool list = false;
	bool repeated = false;
	std::vector<ParquetSchemaNode> children;
};

ParquetSchemaNode ParseSchemaNode(const std::vector<std::vector<Value>> &rows, idx_t &next) {
	if (next >= rows.size()) {
		throw InvalidInputException("Invalid Parquet manifest schema");
	}
	auto &row = rows[next++];
	ParquetSchemaNode node;
	if (row.size() > 5 && !row[5].IsNull()) {
		node.name = row[5].ToText();
	}
	if (!row[1].IsNull()) {
		node.field_id = static_cast<int32_t>(GetInt(row[1]));
	}
	auto converted = row[2].IsNull() ? std::string() : row[2].ToText();
	auto logical = row[3].IsNull() ? std::string() : Lower(row[3].ToText());
	node.list = converted == "LIST" || StartsWith(logical, "list");
	node.repeated = !row[4].IsNull() && row[4].ToText() == "REPEATED";
	auto children = row[0].IsNull() ? 0 : GetInt(row[0]);
	for (int64_t i = 0; i < children; i++) {
		node.children.push_back(ParseSchemaNode(rows, next));
	}
	return node;
}

FieldSchema ToFieldSchema(const ParquetSchemaNode &node) {
	FieldSchema result;
	if (node.list && node.children.size() == 1) {
		auto &middle = node.children[0];
		auto &element = middle.repeated && middle.children.size() == 1 ? middle.children[0] : middle;
		if (element.field_id) {
			result.indexes.emplace(*element.field_id, 0);
		}
		result.children.push_back(ToFieldSchema(element));
		result.child_count = 1;
		return result;
	}
	for (auto &child : node.children) {
		if (child.field_id && !result.indexes.emplace(*child.field_id, result.children.size()).second) {
			throw InvalidInputException("Duplicate field ID " + std::to_string(*child.field_id) +
			                            " in Parquet manifest");
		}
		result.children.push_back(ToFieldSchema(child));
	}
	result.child_count = node.children.size();
	return result;
}

//! Reads the header and the entries of a Parquet manifest in physical order
ParsedV4Manifest ReadParquetManifest(Context &context, const std::string &path, bool root,
                                     Connection *connection_p = nullptr) {
	std::optional<Connection> own;
	if (!connection_p) {
		own.emplace(context.ConnectInTransaction());
		connection_p = &*own;
	}
	auto &connection = *connection_p;
	ParsedV4Manifest result;
	std::optional<int32_t> schema_id, version;
	for (auto &row : FetchAll(connection.Execute("SELECT key::VARCHAR, value::VARCHAR FROM parquet_kv_metadata(" +
	                                             SQLString(path) + ")"))) {
		auto key = row[0].IsNull() ? std::string() : row[0].ToText();
		if (key != "schema-id" && key != "format-version") {
			continue;
		}
		auto &field = key == "schema-id" ? schema_id : version;
		if (field || row[1].IsNull()) {
			throw InvalidInputException("Duplicate or null '" + key + "' in Parquet manifest '" + path + "'");
		}
		auto text = row[1].ToText();
		if (text.empty() || text.size() > 10 || text.find_first_not_of("0123456789") != std::string::npos ||
		    std::stoll(text) > std::numeric_limits<int32_t>::max()) {
			throw InvalidInputException("Invalid '" + key + "' in Parquet manifest '" + path + "'");
		}
		field = static_cast<int32_t>(std::stoll(text));
	}
	if (!schema_id || !version) {
		throw InvalidInputException("Parquet manifest '" + path + "' requires schema-id and format-version");
	}
	if (*version != PARQUET_MANIFEST_FORMAT_VERSION) {
		throw InvalidInputException("Unsupported Parquet manifest format-version " + std::to_string(*version) +
		                            " in '" + path + "'");
	}
	result.schema_id = *schema_id;
	auto schema_rows = FetchAll(connection.Execute(
	    "SELECT num_children, field_id, converted_type::VARCHAR, logical_type::VARCHAR, repetition_type::VARCHAR "
	    "FROM parquet_schema(" +
	    SQLString(path) + ")"));
	idx_t next = 0;
	auto root_node = ParseSchemaNode(schema_rows, next);
	// bind by ID, projecting only the known tracked_file fields
	struct Field {
		int32_t id;
		LogicalTypeId type;
		bool required;
	};
	using namespace tracked_file;
	static constexpr Field FIELDS[] = {
	    {CONTENT_TYPE, LogicalTypeId::INTEGER, true},    {TRACKING, LogicalTypeId::STRUCT, true},
	    {LOCATION, LogicalTypeId::VARCHAR, true},        {FILE_FORMAT, LogicalTypeId::VARCHAR, true},
	    {FILE_SIZE, LogicalTypeId::BIGINT, true},        {RECORD_COUNT, LogicalTypeId::BIGINT, true},
	    {KEY_METADATA, LogicalTypeId::BLOB, false},      {SPLIT_OFFSETS, LogicalTypeId::LIST, false},
	    {SPEC_ID, LogicalTypeId::INTEGER, false},        {PARTITION, LogicalTypeId::STRUCT, false},
	    {SORT_ORDER_ID, LogicalTypeId::INTEGER, false},  {CONTENT_STATS, LogicalTypeId::STRUCT, false},
	    {TIGHT_STATS, LogicalTypeId::BOOLEAN, false},    {MANIFEST_INFO, LogicalTypeId::STRUCT, false},
	    {DELETION_VECTOR, LogicalTypeId::STRUCT, false}, {COLUMN_FILES, LogicalTypeId::LIST, false}};
	std::unordered_map<int32_t, idx_t> physical;
	for (idx_t i = 0; i < root_node.children.size(); i++) {
		auto &column = root_node.children[i];
		if (column.field_id && !physical.emplace(*column.field_id, i).second) {
			throw InvalidInputException("Duplicate Parquet manifest field ID " + std::to_string(*column.field_id));
		}
	}
	// the column types, as the reader reads them
	std::vector<LogicalType> types;
	{
		auto described = connection.Execute("SELECT * FROM read_parquet(" + SQLString(path) +
		                                    ", binary_as_string = false, hive_partitioning = false) LIMIT 0");
		auto described_schema = described.GetSchema();
		for (idx_t i = 0; i < described_schema.GetFieldCount(); i++) {
			types.push_back(described_schema.GetFieldType(i));
		}
	}
	FieldSchema schema;
	std::string projection;
	for (auto &field : FIELDS) {
		auto entry = physical.find(field.id);
		if (entry == physical.end()) {
			if (field.required) {
				throw InvalidInputException("Missing required Parquet manifest field ID " + std::to_string(field.id));
			}
			continue;
		}
		if (entry->second >= types.size() || types[entry->second].GetTypeId() != field.type) {
			throw InvalidInputException("Parquet manifest field " + std::to_string(field.id) + " requires " +
			                            TypeIdName(field.type));
		}
		schema.indexes.emplace(field.id, schema.children.size());
		schema.children.push_back(ToFieldSchema(root_node.children[entry->second]));
		projection += "#" + std::to_string(entry->second + 1) + ", ";
	}
	schema.child_count = schema.children.size();
	auto &tracking = schema.children[schema.indexes.at(TRACKING)];
	auto status = tracking.indexes.find(STATUS);
	auto &tracking_type = types[physical.at(TRACKING)];
	if (status == tracking.indexes.end() ||
	    tracking_type.GetStructChildType(status->second).GetTypeId() != LogicalTypeId::INTEGER) {
		throw InvalidInputException("Parquet manifest tracking requires INTEGER status with field ID 0");
	}
	auto rows =
	    FetchAll(connection.Execute("SELECT " + projection + "file_row_number FROM read_parquet(" + SQLString(path) +
	                                ", binary_as_string = false, hive_partitioning = false, "
	                                "file_row_number = true) ORDER BY file_row_number"));
	for (idx_t r = 0; r < rows.size(); r++) {
		auto &row = rows[r];
		// manifest deletion vectors address physical rows, also DELETED and REPLACED entries
		auto position = GetInt(row.back());
		if (position != static_cast<int64_t>(r)) {
			throw InvalidInputException("Unexpected physical row " + std::to_string(position) + " in Parquet manifest");
		}
		row.pop_back();
		Record record {&schema, std::move(row)};
		try {
			result.entries.push_back(root ? ReadRootEntry(record) : ReadLeafEntry(record));
		} catch (InvalidInputException &error) {
			auto message = error.GetRawMessage().empty() ? std::string(error.what()) : error.GetRawMessage();
			throw InvalidInputException("Parquet manifest '" + path + "', row " + std::to_string(r) + ": " + message);
		}
	}
	return result;
}

constexpr const char *PARSED_ROOT_MANIFEST_CACHE_TYPE = "iceberg_parsed_root_manifest";
constexpr const char *PARSED_LEAF_MANIFEST_CACHE_TYPE = "iceberg_parsed_leaf_manifest";

idx_t EstimateParsedV4Manifest(const ParsedV4Manifest &manifest) {
	idx_t size = sizeof(manifest) + manifest.entries.capacity() * sizeof(TrackedFile);
	for (auto &entry : manifest.entries) {
		size += entry.location.capacity() + entry.file_format.capacity() + entry.dv_location.capacity() +
		        entry.manifest_info.dv.capacity() * sizeof(uint32_t);
		if (entry.content_stats) {
			size += entry.content_stats->size() * (sizeof(FieldStats) + 64);
		}
		if (entry.partition) {
			size += entry.partition->size() * 64;
		}
	}
	return size;
}

//! A Parquet manifest, through the manifest cache when it is enabled: it is immutable, and keyed by its access scope,
//! table, path and size
std::shared_ptr<const ParsedV4Manifest> LoadParquetManifest(Context &context, const IcebergResolvedTable &table,
                                                            const std::string &path, std::optional<int64_t> size,
                                                            bool root) {
	auto type = root ? PARSED_ROOT_MANIFEST_CACHE_TYPE : PARSED_LEAF_MANIFEST_CACHE_TYPE;
	if (!ManifestCacheEnabled(context)) {
		return std::make_shared<const ParsedV4Manifest>(ReadParquetManifest(context, path, root));
	}
	std::string scope;
	if (path.find("://") != std::string::npos) {
		for (auto secret_type : {"s3", "r2", "gcs", "aws", "http"}) {
			if (auto secret = context.LookupSecret(path, secret_type)) {
				scope = secret->GetStorage() + "." + secret->GetName();
				break;
			}
		}
	}
	std::string key;
	CacheKeyPart(key, scope);
	CacheKeyPart(key, table.metadata.table_uuid);
	CacheKeyPart(key, path);
	CacheKeyPart(key, size ? std::to_string(*size) : std::string());
	auto cached = context.GetObjectCache().Get<ParsedV4Manifest>(type, key);
	context.Log(LogLevel::LOG_INFO,
	            std::string("Iceberg metadata phase=manifest_cache scope=") + type +
	                " parsed_manifest_hits=" + (cached ? "1" : "0") + " parsed_manifest_misses=" + (cached ? "0" : "1"),
	            "Iceberg");
	if (cached) {
		return cached;
	}
	auto parsed = std::make_shared<ParsedV4Manifest>(ReadParquetManifest(context, path, root));
	context.GetObjectCache().Put(type, key, parsed, 2 * key.size() + EstimateParsedV4Manifest(*parsed));
	return parsed;
}

//! The schema a scan of a snapshot binds content statistics with, as IcebergResolvedTable::GetSnapshot picks it
const IcebergSchema &StatsSchema(const IcebergTableMetadata &metadata, const IcebergSnapshot &snapshot) {
	if (metadata.current_snapshot_id && *metadata.current_snapshot_id == snapshot.snapshot_id) {
		return metadata.GetSchema(metadata.current_schema_id);
	}
	return metadata.GetSchema(snapshot.schema_id.value_or(metadata.current_schema_id));
}

//! Whether a bound of a DuckDB type is one of the Iceberg type of a field
bool BoundMatchesColumn(LogicalTypeId type, const IcebergColumn &column) {
	auto &iceberg = column.type;
	switch (type) {
	case LogicalTypeId::BOOLEAN:
		return iceberg == "boolean";
	case LogicalTypeId::INTEGER:
		return iceberg == "int";
	case LogicalTypeId::BIGINT:
		return iceberg == "long";
	case LogicalTypeId::FLOAT:
		return iceberg == "float";
	case LogicalTypeId::DOUBLE:
		return iceberg == "double";
	case LogicalTypeId::DATE:
		return iceberg == "date";
	case LogicalTypeId::TIME:
		return iceberg == "time";
	case LogicalTypeId::TIMESTAMP:
		return iceberg == "timestamp";
	case LogicalTypeId::TIMESTAMP_TZ:
		return iceberg == "timestamptz";
	case LogicalTypeId::TIMESTAMP_NS:
		return iceberg == "timestamp_ns";
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return iceberg == "timestamptz_ns";
	case LogicalTypeId::VARCHAR:
		return iceberg == "string";
	case LogicalTypeId::BLOB:
		return iceberg == "binary" || StartsWith(iceberg, "fixed");
	default:
		return false;
	}
}

//! Binds the content statistics of a tracked file as the metrics of a data file. The planner uses exact counts, so
//! only tight statistics give counts; bounds of a type other than the field's stay unknown.
void BindContentStats(const TrackedFile &file, const IcebergSchema &schema, IcebergDataFile &metrics) {
	if (!file.content_stats) {
		return;
	}
	for (auto &item : *file.content_stats) {
		auto id = item.first;
		auto &stats = item.second;
		if (file.tight_stats.value_or(false)) {
			if (stats.value_count) {
				metrics.value_counts.emplace(id, *stats.value_count);
			}
			if (stats.null_value_count) {
				metrics.null_value_counts.emplace(id, *stats.null_value_count);
			}
			if (stats.nan_value_count) {
				metrics.nan_value_counts.emplace(id, *stats.nan_value_count);
			}
		}
		auto column = schema.FindColumn(id);
		if (!column || !column->children.empty()) {
			continue;
		}
		if (stats.lower_bound && BoundMatchesColumn(stats.lower_bound->type, *column)) {
			metrics.lower_bounds.emplace(id, stats.lower_bound->bytes);
		}
		if (stats.upper_bound && BoundMatchesColumn(stats.upper_bound->type, *column)) {
			metrics.upper_bounds.emplace(id, stats.upper_bound->bytes);
		}
	}
}

//! The manifest entry of a live V4 data file, with its resolved identity
IcebergManifestEntry BindDataFile(const IcebergResolvedTable &table, const IcebergSchema &schema,
                                  const TrackedFile &entry, const Tracking &tracking) {
	auto &metadata = table.metadata;
	if (entry.has_column_files) {
		throw NotImplementedException("Scanning V4 data file '" + entry.location +
		                              "' with column files is not supported");
	}
	if (entry.encrypted) {
		throw NotImplementedException("Scanning encrypted V4 data file '" + entry.location + "' is not supported");
	}
	if (Lower(entry.file_format) != "parquet") {
		throw NotImplementedException("Scanning V4 data file '" + entry.location + "' in format '" + entry.file_format +
		                              "' is not supported");
	}
	IcebergManifestEntry result;
	result.status = tracking.status == TrackingStatus::ADDED ? EntryStatus::ADDED : EntryStatus::EXISTING;
	result.snapshot_id = *tracking.snapshot_id;
	result.sequence_number = *tracking.sequence_number;
	result.file_sequence_number = *tracking.file_sequence_number;
	auto &file = result.data_file;
	file.content = FileContent::DATA;
	file.file_path = ResolveTableRelativeLocation(table.RelativeBase(), entry.location);
	file.file_format = entry.file_format;
	file.file_size_in_bytes = entry.file_size_in_bytes;
	file.record_count = entry.record_count;
	file.first_row_id = tracking.first_row_id;
	file.sort_order_id = entry.sort_order_id;
	if (entry.split_offsets) {
		file.split_offsets = *entry.split_offsets;
	}
	result.spec_id = entry.spec_id.value_or(NO_SPEC_ID);
	if (entry.spec_id) {
		auto spec = metadata.partition_specs.find(*entry.spec_id);
		if (*entry.spec_id < 0 || spec == metadata.partition_specs.end()) {
			throw InvalidConfigurationException("V4 data file '" + file.file_path + "' references unknown spec_id " +
			                                    std::to_string(*entry.spec_id));
		}
		// the Parquet partition struct is the union of the fields of several specs
		if (entry.partition) {
			for (auto &field : spec->second.fields) {
				for (auto &partition : *entry.partition) {
					if (partition.field_id != field.field_id) {
						continue;
					}
					// day partitions are stored as a DATE or as integer days since the epoch
					auto text = field.transform == "day" && partition.date_days
					                ? std::optional<std::string>(std::to_string(*partition.date_days))
					                : partition.text;
					file.partition.emplace_back(field.name, std::move(text));
					break;
				}
			}
		}
	}
	BindContentStats(entry, schema, file);
	if (entry.has_deletion_vector) {
		if (entry.dv_encrypted) {
			throw NotImplementedException("Scanning encrypted V4 deletion vector '" + entry.dv_location +
			                              "' is not supported");
		}
		auto dv = std::make_shared<IcebergDataFile>();
		dv->content = FileContent::POSITION_DELETES;
		dv->file_path = ResolveTableRelativeLocation(table.RelativeBase(), entry.dv_location);
		dv->file_format = "puffin";
		dv->file_size_unknown = true;
		dv->referenced_data_file = file.file_path;
		dv->content_offset = entry.dv_offset;
		dv->content_size_in_bytes = entry.dv_size_in_bytes;
		dv->record_count = entry.dv_cardinality;
		result.deletion_vector = std::move(dv);
	}
	return result;
}

//! The content statistics of a manifest reference as metrics, for pruning the manifest
std::shared_ptr<const IcebergDataFile> ReferenceStats(const TrackedFile &ref, const IcebergSchema &schema,
                                                      const std::string &path) {
	if (!ref.content_stats) {
		return nullptr;
	}
	auto stats = std::make_shared<IcebergDataFile>();
	stats->file_path = path;
	stats->record_count = ref.manifest_info.added_rows_count + ref.manifest_info.existing_rows_count +
	                      ref.manifest_info.modified_rows_count;
	BindContentStats(ref, schema, *stats);
	return stats;
}

//! The root manifest of a V4 snapshot, resolved against the table location
std::string RootManifestPath(const IcebergResolvedTable &table, const IcebergSnapshot &snapshot) {
	if (snapshot.root_key_id) {
		throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
	}
	return ResolveTableRelativeLocation(table.RelativeBase(), *snapshot.root_manifest);
}

//! The manifests of a V4 snapshot as a scan reads them: the root's own data files, then the live children the root
//! does not hide entirely
std::vector<IcebergManifest> ReadRootManifestList(Context &context, const IcebergResolvedTable &table,
                                                  const IcebergSnapshot &snapshot) {
	auto &metadata = table.metadata;
	if (!snapshot.sequence_number) {
		throw InvalidConfigurationException("snapshot.sequence_number is not set");
	}
	auto path = RootManifestPath(table, snapshot);
	auto root = LoadParquetManifest(context, table, path, snapshot.root_size_in_bytes, true);
	(void)metadata.GetSchema(root->schema_id);
	auto &schema = StatsSchema(metadata, snapshot);
	std::vector<IcebergManifest> result;
	auto direct = std::make_shared<IcebergRootReference>();
	direct->kind = IcebergRootReference::Kind::DIRECT;
	direct->location = *snapshot.root_manifest;
	direct->stats_schema_id = schema.schema_id;
	for (auto &entry : root->entries) {
		if (!entry.tracking.IsLive()) {
			continue;
		}
		if (entry.content == tracked_file::DATA) {
			direct->entries.push_back(BindDataFile(table, schema, entry, entry.tracking));
			continue;
		}
		auto &info = entry.manifest_info;
		bool data = entry.content == tracked_file::DATA_MANIFEST;
		auto location = ResolveTableRelativeLocation(table.RelativeBase(), entry.location);
		auto reference = std::make_shared<IcebergRootReference>();
		reference->kind = entry.parquet_target ? IcebergRootReference::Kind::LEAF : IcebergRootReference::Kind::AVRO;
		reference->location = entry.location;
		reference->stats_schema_id = schema.schema_id;
		reference->record_count = entry.record_count;
		reference->masked_positions = info.dv;
		reference->stats = ReferenceStats(entry, schema, location);
		if (entry.parquet_target) {
			if (entry.encrypted) {
				throw NotImplementedException("Scanning encrypted V4 leaf manifest '" + entry.location +
				                              "' is not supported");
			}
			if (entry.has_column_files) {
				throw NotImplementedException("Scanning V4 leaf manifest '" + entry.location +
				                              "' with column files is not supported");
			}
		} else {
			if (entry.encrypted) {
				throw NotImplementedException(std::string("Scanning encrypted Avro ") + (data ? "data" : "delete") +
				                              " manifest '" + entry.location + "' is not supported");
			}
			if (entry.spec_id && !metadata.partition_specs.count(*entry.spec_id)) {
				throw InvalidConfigurationException("Avro manifest '" + entry.location +
				                                    "' references unknown spec_id " + std::to_string(*entry.spec_id));
			}
		}
		// a child of only tombstones, or one the root hides entirely, adds no file; an empty one is still read to
		// check its entry count
		bool only_tombstones = !info.added_files_count && !info.existing_files_count && !info.modified_files_count;
		if (entry.record_count > 0 &&
		    (only_tombstones || info.dv.size() == static_cast<uint64_t>(entry.record_count))) {
			continue;
		}
		IcebergManifest manifest;
		manifest.manifest_path = location;
		manifest.manifest_length = entry.file_size_in_bytes;
		manifest.partition_spec_id = entry.spec_id.value_or(NO_SPEC_ID);
		manifest.content = data ? ManifestContent::DATA : ManifestContent::DELETES;
		manifest.sequence_number = *entry.tracking.sequence_number;
		manifest.min_sequence_number = info.min_sequence_number;
		manifest.added_snapshot_id = *entry.tracking.snapshot_id;
		manifest.added_files_count = info.added_files_count;
		manifest.existing_files_count = int64_t(info.existing_files_count) + info.modified_files_count;
		manifest.deleted_files_count = int64_t(info.deleted_files_count) + info.replaced_files_count;
		manifest.added_rows_count = info.added_rows_count;
		manifest.existing_rows_count = info.existing_rows_count;
		if (info.modified_rows_count > std::numeric_limits<int64_t>::max() - info.existing_rows_count) {
			manifest.existing_rows_count.reset();
		} else {
			manifest.existing_rows_count = info.existing_rows_count + info.modified_rows_count;
		}
		manifest.deleted_rows_count = info.deleted_rows_count;
		if (data) {
			manifest.first_row_id = entry.tracking.first_row_id;
		}
		manifest.root_reference = std::move(reference);
		result.push_back(std::move(manifest));
	}
	if (!direct->entries.empty()) {
		IcebergManifest manifest;
		manifest.manifest_path = path;
		manifest.manifest_length = snapshot.root_size_in_bytes.value_or(0);
		manifest.partition_spec_id = NO_SPEC_ID;
		manifest.content = ManifestContent::DATA;
		manifest.sequence_number = *snapshot.sequence_number;
		manifest.min_sequence_number = *snapshot.sequence_number;
		manifest.added_snapshot_id = snapshot.snapshot_id;
		int64_t added = 0, existing = 0;
		// the estimate of a scan: the live rows, less those of the deletion vectors
		std::optional<int64_t> added_rows = 0, existing_rows = 0;
		for (auto &entry : direct->entries) {
			bool is_added = entry.status == EntryStatus::ADDED;
			(is_added ? added : existing)++;
			auto &rows = is_added ? added_rows : existing_rows;
			auto live = entry.data_file.record_count;
			if (entry.deletion_vector) {
				live -= std::min(live, entry.deletion_vector->record_count);
			}
			if (rows && live > std::numeric_limits<int64_t>::max() - *rows) {
				rows.reset();
			} else if (rows) {
				*rows += live;
			}
		}
		manifest.added_files_count = added;
		manifest.existing_files_count = existing;
		manifest.deleted_files_count = 0;
		manifest.added_rows_count = added_rows;
		manifest.existing_rows_count = existing_rows;
		manifest.deleted_rows_count = 0;
		direct->record_count = static_cast<int64_t>(direct->entries.size());
		manifest.root_reference = std::move(direct);
		result.insert(result.begin(), std::move(manifest));
	}
	return result;
}

//! The live entries of a Parquet leaf, with the identity they inherit from their root entry: masked entries still
//! consume inherited row IDs in physical order, as they did in the original root
std::vector<IcebergManifestEntry> ReadLeafManifest(Context &context, const IcebergResolvedTable &table,
                                                   const IcebergManifest &manifest) {
	auto &reference = *manifest.root_reference;
	auto leaf = LoadParquetManifest(context, table, manifest.manifest_path, manifest.manifest_length, false);
	(void)table.metadata.GetSchema(leaf->schema_id);
	auto expected = static_cast<idx_t>(std::max<int64_t>(reference.record_count, 0));
	if (leaf->entries.size() != expected) {
		throw InvalidInputException("Leaf manifest '" + reference.location + "' contains " +
		                            std::to_string(leaf->entries.size()) + " entries, expected " +
		                            std::to_string(expected));
	}
	auto &metadata = table.metadata;
	auto schema = &metadata.GetSchema(reference.stats_schema_id);
	std::vector<IcebergManifestEntry> result;
	auto next_row_id = manifest.first_row_id.value_or(0);
	for (idx_t position = 0; position < leaf->entries.size(); position++) {
		auto &file = leaf->entries[position];
		auto resolved = file.tracking;
		if (!resolved.IsLive()) {
			continue;
		}
		if (!resolved.first_row_id) {
			resolved.first_row_id = next_row_id;
			if (file.record_count > std::numeric_limits<int64_t>::max() - next_row_id) {
				throw InvalidInputException("Inherited row ID overflows in leaf manifest '" + reference.location + "'");
			}
			next_row_id += file.record_count;
		}
		if (reference.IsMasked(position)) {
			continue;
		}
		if (resolved.status == TrackingStatus::ADDED || resolved.status == TrackingStatus::MODIFIED) {
			resolved.sequence_number = resolved.sequence_number.value_or(manifest.sequence_number);
		}
		if (resolved.status == TrackingStatus::ADDED) {
			resolved.file_sequence_number = resolved.file_sequence_number.value_or(manifest.sequence_number);
		}
		if (!resolved.sequence_number || !resolved.file_sequence_number) {
			throw InvalidInputException("Missing sequence number for V4 data file '" + file.location + "'");
		}
		resolved.snapshot_id = resolved.snapshot_id.value_or(manifest.added_snapshot_id);
		result.push_back(BindDataFile(table, *schema, file, resolved));
	}
	return result;
}

//! Checks the header of an Avro manifest a root references, and gives a reference without one its spec
void ResolveAvroReferenceHeader(Context &context, const IcebergManifest &manifest, const std::string &path,
                                int32_t &spec_id) {
	auto connection = context.ConnectInTransaction();
	std::map<std::string, std::string> keys;
	for (auto &row : FetchAll(
	         connection.Execute("SELECT key::VARCHAR, value::VARCHAR FROM avro_metadata(" + SQLString(path) + ")"))) {
		if (!row[0].IsNull() && !row[1].IsNull()) {
			keys[row[0].ToText()] = row[1].ToText();
		}
	}
	auto number = [&](const char *key, int64_t default_value) {
		auto entry = keys.find(key);
		if (entry == keys.end() || entry->second.empty() ||
		    entry->second.find_first_not_of("-0123456789") != std::string::npos) {
			return default_value;
		}
		return static_cast<int64_t>(std::atoll(entry->second.c_str()));
	};
	auto format_version = number("format-version", 1);
	auto deletes = manifest.content == ManifestContent::DELETES;
	if (format_version < (deletes ? 2 : 1) || format_version > 3) {
		throw InvalidConfigurationException("Avro manifest '" + manifest.manifest_path +
		                                    "' has unsupported format-version " + std::to_string(format_version));
	}
	auto content = keys.count("content") ? keys["content"] : std::string("data");
	auto header_spec = static_cast<int32_t>(number("partition-spec-id", 0));
	if ((content == "deletes") != deletes ||
	    (manifest.partition_spec_id != NO_SPEC_ID && manifest.partition_spec_id != header_spec)) {
		throw InvalidConfigurationException("Manifest file '" + manifest.manifest_path +
		                                    "' header does not match its root manifest descriptor");
	}
	spec_id = header_spec;
}

} // namespace

namespace {

std::vector<IcebergManifestEntry> ReadAvroManifest(Context &context, const IcebergResolvedTable &table,
                                                   const IcebergManifest &manifest, const IcebergOptions &options,
                                                   std::vector<std::pair<std::string, LogicalTypeId>> *fields,
                                                   Connection *connection, std::string *key) {
	// a manifest a V4 root references is resolved against the table location already
	auto path = manifest.root_reference ? manifest.manifest_path
	                                    : options.ResolvePath(table.table_location, manifest.manifest_path);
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
	auto spec_id = manifest.partition_spec_id;
	if (manifest.root_reference) {
		ResolveAvroReferenceHeader(context, manifest, path, spec_id);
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
			auto spec = table.metadata.partition_specs.find(spec_id);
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
		if (manifest.root_reference) {
			entry.spec_id = spec_id;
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

std::vector<IcebergManifestEntry> ReadManifest(Context &context, const IcebergResolvedTable &table,
                                               const IcebergManifest &manifest, const IcebergOptions &options,
                                               std::vector<std::pair<std::string, LogicalTypeId>> *fields = nullptr,
                                               Connection *connection = nullptr, std::string *key = nullptr) {
	if (!manifest.root_reference) {
		return ReadAvroManifest(context, table, manifest, options, fields, connection, key);
	}
	auto &reference = *manifest.root_reference;
	switch (reference.kind) {
	case IcebergRootReference::Kind::DIRECT:
		return reference.entries;
	case IcebergRootReference::Kind::LEAF:
		return ReadLeafManifest(context, table, manifest);
	default:
		break;
	}
	auto entries = ReadAvroManifest(context, table, manifest, options, fields, connection, key);
	if (entries.size() != static_cast<idx_t>(std::max<int64_t>(reference.record_count, 0))) {
		throw InvalidConfigurationException("Avro manifest '" + manifest.manifest_path + "' has entry count " +
		                                    std::to_string(entries.size()) + ", expected " +
		                                    std::to_string(reference.record_count));
	}
	// a file the root hides still consumed its inherited row IDs above
	for (idx_t position = 0; position < entries.size(); position++) {
		auto &entry = entries[position];
		if (entry.status == EntryStatus::DELETED) {
			continue;
		}
		if (reference.IsMasked(position)) {
			entry.status = EntryStatus::DELETED;
			continue;
		}
		if (manifest.content == ManifestContent::DATA && entry.data_file.content != FileContent::DATA) {
			throw InvalidConfigurationException("Avro data manifest '" + reference.location +
			                                    "' contains a delete file");
		}
	}
	return entries;
}

} // namespace

std::shared_ptr<const IcebergNamedRows> ReadManifestListRows(Context &context, const IcebergResolvedTable &table,
                                                             const IcebergSnapshot &snapshot,
                                                             const IcebergOptions &options,
                                                             IcebergManifestListCache *lists, Connection *connection) {
	if (snapshot.manifest_list.empty()) {
		throw InvalidConfigurationException("Snapshot must contain either 'manifest-list' or 'manifests'");
	}
	if (lists) {
		if (auto found = lists->Get(snapshot.manifest_list)) {
			return found;
		}
	}
	auto rows = std::make_shared<const IcebergNamedRows>(
	    ReadAvro(context, options.ResolvePath(table.table_location, snapshot.manifest_list), connection, true));
	if (lists) {
		lists->Put(snapshot.manifest_list, rows);
	}
	return rows;
}

std::vector<IcebergManifest> ReadSnapshotManifestList(Context &context, const IcebergResolvedTable &table,
                                                      const IcebergSnapshot &snapshot, const IcebergOptions &options,
                                                      IcebergManifestListCache *lists, Connection *connection) {
	if (snapshot.root_manifest) {
		return ReadRootManifestList(context, table, snapshot);
	}
	return ReadManifestList(context, table, snapshot, options, lists, connection);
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

std::vector<IcebergRootManifestRow> ReadRootManifestRows(Context &context, const IcebergResolvedTable &table,
                                                         const IcebergSnapshot &snapshot) {
	auto path = RootManifestPath(table, snapshot);
	auto root = ReadParquetManifest(context, path, true);
	(void)table.metadata.GetSchema(root.schema_id);
	std::vector<IcebergRootManifestRow> result;
	auto &root_row = result.emplace_back();
	root_row.path = path;
	root_row.file_format = "PARQUET";
	root_row.length = snapshot.root_size_in_bytes;
	for (auto &entry : root.entries) {
		if (entry.content == tracked_file::DATA || !entry.tracking.IsLive()) {
			continue;
		}
		auto &info = entry.manifest_info;
		auto &row = result.emplace_back();
		row.path = ResolveTableRelativeLocation(table.RelativeBase(), entry.location);
		row.file_format = entry.file_format;
		std::transform(row.file_format.begin(), row.file_format.end(), row.file_format.begin(),
		               [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
		row.length = entry.file_size_in_bytes;
		row.content = entry.content == tracked_file::DATA_MANIFEST ? ManifestContent::DATA : ManifestContent::DELETES;
		row.spec_id = entry.spec_id;
		row.added_snapshot_id = entry.tracking.snapshot_id;
		row.added_files_count = info.added_files_count;
		row.existing_files_count = info.existing_files_count;
		row.deleted_files_count = info.deleted_files_count;
		row.modified_files_count = info.modified_files_count;
		row.replaced_files_count = info.replaced_files_count;
		row.added_rows_count = info.added_rows_count;
		row.existing_rows_count = info.existing_rows_count;
		row.deleted_rows_count = info.deleted_rows_count;
		row.modified_rows_count = info.modified_rows_count;
		row.replaced_rows_count = info.replaced_rows_count;
	}
	return result;
}

std::vector<IcebergManifestWithEntries> ReadSnapshotManifests(Context &context, const IcebergResolvedTable &table,
                                                              const IcebergSnapshot &snapshot,
                                                              const IcebergOptions &options) {
	if (!snapshot.sequence_number) {
		throw InvalidConfigurationException("snapshot.sequence_number is not set");
	}
	std::vector<IcebergManifestWithEntries> result;
	for (auto &manifest : ReadSnapshotManifestList(context, table, snapshot, options, nullptr)) {
		IcebergManifestWithEntries entry;
		entry.entries = ReadManifest(context, table, manifest, options, &entry.data_file_fields);
		entry.manifest = std::move(manifest);
		result.push_back(std::move(entry));
	}
	return result;
}

namespace {

struct MumblingBindData {
	std::string path;
	LogicalType type;
};

struct MumblingState {
	explicit MumblingState(std::string path_p) : path(std::move(path_p)) {
	}
	//! The file being written, which is a temporary name while an existing file is overwritten
	std::string path;
	std::mutex lock;
	std::vector<uint32_t> positions;
};

bool IsIntegral(LogicalTypeId type) {
	switch (type) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
		return true;
	default:
		return false;
	}
}

[[noreturn]] void ThrowPositionRange() {
	throw InvalidInputException("Mumbling bitmap positions must be between 0 and " +
	                            std::to_string(MUMBLING_MAX_POSITIONS - 1));
}

void MumblingBind(CopyFunction::CopyToBindInput &input) {
	if (input.GetColumnCount() != 1 || !IsIntegral(input.GetColumnType(0).GetTypeId())) {
		throw BinderException("COPY (FORMAT mumbling) requires one integer column of positions");
	}
	input.SetBindData<MumblingBindData>(MumblingBindData {input.GetFilePath(), input.GetColumnType(0)});
}

void MumblingInit(CopyFunction::CopyToInitInput &input) {
	input.SetInitData<MumblingState>(input.GetFilePath());
}

void MumblingBatch(CopyFunction::CopyToBatchInput &input) {
	auto &factory = input.GetContext().GetFactory();
	auto &data = input.GetBindData<MumblingBindData>();
	auto rows = input.TakeBatch();
	std::vector<uint32_t> positions;
	auto shared = rows.CreateSharedScanState();
	auto worker = rows.CreateWorkerScanState();
	std::vector<LogicalType> types;
	types.push_back(data.type.Copy());
	DataChunk chunk(factory, types);
	std::vector<LogicalType> target_types;
	target_types.push_back(factory.CreateType(LogicalTypeId::UINTEGER));
	DataChunk target(factory, target_types);
	while (rows.Scan(shared, worker, chunk)) {
		auto cast = target.GetVector(0);
		if (!chunk.GetVector(0).TryCast(factory, cast)) {
			ThrowPositionRange();
		}
		auto view = cast.GetView();
		for (idx_t i = 0; i < cast.GetSize(); i++) {
			if (!view.IsValid(i)) {
				throw InvalidInputException("Mumbling bitmap positions cannot be NULL");
			}
			auto position = view.Data<uint32_t>()[view.SelAt(i)];
			if (position >= MUMBLING_MAX_POSITIONS) {
				ThrowPositionRange();
			}
			positions.push_back(position);
		}
	}
	input.SetBatchData<std::vector<uint32_t>>(std::move(positions));
}

void MumblingFlush(CopyFunction::CopyToFlushInput &input) {
	auto &state = input.GetInitData<MumblingState>();
	auto &batch = input.GetBatchData<std::vector<uint32_t>>();
	std::lock_guard<std::mutex> guard(state.lock);
	state.positions.insert(state.positions.end(), batch.begin(), batch.end());
}

void MumblingFinalize(CopyFunction::CopyToFinalizeInput &input) {
	auto &state = input.GetInitData<MumblingState>();
	auto &positions = state.positions;
	std::sort(positions.begin(), positions.end());
	positions.erase(std::unique(positions.begin(), positions.end()), positions.end());
	auto bytes = EncodeMumblingBitmap(positions);
	auto file = input.GetContext().GetFileSystem().OpenFile(state.path, {FileFlags::WRITE, FileFlags::FILE_CREATE_NEW});
	idx_t offset = 0;
	while (offset < bytes.size()) {
		auto written = file.Write(bytes.data() + offset, bytes.size() - offset);
		if (written == 0) {
			throw IOException("Failed to write Mumbling bitmap to '" + state.path + "'");
		}
		offset += written;
	}
}

struct ReadMumblingData {
	bool blob = false;
	std::string source;
};

struct ReadMumblingState {
	std::vector<uint32_t> positions;
	idx_t next = 0;
};

template <bool BLOB>
void ReadMumblingBind(TableFunction::BindInput &input) {
	auto source = input.GetConstantArgument(0);
	if (source.IsNull()) {
		throw BinderException("read_mumbling requires a non-NULL path or BLOB");
	}
	ReadMumblingData data;
	data.blob = BLOB;
	data.source = BLOB ? std::string(source.Get<blob_t>()) : source.ToText();
	input.SetBindData<ReadMumblingData>(std::move(data));
	input.AddResultColumn("position", input.GetContext().GetFactory().CreateType(LogicalTypeId::UINTEGER));
}

//! Read in the init, so that a prepared statement reads the current bytes on each execution
void ReadMumblingInit(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<ReadMumblingData>();
	input.SetMaxThreads(1);
	if (data.blob) {
		input.SetGlobalState<ReadMumblingState>(ReadMumblingState {DecodeMumblingBitmap(data.source), 0});
		return;
	}
	auto file = input.GetContext().GetFileSystem().OpenFile(data.source, {FileFlags::READ});
	// At most 32 PFOR chunks and 8192 containers. Each container needs at most 32 payload bytes,
	// one descriptor byte across the two packed arrays, and one exception offset.
	constexpr idx_t MAX_BYTES = 6 + 32 * 3 + (MUMBLING_MAX_POSITIONS / 256) * (32 + 2);
	std::string bytes;
	char buffer[8192];
	while (auto count = file.Read(buffer, sizeof(buffer))) {
		if (bytes.size() + count > MAX_BYTES) {
			throw InvalidInputException("File '" + data.source + "' exceeds the maximum Mumbling v1 bitmap size");
		}
		bytes.append(buffer, count);
	}
	input.SetGlobalState<ReadMumblingState>(ReadMumblingState {DecodeMumblingBitmap(bytes), 0});
}

void ReadMumblingExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<ReadMumblingState>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	auto count = std::min<idx_t>(state.positions.size() - state.next, chunk.GetCapacity());
	auto out = vector.GetDataMutable<uint32_t>();
	for (idx_t i = 0; i < count; i++) {
		out[i] = state.positions[state.next++];
	}
	vector.SetSize(count);
}

} // namespace

void RegisterMumblingFunctions(Extension &extension, Factory &factory) {
	auto copy = CopyFunction::Create(factory);
	copy.SetName("mumbling")
	    .SetCopyToBindCallback(MumblingBind)
	    .SetCopyToInitCallback(MumblingInit)
	    .SetCopyToBatchCallback(MumblingBatch)
	    .SetCopyToFlushCallback(MumblingFlush)
	    .SetCopyToFinalizeCallback(MumblingFinalize);
	extension.Register(copy);
	// one function per signature: the second registration of the name adds an overload
	for (auto blob : {false, true}) {
		auto read = TableFunction::Create(factory);
		read.SetName("read_mumbling");
		read.WithSignature([&](FunctionSignature &signature) {
			signature.AddParameter(factory.CreateType(blob ? LogicalTypeId::BLOB : LogicalTypeId::VARCHAR));
		});
		read.SetBindCallback(blob ? ReadMumblingBind<true> : ReadMumblingBind<false>);
		read.SetInitGlobalCallback(ReadMumblingInit);
		read.SetExecCallback(ReadMumblingExec);
		extension.Register(read);
	}
}

//===--------------------------------------------------------------------===//
// V4: writing Parquet root and leaf manifests, as upstream's iceberg_root_manifest_writer.cpp,
// iceberg_leaf_manifest_writer.cpp and iceberg_parquet_manifest_writer.cpp
//===--------------------------------------------------------------------===//
namespace {

//! A top-level column of the parent root, as its file stores it
struct ParentColumn {
	std::string name;
	LogicalType type;
	ParquetSchemaNode node;
	std::optional<int32_t> id;
};

//! A column of the manifest a write produces
struct ManifestColumn {
	int32_t id = 0;
	std::string name;
	std::string type;
	std::string field_ids;
	//! The value of a row the parent root has, over its row `p`
	std::string carried;
};

//! The manifest_info a new manifest reference records
struct NewManifestInfo {
	int32_t format_version = 0;
	int64_t added_files = 0;
	int64_t existing_files = 0;
	int64_t deleted_files = 0;
	int64_t added_rows = 0;
	int64_t existing_rows = 0;
	int64_t deleted_rows = 0;
	int64_t min_sequence_number = 0;
};

//! A row of a manifest the write produces: a live entry of the parent root, a new data file, or a new reference
struct ManifestRow {
	enum class Kind : uint8_t { CARRIED, DATA_FILE, REFERENCE };
	Kind kind = Kind::CARRIED;
	idx_t parent_row = 0;
	const IcebergV4DataFile *file = nullptr;
	//! For the placement: the content, record count, spec, sequence number and first row ID
	int32_t content = tracked_file::DATA;
	int64_t record_count = 0;
	std::optional<int32_t> spec_id;
	int64_t sequence_number = 0;
	std::optional<int64_t> first_row_id;
	//! A reference
	std::string location;
	std::string file_format;
	int64_t file_size = 0;
	int32_t status = 1;
	std::optional<int64_t> snapshot_id;
	std::optional<int64_t> timestamp_ms;
	NewManifestInfo info;
};

std::string OptionalSQL(const std::optional<int64_t> &value) {
	return value ? std::to_string(*value) : std::string("NULL");
}

//! A commit time in ms as a TIMESTAMPTZ literal, independent of the session's time zone
std::string TimestampLiteral(int64_t ms) {
	auto days = ms >= 0 ? ms / 86400000 : -((-ms + 86399999) / 86400000);
	auto in_day = ms - days * 86400000;
	// civil_from_days (Howard Hinnant)
	auto z = days + 719468;
	auto era = (z >= 0 ? z : z - 146096) / 146097;
	auto doe = z - era * 146097;
	auto yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
	auto y = yoe + era * 400;
	auto doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	auto mp = (5 * doy + 2) / 153;
	auto d = doy - (153 * mp + 2) / 5 + 1;
	auto m = mp < 10 ? mp + 3 : mp - 9;
	y += m <= 2 ? 1 : 0;
	char buffer[64];
	snprintf(buffer, sizeof(buffer), "%04lld-%02lld-%02lld %02lld:%02lld:%02lld.%03lld+00", static_cast<long long>(y),
	         static_cast<long long>(m), static_cast<long long>(d), static_cast<long long>(in_day / 3600000),
	         static_cast<long long>(in_day / 60000 % 60), static_cast<long long>(in_day / 1000 % 60),
	         static_cast<long long>(in_day % 1000));
	return "'" + std::string(buffer) + "'::TIMESTAMPTZ";
}

std::string FieldIdsOf(const ParquetSchemaNode &node) {
	if (node.list && node.children.size() == 1) {
		auto &middle = node.children[0];
		auto &element = middle.repeated && middle.children.size() == 1 ? middle.children[0] : middle;
		std::string result = "{'element': " + FieldIdsOf(element);
		if (node.field_id) {
			result += ", '__duckdb_field_id': " + std::to_string(*node.field_id);
		}
		return result + "}";
	}
	if (node.children.empty()) {
		return node.field_id ? std::to_string(*node.field_id) : std::string("NULL");
	}
	std::string result;
	if (node.field_id) {
		result = "'__duckdb_field_id': " + std::to_string(*node.field_id);
	}
	for (auto &child : node.children) {
		result += (result.empty() ? "" : ", ") + SQLString(child.name) + ": " + FieldIdsOf(child);
	}
	return "{" + result + "}";
}

std::string StructFieldIds(int32_t id, const std::vector<std::pair<std::string, std::string>> &children) {
	std::string result = "{'__duckdb_field_id': " + std::to_string(id);
	for (auto &child : children) {
		result += ", " + SQLString(child.first) + ": " + child.second;
	}
	return result + "}";
}

//! The child of a struct node with a field ID
const ParquetSchemaNode *ChildById(const ParquetSchemaNode &node, int32_t id, idx_t *index = nullptr) {
	for (idx_t i = 0; i < node.children.size(); i++) {
		if (node.children[i].field_id == id) {
			if (index) {
				*index = i;
			}
			return &node.children[i];
		}
	}
	return nullptr;
}

//! Iceberg type promotions for values copied into a Parquet manifest
bool IsTypePromotion(const LogicalType &from, const LogicalType &to) {
	switch (from.GetTypeId()) {
	case LogicalTypeId::INTEGER:
		return to.GetTypeId() == LogicalTypeId::BIGINT;
	case LogicalTypeId::FLOAT:
		return to.GetTypeId() == LogicalTypeId::DOUBLE;
	case LogicalTypeId::DATE:
		return to.GetTypeId() == LogicalTypeId::TIMESTAMP || to.GetTypeId() == LogicalTypeId::TIMESTAMP_NS;
	case LogicalTypeId::DECIMAL:
		return to.GetTypeId() == LogicalTypeId::DECIMAL && to.GetDecimalScale() == from.GetDecimalScale() &&
		       to.GetDecimalWidth() > from.GetDecimalWidth();
	default:
		return false;
	}
}

//! The base ID of a stats struct of a table column or a stats-only field
std::optional<int32_t> ColumnIdFromStatsId(int32_t base) {
	if (base >= 10000 && base < 200000000 && (base - 10000) % 200 == 0) {
		return (base - 10000) / 200;
	}
	return std::nullopt;
}

class V4ManifestWriter {
public:
	V4ManifestWriter(Context &context, Connection &connection, const IcebergV4RootInput &input,
	                 std::vector<std::string> &created)
	    : context(context), factory(context.GetFactory()), input(input), metadata(*input.metadata), write(*input.write),
	      created(created), connection(connection) {
	}

	IcebergV4RootWritten Write();

private:
	std::optional<LogicalType> TypeOf(const std::string &sql) {
		if (sql.empty()) {
			return std::nullopt;
		}
		try {
			return factory.ParseType(sql);
		} catch (std::exception &) {
			return std::nullopt;
		}
	}
	//! The result type of a partition field in every spec it is in, or empty when they differ or none is known
	std::string PartitionFieldResultType(int32_t field_id);
	std::string StatsOnlyBoundType(const IcebergStatsField &definition);
	void ReadParent();
	void BuildColumns();
	std::string ContentStatsColumn(const ParentColumn &parent, std::string &type, std::string &field_ids);
	std::string NewRowValue(const ManifestColumn &column, const ManifestRow &row, bool root);
	std::string TrackingSQL(const ManifestRow &row, bool root);
	int64_t WriteManifest(const std::string &path, const std::vector<const ManifestRow *> &rows, bool root);
	ManifestRow WriteLeaf(const std::vector<const ManifestRow *> &rows, int64_t first_new_row_id);

	Context &context;
	Factory &factory;
	const IcebergV4RootInput &input;
	const IcebergTableMetadata &metadata;
	const IcebergTableWrite &write;
	std::vector<std::string> &created;
	//! Also at commit, which has no transaction to read in
	Connection &connection;
	std::vector<ParentColumn> parent_columns;
	std::unordered_map<int32_t, idx_t> parent_index;
	ParsedV4Manifest parent;
	std::vector<ManifestColumn> columns;
	//! Partition field ID to the name and type of its child of the partition column
	std::map<int32_t, std::string> partition_types;
};

std::string V4ManifestWriter::PartitionFieldResultType(int32_t field_id) {
	std::string result;
	for (auto &spec : metadata.partition_specs) {
		for (auto &field : spec.second.fields) {
			if (field.field_id != field_id || field.transform == "void") {
				continue;
			}
			std::string type;
			try {
				type = PartitionResultType(field, write.PartitionSchema());
			} catch (std::exception &) {
				continue;
			}
			if (!result.empty() && result != type) {
				// a table upgraded from V1 can reuse a partition field ID for different types
				return std::string();
			}
			result = type;
		}
	}
	return result;
}

std::string V4ManifestWriter::StatsOnlyBoundType(const IcebergStatsField &definition) {
	if (definition.data_type) {
		IcebergColumn column;
		column.type = *definition.data_type;
		try {
			return DuckDBTypeSQLWithoutCrs(column);
		} catch (std::exception &) {
			return std::string();
		}
	}
	if (definition.type == "partition-value" && definition.partition_field_id) {
		return PartitionFieldResultType(*definition.partition_field_id);
	}
	// copied stats of a registered type this writer does not understand keep their types
	return std::string();
}

void V4ManifestWriter::ReadParent() {
	if (!input.parent_root) {
		return;
	}
	auto &path = *input.parent_root;
	parent = ReadParquetManifest(context, path, true, &connection);
	(void)metadata.GetSchema(parent.schema_id);
	auto schema_rows = FetchAll(connection.Execute(
	    "SELECT num_children, field_id, converted_type::VARCHAR, logical_type::VARCHAR, repetition_type::VARCHAR, "
	    "name FROM parquet_schema(" +
	    SQLString(path) + ")"));
	idx_t next = 0;
	auto root = ParseSchemaNode(schema_rows, next);
	auto described = connection.Execute("SELECT * FROM read_parquet(" + SQLString(path) +
	                                    ", binary_as_string = false, hive_partitioning = false) LIMIT 0");
	auto schema = described.GetSchema();
	if (schema.GetFieldCount() != root.children.size()) {
		throw InvalidInputException("Unexpected columns in Parquet manifest '" + path + "'");
	}
	for (idx_t i = 0; i < schema.GetFieldCount(); i++) {
		ParentColumn column {std::string(schema.GetFieldName(i)), schema.GetFieldType(i), root.children[i],
		                     root.children[i].field_id};
		if (column.id) {
			parent_index.emplace(*column.id, parent_columns.size());
		}
		parent_columns.push_back(std::move(column));
	}
}

std::string V4ManifestWriter::ContentStatsColumn(const ParentColumn &parent_column, std::string &type,
                                                 std::string &field_ids) {
	auto &schema = metadata.GetSchema(input.schema_id);
	auto source = "p." + SQLIdentifier(parent_column.name);
	std::string pack, types;
	std::vector<std::pair<std::string, std::string>> ids;
	for (idx_t i = 0; i < parent_column.node.children.size() && i < parent_column.type.GetStructChildCount(); i++) {
		auto &node = parent_column.node.children[i];
		auto name = parent_column.type.GetStructChildName(i);
		auto child_type = parent_column.type.GetStructChildType(i);
		auto child = source + "." + SQLIdentifier(name);
		auto child_sql = child;
		auto child_type_sql = child_type.ToText();
		auto base = node.field_id ? ColumnIdFromStatsId(*node.field_id) : std::nullopt;
		if (base) {
			auto column = schema.FindColumn(*base);
			auto definition = metadata.stats_fields.find(*base);
			if (!column && definition == metadata.stats_fields.end()) {
				continue;
			}
			std::string target_sql;
			if (column) {
				try {
					target_sql = DuckDBTypeSQLWithoutCrs(*column);
				} catch (std::exception &) {
				}
			} else {
				target_sql = StatsOnlyBoundType(definition->second);
			}
			auto target = TypeOf(target_sql);
			if (target && child_type.GetTypeId() == LogicalTypeId::STRUCT) {
				// the lower and upper bounds take a promoted type; one outside of its range makes the field's stats
				// unknown
				std::string promoted_types, overflow;
				bool promoted = false;
				for (idx_t j = 0; j < child_type.GetStructChildCount(); j++) {
					auto stat_name = child_type.GetStructChildName(j);
					auto stat_type = child_type.GetStructChildType(j);
					auto stat_id = j < node.children.size() ? node.children[j].field_id : std::nullopt;
					auto stat_sql = stat_type.ToText();
					if (stat_id && (*stat_id == *node.field_id + 1 || *stat_id == *node.field_id + 2) &&
					    IsTypePromotion(stat_type, *target)) {
						stat_sql = target_sql;
						promoted = true;
						auto value = child + "." + SQLIdentifier(stat_name);
						overflow += (overflow.empty() ? "" : " OR ") + std::string("(") + value +
						            " IS NOT NULL AND TRY_CAST(" + value + " AS " + target_sql + ") IS NULL)";
					}
					promoted_types += (promoted_types.empty() ? "" : ", ") + SQLIdentifier(stat_name) + " " + stat_sql;
				}
				if (promoted) {
					child_type_sql = "STRUCT(" + promoted_types + ")";
					child_sql =
					    "CASE WHEN " + overflow + " THEN NULL ELSE CAST(" + child + " AS " + child_type_sql + ") END";
				}
			}
		}
		pack += (pack.empty() ? "" : ", ") + SQLIdentifier(name) + " := " + child_sql;
		types += (types.empty() ? "" : ", ") + SQLIdentifier(name) + " " + child_type_sql;
		ids.emplace_back(name, FieldIdsOf(node));
	}
	if (pack.empty()) {
		return std::string();
	}
	type = "STRUCT(" + types + ")";
	field_ids = StructFieldIds(tracked_file::CONTENT_STATS, ids);
	return "CASE WHEN " + source + " IS NULL THEN NULL ELSE struct_pack(" + pack + ") END";
}

void V4ManifestWriter::BuildColumns() {
	using namespace tracked_file;
	auto parent_child = [&](int32_t column_id, int32_t child_id) -> std::string {
		auto entry = parent_index.find(column_id);
		if (entry == parent_index.end()) {
			return "NULL";
		}
		auto &column = parent_columns[entry->second];
		idx_t index = 0;
		if (!ChildById(column.node, child_id, &index) || index >= column.type.GetStructChildCount()) {
			return "NULL";
		}
		return "p." + SQLIdentifier(column.name) + "." + SQLIdentifier(column.type.GetStructChildName(index));
	};
	auto parent_column = [&](int32_t id) -> std::string {
		auto entry = parent_index.find(id);
		return entry == parent_index.end() ? std::string("NULL")
		                                   : "p." + SQLIdentifier(parent_columns[entry->second].name);
	};
	auto scalar = [&](int32_t id, const char *name, const char *type) {
		columns.push_back({id, name, type, std::to_string(id), parent_column(id)});
	};
	scalar(CONTENT_TYPE, "content_type", "INTEGER");
	// the tracking of a carried entry is EXISTING, with the commit time it inherited from the parent
	{
		static constexpr std::pair<int32_t, const char *> TRACKING_FIELDS[] = {
		    {STATUS, "status"},
		    {SNAPSHOT_ID, "snapshot_id"},
		    {5, "modified_snapshot_id"},
		    {SEQUENCE_NUMBER, "sequence_number"},
		    {FILE_SEQUENCE_NUMBER, "file_sequence_number"},
		    {FIRST_ROW_ID, "first_row_id"},
		    {SNAPSHOT_TIMESTAMP, "snapshot_timestamp"}};
		std::vector<std::pair<std::string, std::string>> ids;
		std::string pack;
		for (auto &field : TRACKING_FIELDS) {
			ids.emplace_back(field.second, std::to_string(field.first));
			std::string value;
			if (field.first == STATUS) {
				value = "0";
			} else if (field.first == SNAPSHOT_TIMESTAMP) {
				value = "coalesce(" + parent_child(TRACKING, SNAPSHOT_TIMESTAMP) + ", " +
				        (input.parent_timestamp_ms ? TimestampLiteral(*input.parent_timestamp_ms) : "NULL") + ")";
			} else {
				value = parent_child(TRACKING, field.first);
			}
			pack += (pack.empty() ? "" : ", ") + std::string(field.second) + " := " + value;
		}
		columns.push_back({TRACKING, "tracking",
		                   "STRUCT(status INTEGER, snapshot_id BIGINT, modified_snapshot_id BIGINT, sequence_number "
		                   "BIGINT, file_sequence_number BIGINT, first_row_id BIGINT, snapshot_timestamp TIMESTAMPTZ)",
		                   StructFieldIds(TRACKING, ids), "struct_pack(" + pack + ")"});
	}
	scalar(LOCATION, "location", "VARCHAR");
	scalar(FILE_FORMAT, "file_format", "VARCHAR");
	scalar(FILE_SIZE, "file_size_in_bytes", "BIGINT");
	scalar(RECORD_COUNT, "record_count", "BIGINT");
	scalar(SPEC_ID, "spec_id", "INTEGER");
	scalar(SORT_ORDER_ID, "sort_order_id", "INTEGER");

	// the partition fields of the default spec, and those of the copied files
	for (auto &field : write.spec.fields) {
		try {
			partition_types[field.field_id] = PartitionResultType(field, write.PartitionSchema());
		} catch (std::exception &) {
		}
	}
	auto partition = parent_index.find(PARTITION);
	const ParentColumn *parent_partition =
	    partition == parent_index.end() ? nullptr : &parent_columns[partition->second];
	if (parent_partition && parent_partition->type.GetTypeId() == LogicalTypeId::STRUCT) {
		for (idx_t i = 0; i < parent_partition->node.children.size(); i++) {
			auto id = parent_partition->node.children[i].field_id;
			if (!id || partition_types.count(*id) || i >= parent_partition->type.GetStructChildCount()) {
				continue;
			}
			// copied files can use a field retired from the default spec
			auto child_type = parent_partition->type.GetStructChildType(i);
			auto type = PartitionFieldResultType(*id);
			auto target = TypeOf(type);
			partition_types[*id] = target && IsTypePromotion(child_type, *target) ? type : child_type.ToText();
		}
	}
	if (!partition_types.empty()) {
		std::string types, pack;
		std::vector<std::pair<std::string, std::string>> ids;
		for (auto &field : partition_types) {
			auto name = "r" + std::to_string(field.first);
			types += (types.empty() ? "" : ", ") + SQLIdentifier(name) + " " + field.second;
			ids.emplace_back(name, std::to_string(field.first));
			auto value = parent_partition ? parent_child(PARTITION, field.first) : std::string("NULL");
			pack +=
			    (pack.empty() ? "" : ", ") + SQLIdentifier(name) + " := CAST(" + value + " AS " + field.second + ")";
		}
		auto carried = parent_partition ? "CASE WHEN " + parent_column(PARTITION) +
		                                      " IS NULL THEN NULL ELSE struct_pack(" + pack + ") END"
		                                : std::string("NULL");
		columns.push_back({PARTITION, "partition", "STRUCT(" + types + ")", StructFieldIds(PARTITION, ids), carried});
	}

	// copied in their original physical types, except that content_stats conform to the schema of the new manifest
	static constexpr std::pair<int32_t, const char *> PASSTHROUGH[] = {{KEY_METADATA, "key_metadata"},
	                                                                   {SPLIT_OFFSETS, "split_offsets"},
	                                                                   {CONTENT_STATS, "content_stats"},
	                                                                   {TIGHT_STATS, "tight_stats"},
	                                                                   {COLUMN_FILES, "column_files"}};
	bool has_key_metadata = false;
	bool has_deletion_vectors = false;
	for (auto &column : parent_columns) {
		if (column.id == DELETION_VECTOR) {
			has_deletion_vectors = true;
		}
		for (auto &field : PASSTHROUGH) {
			if (column.id != field.first) {
				continue;
			}
			if (field.first == CONTENT_STATS) {
				std::string type, field_ids;
				auto carried = ContentStatsColumn(column, type, field_ids);
				if (carried.empty()) {
					// Parquet cannot store a struct without fields
					continue;
				}
				columns.push_back({field.first, field.second, type, field_ids, carried});
				continue;
			}
			has_key_metadata = has_key_metadata || field.first == KEY_METADATA;
			auto ids = FieldIdsOf(column.node);
			columns.push_back({field.first, field.second, column.type.ToText(), ids, parent_column(field.first)});
		}
	}
	if (!input.legacy_manifests.empty() && !has_key_metadata) {
		columns.push_back({KEY_METADATA, "key_metadata", "BLOB", std::to_string(KEY_METADATA), "NULL"});
	}
	if (has_deletion_vectors) {
		static constexpr std::pair<int32_t, const char *> DV_FIELDS[] = {
		    {155, "location"}, {144, "offset"}, {145, "size_in_bytes"}, {156, "cardinality"}, {149, "key_metadata"}};
		std::vector<std::pair<std::string, std::string>> ids;
		std::string pack;
		for (auto &field : DV_FIELDS) {
			ids.emplace_back(field.second, std::to_string(field.first));
			pack += (pack.empty() ? "" : ", ") + SQLIdentifier(field.second) +
			        " := " + parent_child(DELETION_VECTOR, field.first);
		}
		columns.push_back(
		    {DELETION_VECTOR, "deletion_vector",
		     "STRUCT(\"location\" VARCHAR, \"offset\" BIGINT, size_in_bytes BIGINT, cardinality BIGINT, "
		     "key_metadata BLOB)",
		     StructFieldIds(DELETION_VECTOR, ids),
		     "CASE WHEN " + parent_column(DELETION_VECTOR) + " IS NULL THEN NULL ELSE struct_pack(" + pack + ") END"});
	}

	// the root's last column: a reference's counts, mapped by field ID, also optional ones of another writer
	struct InfoField {
		int32_t id;
		const char *name;
		const char *type;
	};
	static constexpr InfoField INFO_FIELDS[] = {
	    {521, "format_version", "INTEGER"},       {504, "added_files_count", "INTEGER"},
	    {505, "existing_files_count", "INTEGER"}, {525, "modified_files_count", "INTEGER"},
	    {506, "deleted_files_count", "INTEGER"},  {523, "replaced_files_count", "INTEGER"},
	    {512, "added_rows_count", "BIGINT"},      {513, "existing_rows_count", "BIGINT"},
	    {526, "modified_rows_count", "BIGINT"},   {514, "deleted_rows_count", "BIGINT"},
	    {524, "replaced_rows_count", "BIGINT"},   {516, "min_sequence_number", "BIGINT"}};
	std::vector<std::pair<std::string, std::string>> ids;
	std::string types, pack;
	for (auto &field : INFO_FIELDS) {
		ids.emplace_back(field.name, std::to_string(field.id));
		types += (types.empty() ? "" : ", ") + std::string(field.name) + " " + field.type;
		pack += (pack.empty() ? "" : ", ") + std::string(field.name) + " := " + parent_child(MANIFEST_INFO, field.id);
	}
	auto info = parent_index.find(MANIFEST_INFO);
	if (info != parent_index.end()) {
		auto &column = parent_columns[info->second];
		for (idx_t i = 0; i < column.node.children.size() && i < column.type.GetStructChildCount(); i++) {
			auto id = column.node.children[i].field_id;
			bool known = false;
			for (auto &field : INFO_FIELDS) {
				known = known || id == field.id;
			}
			if (known || !id) {
				continue;
			}
			auto name = *id == 522 ? std::string("dv") : "field_" + std::to_string(*id);
			ids.emplace_back(name, FieldIdsOf(column.node.children[i]));
			types += ", " + SQLIdentifier(name) + " " + column.type.GetStructChildType(i).ToText();
			pack += ", " + SQLIdentifier(name) + " := p." + SQLIdentifier(column.name) + "." +
			        SQLIdentifier(column.type.GetStructChildName(i));
		}
	}
	columns.push_back({MANIFEST_INFO, "manifest_info", "STRUCT(" + types + ")", StructFieldIds(MANIFEST_INFO, ids),
	                   info == parent_index.end() ? std::string("NULL")
	                                              : "CASE WHEN " + parent_column(MANIFEST_INFO) +
	                                                    " IS NULL THEN NULL ELSE struct_pack(" + pack + ") END"});
}

std::string V4ManifestWriter::TrackingSQL(const ManifestRow &row, bool root) {
	if (row.kind == ManifestRow::Kind::DATA_FILE) {
		if (!root) {
			// a new entry of a leaf inherits its sequence numbers and row IDs from the leaf's reference
			return "{'status': 1, 'snapshot_id': " + std::to_string(input.snapshot_id) +
			       ", 'modified_snapshot_id': NULL, 'sequence_number': NULL, 'file_sequence_number': NULL, "
			       "'first_row_id': NULL, 'snapshot_timestamp': NULL}";
		}
		auto sequence = std::to_string(input.sequence_number);
		return "{'status': 1, 'snapshot_id': " + std::to_string(input.snapshot_id) +
		       ", 'modified_snapshot_id': NULL, 'sequence_number': " + sequence +
		       ", 'file_sequence_number': " + sequence + ", 'first_row_id': " + OptionalSQL(row.first_row_id) +
		       ", 'snapshot_timestamp': NULL}";
	}
	return "{'status': " + std::to_string(row.status) + ", 'snapshot_id': " + OptionalSQL(row.snapshot_id) +
	       ", 'modified_snapshot_id': NULL, 'sequence_number': " + std::to_string(row.sequence_number) +
	       ", 'file_sequence_number': " + std::to_string(row.sequence_number) +
	       ", 'first_row_id': " + OptionalSQL(row.first_row_id) +
	       ", 'snapshot_timestamp': " + (row.timestamp_ms ? TimestampLiteral(*row.timestamp_ms) : std::string("NULL")) +
	       "}";
}

std::string V4ManifestWriter::NewRowValue(const ManifestColumn &column, const ManifestRow &row, bool root) {
	using namespace tracked_file;
	bool data = row.kind == ManifestRow::Kind::DATA_FILE;
	switch (column.id) {
	case CONTENT_TYPE:
		return std::to_string(row.content);
	case TRACKING:
		return TrackingSQL(row, root);
	case LOCATION:
		return SQLString(data ? RelativizeLocation(metadata.location, row.file->path) : row.location);
	case FILE_FORMAT:
		return SQLString(data ? row.file->file_format : row.file_format);
	case FILE_SIZE:
		return std::to_string(data ? row.file->file_size : row.file_size);
	case RECORD_COUNT:
		return std::to_string(row.record_count);
	case SPEC_ID:
		return row.spec_id ? std::to_string(*row.spec_id) : std::string("NULL");
	case SORT_ORDER_ID:
		return data && row.file->sort_order_id ? std::to_string(*row.file->sort_order_id) : std::string("NULL");
	case PARTITION: {
		if (!data || !row.file->spec_id) {
			return "NULL";
		}
		std::string pack;
		for (auto &field : partition_types) {
			std::string value = "NULL";
			for (auto &entry : row.file->partition) {
				if (entry.first == field.first && entry.second) {
					value = SQLString(*entry.second);
				}
			}
			pack += (pack.empty() ? "" : ", ") + SQLIdentifier("r" + std::to_string(field.first)) + " := CAST(" +
			        value + " AS " + field.second + ")";
		}
		return "struct_pack(" + pack + ")";
	}
	case MANIFEST_INFO: {
		if (data) {
			return "NULL";
		}
		auto &info = row.info;
		auto result = "struct_pack(format_version := " + std::to_string(info.format_version) +
		              ", added_files_count := " + std::to_string(info.added_files) +
		              ", existing_files_count := " + std::to_string(info.existing_files) +
		              ", modified_files_count := 0, deleted_files_count := " + std::to_string(info.deleted_files) +
		              ", replaced_files_count := 0, added_rows_count := " + std::to_string(info.added_rows) +
		              ", existing_rows_count := " + std::to_string(info.existing_rows) +
		              ", modified_rows_count := 0, deleted_rows_count := " + std::to_string(info.deleted_rows) +
		              ", replaced_rows_count := 0, min_sequence_number := " + std::to_string(info.min_sequence_number);
		// the optional fields another writer added are unset for a new reference
		auto type = factory.ParseType(column.type);
		for (idx_t i = 12; i < type.GetStructChildCount(); i++) {
			result += ", " + SQLIdentifier(type.GetStructChildName(i)) + " := NULL";
		}
		return result + ")";
	}
	default:
		return "NULL";
	}
}

int64_t V4ManifestWriter::WriteManifest(const std::string &path, const std::vector<const ManifestRow *> &rows,
                                        bool root) {
	// a leaf has no manifest_info, which is the root's last column
	auto column_count = root ? columns.size() : columns.size() - 1;
	std::string carried_rows, parts;
	for (idx_t ord = 0; ord < rows.size(); ord++) {
		auto &row = *rows[ord];
		if (row.kind == ManifestRow::Kind::CARRIED) {
			carried_rows += (carried_rows.empty() ? "" : ", ") + std::string("(") + std::to_string(row.parent_row) +
			                ", " + std::to_string(ord) + ")";
			continue;
		}
		std::string select;
		for (idx_t i = 0; i < column_count; i++) {
			auto &column = columns[i];
			select += "CAST(" + NewRowValue(column, row, root) + " AS " + column.type + ") AS " +
			          SQLIdentifier(column.name) + ", ";
		}
		parts += (parts.empty() ? "" : " UNION ALL ") + std::string("SELECT ") + select + std::to_string(ord) +
		         " AS __iceberg_ord";
	}
	if (!carried_rows.empty()) {
		std::string select;
		for (idx_t i = 0; i < column_count; i++) {
			auto &column = columns[i];
			select += "CAST(" + column.carried + " AS " + column.type + ") AS " + SQLIdentifier(column.name) + ", ";
		}
		parts += (parts.empty() ? "" : " UNION ALL ") + std::string("SELECT ") + select +
		         "v.ord AS __iceberg_ord FROM read_parquet(" + SQLString(*input.parent_root) +
		         ", binary_as_string = false, hive_partitioning = false, file_row_number = true) p JOIN (VALUES " +
		         carried_rows + ") v(row_number, ord) ON p.file_row_number = v.row_number";
	}
	std::string field_ids;
	for (idx_t i = 0; i < column_count; i++) {
		field_ids += (field_ids.empty() ? "" : ", ") + SQLString(columns[i].name) + ": " + columns[i].field_ids;
	}
	auto sql = "COPY (SELECT * EXCLUDE (__iceberg_ord) FROM (" + parts + ") ORDER BY __iceberg_ord) TO " +
	           SQLString(path) + " (FORMAT parquet, FIELD_IDS {" + field_ids +
	           "}, KV_METADATA {'schema-id': " + SQLString(std::to_string(input.schema_id)) +
	           ", 'format-version': " + SQLString(std::to_string(PARQUET_MANIFEST_FORMAT_VERSION)) +
	           ", 'snapshot-id': " + SQLString(std::to_string(input.snapshot_id)) + "})";
	// registered before it is written, so that a failed attempt removes it
	created.push_back(path);
	FetchAll(connection.Execute(sql));
	return static_cast<int64_t>(context.GetFileSystem().OpenFile(path, {FileFlags::READ}).Size());
}

ManifestRow V4ManifestWriter::WriteLeaf(const std::vector<const ManifestRow *> &rows, int64_t first_new_row_id) {
	if (rows.empty() || rows.size() > MUMBLING_MAX_POSITIONS) {
		throw InternalException("Iceberg leaf manifest must contain between 1 and " +
		                        std::to_string(MUMBLING_MAX_POSITIONS) + " entries");
	}
	auto path = JoinPath(input.metadata_directory, "leaf-" + GenerateUUID() + ".parquet");
	ManifestRow ref;
	ref.kind = ManifestRow::Kind::REFERENCE;
	ref.content = tracked_file::DATA_MANIFEST;
	ref.spec_id = rows[0]->spec_id;
	ref.info.format_version = PARQUET_MANIFEST_FORMAT_VERSION;
	ref.info.min_sequence_number = rows[0]->sequence_number;
	for (auto row : rows) {
		ref.info.min_sequence_number = std::min(ref.info.min_sequence_number, row->sequence_number);
		if (row->spec_id != ref.spec_id) {
			ref.spec_id.reset();
		}
		bool added = row->kind == ManifestRow::Kind::DATA_FILE;
		if (added) {
			ref.info.added_files++;
			ref.info.added_rows += row->record_count;
			if (!ref.first_row_id) {
				ref.first_row_id = row->first_row_id;
			}
		} else {
			ref.info.existing_files++;
			ref.info.existing_rows += row->record_count;
		}
	}
	ref.file_size = WriteManifest(path, rows, false);
	ref.file_format = "parquet";
	ref.location = RelativizeLocation(metadata.location, path);
	ref.record_count = static_cast<int64_t>(rows.size());
	ref.status = 1;
	ref.snapshot_id = input.snapshot_id;
	ref.sequence_number = input.sequence_number;
	// a leaf of existing files consumes no new IDs: all of its entries carry explicit identities
	if (!ref.first_row_id) {
		ref.first_row_id = first_new_row_id;
	}
	return ref;
}

IcebergV4RootWritten V4ManifestWriter::Write() {
	ReadParent();
	BuildColumns();
	auto fs = context.GetFileSystem();
	if (!fs.IsRemote(input.metadata_directory) && !fs.Exists(input.metadata_directory)) {
		CreateMissingParents(fs, input.metadata_directory);
		fs.CreateDirectory(input.metadata_directory);
	}
	auto max_inline = input.max_inlined_data_files;
	const idx_t group_size = max_inline ? max_inline : DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES;
	const auto first_new_id = input.files.empty() ? input.first_row_id : input.files.front().first_row_id;
	// rows are kept by address: reserve them all
	std::vector<ManifestRow> rows;
	rows.reserve(parent.entries.size() * 2 + input.legacy_manifests.size() + input.files.size() * 2 + 1);
	std::vector<const ManifestRow *> root, pending;
	auto flush_leaves = [&]() {
		for (idx_t start = 0; start < pending.size();) {
			// every physical entry must be addressable by a future manifest DV
			auto count = std::min<idx_t>(pending.size() - start, MUMBLING_MAX_POSITIONS);
			std::vector<const ManifestRow *> leaf(pending.begin() + static_cast<std::ptrdiff_t>(start),
			                                      pending.begin() + static_cast<std::ptrdiff_t>(start + count));
			rows.push_back(WriteLeaf(leaf, first_new_id));
			root.push_back(&rows.back());
			start += count;
		}
		pending.clear();
	};
	auto append_data = [&](const ManifestRow &row) {
		if (pending.size() == group_size) {
			flush_leaves();
		}
		pending.push_back(&row);
	};
	for (idx_t i = 0; i < parent.entries.size(); i++) {
		auto &entry = parent.entries[i];
		if (!entry.tracking.IsLive()) {
			continue;
		}
		ManifestRow row;
		row.kind = ManifestRow::Kind::CARRIED;
		row.parent_row = i;
		row.content = entry.content;
		row.record_count = entry.record_count;
		row.spec_id = entry.spec_id;
		row.sequence_number = entry.tracking.sequence_number.value_or(0);
		row.first_row_id = entry.tracking.first_row_id;
		rows.push_back(row);
		if (entry.content == tracked_file::DATA) {
			append_data(rows.back());
		} else {
			root.push_back(&rows.back());
		}
	}
	for (auto &manifest : input.legacy_manifests) {
		if (manifest.manifest_length < 0 || manifest.sequence_number < 0 || manifest.min_sequence_number < 0) {
			throw InvalidConfigurationException("Invalid length or sequence number on manifest '" +
			                                    manifest.manifest_path + "'");
		}
		if (!manifest.added_files_count || !manifest.existing_files_count || !manifest.deleted_files_count ||
		    !manifest.added_rows_count || !manifest.existing_rows_count || !manifest.deleted_rows_count) {
			throw InvalidConfigurationException("Manifest '" + manifest.manifest_path +
			                                    "' requires its file and row counts for Iceberg V4");
		}
		ManifestRow row;
		row.kind = ManifestRow::Kind::REFERENCE;
		auto data = manifest.content == ManifestContent::DATA;
		row.content = data ? tracked_file::DATA_MANIFEST : tracked_file::DELETE_MANIFEST;
		row.location = RelativizeLocation(metadata.location, manifest.manifest_path);
		row.file_format = "avro";
		row.file_size = manifest.manifest_length;
		if (row.file_size == 0) {
			// V1 snapshots can embed just a list of manifest paths
			row.file_size = static_cast<int64_t>(fs.OpenFile(manifest.manifest_path, {FileFlags::READ}).Size());
		}
		row.record_count = *manifest.added_files_count + *manifest.existing_files_count + *manifest.deleted_files_count;
		row.spec_id = manifest.partition_spec_id;
		row.status = 0;
		row.snapshot_id = manifest.added_snapshot_id;
		row.sequence_number = manifest.sequence_number;
		if (data) {
			row.first_row_id = manifest.first_row_id;
		}
		// pre-v4 manifests have no tracking timestamp: Iceberg uses the parent snapshot's commit time on upgrade
		row.timestamp_ms = input.parent_timestamp_ms;
		row.info.format_version = AVRO_MANIFEST_INFO_FORMAT_VERSION;
		row.info.added_files = *manifest.added_files_count;
		row.info.existing_files = *manifest.existing_files_count;
		row.info.deleted_files = *manifest.deleted_files_count;
		row.info.added_rows = *manifest.added_rows_count;
		row.info.existing_rows = *manifest.existing_rows_count;
		row.info.deleted_rows = *manifest.deleted_rows_count;
		row.info.min_sequence_number = manifest.min_sequence_number;
		rows.push_back(std::move(row));
		root.push_back(&rows.back());
	}
	for (auto &file : input.files) {
		ManifestRow row;
		row.kind = ManifestRow::Kind::DATA_FILE;
		row.file = &file;
		row.content = tracked_file::DATA;
		row.record_count = file.record_count;
		row.spec_id = file.spec_id;
		row.sequence_number = input.sequence_number;
		row.first_row_id = file.first_row_id;
		rows.push_back(row);
		append_data(rows.back());
	}
	if (max_inline == 0) {
		flush_leaves();
	} else {
		root.insert(root.end(), pending.begin(), pending.end());
	}
	IcebergV4RootWritten result;
	result.path = JoinPath(input.metadata_directory,
	                       "snap-" + std::to_string(input.snapshot_id) + "-" + GenerateUUID() + ".parquet");
	result.size = WriteManifest(result.path, root, true);
	return result;
}

} // namespace

IcebergV4RootWritten WriteV4RootManifest(Context &context, Connection &connection, const IcebergV4RootInput &input,
                                         std::vector<std::string> &created) {
	return V4ManifestWriter(context, connection, input, created).Write();
}

} // namespace iceberg_v2
