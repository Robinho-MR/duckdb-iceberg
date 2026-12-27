//===----------------------------------------------------------------------===//
//                         DuckDB
//
// iceberg_v2.hpp
//
// Iceberg on DuckDB's stable C++ API (tools/cpp/duckdb_cpp.hpp). Table
// metadata is read with yyjson, manifests with read_avro, data files with
// read_parquet in reader mode: a table function that lists the files of a
// snapshot, with their deletes as filter queries.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb_cpp_extension.hpp"

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

namespace iceberg_v2 {

using namespace duckdb::cxx;

//! The highest format version this implementation writes
constexpr int32_t MAX_ICEBERG_FORMAT_VERSION = 3;
//! The highest format version an append, and a CREATE TABLE or format-version upgrade, writes
constexpr int32_t MAX_ICEBERG_APPEND_VERSION = 4;
constexpr int32_t MAX_ICEBERG_DELETE_VERSION = 4;
constexpr int32_t MAX_ICEBERG_UPDATE_VERSION = 4;
constexpr int32_t MAX_ICEBERG_MERGE_VERSION = 4;
constexpr const char *ROOT_MANIFEST_MAX_INLINED_DATA_FILES = "iceberg_root_manifest_max_inlined_data_files";
constexpr uint64_t DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES = 1000;
//! The highest format version this implementation reads
constexpr int32_t MAX_ICEBERG_READ_VERSION = 4;
//! The spec ID of a V4 data file that records none: it is unpartitioned
constexpr int32_t NO_SPEC_ID = -1;
//! The positions a Mumbling v1 bitmap can hold
constexpr uint32_t MUMBLING_MAX_POSITIONS = 8192 * 256;
constexpr const char *VERSION_GUESSING_CONFIG_VARIABLE = "unsafe_enable_version_guessing";
constexpr const char *SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE = "iceberg_unsafe_skip_puffin_verification";
constexpr const char *METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE = "iceberg_metadata_log_clock_skew_ms";
constexpr const char *ENABLE_TABLE_STATISTICS_CONFIG_VARIABLE = "iceberg_enable_table_statistics";
//! The number of entries the manifest-list counts of a data manifest a scan reads may declare
constexpr const char *MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE = "iceberg_max_reserved_manifest_entries";
constexpr uint64_t DEFAULT_MAX_RESERVED_MANIFEST_ENTRIES = 1000000;
constexpr uint64_t MAX_MAX_RESERVED_MANIFEST_ENTRIES = 100000000;
constexpr const char *UNKNOWN_TABLE_VERSION = "?";
constexpr const char *DEFAULT_TABLE_VERSION_FORMAT = "v%s%s.metadata.json,%s%s.metadata.json";
constexpr const char *DEFAULT_VERSION_HINT_FILE = "version-hint.text";
//! v3 row lineage: the virtual columns, and the reserved field ids a data file stores them under
constexpr const char *ROW_ID_COLUMN_NAME = "_row_id";
constexpr const char *LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME = "_last_updated_sequence_number";
constexpr int32_t ROW_ID_FIELD_ID = 2147483540;
constexpr int32_t LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID = 2147483539;

//===--------------------------------------------------------------------===//
// SigV4
//===--------------------------------------------------------------------===//
struct AwsCredentials {
	std::string key_id;
	std::string secret;
	std::string session_token;
};
std::string Sha256Hex(const std::string &data);
std::string HmacSha256(const std::string &key, const std::string &data);
//! The current time as `YYYYMMDDTHHMMSSZ`
std::string AmzDate();
//! Adds the `Authorization`, `X-Amz-Date` (and `X-Amz-Security-Token`) headers of a SigV4 signature to the request
void SignRequest(HttpRequest &request, const AwsCredentials &credentials, const std::string &region,
                 const std::string &service, const std::string &amz_date);
//! The AWS region or service in the host of a URL, e.g.
//! `glue.us-east-1.amazonaws.com`
std::string GetAwsRegion(const std::string &url);
std::string GetAwsService(const std::string &url);
//! Decodes %XX escapes
std::string UrlDecode(const std::string &text);

//===--------------------------------------------------------------------===//
// Utilities
//===--------------------------------------------------------------------===//
std::string SQLString(const std::string &text);
std::string SQLIdentifier(const std::string &text);
//! A JSON string literal
std::string JsonQuote(const std::string &text);
std::string Lower(std::string text);
//! The text without leading and trailing spaces and tabs
std::string Trim(const std::string &text);
bool EndsWith(const std::string &text, const std::string &suffix);
bool StartsWith(const std::string &text, const std::string &prefix);
std::vector<std::string> Split(const std::string &text, char delimiter);
std::string JoinPath(const std::string &a, const std::string &b);
//! Creates the missing parents of a local directory; a failure is left to the write that needs it
void CreateMissingParents(const FileSystem &fs, const std::string &path);
//! Formats a printf pattern with %s placeholders only
std::string FormatPattern(const std::string &pattern, const std::vector<std::string> &values);
idx_t CountOccurrences(const std::string &text, const std::string &needle);
//! The precision limit of an Iceberg decimal: "Precision must be 38 or less"
constexpr idx_t ICEBERG_DECIMAL_MAX_PRECISION = 38;
//! Throws for a DECIMAL that is too wide for Iceberg
void VerifyIcebergDecimal(const LogicalType &type);

//! Reads a whole file through the file system of the context. An immutable file (a metadata file, unlike
//! version-hint.text) may be served from the external file cache without revalidation.
std::string ReadFile(Context &context, const std::string &path, bool immutable = false);
//! Reads a gzip-compressed file
std::string ReadGzipFile(Context &context, const std::string &path);

//! Reads every row of a query result as values
std::vector<std::vector<Value>> FetchAll(QueryResult result);
//! Runs a query in the transaction of the context
std::vector<std::vector<Value>> QueryInTransaction(Context &context, const std::string &sql);
int64_t GetInt(const Value &value, int64_t null_value = -1);
std::string GetText(const Value &value);
//! The child of a struct value by name, or nullopt
std::optional<Value> StructGet(const Value &value, const std::string &name);
//! The milliseconds since the epoch of a timestamp, rounded down
int64_t TimestampMillis(const Value &value);

//! A TIMESTAMP_MS as DuckDB prints it
std::string FormatTimestampMs(int64_t timestamp_ms);
//! The path of a file of a table that was moved since it was written
std::string GetFullPath(const std::string &table_path, const std::string &file_path);

//===--------------------------------------------------------------------===//
// Options of the table functions
//===--------------------------------------------------------------------===//
enum class SnapshotSource : uint8_t { LATEST, FROM_ID, FROM_TIMESTAMP };

struct IcebergOptions {
	bool allow_moved_paths = false;
	std::string metadata_compression_codec = "none";
	std::string table_version = UNKNOWN_TABLE_VERSION;
	bool version_explicitly_set = false;
	std::string version_name_format = DEFAULT_TABLE_VERSION_FORMAT;
	SnapshotSource snapshot_source = SnapshotSource::LATEST;
	int64_t snapshot_id = 0;
	//! Milliseconds since the epoch
	int64_t snapshot_timestamp_ms = 0;

	//! Reads the options from the named arguments of a call
	static IcebergOptions FromArguments(FunctionBindInput &input);
	//! The path of a file of the table, as the scan opens it
	std::string ResolvePath(const std::string &table_location, const std::string &path) const;
};

//! Declares the options a function takes, as typed keyword arguments
void AddIcebergOptions(FunctionSignature &signature, Factory &factory, bool with_snapshot);

//===--------------------------------------------------------------------===//
// Table metadata
//===--------------------------------------------------------------------===//
//! A field of a schema, with its nested fields
struct IcebergColumn {
	int32_t id = 0;
	std::string name;
	bool required = false;
	//! The Iceberg type of the field itself: a primitive, or struct, list or map. Its DuckDB type is `DuckDBType`.
	std::string type;
	//! The initial default, as a SQL literal of the field's DuckDB type
	std::optional<std::string> initial_default;
	//! The write default, as a SQL literal of the field's DuckDB type
	std::optional<std::string> write_default;
	//! The initial and write defaults as the metadata serializes them (JSON single values)
	std::optional<std::string> initial_default_json;
	std::optional<std::string> write_default_json;
	//! The documentation of the field, a column comment in DuckDB
	std::optional<std::string> doc;
	std::vector<IcebergColumn> children;
};

struct IcebergSchema {
	int32_t schema_id = 0;
	std::vector<IcebergColumn> columns;
	//! The fields that identify a row: required, and kept by schema changes
	std::vector<int32_t> identifier_field_ids;

	const IcebergColumn *FindColumn(int32_t field_id) const;
};

struct IcebergPartitionField {
	int32_t source_id = 0;
	int32_t field_id = 0;
	std::string name;
	std::string transform;
};

struct IcebergPartitionSpec {
	int32_t spec_id = 0;
	std::vector<IcebergPartitionField> fields;

	bool IsUnpartitioned() const;
};

struct IcebergSortOrder {
	int32_t order_id = 0;
	//! The source column of each field
	std::vector<int32_t> source_ids;
	//! The transform, direction and null order of each field
	std::vector<std::string> transforms;
	std::vector<std::string> directions;
	std::vector<std::string> null_orders;
};

struct IcebergSnapshot {
	int64_t snapshot_id = 0;
	std::optional<int64_t> parent_snapshot_id;
	std::optional<int64_t> sequence_number;
	int64_t timestamp_ms = 0;
	std::string manifest_list;
	//! Manifests of a v1 snapshot without a manifest list
	std::vector<std::string> manifests;
	std::string operation;
	std::vector<std::pair<std::string, std::string>> summary;
	std::optional<int32_t> schema_id;
	//! v3 row lineage: the first row id and the number of rows the snapshot added
	std::optional<int64_t> first_row_id;
	std::optional<int64_t> added_rows;
	//! V4: the root manifest, as stored, instead of a manifest list
	std::optional<std::string> root_manifest;
	std::optional<int64_t> root_size_in_bytes;
	//! Whether the root manifest is encrypted
	bool root_key_id = false;
};

//! A branch or tag of a table
struct IcebergRef {
	std::string name;
	std::string type;
	int64_t snapshot_id = 0;
	std::optional<int64_t> max_ref_age_ms;
	std::optional<int64_t> min_snapshots_to_keep;
	std::optional<int64_t> max_snapshot_age_ms;
};

//! A V4 stats-only field of the table metadata's stats-fields
struct IcebergStatsField {
	//! The declared primitive type, if any
	std::optional<std::string> data_type;
	std::string type;
	std::optional<int32_t> partition_field_id;
};

struct IcebergTableMetadata {
	int32_t format_version = 1;
	std::string table_uuid;
	std::string location;
	int64_t last_sequence_number = 0;
	//! v3 row lineage: the first row id of the next snapshot
	std::optional<int64_t> next_row_id;
	int32_t last_column_id = 0;
	int32_t current_schema_id = 0;
	std::map<int32_t, IcebergSchema> schemas;
	int32_t default_spec_id = 0;
	std::map<int32_t, IcebergPartitionSpec> partition_specs;
	//! The highest partition field id assigned
	int32_t last_partition_id = 999;
	std::vector<IcebergSortOrder> sort_orders;
	int32_t default_sort_order_id = 0;
	std::optional<int64_t> current_snapshot_id;
	//! In the order of the metadata
	std::vector<IcebergSnapshot> snapshots;
	//! (snapshot id, timestamp ms), oldest first
	std::vector<std::pair<int64_t, int64_t>> snapshot_log;
	std::map<std::string, std::string> properties;
	//! The JSON document the metadata was parsed from
	std::string metadata_json;
	//! The branches and tags, by name
	std::vector<IcebergRef> refs;
	//! V4 stats-fields, by field ID
	std::map<int32_t, IcebergStatsField> stats_fields;

	const IcebergSnapshot *FindSnapshot(int64_t snapshot_id) const;
	const IcebergSnapshot *GetSnapshotByTimestamp(int64_t timestamp_ms) const;
	const IcebergSchema &GetSchema(int32_t schema_id) const;
	const IcebergPartitionSpec &GetPartitionSpec(int32_t spec_id) const;
};

//! The snapshot a scan reads, and the schema it reads it with
struct IcebergSnapshotScan {
	const IcebergSnapshot *snapshot = nullptr;
	int32_t schema_id = 0;
};

//! A table's metadata, with the location its files are found at
struct IcebergResolvedTable {
	std::string table_location;
	IcebergTableMetadata metadata;
	//! The snapshots a transaction added and has not committed: the rows of their files have no row ids yet
	std::set<int64_t> pending_snapshot_ids;
	//! The data manifests such a snapshot gives row ids, after an upgrade to v3: theirs are not assigned yet either
	std::set<std::string> pending_row_id_manifests;
	//! Whether this is the state a transaction's own changes made, which no statistics file describes
	bool changed_in_transaction = false;
	//! The location V4 relative paths resolve against, when it is not the metadata's location
	std::string relative_base;

	IcebergSnapshotScan GetSnapshot(const IcebergOptions &options) const;
	const std::string &RelativeBase() const {
		return relative_base.empty() ? metadata.location : relative_base;
	}
};

//! A V4 location: a URI with a scheme as it is, otherwise relative to the table location
std::string ResolveTableRelativeLocation(const std::string &table_location, const std::string &location);
//! The key a position delete matches a data file path by: with `qualify`, a bare absolute path as a file:// URI
std::string DeletePathKey(const std::string &path, bool qualify = true);
//! A path below the table location as a V4 snapshot stores it: relative to the location
std::string RelativizeLocation(const std::string &table_location, const std::string &path);

//! Parses table metadata JSON
IcebergTableMetadata ParseTableMetadata(const std::string &json);
//! The fields of a partition spec from the JSON array a v1 manifest stores as its 'partition-spec'; nullopt when it is
//! not one. The spec id is 0.
std::optional<IcebergPartitionSpec> ParsePartitionSpecFields(const std::string &json);
//! Checks the 'schema' a manifest without a 'schema-id' stores, as the original reader does
void CheckManifestWriterSchema(const std::string &json, const std::string &prefix, int64_t format_version);
//! The path of the metadata file of a table location
std::string GetMetadataPath(Context &context, const std::string &path, const IcebergOptions &options);
//! Reads the metadata of the table at a path (a table directory or a metadata
//! file); with `committed`, a catalog table as the transaction first saw it, without its own changes
IcebergResolvedTable ResolveTableMetadata(Context &context, const std::string &path, const IcebergOptions &options,
                                          bool committed = false);
//! The table of an attached Iceberg catalog that a name `database.schema.table` refers to, as the transaction of
//! the context sees it (with `committed`, as it first saw it); nullopt when the name refers to none
std::optional<IcebergResolvedTable> ResolveCatalogTable(Context &context, const std::string &name,
                                                        bool committed = false);
//! The components of a qualified name, unquoted
std::vector<std::string> ParseQualifiedName(const std::string &name);
//! Checks that a primitive Iceberg type is one DuckDB reads
void VerifyIcebergPrimitive(const std::string &type);
//! The DuckDB type of a field, built from its Iceberg type. A coordinate system DuckDB does not identify is kept.
LogicalType DuckDBType(Factory &factory, const IcebergColumn &column);
//! The DuckDB type of a field as SQL, for generated queries; nothing when SQL can't spell it, which is when it holds a
//! coordinate system DuckDB does not identify: SQL would refuse it
std::optional<std::string> DuckDBTypeSQL(const IcebergColumn &column);
//! `DuckDBTypeSQL`, with a coordinate system SQL can't spell left out, for a query that writes no file
std::string DuckDBTypeSQLWithoutCrs(const IcebergColumn &column);
//! `DuckDBTypeSQL` of the type a field is written to a data file with
std::optional<std::string> WrittenTypeSQL(const IcebergColumn &column);
//! Whether the field or one of its children is a geography in OGC:CRS84
bool HasDefaultCrsGeography(const IcebergColumn &column);
//! A primitive Iceberg type as a schema written by DuckDB spells it
std::string CanonicalPrimitiveType(const std::string &type);

//===--------------------------------------------------------------------===//
// Manifests
//===--------------------------------------------------------------------===//
enum class ManifestContent : uint8_t { DATA = 0, DELETES = 1 };
enum class EntryStatus : uint8_t { EXISTING = 0, ADDED = 1, DELETED = 2 };
enum class FileContent : uint8_t { DATA = 0, POSITION_DELETES = 1, EQUALITY_DELETES = 2 };

//! The summary of the values of a partition field in the files of a manifest
struct IcebergPartitionSummary {
	bool contains_null = false;
	std::optional<bool> contains_nan;
	//! In the binary single-value serialization of the partition field's type
	std::optional<std::string> lower_bound;
	std::optional<std::string> upper_bound;
};

struct IcebergRootReference;

struct IcebergManifest {
	std::string manifest_path;
	int64_t manifest_length = 0;
	int32_t partition_spec_id = 0;
	ManifestContent content = ManifestContent::DATA;
	int64_t sequence_number = 0;
	int64_t min_sequence_number = 0;
	int64_t added_snapshot_id = 0;
	//! The file counts of the manifest list, optional in v1
	std::optional<int64_t> added_files_count;
	std::optional<int64_t> existing_files_count;
	std::optional<int64_t> deleted_files_count;
	//! The row counts of the manifest list, optional in v1
	std::optional<int64_t> added_rows_count;
	std::optional<int64_t> existing_rows_count;
	std::optional<int64_t> deleted_rows_count;
	//! One per field of the partition spec
	std::vector<IcebergPartitionSummary> partitions;
	//! v3 row lineage: the first row id of the first data file without one
	std::optional<int64_t> first_row_id;
	//! V4: the root manifest entry the manifest is, or the root's own data files
	std::shared_ptr<const IcebergRootReference> root_reference;
};

struct IcebergDataFile {
	FileContent content = FileContent::DATA;
	std::string file_path;
	std::string file_format;
	//! The partition tuple by partition field name: each value as text, nullopt
	//! for NULL
	std::vector<std::pair<std::string, std::optional<std::string>>> partition;
	int64_t record_count = 0;
	int64_t file_size_in_bytes = 0;
	std::vector<int32_t> equality_ids;
	std::optional<std::string> referenced_data_file;
	std::optional<int64_t> content_offset;
	std::optional<int64_t> content_size_in_bytes;
	//! v3 row lineage: as recorded, or inherited from the manifest
	std::optional<int64_t> first_row_id;
	//! The metrics of the file by field id; the bounds in the binary single-value serialization
	std::map<int32_t, int64_t> column_sizes;
	std::map<int32_t, int64_t> value_counts;
	std::map<int32_t, int64_t> null_value_counts;
	std::map<int32_t, int64_t> nan_value_counts;
	std::map<int32_t, std::string> lower_bounds;
	std::map<int32_t, std::string> upper_bounds;
	//! As recorded, for the metadata functions
	std::vector<int64_t> split_offsets;
	std::optional<int32_t> sort_order_id;
	//! A V4 deletion vector does not record the size of its Puffin file
	bool file_size_unknown = false;
};

struct IcebergManifestEntry {
	EntryStatus status = EntryStatus::ADDED;
	//! After inheritance from the manifest
	int64_t snapshot_id = 0;
	//! After inheritance from the manifest
	int64_t sequence_number = 0;
	int64_t file_sequence_number = 0;
	//! Whether an EXISTING or DELETED entry has no sequence number, which only ADDED entries inherit: the metadata
	//! functions report NULL for it
	bool sequence_number_missing = false;
	bool file_sequence_number_missing = false;
	IcebergDataFile data_file;
	//! V4: the spec of the entry itself, NO_SPEC_ID when it records none
	std::optional<int32_t> spec_id;
	//! V4: the deletion vector colocated with the data file
	std::shared_ptr<const IcebergDataFile> deletion_vector;
};

//! The partition spec of a data entry: its own in V4, otherwise its manifest's
inline int32_t EntrySpecId(const IcebergManifest &manifest, const IcebergManifestEntry &entry) {
	return entry.spec_id ? *entry.spec_id : manifest.partition_spec_id;
}

//! What a manifest that a V4 root manifest describes inherits from its root entry
struct IcebergRootReference {
	enum class Kind : uint8_t { DIRECT, LEAF, AVRO };
	Kind kind = Kind::DIRECT;
	//! The location of the child as the root records it
	std::string location;
	//! The schema the content statistics of the scan bind with
	int32_t stats_schema_id = 0;
	//! The physical entries of the child
	int64_t record_count = 0;
	//! The physical positions of the child this root hides, sorted
	std::vector<uint32_t> masked_positions;
	//! The content statistics of the child as metrics, for pruning; null when it records none
	std::shared_ptr<const IcebergDataFile> stats;
	//! DIRECT: the root's live data files
	std::vector<IcebergManifestEntry> entries;

	bool IsMasked(idx_t position) const;
};

struct IcebergManifestWithEntries {
	IcebergManifest manifest;
	std::vector<IcebergManifestEntry> entries;
	//! The fields of the `data_file` struct of the manifest, with their types
	std::vector<std::pair<std::string, LogicalTypeId>> data_file_fields;
	//! The key of its entries in the manifest cache, empty when they are not cached
	std::string cache_key;
};

//! The rows of a query, with the names and types of its columns
struct IcebergNamedRows {
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	std::vector<std::vector<Value>> rows;

	std::optional<idx_t> Find(const std::string &name) const {
		for (idx_t i = 0; i < names.size(); i++) {
			if (names[i] == name) {
				return i;
			}
		}
		return std::nullopt;
	}
};

//! The rows of the manifest lists a transaction stages snapshots on, by the manifest-list path of their snapshot: the
//! list of a base snapshot is read once, and the list a staged snapshot writes is not read back
class IcebergManifestListCache {
public:
	std::shared_ptr<const IcebergNamedRows> Get(const std::string &manifest_list) {
		std::lock_guard<std::mutex> guard(lock);
		auto found = lists.find(manifest_list);
		return found == lists.end() ? nullptr : found->second;
	}
	void Put(const std::string &manifest_list, std::shared_ptr<const IcebergNamedRows> rows) {
		std::lock_guard<std::mutex> guard(lock);
		lists[manifest_list] = std::move(rows);
	}
	//! The table moved from the snapshot of `previous` to the one of `next`
	void Replace(const std::string &previous, const std::string &next, std::shared_ptr<const IcebergNamedRows> rows) {
		std::lock_guard<std::mutex> guard(lock);
		lists.erase(previous);
		lists[next] = std::move(rows);
	}
	void Clear() {
		std::lock_guard<std::mutex> guard(lock);
		lists.clear();
	}

private:
	std::mutex lock;
	std::map<std::string, std::shared_ptr<const IcebergNamedRows>> lists;
};

//! Reads the manifest list of a snapshot, through `lists` when given
//! A row of iceberg_manifests for a V4 snapshot: the root manifest itself, then each live manifest it references
struct IcebergRootManifestRow {
	std::string path;
	std::string file_format;
	std::optional<int64_t> length;
	//! nullopt for the root manifest
	std::optional<ManifestContent> content;
	std::optional<int32_t> spec_id;
	std::optional<int64_t> added_snapshot_id;
	std::optional<int64_t> added_files_count;
	std::optional<int64_t> existing_files_count;
	std::optional<int64_t> deleted_files_count;
	std::optional<int64_t> modified_files_count;
	std::optional<int64_t> replaced_files_count;
	std::optional<int64_t> added_rows_count;
	std::optional<int64_t> existing_rows_count;
	std::optional<int64_t> deleted_rows_count;
	std::optional<int64_t> modified_rows_count;
	std::optional<int64_t> replaced_rows_count;
};
std::vector<IcebergRootManifestRow> ReadRootManifestRows(Context &context, const IcebergResolvedTable &table,
                                                         const IcebergSnapshot &snapshot);
std::vector<IcebergManifest> ReadSnapshotManifestList(Context &context, const IcebergResolvedTable &table,
                                                      const IcebergSnapshot &snapshot, const IcebergOptions &options,
                                                      IcebergManifestListCache *lists = nullptr,
                                                      Connection *connection = nullptr);
//! The rows of the manifest list of a snapshot, read once while `lists` holds them
std::shared_ptr<const IcebergNamedRows>
ReadManifestListRows(Context &context, const IcebergResolvedTable &table, const IcebergSnapshot &snapshot,
                     const IcebergOptions &options, IcebergManifestListCache *lists, Connection *connection = nullptr);
//! Reads the manifest list and the manifests of a snapshot
std::vector<IcebergManifestWithEntries> ReadSnapshotManifests(Context &context, const IcebergResolvedTable &table,
                                                              const IcebergSnapshot &snapshot,
                                                              const IcebergOptions &options);
//! Whether iceberg_enable_manifest_cache is set in `context`
bool ManifestCacheEnabled(Context &context);
//! Reads the entries of a manifest of the manifest list of a snapshot, with `connection` when given; `manifest_cache`
//! overrides iceberg_enable_manifest_cache of `context`
IcebergManifestWithEntries ReadManifestWithEntries(Context &context, const IcebergResolvedTable &table,
                                                   IcebergManifest manifest, const IcebergOptions &options,
                                                   Connection *connection = nullptr,
                                                   std::optional<bool> manifest_cache = std::nullopt);
std::string ManifestContentToString(ManifestContent content);
std::string EntryStatusToString(EntryStatus status);
std::string FileContentToString(FileContent content);
//! The text of a bound in the binary single-value serialization of the type of a field, nullopt if unreadable
std::optional<std::string> DecodeIcebergBound(Factory &factory, const IcebergColumn &column, const std::string &bytes);
//! The text of a lower or upper bound that files are pruned by, nullopt if it bounds nothing: a bound of the wrong size
//! is unreadable, and a string bound cut inside a character is repaired - the lower bound to its valid prefix, the
//! upper bound to that prefix with its last code point incremented
std::optional<std::string> DecodeIcebergPruningBound(Factory &factory, const IcebergColumn &column,
                                                     const std::string &bytes, bool upper);

//! Throws if a write.target-file-size-bytes value cannot be a memory size, which needs a number first
void VerifyTargetFileSize(const std::string &size);

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//
//! A data file of a scan, with its deletes as a filter query
struct IcebergScanFile {
	std::string path;
	std::optional<int64_t> row_count;
	std::optional<std::string> filter_query;
	//! Values as text by column name that replace the columns of the file, nullopt for NULL
	std::vector<std::pair<std::string, std::optional<std::string>>> column_values;
	//! Identity partition values as text by column name, for the columns the file lacks
	std::vector<std::pair<std::string, std::string>> column_defaults;
	//! Statistics of the columns from the manifest, by quoted column path and statistic name
	std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>> column_statistics;
	//! The manifest of the plan that lists the file
	idx_t manifest_index = 0;
	//! The partition spec of the file, NO_SPEC_ID for a V4 file that records none
	int32_t spec_id = 0;
	//! The manifest entry of the file: its path as recorded, partition values and metrics
	std::shared_ptr<const IcebergDataFile> data_file;
	//! The data sequence number of the file
	int64_t sequence_number = 0;
	//! The live delete files that apply to the file, which `filter_query` folds in
	std::vector<std::shared_ptr<const IcebergDataFile>> delete_files;
	//! v3 row lineage: the first row id of the file, none while its snapshot is not committed
	std::optional<int64_t> first_row_id;
	//! Whether the deletes of the file are left to the scan, which folds them in once the file survives pruning
	bool deletes_deferred = false;
	//! The identity partition values of the file by source field id, for the equality deletes of deferred deletes
	std::map<int32_t, std::string> identity_constants;
	//! V4: the deletion vector colocated with the file, which replaces its position deletes
	std::shared_ptr<const IcebergDataFile> deletion_vector;
	//! Whether the snapshot is a V4 one, whose position deletes match qualified paths
	bool qualify_delete_paths = false;
};

struct IcebergScanPlan {
	std::vector<IcebergScanFile> files;
	//! The data manifests of the snapshot
	std::vector<IcebergManifest> manifests;
	//! Whether every file knows its row count
	bool exact_count = true;
	idx_t cardinality = 0;
	//! The delete manifests of the snapshot, without their entries, when the deletes are deferred
	std::vector<IcebergManifest> delete_manifests;
};

//! Whether a scan of the table with this schema has the row lineage columns: from format version 3 on, unless the
//! schema has columns of their names
bool HasRowLineage(const IcebergTableMetadata &metadata, const IcebergSchema &schema);
//! Plans the files of a scan of a snapshot. With `defer_deletes`, the delete manifests are not read, and each file is
//! left for the scan to fold its deletes into once pruning kept it, as the original loads delete manifests lazily.
IcebergScanPlan PlanScan(Context &context, const IcebergResolvedTable &table, const IcebergSnapshotScan &scan,
                         const IcebergOptions &options, bool defer_deletes = false);
//! The `schema` option of read_parquet for a schema: its columns by field id, their types as TYPE values
Value MakeReaderSchema(Factory &factory, const IcebergSchema &schema);
//! `MakeReaderSchema` as SQL, for a generated query: the types as SQL, without a coordinate system SQL can't spell
std::string MakeReaderSchemaSQL(Factory &factory, const IcebergSchema &schema);
//! A positional delete file or deletion vector of a snapshot that applies to a data file
struct IcebergAppliedDelete {
	const IcebergManifest *manifest = nullptr;
	const IcebergManifestEntry *entry = nullptr;
};
//! The only data file a delete file holds deletes for: its referenced_data_file, or for a position delete file the
//! path both of its file_path bounds agree on, as Iceberg Java reads them. Null when it may cover several files.
const std::string *SingleReferencedDataFile(const IcebergDataFile &delete_file);
//! The positional delete files and deletion vectors of the manifests that apply to a data file
std::vector<IcebergAppliedDelete> PositionalDeletesOf(const IcebergTableMetadata &metadata,
                                                      const std::vector<IcebergManifestWithEntries> &manifests,
                                                      const IcebergManifest &data_manifest,
                                                      const IcebergManifestEntry &data_entry);
//! Whether a positional or equality delete file of a snapshot applies to a data file, as the scan applies it
bool DeleteFileAppliesTo(const IcebergTableMetadata &metadata, const IcebergManifest &delete_manifest,
                         const IcebergManifestEntry &delete_entry, const IcebergManifest &data_manifest,
                         const IcebergManifestEntry &data_entry);
//! A query of the column `pos` of the positions of a data file that positional delete files delete
std::string DeletedPositionsSQL(const IcebergOptions &options, const std::string &table_location,
                                const IcebergDataFile &data_file, const std::vector<const IcebergDataFile *> &deletes);
//! A Puffin file with one deletion-vector-v1 blob, at offset 4, of the sorted positions; sets the size of the blob
std::string EncodeDeletionVectorPuffin(const std::vector<int64_t> &positions, const std::string &referenced_data_file,
                                       int64_t &blob_size);
//! A deletion vector of a Puffin file that holds several: its sorted positions, the data file it deletes from, and
//! the offset and length of its blob, which the encoding sets
struct PuffinDeletionVector {
	std::vector<int64_t> positions;
	std::string referenced_data_file;
	int64_t offset = 0;
	int64_t length = 0;
};
//! A Puffin file with a deletion-vector-v1 blob for each vector, in order
std::string EncodeDeletionVectorsPuffin(std::vector<PuffinDeletionVector> &vectors);
//! What a commit removes a file of the table by: its path, and for a deletion vector also its offset, as a Puffin
//! file can hold the vectors of several data files
std::string RemovedFileKey(const IcebergDataFile &file);
//! The table function that lists the data files of a scan for read_parquet
TableFunction MakeScanFunction(Factory &factory, const std::string &name);
//! Binds a scan of a resolved table: sets the bind data, cardinality and reader
//! options
void BindScan(TableFunction::BindInput &input, const IcebergResolvedTable &table, const IcebergOptions &options);
void BindScan(VirtualTableEntry::ScanBindInput &input, const IcebergResolvedTable &table,
              const IcebergOptions &options);

//===--------------------------------------------------------------------===//
// Writes
//===--------------------------------------------------------------------===//
//===--------------------------------------------------------------------===//
// Partitioning and sort orders of new tables
//===--------------------------------------------------------------------===//
//! The partition spec of the keys of PARTITIONED BY (SQL in DuckDB's dialect,
//! e.g. `bucket(16, id)` or `"day"(ts)`) over a schema
IcebergPartitionSpec BuildPartitionSpec(const std::vector<std::string> &keys, const IcebergSchema &schema,
                                        int32_t spec_id, int32_t first_field_id);
//! `BuildPartitionSpec` without `FinalizePartitionFieldNames`, for fields that may still take ids of earlier specs
IcebergPartitionSpec BuildPartitionSpecFields(const std::vector<std::string> &keys, const IcebergSchema &schema,
                                              int32_t spec_id, int32_t first_field_id);
//! Renames new fields (ids from `first_new_field_id`) whose name a column or another field has, as Iceberg Java does
void FinalizePartitionFieldNames(IcebergPartitionSpec &spec, const IcebergSchema &schema, int32_t first_new_field_id);
std::string PartitionSpecJSON(const IcebergPartitionSpec &spec);
//! The JSON of the sort order of the keys of SORTED BY over a schema
//! `default_order` and `default_null_order` are the values of the settings of the same name
std::string SortOrderJSON(const std::vector<std::string> &keys, const IcebergSchema &schema, int32_t order_id,
                          const std::string &default_order = "asc",
                          const std::string &default_null_order = "nulls_last");
//! The Iceberg type of the value of a partition field
std::string PartitionResultIcebergType(const IcebergPartitionField &field, const IcebergSchema &schema);
//! The DuckDB type of the value of a partition field, as SQL
std::string PartitionResultType(const IcebergPartitionField &field, const IcebergSchema &schema);
//! SQL computing the value of a partition field from the columns of a row
std::string PartitionExpression(const IcebergPartitionField &field, const IcebergSchema &schema);
//! SQL computing the value a partitioned write names the directory of a field by: the partition value, with a day
//! as the days since the epoch
std::string PartitionDirectoryExpression(const IcebergPartitionField &field, const IcebergSchema &schema);
//! The PARTITION_PATH of a partitioned write that names temporal values as other Iceberg writers do, e.g.
//! `year_ts=2026` instead of `year_ts=56`; unset when the hive directories of the partition columns already match
std::optional<std::string> PartitionPathExpression(const IcebergPartitionSpec &spec, const IcebergSchema &schema);
//! The partition value of a field from the value its directory is named by
std::string PartitionValueOfDirectory(const IcebergPartitionField &field, const std::string &directory_value);
//! The text of a FLOAT partition value: the digits of its exact DOUBLE widening, so that the value stays the same
//! after a promotion to DOUBLE
std::string FloatPartitionText(float value);
//! A partition value of a manifest as text, nullopt for NULL
std::optional<std::string> PartitionValueText(const Value &value);
//! Whether every field of the spec is void or the identity of a top-level column: files are then partitioned on
//! the columns themselves, which stay in the files, as the original writes them
bool IdentityPartitionsOnly(const IcebergPartitionSpec &spec, const IcebergSchema &schema);
//! The column a partitioned write routes the rows of a field by: the source column for identity-only specs
std::string PartitionColumnName(const IcebergPartitionField &field, const IcebergSchema &schema, bool identity_only);
//! The partition value of `column`, a SQL expression of the source column's type, under the transform of `field`
std::string PartitionTransformExpression(const IcebergPartitionField &field, const IcebergSchema &schema,
                                         const std::string &column);
//! The ORDER BY list that sorts rows by a sort order, empty for an unsorted order
std::string SortOrderBy(const IcebergSortOrder &order, const IcebergSchema &schema);
//! The key of the source column of a partition field in the column statistics
//! of a parquet COPY ... (RETURN_STATS), e.g. `"s"."a"`
std::string PartitionSourceStatsKey(const IcebergPartitionField &field, const IcebergSchema &schema);

//! A table being written, with one schema and the partition spec new files are
//! written with
struct IcebergTableWrite {
	std::string location;
	std::string table_uuid;
	int32_t format_version = 2;
	IcebergSchema schema;
	//! The current schema plus the columns an older schema had that a partition spec still refers to: historical
	//! partition values keep the type of their dropped source. Empty for a new table, where it is `schema`
	IcebergSchema partition_schema;
	IcebergPartitionSpec spec;
	int32_t last_column_id = 0;
	std::map<std::string, std::string> properties;
	//! The sort order new files are written in, and its ORDER BY over the columns; unset when unsorted
	std::optional<int32_t> sort_order_id;
	std::string order_by;

	const IcebergSchema &PartitionSchema() const {
		return partition_schema.columns.empty() ? schema : partition_schema;
	}
};

//! A manifest written, as its manifest list entry describes it
struct IcebergWrittenManifest {
	std::string path;
	int64_t length = 0;
	int64_t snapshot_id = 0;
	int32_t partition_spec_id = 0;
	//! 0 for data, 1 for deletes
	int32_t content = 0;
	int64_t sequence_number = 0;
	int64_t min_sequence_number = 0;
	int32_t added_files = 0;
	int32_t existing_files = 0;
	int32_t deleted_files = 0;
	int64_t added_rows = 0;
	int64_t existing_rows = 0;
	int64_t deleted_rows = 0;
	std::optional<int64_t> first_row_id;
	//! One per field of the partition spec
	std::vector<IcebergPartitionSummary> partitions;
	//! A manifest of an earlier snapshot written again: it keeps its minimum sequence number and the row id it replaces
	bool rewritten = false;
	//! The manifest a rewritten one replaces; it takes that one's place in the manifest list
	std::string replaces;
};

//! A snapshot to add to the metadata of a table
struct IcebergNewSnapshot {
	int64_t snapshot_id = 0;
	std::optional<int64_t> parent_snapshot_id;
	int64_t sequence_number = 0;
	int64_t timestamp_ms = 0;
	std::string operation;
	std::string manifest_list;
	std::vector<std::pair<std::string, std::string>> summary;
	int32_t schema_id = 0;
	//! v3 row lineage
	int64_t first_row_id = 0;
	int64_t added_rows = 0;
	//! V4: the root manifest, relative to the table location, instead of a manifest list
	std::optional<std::string> root_manifest;
	int64_t root_size_in_bytes = 0;
};

//! A data file a V4 snapshot adds
struct IcebergV4DataFile {
	std::string path;
	std::string file_format = "parquet";
	int64_t file_size = 0;
	int64_t record_count = 0;
	//! Set when the spec of the file is partitioned, with the value of each partition field by its ID as text
	std::optional<int32_t> spec_id;
	std::vector<std::pair<int32_t, std::optional<std::string>>> partition;
	std::optional<int32_t> sort_order_id;
	int64_t first_row_id = 0;
};

//! A deletion vector a V4 snapshot attaches to a data file
struct IcebergV4DeletionVector {
	//! Relative to the table location when below it
	std::string location;
	int64_t offset = 0;
	int64_t size_in_bytes = 0;
	int64_t cardinality = 0;
};

//! The rows a V4 snapshot deletes, as upstream's IcebergRowDelta
struct IcebergV4RowDelta {
	//! By the DeletePathKey of the resolved data file path
	std::map<std::string, IcebergV4DeletionVector> deletion_vectors;
	//! The delete files the new vectors replace: the DeletePathKey of the resolved path, and a vector's offset
	std::set<std::pair<std::string, std::optional<int64_t>>> superseded;
	//! The DeletePathKeys of the manifests that list the files; unset to check every manifest
	std::optional<std::set<std::string>> updated_leaves;
	//! A DELETE keeps changed data files in the root
	bool delete_operation = false;
};

//! The snapshot a V4 root manifest is written for, and what it refers to
struct IcebergV4RootInput {
	const IcebergTableMetadata *metadata = nullptr;
	const IcebergTableWrite *write = nullptr;
	std::string metadata_directory;
	int64_t snapshot_id = 0;
	int64_t sequence_number = 0;
	int32_t schema_id = 0;
	//! The first row ID of the snapshot
	int64_t first_row_id = 0;
	//! The root manifest of the parent snapshot, resolved
	std::optional<std::string> parent_root;
	std::optional<int64_t> parent_timestamp_ms;
	//! After an upgrade, the manifests of the parent snapshot's manifest list, with their row IDs
	std::vector<IcebergManifest> legacy_manifests;
	std::vector<IcebergV4DataFile> files;
	uint64_t max_inlined_data_files = DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES;
	//! The table, which the Avro manifests are read with, and the base its relative locations resolve against
	const IcebergResolvedTable *table = nullptr;
	std::string relative_base;
	IcebergV4RowDelta delta;
};

struct IcebergV4RootWritten {
	std::string path;
	int64_t size = 0;
};

//! Writes the root manifest of a V4 snapshot and the leaves it writes; `created` gets each path before it is written
IcebergV4RootWritten WriteV4RootManifest(Context &context, Connection &connection, const IcebergV4RootInput &input,
                                         std::vector<std::string> &created);

//! A data file written, as a manifest entry records it
struct IcebergDataFileWritten {
	std::string path;
	int64_t record_count = 0;
	int64_t file_size = 0;
	//! The column statistics of a parquet COPY ... (RETURN_STATS), as a SQL
	//! MAP(VARCHAR, MAP(VARCHAR, VARCHAR))
	std::string column_statistics;
	//! The same statistics, by column and statistic
	std::map<std::string, std::map<std::string, std::string>> statistics;
	//! The value of each field of the partition spec as text, nullopt for NULL
	std::vector<std::optional<std::string>> partition;
	//! For a positional delete file, the data file its deletes are in
	std::optional<std::string> referenced_data_file;
	//! PARQUET, or PUFFIN for a deletion vector, which also has the offset and size of its blob
	std::string file_format = "parquet";
	std::optional<int64_t> content_offset;
	std::optional<int64_t> content_size_in_bytes;
};

//! The path a manifest records for a file a COPY into `directory` reported
std::string WrittenFilePath(const std::string &directory, const std::string &reported);
std::string GenerateUUID();
int64_t GenerateSnapshotId();
//! A table location as the metadata stores it: remote paths as they are, local
//! ones as absolute file:// URIs
std::string QualifyTableLocation(Context &context, const std::string &path);
//! The schema of a new table with the columns of a query, its field ids
//! assigned
IcebergSchema BuildIcebergSchema(const std::vector<std::string> &names, const std::vector<LogicalType> &types,
                                 int32_t format_version, int32_t &last_column_id);
std::string SchemaToJSON(const IcebergSchema &schema);
//! A new column of a schema, with field ids after `last_column_id`, which it advances
IcebergColumn MakeIcebergColumn(const std::string &name, const LogicalType &type, int32_t format_version,
                                int32_t &last_column_id);
//! The FIELD_IDS option of a parquet COPY, as a SQL literal
std::string ParquetFieldIds(const IcebergSchema &schema);
//! The FIELD_IDS option of a parquet write, as a value
Value ParquetFieldIdsValue(Factory &factory, const IcebergSchema &schema);
//! The parquet options the write properties of a table ask for, by parquet
//! option name
std::vector<std::pair<std::string, std::string>>
ParquetPropertyOptions(const IcebergSchema &schema, const std::map<std::string, std::string> &properties);
//! The SHREDDING option that leaves the variants unshredded, empty when they
//! are shredded
std::string UnshreddedVariants(const IcebergSchema &schema, const std::map<std::string, std::string> &properties);
//! Column statistics of a written file as a SQL literal
std::string ColumnStatisticsSQL(const std::map<std::string, std::map<std::string, std::string>> &statistics);
//! The files as the relation `WriteDataManifest` reads, with the partition
//! values of the spec of `table`
std::string DataFilesRelation(Context &context, const IcebergTableWrite &table,
                              const std::vector<IcebergDataFileWritten> &files);
//! The options of a parquet COPY that writes data files of a table
std::string ParquetWriteOptions(const IcebergSchema &schema, const std::map<std::string, std::string> &properties);
//! A select list that casts the columns of a query to the types of the schema. A column whose type SQL can't spell is
//! passed through: its rows have that type already, see `CastToTableTypes`.
std::string CastToSchema(const IcebergSchema &schema);
//! Whether the column or one of its children has a fixed type
bool HasFixed(const IcebergColumn &column);
//! The column with its fixed types as binary
IcebergColumn FixedAsBinary(IcebergColumn column);
//! The expression of a write column: the column, cast to the type of the table when `cast` is set. A fixed value is
//! cast through BLOB, which checks its length.
std::string WriteColumnSQL(const IcebergColumn &column, bool cast);
//! The rows with every column whose type SQL can't spell cast to its type in the schema, where it differs from
//! `row_types`; nothing when no column needs that
std::optional<ColumnDataCollection> CastToTableTypes(Factory &factory, const ColumnDataCollection &rows,
                                                     const std::vector<LogicalType> &row_types,
                                                     const IcebergSchema &schema);
//! Writes a manifest of added data files, or of positional delete files for
//! `deletes`. `files` is a relation with the
//! columns file_path, record_count, file_size and column_statistics (of a
//! parquet COPY ... (RETURN_STATS)), optionally reading the collection by its
//! name.
IcebergWrittenManifest WriteDataManifest(Context &context, Connection &connection, const IcebergTableWrite &table,
                                         int64_t snapshot_id, int64_t sequence_number, const std::string &files,
                                         const ColumnDataCollection *collection, const std::string &collection_name,
                                         bool deletes = false,
                                         std::optional<int64_t> data_sequence_number = std::nullopt);
//! Writes a manifest list of the manifests of the snapshot before, at
//! `previous_list` unless empty, and `manifests`. A v3 list gives the manifests of the list before the first row ids
//! of `previous_row_ids` when set, and the ones the list before records otherwise. With `previous_rows`, the rows of
//! `previous_list`, that list is not read. Returns the rows written for `keep_rows`, and nullptr otherwise
std::shared_ptr<const IcebergNamedRows>
WriteManifestList(Connection &connection, const IcebergTableWrite &table,
                  const std::vector<IcebergWrittenManifest> &manifests, const std::string &path,
                  const std::string &previous_list, const std::set<std::string> &replaced = {},
                  const std::optional<std::map<std::string, int64_t>> &previous_row_ids = std::nullopt,
                  const IcebergNamedRows *previous_rows = nullptr, bool keep_rows = false);
//! For a manifest list written before an upgrade to v3, which records no first row ids: the first row ids of its
//! data manifests, from `next_row_id` on in list order, leaving out the `replaced` ones. Unset for a list that
//! records them. Reads `previous_rows` instead of `previous_list` when given.
std::optional<std::map<std::string, int64_t>>
PreviousManifestRowIds(Connection &connection, const std::string &previous_list, const std::set<std::string> &replaced,
                       int64_t &next_row_id, const IcebergNamedRows *previous_rows = nullptr);
//! Writes a manifest again for a snapshot that removes files: the entries of the `removed` paths become DELETED by
//! `snapshot_id`, the other live entries EXISTING with their sequence numbers and row ids, and its earlier DELETED
//! entries stay. `table` has the spec of the manifest. `first_row_id` is the row id of the manifest in this commit,
//! which data files without one inherit.
IcebergWrittenManifest RewriteManifest(Context &context, Connection &connection, const IcebergTableWrite &table,
                                       const IcebergManifestWithEntries &manifest, const std::string &path,
                                       const std::set<std::string> &removed, int64_t snapshot_id,
                                       std::optional<int64_t> first_row_id);
//! The sequence numbers and row ids a commit retry moves: those above the last ones of the table the transaction
//! started from, which its snapshots had assigned
struct IcebergIdentityShift {
	int64_t pending_sequence_number = 0;
	int64_t sequence_delta = 0;
	int64_t pending_row_id = 0;
	int64_t row_id_delta = 0;
};
//! Writes a manifest a snapshot of the transaction rewrote again, with the sequence numbers and row ids of the
//! files of earlier snapshots of the transaction moved by `shift`
IcebergWrittenManifest ShiftManifestIdentities(Context &context, Connection &connection, const IcebergTableWrite &table,
                                               const IcebergManifestWithEntries &manifest, const std::string &path,
                                               const IcebergWrittenManifest &written,
                                               const IcebergIdentityShift &shift);
//! Writes the entries of `manifests`, which share the content, schema and spec of `table`, as one manifest of
//! `snapshot_id`; nullopt when they have none. It takes the place of the first in the manifest list. `first_row_ids`
//! are the row ids of the manifests in this commit.
std::optional<IcebergWrittenManifest> MergeManifests(Context &context, Connection &connection,
                                                     const IcebergTableWrite &table,
                                                     const std::vector<const IcebergManifestWithEntries *> &manifests,
                                                     const std::vector<std::string> &paths, int64_t snapshot_id,
                                                     const std::vector<std::optional<int64_t>> &first_row_ids);
std::string SnapshotJSON(const IcebergNewSnapshot &snapshot, int32_t format_version);
//! The metadata JSON of a new table
std::string TableMetadataJSON(const IcebergTableWrite &table, const std::vector<IcebergNewSnapshot> &snapshots,
                              int64_t last_updated_ms, int64_t next_row_id);

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//
void RegisterWriteFunctions(Extension &extension, Factory &factory);
//! COPY (FORMAT mumbling)
void RegisterMumblingFunctions(Extension &extension, Factory &factory);
//! Iceberg Mumbling v1 position bitmaps; positions are sorted and distinct
std::vector<uint32_t> DecodeMumblingBitmap(const std::string &bytes);
std::string EncodeMumblingBitmap(const std::vector<uint32_t> &positions);
void RegisterScanFunctions(Extension &extension, Factory &factory);
void RegisterMetadataFunctions(Extension &extension, Factory &factory);
void RegisterTransformFunctions(Extension &extension, Factory &factory);
void RegisterCatalog(Extension &extension, Factory &factory);

} // namespace iceberg_v2
