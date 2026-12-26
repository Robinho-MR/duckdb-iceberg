#include "iceberg_v2.hpp"

#include "yyjson.hpp"

#include <chrono>
#include <cctype>
#include <cstdlib>
#include <functional>
#include <limits>
#include <set>

#include <algorithm>

using namespace duckdb_yyjson; // NOLINT

namespace iceberg_v2 {

//===--------------------------------------------------------------------===//
// Options
//===--------------------------------------------------------------------===//
void AddIcebergOptions(FunctionSignature &signature, Factory &factory, bool with_snapshot) {
	signature.AddTypedKwarg("options", "allow_moved_paths", factory.ParseType("BOOLEAN"));
	signature.AddTypedKwarg("options", "metadata_compression_codec", factory.ParseType("VARCHAR"));
	signature.AddTypedKwarg("options", "version", factory.ParseType("VARCHAR"));
	signature.AddTypedKwarg("options", "version_name_format", factory.ParseType("VARCHAR"));
	if (with_snapshot) {
		signature.AddTypedKwarg("options", "snapshot_from_timestamp", factory.ParseType("TIMESTAMP_MS"));
		signature.AddTypedKwarg("options", "snapshot_from_id", factory.ParseType("UBIGINT"));
	}
}

IcebergOptions IcebergOptions::FromArguments(FunctionBindInput &input) {
	IcebergOptions options;
	bool has_snapshot = false;
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		auto name = Lower(input.GetArgName(i));
		if (name.empty()) {
			continue;
		}
		auto value = input.GetConstantArgument(i);
		if (name == "allow_moved_paths") {
			options.allow_moved_paths = !value.IsNull() && value.Get<bool>();
		} else if (name == "metadata_compression_codec") {
			options.metadata_compression_codec = GetText(value);
		} else if (name == "version") {
			options.table_version = GetText(value);
			options.version_explicitly_set = true;
		} else if (name == "version_name_format") {
			auto format = GetText(value);
			auto substitutions = CountOccurrences(format, "%s");
			if (substitutions != 2) {
				throw InvalidInputException("'version_name_format' has to contain two "
				                            "occurrences of '%s' in it, "
				                            "found " +
				                            std::to_string(substitutions));
			}
			options.version_name_format = format;
		} else if (name == "snapshot_from_id" || name == "snapshot_from_timestamp") {
			if (has_snapshot) {
				throw InvalidInputException("Can't use 'snapshot_from_id' in combination with "
				                            "'snapshot_from_timestamp'");
			}
			has_snapshot = true;
			if (name == "snapshot_from_id") {
				options.snapshot_source = SnapshotSource::FROM_ID;
				options.snapshot_id = static_cast<int64_t>(value.Get<uint64_t>());
			} else {
				options.snapshot_source = SnapshotSource::FROM_TIMESTAMP;
				options.snapshot_timestamp_ms = TimestampMillis(value);
			}
		}
	}
	return options;
}

std::string IcebergOptions::ResolvePath(const std::string &table_location, const std::string &path) const {
	return allow_moved_paths ? GetFullPath(table_location, path) : path;
}

//===--------------------------------------------------------------------===//
// Metadata lookups
//===--------------------------------------------------------------------===//
const IcebergColumn *FindColumnIn(const std::vector<IcebergColumn> &columns, int32_t field_id) {
	for (auto &column : columns) {
		if (column.id == field_id) {
			return &column;
		}
		if (auto child = FindColumnIn(column.children, field_id)) {
			return child;
		}
	}
	return nullptr;
}

const IcebergColumn *IcebergSchema::FindColumn(int32_t field_id) const {
	return FindColumnIn(columns, field_id);
}

bool IcebergPartitionSpec::IsUnpartitioned() const {
	for (auto &field : fields) {
		if (field.transform != "void") {
			return false;
		}
	}
	return true;
}

const IcebergSnapshot *IcebergTableMetadata::FindSnapshot(int64_t snapshot_id) const {
	for (auto &snapshot : snapshots) {
		if (snapshot.snapshot_id == snapshot_id) {
			return &snapshot;
		}
	}
	return nullptr;
}

const IcebergSnapshot *IcebergTableMetadata::GetSnapshotByTimestamp(int64_t timestamp_ms) const {
	// Point-in-time lookups follow the snapshot log (the history of the main
	// branch) when there is one
	if (!snapshot_log.empty()) {
		for (auto it = snapshot_log.rbegin(); it != snapshot_log.rend(); ++it) {
			if (it->second <= timestamp_ms) {
				if (auto snapshot = FindSnapshot(it->first)) {
					return snapshot;
				}
			}
		}
		return nullptr;
	}
	const IcebergSnapshot *result = nullptr;
	for (auto &snapshot : snapshots) {
		if (snapshot.timestamp_ms > timestamp_ms) {
			continue;
		}
		if (!result || snapshot.timestamp_ms >= result->timestamp_ms) {
			result = &snapshot;
		}
	}
	return result;
}

const IcebergSchema &IcebergTableMetadata::GetSchema(int32_t schema_id) const {
	auto entry = schemas.find(schema_id);
	if (entry == schemas.end()) {
		throw InvalidConfigurationException("Schema id " + std::to_string(schema_id) +
		                                    " not found in Iceberg metadata");
	}
	return entry->second;
}

const IcebergPartitionSpec &IcebergTableMetadata::GetPartitionSpec(int32_t spec_id) const {
	if (spec_id == NO_SPEC_ID && format_version >= 4) {
		static const IcebergPartitionSpec UNPARTITIONED {NO_SPEC_ID, {}};
		return UNPARTITIONED;
	}
	auto entry = partition_specs.find(spec_id);
	if (entry == partition_specs.end()) {
		throw InvalidConfigurationException("Partition spec id " + std::to_string(spec_id) +
		                                    " not found in Iceberg metadata");
	}
	return entry->second;
}

IcebergSnapshotScan IcebergResolvedTable::GetSnapshot(const IcebergOptions &options) const {
	IcebergSnapshotScan result;
	switch (options.snapshot_source) {
	case SnapshotSource::LATEST:
		if (metadata.current_snapshot_id) {
			result.snapshot = metadata.FindSnapshot(*metadata.current_snapshot_id);
			if (!result.snapshot) {
				throw InvalidConfigurationException("Could not find snapshot with id " +
				                                    std::to_string(*metadata.current_snapshot_id));
			}
		}
		result.schema_id = metadata.current_schema_id;
		return result;
	case SnapshotSource::FROM_ID:
		result.snapshot = metadata.FindSnapshot(options.snapshot_id);
		if (!result.snapshot) {
			throw InvalidConfigurationException("Could not find snapshot with id " +
			                                    std::to_string(options.snapshot_id));
		}
		break;
	case SnapshotSource::FROM_TIMESTAMP: {
		// rounded as the TIMESTAMP_MS cast of the argument rounds, so now() never lies in the future
		auto now_us =
		    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
		        .count();
		auto now = (now_us / 500 + 1) / 2;
		if (options.snapshot_timestamp_ms > now) {
			throw InvalidInputException("Can not time travel to '" + FormatTimestampMs(options.snapshot_timestamp_ms) +
			                            "', it lies in the future (the current timestamp is '" +
			                            FormatTimestampMs(now) + "')");
		}
	}
		result.snapshot = metadata.GetSnapshotByTimestamp(options.snapshot_timestamp_ms);
		if (!result.snapshot) {
			throw InvalidConfigurationException("Could not find snapshot at or before timestamp '" +
			                                    FormatTimestampMs(options.snapshot_timestamp_ms) + "'");
		}
		break;
	}
	// time travel reads with the schema the snapshot was written with
	if (!result.snapshot->schema_id) {
		throw InvalidConfigurationException("Snapshot " + std::to_string(result.snapshot->snapshot_id) +
		                                    " doesn't record its 'schema-id', so the schema it was written with is "
		                                    "unknown");
	}
	result.schema_id = *result.snapshot->schema_id;
	return result;
}

//===--------------------------------------------------------------------===//
// JSON parsing
//===--------------------------------------------------------------------===//
namespace {

struct JsonDocument {
	explicit JsonDocument(const std::string &text) {
		yyjson_read_err error;
		doc = yyjson_read_opts(const_cast<char *>(text.data()), text.size(), YYJSON_READ_NOFLAG, nullptr, &error);
		if (!doc) {
			throw InvalidInputException(std::string("Could not parse Iceberg metadata JSON: ") + error.msg);
		}
	}
	~JsonDocument() {
		yyjson_doc_free(doc);
	}
	yyjson_val *Root() const {
		return yyjson_doc_get_root(doc);
	}
	yyjson_doc *doc;
};

yyjson_val *Get(yyjson_val *obj, const char *key) {
	if (!obj || !yyjson_is_obj(obj)) {
		return nullptr;
	}
	auto val = yyjson_obj_get(obj, key);
	return val && !yyjson_is_null(val) ? val : nullptr;
}

std::optional<int64_t> GetOptInt(yyjson_val *obj, const char *key) {
	auto val = Get(obj, key);
	if (!val) {
		return std::nullopt;
	}
	if (yyjson_is_int(val)) {
		return yyjson_get_sint(val);
	}
	if (yyjson_is_str(val)) {
		return std::stoll(yyjson_get_str(val));
	}
	throw InvalidConfigurationException(std::string("Iceberg metadata field '") + key + "' is not an integer");
}

int64_t GetRequiredInt(yyjson_val *obj, const char *key, const char *object_name) {
	auto value = GetOptInt(obj, key);
	if (!value) {
		throw InvalidConfigurationException(std::string(object_name) + " required property '" + key + "' is missing");
	}
	return *value;
}

std::optional<std::string> GetOptString(yyjson_val *obj, const char *key) {
	auto val = Get(obj, key);
	if (!val) {
		return std::nullopt;
	}
	if (!yyjson_is_str(val)) {
		throw InvalidConfigurationException(std::string("Iceberg metadata field '") + key + "' is not a string");
	}
	return std::string(yyjson_get_str(val), yyjson_get_len(val));
}

std::string GetRequiredString(yyjson_val *obj, const char *key, const char *object_name) {
	auto value = GetOptString(obj, key);
	if (!value) {
		throw InvalidConfigurationException(std::string(object_name) + " required property '" + key + "' is missing");
	}
	return *value;
}

bool GetBool(yyjson_val *obj, const char *key, bool default_value) {
	auto val = Get(obj, key);
	return val && yyjson_is_bool(val) ? yyjson_get_bool(val) : default_value;
}

//! Whether the text is an ISO-8601 date: [-]Y+-MM-DD
bool IsIsoDate(const std::string &text) {
	size_t pos = !text.empty() && text[0] == '-' ? 1 : 0;
	size_t year_start = pos;
	while (pos < text.size() && isdigit(static_cast<unsigned char>(text[pos]))) {
		pos++;
	}
	if (pos - year_start < 4 || text.size() != pos + 6 || text[pos] != '-' || text[pos + 3] != '-') {
		return false;
	}
	for (auto i : {pos + 1, pos + 2, pos + 4, pos + 5}) {
		if (!isdigit(static_cast<unsigned char>(text[i]))) {
			return false;
		}
	}
	auto month = std::stoi(text.substr(pos + 1, 2));
	auto day = std::stoi(text.substr(pos + 4, 2));
	return month >= 1 && month <= 12 && day >= 1 && day <= 31;
}

//! The initial default of a field, from its JSON single-value serialization
std::string DefaultLiteral(yyjson_val *value, const std::string &iceberg_type) {
	// a boolean or number default has to be that JSON kind, as the original checks
	static constexpr const char *KINDS[][2] = {
	    {"boolean", "BOOLEAN"}, {"int", "INTEGER"}, {"long", "BIGINT"}, {"float", "FLOAT"}, {"double", "DOUBLE"}};
	for (auto &kind : KINDS) {
		if (iceberg_type != kind[0]) {
			continue;
		}
		bool matches = iceberg_type == "boolean"                         ? yyjson_is_bool(value)
		               : iceberg_type == "int" || iceberg_type == "long" ? yyjson_is_int(value)
		                                                                 : yyjson_is_num(value);
		if (!matches) {
			throw InvalidConfigurationException(std::string("Invalid JSON default value for ") + kind[1]);
		}
	}
	// the other primitives are serialized as JSON strings
	bool textual = iceberg_type == "string" || iceberg_type == "uuid" || iceberg_type == "date" ||
	               iceberg_type == "time" || iceberg_type == "binary" || StartsWith(iceberg_type, "timestamp") ||
	               StartsWith(iceberg_type, "decimal") || StartsWith(iceberg_type, "fixed");
	if (textual && !yyjson_is_str(value)) {
		throw InvalidConfigurationException("Invalid JSON default value for " + iceberg_type);
	}
	if (yyjson_is_bool(value)) {
		return yyjson_get_bool(value) ? "true" : "false";
	}
	if (yyjson_is_int(value)) {
		return std::to_string(yyjson_get_sint(value));
	}
	if (yyjson_is_real(value)) {
		char buffer[64];
		snprintf(buffer, sizeof(buffer), "%.17g", yyjson_get_real(value));
		return buffer;
	}
	if (yyjson_is_str(value)) {
		std::string text(yyjson_get_str(value), yyjson_get_len(value));
		if (iceberg_type == "binary" || StartsWith(iceberg_type, "fixed")) {
			// Binary values are serialized as hexadecimal; the BLOB cast reads \x
			// escapes
			if (text.size() % 2 != 0) {
				throw InvalidConfigurationException("Invalid hexadecimal default: expected an even number of digits");
			}
			for (auto c : text) {
				if (!isxdigit(static_cast<unsigned char>(c))) {
					throw InvalidConfigurationException("Invalid hexadecimal default: expected hexadecimal digits");
				}
			}
			if (StartsWith(iceberg_type, "fixed[")) {
				auto width = std::strtoll(iceberg_type.c_str() + 6, nullptr, 10);
				if (static_cast<int64_t>(text.size() / 2) != width) {
					throw InvalidConfigurationException("Invalid default length for ICEBERG_FIXED(" +
					                                    std::to_string(width) + ")");
				}
			}
			std::string escaped;
			for (size_t i = 0; i + 1 < text.size(); i += 2) {
				escaped += "\\x" + text.substr(i, 2);
			}
			return escaped;
		}
		if (iceberg_type == "date" && !IsIsoDate(text)) {
			throw InvalidConfigurationException("Invalid default value for DATE: '" + text + "'");
		}
		return text;
	}
	if (yyjson_is_obj(value) && yyjson_obj_size(value) == 0) {
		// An empty struct: its fields take their own defaults
		return std::string();
	}
	throw NotImplementedException("Iceberg initial-default of type '" + iceberg_type + "' is not supported");
}

IcebergColumn ParseField(yyjson_val *type, int32_t id, const std::string &name, bool required,
                         yyjson_val *initial_default, yyjson_val *write_default = nullptr);

std::string WriteJsonValue(yyjson_val *value) {
	size_t length = 0;
	auto text = yyjson_val_write(value, YYJSON_WRITE_NOFLAG, &length);
	if (!text) {
		throw InvalidInputException("Could not write a JSON value");
	}
	std::string result(text, length);
	free(text);
	return result;
}

IcebergColumn ParseStructField(yyjson_val *field) {
	auto id = static_cast<int32_t>(GetRequiredInt(field, "id", "StructField"));
	auto name = GetRequiredString(field, "name", "StructField");
	auto type = Get(field, "type");
	if (!type) {
		throw InvalidConfigurationException("StructField required property 'type' is missing");
	}
	auto column = ParseField(type, id, name, GetBool(field, "required", false), Get(field, "initial-default"),
	                         Get(field, "write-default"));
	auto doc = Get(field, "doc");
	if (doc && yyjson_is_str(doc)) {
		column.doc = yyjson_get_str(doc);
	}
	return column;
}

IcebergColumn ParseField(yyjson_val *type, int32_t id, const std::string &name, bool required,
                         yyjson_val *initial_default, yyjson_val *write_default) {
	IcebergColumn column;
	column.id = id;
	column.name = name;
	column.required = required;
	if (yyjson_is_str(type)) {
		column.type = std::string(yyjson_get_str(type), yyjson_get_len(type));
		VerifyIcebergPrimitive(column.type);
		if (required && column.type == "unknown") {
			// as the original (storage/metadata/iceberg_schema_json.cpp:597-599), for struct fields, list elements
			// and map keys and values alike
			throw InvalidConfigurationException("Iceberg field '" + name + "' of type unknown must be optional");
		}
	} else if (yyjson_is_obj(type)) {
		column.type = GetRequiredString(type, "type", "Type");
		if (column.type == "struct") {
			auto fields = Get(type, "fields");
			size_t idx, max;
			yyjson_val *child;
			yyjson_arr_foreach(fields, idx, max, child) {
				column.children.push_back(ParseStructField(child));
			}
		} else if (column.type == "list") {
			auto element_id = static_cast<int32_t>(GetRequiredInt(type, "element-id", "ListType"));
			column.children.push_back(ParseField(Get(type, "element"), element_id, "element",
			                                     GetBool(type, "element-required", false), nullptr));
		} else if (column.type == "map") {
			auto key_id = static_cast<int32_t>(GetRequiredInt(type, "key-id", "MapType"));
			auto value_id = static_cast<int32_t>(GetRequiredInt(type, "value-id", "MapType"));
			column.children.push_back(ParseField(Get(type, "key"), key_id, "key", true, nullptr));
			column.children.push_back(
			    ParseField(Get(type, "value"), value_id, "value", GetBool(type, "value-required", false), nullptr));
		} else {
			throw InvalidConfigurationException("Encountered an invalid type in JSON schema: " + column.type);
		}
	} else {
		throw InvalidConfigurationException("Encountered an invalid type in JSON schema");
	}
	if (initial_default && !yyjson_is_null(initial_default)) {
		column.initial_default_json = WriteJsonValue(initial_default);
		auto literal = DefaultLiteral(initial_default, column.type);
		if (!literal.empty()) {
			column.initial_default = literal;
		}
	}
	if (write_default && !yyjson_is_null(write_default)) {
		column.write_default_json = WriteJsonValue(write_default);
		auto literal = DefaultLiteral(write_default, column.type);
		if (!literal.empty()) {
			column.write_default = literal;
		}
	}
	return column;
}

//! A field's type as DuckDB's LogicalType::ToString prints it, for the messages of the original. A struct field name is
//! quoted unless it is a plain lowercase identifier (keywords are not checked).
std::string TypeText(const IcebergColumn &column) {
	if (column.type == "struct") {
		std::string children;
		for (auto &child : column.children) {
			auto plain = !child.name.empty() && !std::isdigit(static_cast<unsigned char>(child.name[0])) &&
			             child.name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == std::string::npos;
			children += (children.empty() ? "" : ", ") + (plain ? child.name : SQLIdentifier(child.name)) + " " +
			            TypeText(child);
		}
		return "STRUCT(" + children + ")";
	}
	if (column.type == "list") {
		return TypeText(column.children[0]) + "[]";
	}
	if (column.type == "map") {
		return "MAP(" + TypeText(column.children[0]) + ", " + TypeText(column.children[1]) + ")";
	}
	if (column.type == "unknown") {
		return "\"NULL\"";
	}
	if (column.type == "variant") {
		return "VARIANT";
	}
	return DuckDBTypeSQLWithoutCrs(column);
}

//! As the original's ValidateIdentifierField (storage/metadata/iceberg_schema_json.cpp:403-428): an identifier field
//! exists, every ancestor is a required struct, and it is a required primitive that is not floating or unknown
void ValidateIdentifierField(const IcebergSchema &schema, int32_t field_id) {
	std::vector<const IcebergColumn *> chain;
	std::function<bool(const std::vector<IcebergColumn> &)> find = [&](const std::vector<IcebergColumn> &columns) {
		for (auto &column : columns) {
			chain.push_back(&column);
			if (column.id == field_id || find(column.children)) {
				return true;
			}
			chain.pop_back();
		}
		return false;
	};
	if (!find(schema.columns)) {
		throw InvalidConfigurationException("Iceberg identifier field " + std::to_string(field_id) +
		                                    " does not exist in schema " + std::to_string(schema.schema_id));
	}
	for (idx_t i = 0; i + 1 < chain.size(); i++) {
		auto &ancestor = *chain[i];
		if (!ancestor.required || ancestor.type != "struct") {
			throw InvalidConfigurationException("Iceberg identifier field " + std::to_string(field_id) +
			                                    " has ancestor '" + ancestor.name + "' (field " +
			                                    std::to_string(ancestor.id) + "), which must be a required struct");
		}
	}
	auto &field = *chain.back();
	if (!field.required) {
		throw InvalidConfigurationException("Iceberg identifier field " + std::to_string(field_id) + " ('" +
		                                    field.name + "') must be required");
	}
	auto &type = field.type;
	if (type == "struct" || type == "list" || type == "map" || type == "variant" || type == "float" ||
	    type == "double" || type == "unknown") {
		throw InvalidConfigurationException("Iceberg identifier field " + std::to_string(field_id) + " ('" +
		                                    field.name + "') cannot have type " + TypeText(field));
	}
}

IcebergSchema ParseSchema(yyjson_val *schema) {
	IcebergSchema result;
	result.schema_id = static_cast<int32_t>(GetOptInt(schema, "schema-id").value_or(0));
	auto fields = Get(schema, "fields");
	size_t idx, max;
	yyjson_val *field;
	yyjson_arr_foreach(fields, idx, max, field) {
		result.columns.push_back(ParseStructField(field));
	}
	auto identifiers = yyjson_obj_get(schema, "identifier-field-ids");
	yyjson_val *identifier;
	yyjson_arr_foreach(identifiers, idx, max, identifier) {
		if (yyjson_is_int(identifier)) {
			result.identifier_field_ids.push_back(static_cast<int32_t>(yyjson_get_sint(identifier)));
		}
	}
	for (auto field_id : result.identifier_field_ids) {
		ValidateIdentifierField(result, field_id);
	}
	// Column names only differing in case are duplicates to DuckDB: the later
	// ones get a suffix
	std::set<std::string> names;
	for (auto &column : result.columns) {
		auto name = column.name;
		for (idx_t suffix = 1; names.count(Lower(name)); suffix++) {
			name = column.name + "_" + std::to_string(suffix);
		}
		names.insert(Lower(name));
		column.name = name;
	}
	return result;
}

//! Refuses a bucket or truncate transform without a positive 32-bit parameter, as the original's transform parser
const std::string &ValidateTransform(const std::string &transform) {
	for (std::string name : {"bucket", "truncate"}) {
		if (!StartsWith(transform, name)) {
			continue;
		}
		auto prefix = name + "[";
		if (!StartsWith(transform, prefix) || transform.size() <= prefix.size() + 1 || transform.back() != ']') {
			throw InvalidConfigurationException("Invalid Iceberg transform: " + transform);
		}
		auto digits = transform.substr(prefix.size(), transform.size() - prefix.size() - 1);
		bool valid = digits.size() <= 10 && digits.find_first_not_of("0123456789") == std::string::npos &&
		             std::stoll(digits) > 0 && std::stoll(digits) <= std::numeric_limits<int32_t>::max();
		if (!valid) {
			throw InvalidConfigurationException("Invalid Iceberg transform: " + transform +
			                                    " (expected a positive 32-bit integer)");
		}
	}
	return transform;
}

IcebergPartitionSpec ParsePartitionSpec(yyjson_val *fields, int32_t spec_id) {
	IcebergPartitionSpec spec;
	spec.spec_id = spec_id;
	size_t idx, max;
	yyjson_val *field;
	idx_t missing_field_ids = 0;
	yyjson_arr_foreach(fields, idx, max, field) {
		if (!GetOptInt(field, "field-id")) {
			missing_field_ids++;
		}
	}
	// v1 partition field ids are optional and default to 1000 + position in the
	// spec
	if (missing_field_ids > 0 && missing_field_ids != yyjson_arr_size(fields)) {
		throw InvalidConfigurationException("Cannot parse partition spec " + std::to_string(spec_id) +
		                                    " with missing field IDs: " + std::to_string(missing_field_ids) +
		                                    " missing of " + std::to_string(yyjson_arr_size(fields)) + " fields");
	}
	yyjson_arr_foreach(fields, idx, max, field) {
		IcebergPartitionField partition_field;
		partition_field.source_id = static_cast<int32_t>(GetRequiredInt(field, "source-id", "PartitionField"));
		partition_field.field_id =
		    static_cast<int32_t>(GetOptInt(field, "field-id").value_or(1000 + static_cast<int64_t>(idx)));
		partition_field.name = GetRequiredString(field, "name", "PartitionField");
		partition_field.transform = ValidateTransform(GetRequiredString(field, "transform", "PartitionField"));
		spec.fields.push_back(std::move(partition_field));
	}
	return spec;
}

IcebergSnapshot ParseSnapshot(yyjson_val *json, int32_t format_version) {
	IcebergSnapshot snapshot;
	snapshot.snapshot_id = GetRequiredInt(json, "snapshot-id", "Snapshot");
	snapshot.parent_snapshot_id = GetOptInt(json, "parent-snapshot-id");
	if (format_version == 1) {
		// The spec: a snapshot's sequence-number defaults to 0
		snapshot.sequence_number = GetOptInt(json, "sequence-number").value_or(0);
	} else {
		snapshot.sequence_number = GetOptInt(json, "sequence-number");
	}
	snapshot.timestamp_ms = GetRequiredInt(json, "timestamp-ms", "Snapshot");
	auto root_manifest = Get(json, "root-manifest");
	auto root_size = Get(json, "root-size-in-bytes");
	auto has_list = Get(json, "manifest-list") || Get(json, "manifests");
	if (root_manifest) {
		auto size = root_size ? GetOptInt(json, "root-size-in-bytes") : std::nullopt;
		if (format_version < 4 || has_list || !yyjson_is_str(root_manifest) || yyjson_get_len(root_manifest) == 0 ||
		    (root_size && (!size || *size < 0))) {
			throw InvalidConfigurationException("Invalid root-manifest reference in snapshot " +
			                                    std::to_string(snapshot.snapshot_id));
		}
		snapshot.root_manifest = std::string(yyjson_get_str(root_manifest), yyjson_get_len(root_manifest));
		snapshot.root_size_in_bytes = size;
		auto key_id = Get(json, "key-id");
		snapshot.root_key_id = key_id && !yyjson_is_null(key_id);
	} else if (root_size) {
		throw InvalidConfigurationException("Snapshot " + std::to_string(snapshot.snapshot_id) +
		                                    " has root-size-in-bytes without root-manifest");
	} else if (auto manifest_list = GetOptString(json, "manifest-list")) {
		snapshot.manifest_list = *manifest_list;
	} else if (auto manifests = Get(json, "manifests")) {
		size_t idx, max;
		yyjson_val *manifest;
		yyjson_arr_foreach(manifests, idx, max, manifest) {
			snapshot.manifests.emplace_back(yyjson_get_str(manifest), yyjson_get_len(manifest));
		}
	} else if (format_version < 4) {
		throw InvalidConfigurationException("Snapshot must contain either 'manifest-list' or 'manifests'");
	} else {
		throw InvalidConfigurationException("Snapshot must contain 'root-manifest', 'manifest-list' or 'manifests'");
	}
	snapshot.first_row_id = GetOptInt(json, "first-row-id");
	snapshot.added_rows = GetOptInt(json, "added-rows");
	// optional in every format version: a snapshot may not record the schema it was written with
	auto schema_id = GetOptInt(json, "schema-id");
	if (schema_id) {
		snapshot.schema_id = static_cast<int32_t>(*schema_id);
	}
	if (auto summary = Get(json, "summary")) {
		size_t idx, max;
		yyjson_val *key, *value;
		yyjson_obj_foreach(summary, idx, max, key, value) {
			std::string name(yyjson_get_str(key), yyjson_get_len(key));
			std::string text =
			    yyjson_is_str(value) ? std::string(yyjson_get_str(value), yyjson_get_len(value)) : std::string();
			if (name == "operation") {
				snapshot.operation = text;
			} else {
				snapshot.summary.emplace_back(name, text);
			}
		}
	}
	if (snapshot.operation.empty()) {
		throw InvalidConfigurationException("Snapshot summary required property 'operation' is missing");
	}
	return snapshot;
}

} // namespace

std::optional<IcebergPartitionSpec> ParsePartitionSpecFields(const std::string &json) {
	try {
		JsonDocument document(json);
		if (!yyjson_is_arr(document.Root())) {
			return std::nullopt;
		}
		return ParsePartitionSpec(document.Root(), 0);
	} catch (std::exception &) {
		return std::nullopt;
	}
}

void CheckManifestWriterSchema(const std::string &json, const std::string &prefix, int64_t format_version) {
	// as the original (storage/metadata/avro/iceberg_avro_manifest_schema.cpp:152-181)
	auto doc = yyjson_read(json.data(), json.size(), YYJSON_READ_NOFLAG);
	std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> owner(doc, yyjson_doc_free);
	auto root = doc ? yyjson_doc_get_root(doc) : nullptr;
	if (!root || !yyjson_is_obj(root)) {
		throw InvalidConfigurationException(prefix + " has an invalid 'schema' in its Avro key-value metadata: "
		                                             "expected a JSON object");
	}
	auto id = yyjson_obj_get(root, "schema-id");
	if (id) {
		if (!yyjson_is_int(id) || (yyjson_is_uint(id) && yyjson_get_uint(id) > 2147483647ULL)) {
			throw InvalidConfigurationException(prefix + " has an invalid 'schema-id' in its 'schema' JSON");
		}
		return;
	}
	if (format_version != 1) {
		throw InvalidConfigurationException(prefix + " is missing required Avro key-value metadata field 'schema-id' "
		                                             "and its 'schema' JSON does not contain one");
	}
	// the StructType checks of the generated schema parser (rest_catalog/objects/struct_type.cpp:38-53)
	std::string error;
	auto type = yyjson_obj_get(root, "type");
	auto fields = yyjson_obj_get(root, "fields");
	if (!type) {
		error = "StructType required property 'type' is missing";
	} else if (yyjson_is_str(type) && std::string(yyjson_get_str(type)) != "struct") {
		error = "StructType property 'type' does not match its required const value";
	} else if (!fields) {
		error = "StructType required property 'fields' is missing";
	}
	if (!error.empty()) {
		throw InvalidConfigurationException(prefix +
		                                    " has an invalid 'schema' in its Avro key-value metadata: " + error);
	}
}

namespace {

//! A primitive Iceberg type as DuckDB reads it
struct IcebergPrimitive {
	//! The DuckDB type as SQL, without a coordinate system
	std::string sql;
	//! The kind of the type, INVALID for one reached by name
	LogicalTypeId id = LogicalTypeId::INVALID;
	//! DECIMAL: width and scale; ICEBERG_FIXED: the length
	std::vector<int64_t> params;
	//! GEOMETRY: the coordinate system, and whether DuckDB identifies it without an extension
	std::string crs;
	bool crs_builtin = false;
};

IcebergPrimitive ParseIcebergPrimitive(const std::string &type) {
	struct PrimitiveName {
		const char *iceberg;
		LogicalTypeId id;
		const char *sql;
	};
	static constexpr PrimitiveName TYPES[] = {{"boolean", LogicalTypeId::BOOLEAN, "BOOLEAN"},
	                                          {"int", LogicalTypeId::INTEGER, "INTEGER"},
	                                          {"long", LogicalTypeId::BIGINT, "BIGINT"},
	                                          {"float", LogicalTypeId::FLOAT, "FLOAT"},
	                                          {"double", LogicalTypeId::DOUBLE, "DOUBLE"},
	                                          {"date", LogicalTypeId::DATE, "DATE"},
	                                          {"time", LogicalTypeId::TIME, "TIME"},
	                                          {"timestamp", LogicalTypeId::TIMESTAMP, "TIMESTAMP"},
	                                          {"timestamptz", LogicalTypeId::TIMESTAMP_TZ, "TIMESTAMPTZ"},
	                                          {"timestamp_ns", LogicalTypeId::TIMESTAMP_NS, "TIMESTAMP_NS"},
	                                          {"timestamptz_ns", LogicalTypeId::TIMESTAMP_TZ_NS, "TIMESTAMPTZ_NS"},
	                                          {"string", LogicalTypeId::VARCHAR, "VARCHAR"},
	                                          {"uuid", LogicalTypeId::UUID, "UUID"},
	                                          {"binary", LogicalTypeId::BLOB, "BLOB"}};
	IcebergPrimitive result;
	for (auto &entry : TYPES) {
		if (type == entry.iceberg) {
			result.id = entry.id;
			result.sql = entry.sql;
			return result;
		}
	}
	if (type == "variant") {
		result.sql = "VARIANT";
		return result;
	}
	if (type == "unknown") {
		result.sql = "\"NULL\"";
		return result;
	}
	if (StartsWith(type, "fixed[") && type.size() > 7 && type.back() == ']') {
		auto length = type.substr(6, type.size() - 7);
		if (length.find_first_not_of("0123456789") != std::string::npos || length.size() > 10 ||
		    std::stoll(length) > std::numeric_limits<int32_t>::max()) {
			throw InvalidConfigurationException("Invalid fixed type length: " + type);
		}
		result.sql = "ICEBERG_FIXED(" + length + ")";
		result.params.push_back(std::stoll(length));
		return result;
	}
	if (StartsWith(type, "fixed")) {
		throw InvalidConfigurationException("Invalid fixed type format: " + type);
	}
	if (StartsWith(type, "decimal")) {
		auto start = type.find('(');
		auto end = type.rfind(')');
		auto expected = "Invalid decimal type \"" + type + "\" - expected decimal(precision, scale)";
		if (start != 7 || end != type.size() - 1) {
			throw InvalidConfigurationException(expected);
		}
		auto params = type.substr(start + 1, end - start - 1);
		auto comma = params.find(',');
		if (comma == std::string::npos || params.find(',', comma + 1) != std::string::npos) {
			throw InvalidConfigurationException(expected);
		}
		// each parameter is a number, with nothing after it but spaces
		auto number = [&](std::string text) -> int64_t {
			auto first = text.find_first_not_of(' ');
			auto last = text.find_last_not_of(' ');
			text = first == std::string::npos ? std::string() : text.substr(first, last - first + 1);
			auto digits = !text.empty() && text[0] == '-' ? text.substr(1) : text;
			if (digits.empty() || digits.size() > 18 || digits.find_first_not_of("0123456789") != std::string::npos) {
				throw InvalidConfigurationException("Invalid decimal type \"" + type +
				                                    "\" - precision and scale must be numbers");
			}
			return std::stoll(text);
		};
		auto width = number(params.substr(0, comma));
		auto scale = number(params.substr(comma + 1));
		if (width < 1 || width > static_cast<int64_t>(ICEBERG_DECIMAL_MAX_PRECISION) || scale < 0 || scale > width) {
			throw InvalidConfigurationException(
			    "Invalid decimal type \"" + type + "\" - precision must be between 1 and " +
			    std::to_string(ICEBERG_DECIMAL_MAX_PRECISION) + " and scale between 0 and the precision");
		}
		result.sql = "DECIMAL(" + std::to_string(width) + ", " + std::to_string(scale) + ")";
		result.id = LogicalTypeId::DECIMAL;
		result.params.push_back(width);
		result.params.push_back(scale);
		return result;
	}
	if (StartsWith(type, "geometry")) {
		result.sql = "GEOMETRY";
		result.id = LogicalTypeId::GEOMETRY;
		// an omitted coordinate system is OGC:CRS84, not DuckDB's unspecified one
		if (type == "geometry") {
			result.crs = "OGC:CRS84";
			result.crs_builtin = true;
			return result;
		}
		if (type.size() > 10 && type[8] == '(' && type.back() == ')') {
			result.crs = type.substr(9, type.size() - 10);
			// DuckDB itself only identifies its built-in coordinate systems; others are kept as the metadata has them
			auto lower = Lower(result.crs);
			if (lower == "ogc:crs84" || lower == "ogc:crs83") {
				result.crs = lower == "ogc:crs84" ? "OGC:CRS84" : "OGC:CRS83";
				result.crs_builtin = true;
			}
			return result;
		}
		throw InvalidConfigurationException("Invalid geometry type format: " + type);
	}
	if (StartsWith(type, "geography")) {
		// `geography`, `geography(<crs>)` or `geography(<crs>, <algorithm>)`: an omitted CRS is OGC:CRS84 and an
		// omitted algorithm spherical, the only edges DuckDB's GEOGRAPHY has
		std::string crs = "OGC:CRS84";
		std::string algorithm = "spherical";
		if (type != "geography") {
			if (!StartsWith(type, "geography(") || type.back() != ')') {
				throw InvalidConfigurationException("Invalid geography type format: " + type);
			}
			auto params = type.substr(10, type.size() - 11);
			auto comma = params.find(',');
			crs = Trim(params.substr(0, comma));
			if (comma != std::string::npos) {
				algorithm = Trim(params.substr(comma + 1));
			}
			if (crs.empty() || algorithm.empty() || algorithm.find(',') != std::string::npos) {
				throw InvalidConfigurationException("Invalid geography type format: " + type);
			}
		}
		auto lower_algorithm = Lower(algorithm);
		if (lower_algorithm != "spherical") {
			if (lower_algorithm != "vincenty" && lower_algorithm != "thomas" && lower_algorithm != "andoyer" &&
			    lower_algorithm != "karney") {
				throw InvalidConfigurationException("Unknown Iceberg geography edge-interpolation algorithm: " +
				                                    algorithm);
			}
			throw NotImplementedException("Geography type " + type +
			                              " is not supported: DuckDB only supports geography with spherical edges");
		}
		result.sql = "GEOGRAPHY";
		result.id = LogicalTypeId::GEOGRAPHY;
		result.crs = crs;
		auto lower = Lower(crs);
		if (lower == "ogc:crs84" || lower == "ogc:crs83") {
			result.crs = lower == "ogc:crs84" ? "OGC:CRS84" : "OGC:CRS83";
			result.crs_builtin = true;
		}
		return result;
	}
	throw InvalidConfigurationException("Unrecognized primitive type: " + type);
}

//! The SQL of a field's type; with `keep_crs`, nothing for a coordinate system SQL can't spell. With `written`, the
//! type the field is written to a data file with
std::optional<std::string> TypeSQL(const IcebergColumn &column, bool keep_crs, bool written = false) {
	if (column.type == "struct") {
		std::string children;
		for (auto &child : column.children) {
			auto child_sql = TypeSQL(child, keep_crs, written);
			if (!child_sql) {
				return std::nullopt;
			}
			children += (children.empty() ? "" : ", ") + SQLIdentifier(child.name) + " " + *child_sql;
		}
		return "STRUCT(" + children + ")";
	}
	if (column.type == "list") {
		auto element = TypeSQL(column.children[0], keep_crs, written);
		return element ? std::optional<std::string>(*element + "[]") : std::nullopt;
	}
	if (column.type == "map") {
		auto key = TypeSQL(column.children[0], keep_crs, written);
		auto value = TypeSQL(column.children[1], keep_crs, written);
		if (!key || !value) {
			return std::nullopt;
		}
		return "MAP(" + *key + ", " + *value + ")";
	}
	auto primitive = ParseIcebergPrimitive(column.type);
	if (primitive.crs.empty()) {
		return primitive.sql;
	}
	if (written && primitive.id == LogicalTypeId::GEOGRAPHY && primitive.crs == "OGC:CRS84") {
		// as the original (iceberg_copy_options.cpp:103): Parquet defines an omitted CRS as OGC:CRS84, and Iceberg
		// Java compares explicit CRS strings, so an expanded PROJJSON definition of CRS84 would not match the schema
		return primitive.sql;
	}
	if (primitive.crs_builtin) {
		return primitive.sql + "('" + primitive.crs + "')";
	}
	return keep_crs ? std::nullopt : std::optional<std::string>(primitive.sql);
}

} // namespace

void VerifyIcebergPrimitive(const std::string &type) {
	ParseIcebergPrimitive(type);
}

LogicalType DuckDBType(Factory &factory, const IcebergColumn &column) {
	if (column.type == "struct") {
		if (column.children.empty()) {
			// a STRUCT type needs a field to be built from parameters
			return factory.ParseType("STRUCT()");
		}
		auto builder = factory.CreateType();
		builder.SetTypeId(LogicalTypeId::STRUCT);
		for (auto &child : column.children) {
			builder.AddParam(child.name, DuckDBType(factory, child));
		}
		return builder.Build();
	}
	if (column.type == "list") {
		return factory.CreateType()
		    .SetTypeId(LogicalTypeId::LIST)
		    .AddParam(DuckDBType(factory, column.children[0]))
		    .Build();
	}
	if (column.type == "map") {
		return factory.CreateType()
		    .SetTypeId(LogicalTypeId::MAP)
		    .AddParam(DuckDBType(factory, column.children[0]))
		    .AddParam(DuckDBType(factory, column.children[1]))
		    .Build();
	}
	auto primitive = ParseIcebergPrimitive(column.type);
	if (primitive.id == LogicalTypeId::GEOMETRY || primitive.id == LogicalTypeId::GEOGRAPHY) {
		if (primitive.crs_builtin) {
			// bound as SQL binds it, with the full definition DuckDB has for it
			return factory.CreateType().SetTypeId(primitive.id).AddParam(varchar_t(primitive.crs)).Build();
		}
		return factory.CreateTypeWithCrs(primitive.id, primitive.crs);
	}
	if (primitive.id == LogicalTypeId::DECIMAL) {
		return factory.CreateType()
		    .SetTypeId(LogicalTypeId::DECIMAL)
		    .AddParam(primitive.params[0])
		    .AddParam(primitive.params[1])
		    .Build();
	}
	if (column.type == "variant") {
		return factory.CreateType().SetName("variant").Build();
	}
	if (column.type == "unknown") {
		return factory.CreateType().SetName("null").Build();
	}
	if (!primitive.params.empty()) {
		return factory.CreateType()
		    .SetName("ICEBERG_FIXED")
		    .AddParam(static_cast<int32_t>(primitive.params[0]))
		    .Build();
	}
	return factory.CreateType(primitive.id);
}

std::optional<std::string> DuckDBTypeSQL(const IcebergColumn &column) {
	return TypeSQL(column, true);
}

std::string DuckDBTypeSQLWithoutCrs(const IcebergColumn &column) {
	return *TypeSQL(column, false);
}

std::optional<std::string> WrittenTypeSQL(const IcebergColumn &column) {
	return TypeSQL(column, true, true);
}

bool HasDefaultCrsGeography(const IcebergColumn &column) {
	if (StartsWith(column.type, "geography")) {
		return ParseIcebergPrimitive(column.type).crs == "OGC:CRS84";
	}
	for (auto &child : column.children) {
		if (HasDefaultCrsGeography(child)) {
			return true;
		}
	}
	return false;
}

std::string CanonicalPrimitiveType(const std::string &type) {
	if (!StartsWith(type, "geometry") && !StartsWith(type, "geography")) {
		return type;
	}
	// as the original, which parses the type it creates (iceberg_create_table_request.cpp:56-58) and writes it back
	// (iceberg_type.cpp:75-87): a CRS DuckDB ships is spelled as DuckDB spells it, an omitted one is OGC:CRS84
	auto primitive = ParseIcebergPrimitive(type);
	if (primitive.id == LogicalTypeId::GEOGRAPHY) {
		return "geography(" + primitive.crs + ", spherical)";
	}
	return "geometry(" + primitive.crs + ")";
}

namespace {

//! Collects the field ids of a column and its nested fields, failing on a negative or repeated one
void CollectFieldIds(const IcebergColumn &column, int32_t schema_id, std::set<int32_t> &ids) {
	if (column.id < 0 || !ids.insert(column.id).second) {
		throw InvalidConfigurationException("Iceberg schema " + std::to_string(schema_id) +
		                                    " has a negative or duplicate field id " + std::to_string(column.id));
	}
	for (auto &child : column.children) {
		CollectFieldIds(child, schema_id, ids);
	}
}

//! As the original: the ids the metadata refers to by are never negative, and unique where they name something
void ValidateIds(const IcebergTableMetadata &metadata) {
	for (auto &schema : metadata.schemas) {
		if (schema.first < 0) {
			throw InvalidConfigurationException("Iceberg metadata has a negative schema-id");
		}
		std::set<int32_t> ids;
		for (auto &column : schema.second.columns) {
			CollectFieldIds(column, schema.first, ids);
		}
	}
	auto current = metadata.schemas.find(metadata.current_schema_id);
	if (current != metadata.schemas.end() && current->second.columns.empty()) {
		throw InvalidConfigurationException("Iceberg schema " + std::to_string(metadata.current_schema_id) +
		                                    " contains no fields");
	}
	for (auto &spec : metadata.partition_specs) {
		if (spec.first < 0) {
			throw InvalidConfigurationException("Iceberg metadata has a negative spec-id");
		}
		std::set<int32_t> field_ids;
		for (auto &field : spec.second.fields) {
			if (field.source_id < 0 || field.field_id < 0 || !field_ids.insert(field.field_id).second) {
				throw InvalidConfigurationException("Iceberg partition spec " + std::to_string(spec.first) +
				                                    " has a negative or duplicate field id");
			}
		}
	}
	for (auto &order : metadata.sort_orders) {
		if (order.order_id < 0) {
			throw InvalidConfigurationException("Iceberg metadata has a negative order-id");
		}
	}
	for (auto &snapshot : metadata.snapshots) {
		if (metadata.format_version >= 2 && !snapshot.sequence_number) {
			throw InvalidConfigurationException("Iceberg snapshot " + std::to_string(snapshot.snapshot_id) +
			                                    " has no sequence-number");
		}
		if ((snapshot.sequence_number && *snapshot.sequence_number < 0) ||
		    (snapshot.schema_id && *snapshot.schema_id < 0)) {
			throw InvalidConfigurationException("Iceberg snapshot " + std::to_string(snapshot.snapshot_id) +
			                                    " has a negative sequence-number or schema-id");
		}
	}
}

} // namespace

IcebergTableMetadata ParseTableMetadata(const std::string &json) {
	JsonDocument doc(json);
	auto root = doc.Root();
	if (!yyjson_is_obj(root)) {
		throw InvalidConfigurationException("Iceberg metadata is not a JSON object");
	}
	IcebergTableMetadata metadata;
	metadata.metadata_json = json;
	metadata.format_version = static_cast<int32_t>(GetRequiredInt(root, "format-version", "TableMetadata"));
	if (metadata.format_version < 1) {
		throw InvalidConfigurationException("'format-version' " + std::to_string(metadata.format_version) +
		                                    " in the metadata.json file is not a valid Iceberg format version");
	}
	for (auto key : {"last-column-id", "last-partition-id", "last-sequence-number", "default-sort-order-id",
	                 "current-schema-id", "default-spec-id"}) {
		auto value = GetOptInt(root, key);
		if (value && *value < 0) {
			throw InvalidConfigurationException(std::string("Iceberg metadata has a negative '") + key + "'");
		}
	}
	if (metadata.format_version > MAX_ICEBERG_READ_VERSION) {
		throw NotImplementedException("Iceberg format-version " + std::to_string(metadata.format_version) +
		                              " is not supported, the highest supported version is " +
		                              std::to_string(MAX_ICEBERG_READ_VERSION));
	}
	if (auto stats_fields = Get(root, "stats-fields")) {
		size_t idx, max;
		yyjson_val *definition;
		yyjson_arr_foreach(stats_fields, idx, max, definition) {
			auto id = yyjson_obj_get(definition, "field-id");
			if (!yyjson_is_int(id)) {
				continue;
			}
			IcebergStatsField field;
			auto data_type = yyjson_obj_get(definition, "data-type");
			if (yyjson_is_str(data_type)) {
				field.data_type = yyjson_get_str(data_type);
			}
			auto type = yyjson_obj_get(definition, "type");
			if (yyjson_is_str(type)) {
				field.type = yyjson_get_str(type);
			}
			auto partition_id = yyjson_obj_get(definition, "partition-field-id");
			if (yyjson_is_uint(partition_id) && yyjson_get_uint(partition_id) <= 2147483647ULL) {
				field.partition_field_id = static_cast<int32_t>(yyjson_get_uint(partition_id));
			}
			metadata.stats_fields[static_cast<int32_t>(yyjson_get_sint(id))] = std::move(field);
		}
	}
	if (auto properties = Get(root, "properties")) {
		size_t idx, max;
		yyjson_val *key, *value;
		yyjson_obj_foreach(properties, idx, max, key, value) {
			metadata.properties[std::string(yyjson_get_str(key), yyjson_get_len(key))] =
			    yyjson_is_str(value) ? std::string(yyjson_get_str(value), yyjson_get_len(value)) : std::string();
		}
	}
	if (metadata.properties.count("encryption.key-id")) {
		throw NotImplementedException("Iceberg table encryption is not supported (encryption.key-id is set)");
	}
	auto encryption_keys = Get(root, "encryption-keys");
	if (encryption_keys && yyjson_arr_size(encryption_keys) > 0) {
		throw NotImplementedException("Iceberg table encryption is not supported "
		                              "(encryption-keys is not empty)");
	}
	metadata.table_uuid = GetOptString(root, "table-uuid").value_or("");
	auto location = GetOptString(root, "location");
	// optional in V4, where the table location takes its place
	if (!location && metadata.format_version < 4) {
		throw InvalidConfigurationException("'location' field is missing from the metadata.json file");
	}
	metadata.location = location.value_or("");
	if (!GetOptInt(root, "last-updated-ms")) {
		throw InvalidConfigurationException("'last-updated-ms' field is missing from the metadata.json file");
	}
	metadata.last_sequence_number = GetOptInt(root, "last-sequence-number").value_or(0);
	metadata.next_row_id = GetOptInt(root, "next-row-id");
	metadata.last_column_id = static_cast<int32_t>(GetOptInt(root, "last-column-id").value_or(0));

	auto current_schema_id = GetOptInt(root, "current-schema-id");
	if (auto schemas = Get(root, "schemas")) {
		size_t idx, max;
		yyjson_val *schema;
		yyjson_arr_foreach(schemas, idx, max, schema) {
			if (!GetOptInt(schema, "schema-id")) {
				throw InvalidConfigurationException(
				    "'schema-id' field is missing from a schema in the metadata.json file");
			}
			auto parsed = ParseSchema(schema);
			metadata.schemas[parsed.schema_id] = std::move(parsed);
		}
	} else if (auto schema = Get(root, "schema")) {
		auto parsed = ParseSchema(schema);
		if (!current_schema_id) {
			current_schema_id = parsed.schema_id;
		}
		metadata.schemas[parsed.schema_id] = std::move(parsed);
	}
	if (!current_schema_id) {
		throw InvalidConfigurationException("'current_schema_id' field is missing from the metadata.json file");
	}
	metadata.current_schema_id = static_cast<int32_t>(*current_schema_id);
	if (!metadata.schemas.count(metadata.current_schema_id)) {
		throw InvalidConfigurationException("Schema id " + std::to_string(metadata.current_schema_id) +
		                                    " not found in Iceberg metadata");
	}

	if (auto specs = Get(root, "partition-specs")) {
		size_t idx, max;
		yyjson_val *spec;
		yyjson_arr_foreach(specs, idx, max, spec) {
			auto spec_id_value = GetOptInt(spec, "spec-id");
			if (!spec_id_value) {
				throw InvalidConfigurationException(
				    "'spec-id' field is missing from a partition spec in the metadata.json file");
			}
			auto spec_id = static_cast<int32_t>(*spec_id_value);
			metadata.partition_specs[spec_id] = ParsePartitionSpec(Get(spec, "fields"), spec_id);
		}
	} else if (auto spec = Get(root, "partition-spec")) {
		metadata.partition_specs[0] = ParsePartitionSpec(spec, 0);
	}
	if (auto default_spec_id = GetOptInt(root, "default-spec-id")) {
		metadata.default_spec_id = static_cast<int32_t>(*default_spec_id);
	} else if (metadata.format_version == 1 && !metadata.partition_specs.empty()) {
		metadata.default_spec_id = 0;
	} else {
		throw InvalidConfigurationException("'default-spec-id' field is missing from the metadata.json file");
	}
	if (metadata.partition_specs.empty()) {
		metadata.partition_specs[metadata.default_spec_id] = IcebergPartitionSpec();
		metadata.partition_specs[metadata.default_spec_id].spec_id = metadata.default_spec_id;
	}
	if (!metadata.partition_specs.count(metadata.default_spec_id)) {
		throw InvalidConfigurationException("'default-spec-id' " + std::to_string(metadata.default_spec_id) +
		                                    " is not among the partition specs of the metadata.json file");
	}
	metadata.last_partition_id = 999;
	for (auto &spec : metadata.partition_specs) {
		for (auto &field : spec.second.fields) {
			metadata.last_partition_id = std::max(metadata.last_partition_id, field.field_id);
		}
	}
	if (auto last_partition_id = GetOptInt(root, "last-partition-id")) {
		metadata.last_partition_id = std::max(metadata.last_partition_id, static_cast<int32_t>(*last_partition_id));
	}
	if (auto orders = Get(root, "sort-orders")) {
		size_t idx, max;
		yyjson_val *order;
		yyjson_arr_foreach(orders, idx, max, order) {
			IcebergSortOrder sort_order;
			sort_order.order_id = static_cast<int32_t>(GetOptInt(order, "order-id").value_or(0));
			if (auto fields = Get(order, "fields")) {
				size_t field_idx, field_max;
				yyjson_val *field;
				yyjson_arr_foreach(fields, field_idx, field_max, field) {
					auto source_id = GetOptInt(field, "source-id");
					if (source_id && *source_id < 0) {
						throw InvalidConfigurationException(
						    "Iceberg sort order " + std::to_string(sort_order.order_id) + " has a negative source-id");
					}
					sort_order.source_ids.push_back(static_cast<int32_t>(source_id.value_or(-1)));
					auto text = [&](const char *key, const char *fallback) {
						auto value = Get(field, key);
						return value && yyjson_is_str(value) ? std::string(yyjson_get_str(value))
						                                     : std::string(fallback);
					};
					sort_order.transforms.push_back(ValidateTransform(text("transform", "identity")));
					sort_order.directions.push_back(text("direction", "asc"));
					sort_order.null_orders.push_back(text("null-order", "nulls-first"));
				}
			}
			metadata.sort_orders.push_back(std::move(sort_order));
		}
	}
	metadata.default_sort_order_id = static_cast<int32_t>(GetOptInt(root, "default-sort-order-id").value_or(0));
	// order 0 is the unsorted order, which a table need not list
	bool sort_order_known = metadata.default_sort_order_id == 0;
	for (auto &order : metadata.sort_orders) {
		sort_order_known = sort_order_known || order.order_id == metadata.default_sort_order_id;
	}
	if (!sort_order_known) {
		throw InvalidConfigurationException("'default-sort-order-id' " +
		                                    std::to_string(metadata.default_sort_order_id) +
		                                    " is not among the sort orders of the metadata.json file");
	}

	auto current_snapshot_id = GetOptInt(root, "current-snapshot-id");
	if (current_snapshot_id && *current_snapshot_id != -1) {
		metadata.current_snapshot_id = *current_snapshot_id;
	}
	if (auto refs = Get(root, "refs")) {
		size_t idx, max;
		yyjson_val *key, *value;
		yyjson_obj_foreach(refs, idx, max, key, value) {
			IcebergRef ref;
			ref.name = yyjson_get_str(key);
			auto type = Get(value, "type");
			ref.type = type && yyjson_is_str(type) ? yyjson_get_str(type) : "branch";
			ref.snapshot_id = GetRequiredInt(value, "snapshot-id", "SnapshotReference");
			ref.max_ref_age_ms = GetOptInt(value, "max-ref-age-ms");
			ref.min_snapshots_to_keep = GetOptInt(value, "min-snapshots-to-keep");
			ref.max_snapshot_age_ms = GetOptInt(value, "max-snapshot-age-ms");
			metadata.refs.push_back(std::move(ref));
		}
	}
	if (auto snapshots = Get(root, "snapshots")) {
		size_t idx, max;
		yyjson_val *snapshot;
		yyjson_arr_foreach(snapshots, idx, max, snapshot) {
			metadata.snapshots.push_back(ParseSnapshot(snapshot, metadata.format_version));
		}
	}
	if (auto log = Get(root, "snapshot-log")) {
		size_t idx, max;
		yyjson_val *entry;
		yyjson_arr_foreach(log, idx, max, entry) {
			metadata.snapshot_log.emplace_back(GetRequiredInt(entry, "snapshot-id", "SnapshotLog"),
			                                   GetRequiredInt(entry, "timestamp-ms", "SnapshotLog"));
		}
		std::stable_sort(metadata.snapshot_log.begin(), metadata.snapshot_log.end(),
		                 [](const std::pair<int64_t, int64_t> &a, const std::pair<int64_t, int64_t> &b) {
			                 return a.second < b.second;
		                 });
	}
	ValidateIds(metadata);
	return metadata;
}

//===--------------------------------------------------------------------===//
// Locating the metadata file
//===--------------------------------------------------------------------===//
namespace {

std::string GenerateMetadataUrl(Context &context, const std::string &meta_path, const std::string &table_version,
                                const IcebergOptions &options) {
	std::string compression_suffix = options.metadata_compression_codec == "gzip" ? ".gz" : "";
	auto fs = context.GetFileSystem();
	std::vector<std::string> tried;
	for (auto &format : Split(options.version_name_format, ',')) {
		auto url = JoinPath(meta_path, FormatPattern(format, {table_version, compression_suffix}));
		tried.push_back(url);
		if (fs.Exists(url)) {
			return url;
		}
	}
	std::string error = "Iceberg metadata file not found for table version '" + table_version + "' using '" +
	                    options.metadata_compression_codec + "' compression and format(s): '" +
	                    options.version_name_format + "', tried paths:\n";
	for (idx_t i = 0; i < tried.size(); i++) {
		error += (i == 0 ? "" : "\n") + tried[i];
	}
	throw InvalidConfigurationException(error);
}

std::string ReadVersionHint(Context &context, const std::string &meta_path, const std::string &file) {
	return ReadFile(context, JoinPath(meta_path, file));
}

bool VersionGuessingEnabled(Context &context) {
	auto option = context.GetConfig().TryGetOption(VERSION_GUESSING_CONFIG_VARIABLE);
	return option && !option->value.IsNull() && option->value.Get<bool>();
}

//! The number the glob's wildcard matches in a path, before any '-'; nullopt when it is not a number
std::optional<int64_t> ParseMetadataVersion(const std::string &path, const std::string &glob) {
	auto wildcard = glob.find('*');
	if (wildcard == std::string::npos) {
		return std::nullopt;
	}
	auto prefix = glob.substr(0, wildcard);
	auto suffix = glob.substr(wildcard + 1);
	auto slash = path.find_last_of("/\\");
	auto file_name = slash == std::string::npos ? path : path.substr(slash + 1);
	if (file_name.size() < prefix.size() + suffix.size() || !StartsWith(file_name, prefix) ||
	    !EndsWith(file_name, suffix)) {
		return std::nullopt;
	}
	auto version = file_name.substr(prefix.size(), file_name.size() - prefix.size() - suffix.size());
	version = version.substr(0, version.find('-'));
	if (version.empty() || version.find_first_not_of("0123456789") != std::string::npos) {
		return std::nullopt;
	}
	try {
		return std::stoll(version);
	} catch (std::exception &) {
		return std::nullopt;
	}
}

std::string GuessTableVersion(Context &context, const std::string &meta_path, const IcebergOptions &options) {
	std::string compression_suffix = options.metadata_compression_codec == "gzip" ? ".gz" : "";
	auto fs = context.GetFileSystem();
	for (auto &format : Split(options.version_name_format, ',')) {
		auto pattern = FormatPattern(format, {"*", compression_suffix});
		auto found = fs.Glob(JoinPath(meta_path, pattern));
		// the newest file: the highest version, files without one oldest, then the last path
		const std::string *newest = nullptr;
		std::optional<int64_t> newest_version;
		for (auto &file : found) {
			auto version = ParseMetadataVersion(file, pattern);
			if (!newest || version > newest_version || (version == newest_version && file > *newest)) {
				newest = &file;
				newest_version = version;
			}
		}
		if (newest) {
			return *newest;
		}
	}
	throw InvalidConfigurationException("Could not guess Iceberg table version using '" +
	                                    options.metadata_compression_codec + "' compression and format(s): '" +
	                                    options.version_name_format + "'");
}

} // namespace

std::string GetMetadataPath(Context &context, const std::string &path, const IcebergOptions &options) {
	if (EndsWith(path, ".json")) {
		return path;
	}
	auto meta_path = JoinPath(path, "metadata");
	auto &table_version = options.table_version;
	if (EndsWith(table_version, ".text") || EndsWith(table_version, ".txt")) {
		return GenerateMetadataUrl(context, meta_path, ReadVersionHint(context, meta_path, table_version), options);
	}
	if (table_version != UNKNOWN_TABLE_VERSION) {
		return GenerateMetadataUrl(context, meta_path, table_version, options);
	}
	if (context.GetFileSystem().Exists(JoinPath(meta_path, DEFAULT_VERSION_HINT_FILE))) {
		return GenerateMetadataUrl(context, meta_path, ReadVersionHint(context, meta_path, DEFAULT_VERSION_HINT_FILE),
		                           options);
	}
	if (!options.version_explicitly_set && !VersionGuessingEnabled(context)) {
		throw InvalidConfigurationException("Failed to read iceberg table. No version was provided and no "
		                                    "version-hint could be found, globbing the "
		                                    "filesystem to locate the latest version is disabled by default as "
		                                    "this is considered unsafe and could "
		                                    "result in reading uncommitted data. To enable this use 'SET " +
		                                    std::string(VERSION_GUESSING_CONFIG_VARIABLE) + " = true;'");
	}
	return GuessTableVersion(context, meta_path, options);
}

IcebergResolvedTable ResolveTableMetadata(Context &context, const std::string &path, const IcebergOptions &options,
                                          bool committed) {
	if (auto table = ResolveCatalogTable(context, path, committed)) {
		return std::move(*table);
	}
	IcebergResolvedTable result;
	result.table_location = path;
	auto metadata_path = GetMetadataPath(context, path, options);
	std::string json;
	if (options.metadata_compression_codec == "gzip" || EndsWith(metadata_path, "gz.metadata.json")) {
		json = ReadGzipFile(context, metadata_path);
	} else {
		json = ReadFile(context, metadata_path, true);
	}
	result.metadata = ParseTableMetadata(json);
	auto &metadata = result.metadata;
	if (metadata.format_version >= 4) {
		// as upstream (iceberg_catalog_lookup.cpp), a metadata file resolves against the table's location, or with
		// `allow_moved_paths` (or without a location) against the directory above metadata/
		auto base = path;
		if (metadata_path == path) {
			base = metadata.location;
			if (options.allow_moved_paths || metadata.location.empty()) {
				auto end = path.find_last_not_of("/\\");
				auto slash = end == std::string::npos ? std::string::npos : path.find_last_of("/\\", end);
				if (slash != std::string::npos) {
					auto parent = path.substr(0, slash);
					auto parent_slash = parent.find_last_of("/\\");
					auto name = parent_slash == std::string::npos ? parent : parent.substr(parent_slash + 1);
					if (name == "metadata") {
						base = parent_slash == std::string::npos ? std::string() : parent.substr(0, parent_slash);
					}
				}
			}
		}
		if (metadata.location.empty()) {
			if (base.empty()) {
				throw InvalidConfigurationException("'location' field is missing from the metadata.json file");
			}
			metadata.location = base;
		}
		result.relative_base = base;
	}
	return result;
}

std::string ResolveTableRelativeLocation(const std::string &table_location, const std::string &location) {
	if (location.empty()) {
		throw InvalidConfigurationException("Empty file location in Iceberg V4 metadata");
	}
	if (std::isalpha(static_cast<unsigned char>(location.front()))) {
		auto end = location.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-.");
		if (end != std::string::npos && location[end] == ':') {
			return location;
		}
	}
	// Iceberg does not support '..' in relative paths
	idx_t path_start = 0;
	auto scheme = location.find("://");
	if (scheme != std::string::npos && scheme > 0) {
		path_start = std::min(location.find('/', scheme + 3), location.size());
	}
	for (auto pos = location.find("..", path_start); pos != std::string::npos; pos = location.find("..", pos + 2)) {
		if ((pos == path_start || location[pos - 1] == '/') &&
		    (pos + 2 == location.size() || location[pos + 2] == '/')) {
			throw InvalidConfigurationException("Iceberg V4 relative location '" + location +
			                                    "' contains a '..' path component");
		}
	}
	// Iceberg specifies a literal URI separator, also when either side already has one
	return table_location + "/" + location;
}

//! The key a position delete matches a data file path by. A V4 snapshot qualifies a bare absolute path as the
//! local file URI DuckDB opens it as; every other byte, also a repeated separator, is kept.
std::string DeletePathKey(const std::string &path, bool qualify) {
	if (!qualify || path.empty()) {
		return path;
	}
#ifdef _WIN32
	if (path.size() >= 3 && std::isalpha(static_cast<unsigned char>(path[0])) && path[1] == ':' &&
	    (path[2] == '\\' || (path[2] == '/' && path.compare(1, 3, "://") != 0))) {
		auto result = path;
		std::replace(result.begin(), result.end(), '\\', '/');
		return "file:///" + result;
	}
	if (StartsWith(path, "\\\\")) {
		auto result = path;
		std::replace(result.begin(), result.end(), '\\', '/');
		return "file:" + result;
	}
#endif
	if (path.front() == '/') {
		return "file://" + path;
	}
	return path;
}

std::string RelativizeLocation(const std::string &table_location, const std::string &path) {
	auto prefix = DeletePathKey(table_location) + "/";
	auto qualified = DeletePathKey(path);
	return StartsWith(qualified, prefix) ? qualified.substr(prefix.size()) : qualified;
}

} // namespace iceberg_v2
