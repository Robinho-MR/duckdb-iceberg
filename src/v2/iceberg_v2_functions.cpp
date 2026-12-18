#include "iceberg_v2.hpp"

#include <algorithm>
#include <cstring>

namespace iceberg_v2 {

namespace {

//! A query that returns literal rows, typed by its columns
std::string ValuesQuery(const std::vector<std::pair<std::string, std::string>> &columns,
                        const std::vector<std::vector<std::string>> &rows) {
	std::string select;
	if (rows.empty()) {
		for (auto &column : columns) {
			select += (select.empty() ? "" : ", ") + std::string("NULL::") + column.second + " AS " +
			          SQLIdentifier(column.first);
		}
		return "SELECT " + select + " WHERE false";
	}
	std::string aliases;
	for (idx_t i = 0; i < columns.size(); i++) {
		auto alias = "c" + std::to_string(i);
		aliases += (i == 0 ? "" : ", ") + alias;
		select += (i == 0 ? "" : ", ") + alias + "::" + columns[i].second + " AS " + SQLIdentifier(columns[i].first);
	}
	std::string values;
	for (auto &row : rows) {
		std::string tuple;
		for (auto &value : row) {
			tuple += (tuple.empty() ? "" : ", ") + value;
		}
		values += (values.empty() ? "(" : ", (") + tuple + ")";
	}
	return "SELECT " + select + " FROM (VALUES " + values + ") t(" + aliases + ")";
}

std::string Literal(int64_t value) {
	return std::to_string(value);
}

std::string Literal(const std::optional<int64_t> &value) {
	return value ? std::to_string(*value) : "NULL";
}

std::string PathArgument(FunctionBindInput &input) {
	auto value = input.GetConstantArgument(0);
	if (value.IsNull()) {
		throw InvalidInputException("The Iceberg table path cannot be NULL");
	}
	return value.ToText();
}

void MetadataBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto scan = table.GetSnapshot(options);
	std::vector<std::vector<std::string>> rows;
	if (scan.snapshot) {
		for (auto &manifest : ReadSnapshotManifests(context, table, *scan.snapshot, options)) {
			for (auto &entry : manifest.entries) {
				auto &file = entry.data_file;
				rows.push_back({SQLString(manifest.manifest.manifest_path), Literal(manifest.manifest.sequence_number),
				                SQLString(ManifestContentToString(manifest.manifest.content)),
				                SQLString(EntryStatusToString(entry.status)),
				                SQLString(FileContentToString(file.content)), SQLString(file.file_path),
				                SQLString(file.file_format), Literal(file.record_count), Literal(entry.sequence_number),
				                Literal(entry.file_sequence_number)});
			}
		}
	}
	input.ReplaceWithQuery(ValuesQuery({{"manifest_path", "VARCHAR"},
	                                    {"manifest_sequence_number", "BIGINT"},
	                                    {"manifest_content", "VARCHAR"},
	                                    {"status", "VARCHAR"},
	                                    {"content", "VARCHAR"},
	                                    {"file_path", "VARCHAR"},
	                                    {"file_format", "VARCHAR"},
	                                    {"record_count", "BIGINT"},
	                                    {"data_sequence_number", "BIGINT"},
	                                    {"file_sequence_number", "BIGINT"}},
	                                   rows));
}

//! A field of a schema and all of its descendants, depth first
void CollectFields(const IcebergColumn &column, std::vector<const IcebergColumn *> &result) {
	result.push_back(&column);
	for (auto &child : column.children) {
		CollectFields(child, result);
	}
}

template <class T>
T ReadLittleEndian(const std::string &bytes) {
	T result {};
	if (bytes.size() == sizeof(T)) {
		std::memcpy(&result, bytes.data(), sizeof(T));
	} else if (bytes.size() == 4 && sizeof(T) == 8) {
		// a bound of an int or float field promoted to long or double keeps its 4 bytes
		int32_t narrow;
		std::memcpy(&narrow, bytes.data(), 4);
		result = static_cast<T>(narrow);
	}
	return result;
}

//! The longest prefix of `text` that is valid UTF-8: a writer may cut a bound in the middle of a character
std::string ValidUTF8Prefix(const std::string &text) {
	idx_t i = 0;
	while (i < text.size()) {
		auto byte = static_cast<uint8_t>(text[i]);
		idx_t length = byte < 0x80 ? 1 : (byte >> 5) == 6 ? 2 : (byte >> 4) == 14 ? 3 : (byte >> 3) == 30 ? 4 : 0;
		if (length == 0 || i + length > text.size()) {
			break;
		}
		bool valid = true;
		for (idx_t k = 1; k < length; k++) {
			valid = valid && (static_cast<uint8_t>(text[i + k]) >> 6) == 2;
		}
		if (!valid) {
			break;
		}
		i += length;
	}
	return text.substr(0, i);
}

std::string HexBytes(const std::string &bytes, idx_t begin, idx_t end) {
	static constexpr const char *DIGITS = "0123456789abcdef";
	std::string result;
	for (idx_t i = begin; i < end && i < bytes.size(); i++) {
		auto byte = static_cast<uint8_t>(bytes[i]);
		result += DIGITS[byte >> 4];
		result += DIGITS[byte & 15];
	}
	return result;
}

//! The text of a bound in the binary single-value serialization of an Iceberg primitive type
std::optional<std::string> DecodeBound(Factory &factory, const IcebergColumn &column, const std::string &bytes) {
	auto &type = column.type;
	if (type == "boolean") {
		return std::string(!bytes.empty() && bytes[0] ? "true" : "false");
	} else if (type == "int") {
		return std::to_string(ReadLittleEndian<int32_t>(bytes));
	} else if (type == "long") {
		return std::to_string(ReadLittleEndian<int64_t>(bytes));
	} else if (type == "float") {
		return Value::Create(factory, ReadLittleEndian<float>(bytes)).ToText();
	} else if (type == "double") {
		if (bytes.size() == 4) {
			float narrow;
			std::memcpy(&narrow, bytes.data(), 4);
			return Value::Create(factory, static_cast<double>(narrow)).ToText();
		}
		return Value::Create(factory, ReadLittleEndian<double>(bytes)).ToText();
	} else if (type == "date") {
		return Value::Create(factory, date_t {ReadLittleEndian<int32_t>(bytes)}).ToText();
	} else if (type == "time") {
		return Value::Create(factory, dtime_t {ReadLittleEndian<int64_t>(bytes)}).ToText();
	} else if (type == "timestamp") {
		return Value::Create(factory, timestamp_t {ReadLittleEndian<int64_t>(bytes)}).ToText();
	} else if (type == "timestamptz") {
		return Value::Create(factory, timestamp_tz_t {ReadLittleEndian<int64_t>(bytes)}).ToText();
	} else if (type == "timestamp_ns") {
		return Value::Create(factory, timestamp_ns_t {ReadLittleEndian<int64_t>(bytes)}).ToText();
	} else if (type == "timestamptz_ns") {
		return Value::Create(factory, timestamp_tz_ns_t {ReadLittleEndian<int64_t>(bytes)}).ToText();
	} else if (type == "string") {
		return ValidUTF8Prefix(bytes);
	} else if (type == "uuid") {
		if (bytes.size() != 16) {
			return std::nullopt;
		}
		return HexBytes(bytes, 0, 4) + "-" + HexBytes(bytes, 4, 6) + "-" + HexBytes(bytes, 6, 8) + "-" +
		       HexBytes(bytes, 8, 10) + "-" + HexBytes(bytes, 10, 16);
	} else if (type == "binary" || StartsWith(type, "fixed")) {
		return Value::Create(factory, blob_t(bytes)).ToText();
	} else if (StartsWith(type, "decimal")) {
		if (bytes.empty() || bytes.size() > 16) {
			return std::nullopt;
		}
		// big-endian two's complement of the unscaled value
		uint8_t buffer[16];
		std::memset(buffer, (static_cast<uint8_t>(bytes[0]) & 0x80) ? 0xFF : 0, sizeof(buffer));
		std::memcpy(buffer + 16 - bytes.size(), bytes.data(), bytes.size());
		uint64_t upper = 0;
		uint64_t lower = 0;
		for (idx_t i = 0; i < 8; i++) {
			upper = (upper << 8) | buffer[i];
			lower = (lower << 8) | buffer[i + 8];
		}
		auto width = static_cast<uint32_t>(std::stoi(type.substr(type.find('(') + 1)));
		auto scale = static_cast<uint32_t>(std::stoi(type.substr(type.find(',') + 1)));
		return Value::CreateDecimal(factory, int128_t {lower, static_cast<int64_t>(upper)}, width, scale).ToText();
	}
	return std::nullopt;
}

std::string OptionalLiteral(const std::map<int32_t, int64_t> &metrics, int32_t field_id) {
	auto entry = metrics.find(field_id);
	return entry == metrics.end() ? "NULL" : std::to_string(entry->second);
}

void ColumnStatsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto scan = table.GetSnapshot(options);
	std::vector<std::vector<std::string>> rows;
	if (scan.snapshot) {
		auto &schema = table.metadata.GetSchema(scan.schema_id);
		std::vector<const IcebergColumn *> fields;
		for (auto &column : schema.columns) {
			CollectFields(column, fields);
		}
		std::vector<std::string> field_types;
		for (auto field : fields) {
			field_types.push_back(factory.ParseType(field->duckdb_type).ToText());
		}
		for (auto &manifest : ReadSnapshotManifests(context, table, *scan.snapshot, options)) {
			for (auto &entry : manifest.entries) {
				auto &file = entry.data_file;
				std::string partition;
				for (idx_t i = 0; i < file.partition.size(); i++) {
					auto &value = file.partition[i].second;
					partition += (i == 0 ? "" : ", ") + std::string("'r") + std::to_string(i) +
					             "': " + (value ? *value : std::string("NULL"));
				}
				partition = file.partition.empty() ? "NULL" : SQLString("{" + partition + "}");
				for (idx_t f = 0; f < fields.size(); f++) {
					auto &field = *fields[f];
					auto bound = [&](const std::map<int32_t, std::string> &bounds) {
						auto found = bounds.find(field.id);
						if (found == bounds.end()) {
							return std::string("NULL");
						}
						auto text = DecodeBound(factory, field, found->second);
						return text ? SQLString(*text) : std::string("NULL");
					};
					rows.push_back(
					    {SQLString(EntryStatusToString(entry.status)), SQLString(FileContentToString(file.content)),
					     SQLString(file.file_path), partition, SQLString(field.name), SQLString(field_types[f]),
					     bound(file.lower_bounds), bound(file.upper_bounds),
					     OptionalLiteral(file.column_sizes, field.id), OptionalLiteral(file.value_counts, field.id),
					     OptionalLiteral(file.null_value_counts, field.id),
					     OptionalLiteral(file.nan_value_counts, field.id), Literal(entry.file_sequence_number)});
				}
			}
		}
	}
	input.ReplaceWithQuery(ValuesQuery({{"status", "VARCHAR"},
	                                    {"content", "VARCHAR"},
	                                    {"file_path", "VARCHAR"},
	                                    {"partition", "VARCHAR"},
	                                    {"column_name", "VARCHAR"},
	                                    {"column_type", "VARCHAR"},
	                                    {"lower_bound", "VARCHAR"},
	                                    {"upper_bound", "VARCHAR"},
	                                    {"column_size", "BIGINT"},
	                                    {"value_count", "BIGINT"},
	                                    {"null_value_count", "BIGINT"},
	                                    {"nan_value_count", "BIGINT"},
	                                    {"file_sequence_number", "BIGINT"}},
	                                   rows));
}

void SnapshotsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	std::vector<std::vector<std::string>> rows;
	for (auto &snapshot : table.metadata.snapshots) {
		if (!snapshot.sequence_number) {
			throw InvalidConfigurationException("snapshot.sequence_number is not set");
		}
		auto summary = snapshot.summary;
		std::sort(summary.begin(), summary.end());
		std::string map;
		for (auto &entry : summary) {
			map += (map.empty() ? "" : ", ") + SQLString(entry.first) + ": " + SQLString(entry.second);
		}
		rows.push_back({Literal(snapshot.sequence_number), Literal(snapshot.snapshot_id),
		                Literal(snapshot.parent_snapshot_id), "epoch_ms(" + Literal(snapshot.timestamp_ms) + ")",
		                snapshot.manifest_list.empty() ? "NULL" : SQLString(snapshot.manifest_list),
		                SQLString(snapshot.operation), "MAP {" + map + "}::MAP(VARCHAR, VARCHAR)"});
	}
	input.ReplaceWithQuery(ValuesQuery({{"sequence_number", "UBIGINT"},
	                                    {"snapshot_id", "UBIGINT"},
	                                    {"parent_id", "BIGINT"},
	                                    {"timestamp_ms", "TIMESTAMP_MS"},
	                                    {"manifest_list", "VARCHAR"},
	                                    {"operation", "VARCHAR"},
	                                    {"summary", "MAP(VARCHAR, VARCHAR)"}},
	                                   rows));
}

void PartitionSpecsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto &metadata = table.metadata;
	auto &schema = metadata.GetSchema(metadata.current_schema_id);
	std::vector<std::vector<std::string>> rows;
	for (auto &entry : metadata.partition_specs) {
		auto &spec = entry.second;
		for (auto &field : spec.fields) {
			auto source = schema.FindColumn(field.source_id);
			rows.push_back({Literal(spec.spec_id), spec.spec_id == metadata.default_spec_id ? "true" : "false",
			                Literal(field.field_id), SQLString(field.name), SQLString(field.transform),
			                Literal(field.source_id), source ? SQLString(source->name) : "NULL"});
		}
	}
	input.ReplaceWithQuery(ValuesQuery({{"spec_id", "INTEGER"},
	                                    {"is_default", "BOOLEAN"},
	                                    {"field_id", "BIGINT"},
	                                    {"name", "VARCHAR"},
	                                    {"transform", "VARCHAR"},
	                                    {"source_id", "BIGINT"},
	                                    {"source_column", "VARCHAR"}},
	                                   rows));
}

void UnreachableBind(TableFunction::BindInput &) {
	throw InvalidInputException("Iceberg metadata functions are replaced by "
	                            "queries before they are bound");
}

void UnreachableExec(TableFunction::ExecInput &) {
}

void RegisterBindReplace(Extension &extension, Factory &factory, const std::string &name,
                         TableFunction::BindReplaceCallback callback, bool with_snapshot) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		AddIcebergOptions(signature, factory, with_snapshot);
	});
	function.SetBindReplaceCallback(callback);
	function.SetBindCallback(UnreachableBind);
	function.SetExecCallback(UnreachableExec);
	extension.Register(function);
}

} // namespace

void RegisterMetadataFunctions(Extension &extension, Factory &factory) {
	RegisterBindReplace(extension, factory, "iceberg_metadata", MetadataBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_snapshots", SnapshotsBindReplace, false);
	RegisterBindReplace(extension, factory, "iceberg_column_stats", ColumnStatsBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_partition_specs", PartitionSpecsBindReplace, false);
}

} // namespace iceberg_v2
