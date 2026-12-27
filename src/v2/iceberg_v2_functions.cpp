#include "iceberg_v2.hpp"

#include "yyjson.hpp"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cmath>
#include <cstring>
#include <functional>
#include <set>
#include <type_traits>

namespace iceberg_v2 {

using namespace duckdb_yyjson; // NOLINT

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
	// the location may resolve to another table than the caller expects
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		if (Lower(input.GetArgName(i)) != "expected_table_uuid") {
			continue;
		}
		auto expected = input.GetConstantArgument(i);
		auto expected_text = expected.IsNull() ? std::string("NULL") : expected.ToText();
		if (Lower(expected_text) != Lower(table.metadata.table_uuid)) {
			throw InvalidInputException("Table UUID mismatch: expected '" + expected_text + "', found '" +
			                            table.metadata.table_uuid + "'");
		}
	}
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
				                SQLString(file.file_format), Literal(file.record_count),
				                entry.sequence_number_missing ? "NULL" : Literal(entry.sequence_number),
				                entry.file_sequence_number_missing ? "NULL" : Literal(entry.file_sequence_number)});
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
//! As the original's iceberg_column_stats: a corner of the box both bounds give. x and y are always shown; a z or m
//! axis only when both of its bounds are finite, else null
std::optional<std::string> GeometryCornerJson(Factory &factory, const std::string &lower, const std::string &upper,
                                              bool lower_corner) {
	auto decode = [](const std::string &bytes, std::vector<double> &axes) {
		auto count = bytes.size() / sizeof(double);
		if (count < 2 || count > 4 || bytes.size() % sizeof(double) != 0) {
			return false;
		}
		for (idx_t i = 0; i < count; i++) {
			axes.push_back(ReadLittleEndian<double>(bytes.substr(i * sizeof(double), sizeof(double))));
		}
		return true;
	};
	std::vector<double> low, high;
	if (!decode(lower, low) || !decode(upper, high)) {
		return std::nullopt;
	}
	auto number = [&](idx_t axis, bool optional_axis) -> std::string {
		bool present = axis < low.size() && axis < high.size();
		if (!present || (optional_axis && (!std::isfinite(low[axis]) || !std::isfinite(high[axis])))) {
			return "null";
		}
		return Value::Create(factory, lower_corner ? low[axis] : high[axis]).ToText();
	};
	return "{\"bbox_x\":" + number(0, false) + ",\"bbox_y\":" + number(1, false) + ",\"bbox_z\":" + number(2, true) +
	       ",\"bbox_m\":" + number(3, true) + "}";
}

std::optional<std::string> DecodeBound(Factory &factory, const IcebergColumn &column, const std::string &bytes) {
	auto &type = column.type;
	if (StartsWith(type, "geometry") || StartsWith(type, "geography")) {
		// as the original, a corner of the bounding box as a JSON object; absent z and m axes are null
		auto count = bytes.size() / sizeof(double);
		if (count < 2 || count > 4 || bytes.size() % sizeof(double) != 0) {
			return std::nullopt;
		}
		std::vector<double> axes;
		for (idx_t i = 0; i < count; i++) {
			axes.push_back(ReadLittleEndian<double>(bytes.substr(i * sizeof(double), sizeof(double))));
		}
		auto number = [&](idx_t axis) -> std::string {
			if (axis >= count || !std::isfinite(axes[axis])) {
				return "null";
			}
			return Value::Create(factory, axes[axis]).ToText();
		};
		// three doubles are x, y and z; four are x, y, z and m, with a NaN (or older infinite) z for an XYM box
		return "{\"bbox_x\":" + number(0) + ",\"bbox_y\":" + number(1) + ",\"bbox_z\":" + number(2) +
		       ",\"bbox_m\":" + number(3) + "}";
	}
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
	} else if (bytes.size() == 4 && StartsWith(type, "timestamp")) {
		// a bound of a date field promoted to a timestamp keeps its days
		auto days = Value::Create(factory, date_t {ReadLittleEndian<int32_t>(bytes)}).ToText();
		return days + " 00:00:00" + (EndsWith(type, "tz") || EndsWith(type, "tz_ns") ? "+00" : "");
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

std::string BytesLiteral(const std::string &bytes);

const IcebergPartitionSpec &ManifestSpec(const IcebergTableMetadata &metadata, const IcebergManifest &manifest);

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
			field_types.push_back(DuckDBType(factory, *field).ToText());
		}
		for (auto &manifest : ReadSnapshotManifests(context, table, *scan.snapshot, options)) {
			auto &spec = ManifestSpec(table.metadata, manifest.manifest);
			for (auto &entry : manifest.entries) {
				auto &file = entry.data_file;
				std::string partition;
				for (idx_t i = 0; i < file.partition.size(); i++) {
					auto value = file.partition[i].second;
					if (value && i < spec.fields.size() &&
					    PartitionResultIcebergType(spec.fields[i], schema) == "float" && *value != "nan") {
						// shown as the FLOAT it is, not by the digits of its DOUBLE widening
						value = Value::Create(factory, std::strtof(value->c_str(), nullptr)).ToText();
					}
					partition += (i == 0 ? "" : ", ") + std::string("'r") + std::to_string(i) +
					             "': " + (value ? *value : std::string("NULL"));
				}
				partition = file.partition.empty() ? "NULL" : SQLString("{" + partition + "}");
				for (idx_t f = 0; f < fields.size(); f++) {
					auto &field = *fields[f];
					auto bound = [&](const std::map<int32_t, std::string> &bounds, bool upper) {
						auto found = bounds.find(field.id);
						if (found == bounds.end()) {
							return std::string("NULL");
						}
						if (field.type == "variant") {
							// a parquet-variant object of the leaf bounds keyed by JSON path, shown as its VARIANT
							return "TRY(variant_bytes_to_variant(" + BytesLiteral(found->second) + ")::VARCHAR)";
						}
						// a string bound a writer cut inside a character is repaired as the scan reads it: an upper
						// bound rounds its last code point up
						std::optional<std::string> text;
						auto lower_found = file.lower_bounds.find(field.id);
						auto upper_found = file.upper_bounds.find(field.id);
						if (field.type == "string") {
							text = DecodeIcebergPruningBound(factory, field, found->second, upper);
						} else if ((StartsWith(field.type, "geometry") || StartsWith(field.type, "geography")) &&
						           lower_found != file.lower_bounds.end() && upper_found != file.upper_bounds.end()) {
							text = GeometryCornerJson(factory, lower_found->second, upper_found->second, !upper);
						} else {
							text = DecodeBound(factory, field, found->second);
						}
						return text ? SQLString(*text) : std::string("NULL");
					};
					rows.push_back({SQLString(EntryStatusToString(entry.status)),
					                SQLString(FileContentToString(file.content)), SQLString(file.file_path), partition,
					                SQLString(field.name), SQLString(field_types[f]), bound(file.lower_bounds, false),
					                bound(file.upper_bounds, true), OptionalLiteral(file.column_sizes, field.id),
					                OptionalLiteral(file.value_counts, field.id),
					                OptionalLiteral(file.null_value_counts, field.id),
					                OptionalLiteral(file.nan_value_counts, field.id),
					                entry.file_sequence_number_missing ? "NULL" : Literal(entry.file_sequence_number)});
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
	// as the original, the snapshots a transaction adds are not listed before it commits
	auto table = ResolveTableMetadata(context, PathArgument(input), options, true);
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
		                SQLString(snapshot.operation), "MAP {" + map + "}::MAP(VARCHAR, VARCHAR)",
		                snapshot.root_manifest
		                    ? SQLString(ResolveTableRelativeLocation(table.RelativeBase(), *snapshot.root_manifest))
		                    : "NULL",
		                Literal(snapshot.root_size_in_bytes), Literal(snapshot.schema_id),
		                Literal(snapshot.first_row_id), Literal(snapshot.added_rows)});
	}
	input.ReplaceWithQuery(ValuesQuery({{"sequence_number", "UBIGINT"},
	                                    {"snapshot_id", "UBIGINT"},
	                                    {"parent_id", "BIGINT"},
	                                    {"timestamp_ms", "TIMESTAMP_MS"},
	                                    {"manifest_list", "VARCHAR"},
	                                    {"operation", "VARCHAR"},
	                                    {"summary", "MAP(VARCHAR, VARCHAR)"},
	                                    {"root_manifest", "VARCHAR"},
	                                    {"root_size_in_bytes", "BIGINT"},
	                                    {"schema_id", "INTEGER"},
	                                    {"first_row_id", "BIGINT"},
	                                    {"added_rows", "BIGINT"}},
	                                   rows));
}

void HistoryBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto &metadata = table.metadata;
	// the snapshots the current one descends from, itself included
	std::set<int64_t> ancestors;
	auto snapshot = metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	while (snapshot && ancestors.insert(snapshot->snapshot_id).second) {
		snapshot = snapshot->parent_snapshot_id ? metadata.FindSnapshot(*snapshot->parent_snapshot_id) : nullptr;
	}
	std::vector<std::vector<std::string>> rows;
	for (auto &entry : metadata.snapshot_log) {
		auto logged = metadata.FindSnapshot(entry.first);
		std::optional<int64_t> parent;
		if (logged) {
			parent = logged->parent_snapshot_id;
		}
		rows.push_back({"epoch_ms(" + Literal(entry.second) + ")", Literal(entry.first), Literal(parent),
		                ancestors.count(entry.first) ? "true" : "false"});
	}
	input.ReplaceWithQuery(ValuesQuery({{"made_current_at", "TIMESTAMP_MS"},
	                                    {"snapshot_id", "BIGINT"},
	                                    {"parent_id", "BIGINT"},
	                                    {"is_current_ancestor", "BOOLEAN"}},
	                                   rows));
}

void RefsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	std::vector<std::vector<std::string>> rows;
	for (auto &ref : table.metadata.refs) {
		auto type = ref.type;
		std::transform(type.begin(), type.end(), type.begin(), [](unsigned char c) { return std::toupper(c); });
		rows.push_back({SQLString(ref.name), SQLString(type), Literal(ref.snapshot_id), Literal(ref.max_ref_age_ms),
		                Literal(ref.min_snapshots_to_keep), Literal(ref.max_snapshot_age_ms)});
	}
	input.ReplaceWithQuery(ValuesQuery({{"name", "VARCHAR"},
	                                    {"type", "VARCHAR"},
	                                    {"snapshot_id", "BIGINT"},
	                                    {"max_reference_age_in_ms", "BIGINT"},
	                                    {"min_snapshots_to_keep", "INTEGER"},
	                                    {"max_snapshot_age_in_ms", "BIGINT"}},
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
		auto is_default = spec.spec_id == metadata.default_spec_id ? "true" : "false";
		if (spec.fields.empty()) {
			// one row, so that the spec id and whether it is the default are visible
			rows.push_back({Literal(spec.spec_id), is_default, "NULL", "NULL", "NULL", "NULL", "NULL"});
			continue;
		}
		for (auto &field : spec.fields) {
			// the name in the current schema, or in the latest schema that has a dropped column
			auto source = schema.FindColumn(field.source_id);
			for (auto it = metadata.schemas.rbegin(); !source && it != metadata.schemas.rend(); ++it) {
				source = it->second.FindColumn(field.source_id);
			}
			rows.push_back({Literal(spec.spec_id), is_default, Literal(field.field_id), SQLString(field.name),
			                SQLString(field.transform), Literal(field.source_id),
			                source ? SQLString(source->name) : "NULL"});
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

//! The partition spec of a manifest
const IcebergPartitionSpec &ManifestSpec(const IcebergTableMetadata &metadata, const IcebergManifest &manifest) {
	auto spec = metadata.partition_specs.find(manifest.partition_spec_id);
	if (spec == metadata.partition_specs.end()) {
		throw InvalidConfigurationException("Manifest refers to partition spec " +
		                                    std::to_string(manifest.partition_spec_id) +
		                                    ", which is not in the table's partition-specs");
	}
	return spec->second;
}

//! The field the bound of a partition field is serialized as: the source column for identity, truncate and void,
//! an int for the other transforms
std::optional<IcebergColumn> PartitionBoundColumn(const IcebergPartitionField &field, const IcebergSchema &schema) {
	auto source = schema.FindColumn(field.source_id);
	if (!source) {
		return std::nullopt;
	}
	IcebergColumn column = *source;
	auto &transform = field.transform;
	if (transform != "identity" && transform != "void" && !StartsWith(transform, "truncate")) {
		column.type = "int";
	}
	return column;
}

//! A partition value as the transform shows it: dates and times for the temporal transforms
std::string PartitionValueText(const IcebergPartitionField &field, const std::string &text) {
	auto &transform = field.transform;
	if (transform != "year" && transform != "month" && transform != "day" && transform != "hour") {
		return text;
	}
	auto value = std::stoll(text);
	if (transform == "year") {
		return std::to_string(1970 + value);
	}
	if (transform == "month") {
		auto year = 1970 + (value >= 0 ? value : value - 11) / 12;
		auto month = ((value % 12) + 12) % 12 + 1;
		char buffer[32];
		snprintf(buffer, sizeof(buffer), "%04lld-%02lld", static_cast<long long>(year), static_cast<long long>(month));
		return buffer;
	}
	if (transform == "day") {
		return "DATE:" + text;
	}
	return "HOUR:" + text;
}

void ManifestsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto scan = table.GetSnapshot(options);
	std::vector<std::vector<std::string>> rows;
	if (scan.snapshot && scan.snapshot->root_manifest) {
		for (auto &row : ReadRootManifestRows(context, table, *scan.snapshot)) {
			// the counts of the other content are 0, those of the root itself NULL
			auto count = [&](const std::optional<int64_t> &value, ManifestContent content) {
				return row.content && *row.content != content ? std::string("0") : Literal(value);
			};
			auto data = ManifestContent::DATA;
			auto deletes = ManifestContent::DELETES;
			rows.push_back({row.content ? Literal(static_cast<int64_t>(*row.content)) : std::string("NULL"),
			                SQLString(row.path),
			                Literal(row.length),
			                Literal(row.spec_id),
			                Literal(row.added_snapshot_id),
			                count(row.added_files_count, data),
			                count(row.existing_files_count, data),
			                count(row.deleted_files_count, data),
			                count(row.added_files_count, deletes),
			                count(row.existing_files_count, deletes),
			                count(row.deleted_files_count, deletes),
			                "NULL",
			                SQLString(!row.content           ? "ROOT"
			                          : *row.content == data ? "DATA"
			                                                 : "DELETE"),
			                SQLString(row.file_format),
			                Literal(row.modified_files_count),
			                Literal(row.replaced_files_count),
			                Literal(row.added_rows_count),
			                Literal(row.existing_rows_count),
			                Literal(row.deleted_rows_count),
			                Literal(row.modified_rows_count),
			                Literal(row.replaced_rows_count)});
		}
	} else if (scan.snapshot) {
		auto &schema = table.metadata.GetSchema(scan.schema_id);
		for (auto &manifest : ReadSnapshotManifestList(context, table, *scan.snapshot, options)) {
			auto &spec = ManifestSpec(table.metadata, manifest);
			std::string summaries;
			for (idx_t i = 0; i < manifest.partitions.size() && i < spec.fields.size(); i++) {
				auto &summary = manifest.partitions[i];
				auto &field = spec.fields[i];
				auto column = PartitionBoundColumn(field, schema);
				auto bound = [&](const std::optional<std::string> &bytes) -> std::string {
					if (!column || !bytes) {
						return "NULL";
					}
					auto text = DecodeIcebergBound(factory, *column, *bytes);
					if (!text) {
						return "NULL";
					}
					auto shown = PartitionValueText(field, *text);
					if (StartsWith(shown, "DATE:")) {
						return "(DATE '1970-01-01' + " + shown.substr(5) + "::INTEGER)::VARCHAR";
					}
					if (StartsWith(shown, "HOUR:")) {
						return "(TIMESTAMP '1970-01-01' + to_hours(" + shown.substr(5) + "::BIGINT))::VARCHAR";
					}
					return SQLString(shown);
				};
				summaries += std::string(summaries.empty() ? "" : ", ") +
				             "{'contains_null': " + (summary.contains_null ? "true" : "false") + ", 'contains_nan': " +
				             (summary.contains_nan ? (*summary.contains_nan ? "true" : "false") : "NULL") +
				             ", 'lower_bound': " + bound(summary.lower_bound) +
				             ", 'upper_bound': " + bound(summary.upper_bound) + "}";
			}
			auto is_data = manifest.content == ManifestContent::DATA;
			auto count = [&](const std::optional<int64_t> &value, bool matches) {
				return matches ? Literal(value) : std::string("0");
			};
			rows.push_back({Literal(static_cast<int64_t>(manifest.content)),
			                SQLString(manifest.manifest_path),
			                Literal(manifest.manifest_length),
			                Literal(manifest.partition_spec_id),
			                Literal(manifest.added_snapshot_id),
			                count(manifest.added_files_count, is_data),
			                count(manifest.existing_files_count, is_data),
			                count(manifest.deleted_files_count, is_data),
			                count(manifest.added_files_count, !is_data),
			                count(manifest.existing_files_count, !is_data),
			                count(manifest.deleted_files_count, !is_data),
			                "[" + summaries + "]",
			                SQLString(is_data ? "DATA" : "DELETE"),
			                SQLString("AVRO"),
			                "NULL",
			                "NULL",
			                Literal(manifest.added_rows_count),
			                Literal(manifest.existing_rows_count),
			                Literal(manifest.deleted_rows_count),
			                "NULL",
			                "NULL"});
		}
	}
	input.ReplaceWithQuery(ValuesQuery({{"content", "INTEGER"},
	                                    {"path", "VARCHAR"},
	                                    {"length", "BIGINT"},
	                                    {"partition_spec_id", "INTEGER"},
	                                    {"added_snapshot_id", "BIGINT"},
	                                    {"added_data_files_count", "INTEGER"},
	                                    {"existing_data_files_count", "INTEGER"},
	                                    {"deleted_data_files_count", "INTEGER"},
	                                    {"added_delete_files_count", "INTEGER"},
	                                    {"existing_delete_files_count", "INTEGER"},
	                                    {"deleted_delete_files_count", "INTEGER"},
	                                    {"partition_summaries", "STRUCT(contains_null BOOLEAN, contains_nan BOOLEAN, "
	                                                            "lower_bound VARCHAR, upper_bound VARCHAR)[]"},
	                                    // modified and replaced counts only come from v4 root manifests
	                                    {"manifest_kind", "VARCHAR"},
	                                    {"file_format", "VARCHAR"},
	                                    {"modified_files_count", "INTEGER"},
	                                    {"replaced_files_count", "INTEGER"},
	                                    {"added_rows_count", "BIGINT"},
	                                    {"existing_rows_count", "BIGINT"},
	                                    {"deleted_rows_count", "BIGINT"},
	                                    {"modified_rows_count", "BIGINT"},
	                                    {"replaced_rows_count", "BIGINT"}},
	                                   rows));
}

void PartitionStatsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto scan = table.GetSnapshot(options);
	std::vector<std::vector<std::string>> rows;
	if (scan.snapshot) {
		auto &schema = table.metadata.GetSchema(scan.schema_id);
		for (auto &manifest : ReadSnapshotManifestList(context, table, *scan.snapshot, options)) {
			auto &spec = ManifestSpec(table.metadata, manifest);
			for (idx_t i = 0; i < manifest.partitions.size() && i < spec.fields.size(); i++) {
				auto &summary = manifest.partitions[i];
				auto &field = spec.fields[i];
				auto column = PartitionBoundColumn(field, schema);
				if (!column) {
					throw InvalidInputException("The source column of partition field '" + field.name +
					                            "' is not in the schema");
				}
				auto bound = [&](const std::optional<std::string> &bytes) -> std::string {
					if (!bytes) {
						return "NULL";
					}
					auto text = DecodeIcebergBound(factory, *column, *bytes);
					return text ? SQLString(*text) : std::string("NULL");
				};
				rows.push_back({SQLString(manifest.manifest_path), Literal(manifest.added_snapshot_id),
				                Literal(manifest.partition_spec_id), Literal(field.field_id), SQLString(field.name),
				                "[" + SQLString(column->name) + "]", SQLString(field.transform),
				                SQLString(DuckDBType(factory, *column).ToText()), bound(summary.lower_bound),
				                bound(summary.upper_bound), summary.contains_null ? "true" : "false",
				                summary.contains_nan ? (*summary.contains_nan ? "true" : "false") : "NULL"});
			}
		}
	}
	input.ReplaceWithQuery(ValuesQuery({{"manifest_path", "VARCHAR"},
	                                    {"added_snapshot_id", "BIGINT"},
	                                    {"partition_spec_id", "INTEGER"},
	                                    {"partition_field_id", "UBIGINT"},
	                                    {"partition_field_name", "VARCHAR"},
	                                    {"partition_source_columns", "VARCHAR[]"},
	                                    {"partition_field_transform", "VARCHAR"},
	                                    {"partition_field_type", "VARCHAR"},
	                                    {"lower_bound", "VARCHAR"},
	                                    {"upper_bound", "VARCHAR"},
	                                    {"contains_null", "BOOLEAN"},
	                                    {"contains_nan", "BOOLEAN"}},
	                                   rows));
}

void UnreachableBind(TableFunction::BindInput &) {
	throw InvalidInputException("Iceberg metadata functions are replaced by "
	                            "queries before they are bound");
}

void UnreachableExec(TableFunction::ExecInput &) {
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

template <class T>
std::string FieldIdMapLiteral(const std::map<int32_t, T> &metrics, const std::string &type) {
	std::string entries;
	for (auto &entry : metrics) {
		std::string value;
		if constexpr (std::is_same<T, std::string>::value) {
			value = BytesLiteral(entry.second);
		} else {
			value = std::to_string(entry.second);
		}
		entries += (entries.empty() ? "" : ", ") + std::to_string(entry.first) + ": " + value;
	}
	return "CAST(MAP {" + entries + "} AS " + type + ")";
}

//! The primitive fields of a schema with their dotted names, the fields of structs included
void MetricsFields(const IcebergColumn &column, const std::string &prefix,
                   std::vector<std::pair<std::string, const IcebergColumn *>> &result) {
	auto name = prefix.empty() ? column.name : prefix + "." + column.name;
	// as the original, the key and value of a map and the element of a list are named by their path too
	if (column.type == "struct" || column.type == "list" || column.type == "map") {
		for (auto &child : column.children) {
			MetricsFields(child, name, result);
		}
		return;
	}
	if (column.type == "variant" || !column.children.empty()) {
		return;
	}
	result.emplace_back(name, &column);
}

//! iceberg_files: the live files of a snapshot with their metrics, as the manifests record them
//! The fields of the `partition` struct, by field id: as upstream IcebergPartitionStruct::GetFields, the newest spec
//! names a field, a field whose source column is gone is left out, and a name two fields share gets the field id
using PartitionStructFields = std::map<int32_t, std::pair<std::string, std::string>>;

PartitionStructFields GetPartitionStructFields(const IcebergTableMetadata &metadata, const IcebergSchema &schema) {
	std::map<int32_t, std::pair<const IcebergPartitionField *, std::string>> fields;
	for (auto spec = metadata.partition_specs.rbegin(); spec != metadata.partition_specs.rend(); ++spec) {
		for (auto &field : spec->second.fields) {
			if (!schema.FindColumn(field.source_id)) {
				continue;
			}
			std::string type;
			try {
				type = PartitionResultType(field, schema);
			} catch (std::exception &) {
				type = "VARCHAR";
			}
			auto existing = fields.find(field.field_id);
			if (existing == fields.end()) {
				fields.emplace(field.field_id, std::make_pair(&field, type));
			} else if (existing->second.first->transform == "void" && field.transform != "void") {
				// a field dropped from a v1 table becomes void: use the field from before it was dropped
				existing->second = std::make_pair(&field, type);
			}
		}
	}
	PartitionStructFields partition_fields;
	std::set<std::string> partition_names;
	for (auto &entry : fields) {
		auto name = entry.second.first->name;
		if (!partition_names.insert(Lower(name)).second) {
			name += "_" + std::to_string(entry.first);
			partition_names.insert(Lower(name));
		}
		partition_fields.emplace(entry.first, std::make_pair(name, entry.second.second));
	}
	return partition_fields;
}

std::string PartitionStructType(const PartitionStructFields &partition_fields) {
	std::string partition_type;
	for (auto &field : partition_fields) {
		partition_type +=
		    (partition_type.empty() ? "" : ", ") + SQLIdentifier(field.second.first) + " " + field.second.second;
	}
	return "STRUCT(" + partition_type + ")";
}

//! The `partition` struct of a file of a spec, as SQL
std::string PartitionStructLiteral(const PartitionStructFields &partition_fields, const IcebergPartitionSpec &spec,
                                   const IcebergDataFile &file) {
	std::string values;
	for (auto &field : partition_fields) {
		std::string value = "NULL";
		for (auto &spec_field : spec.fields) {
			if (spec_field.field_id != field.first) {
				continue;
			}
			for (auto &partition : file.partition) {
				if (partition.first == spec_field.name && partition.second) {
					value = SQLString(*partition.second);
				}
			}
		}
		values += (values.empty() ? "" : ", ") + SQLString(field.second.first) + ": CAST(" + value + " AS " +
		          field.second.second + ")";
	}
	return "{" + values + "}";
}

void FilesBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto scan = table.GetSnapshot(options);
	auto &metadata = table.metadata;
	auto &schema = metadata.GetSchema(scan.schema_id);
	auto partition_fields = GetPartitionStructFields(metadata, schema);
	std::vector<std::pair<std::string, const IcebergColumn *>> metrics_fields;
	for (auto &column : schema.columns) {
		MetricsFields(column, "", metrics_fields);
	}
	std::string metrics_type;
	for (auto &field : metrics_fields) {
		metrics_type += (metrics_type.empty() ? "" : ", ") + SQLIdentifier(field.first) +
		                " STRUCT(column_size BIGINT, value_count BIGINT, null_value_count BIGINT, nan_value_count "
		                "BIGINT, lower_bound " +
		                DuckDBTypeSQLWithoutCrs(*field.second) + ", upper_bound " +
		                DuckDBTypeSQLWithoutCrs(*field.second) + ")";
	}
	std::vector<std::pair<std::string, std::string>> columns {
	    {"content", "INTEGER"}, {"file_path", "VARCHAR"}, {"file_format", "VARCHAR"}, {"spec_id", "INTEGER"}};
	if (!partition_fields.empty()) {
		columns.emplace_back("partition", PartitionStructType(partition_fields));
	}
	std::vector<std::pair<std::string, std::string>> rest {{"record_count", "BIGINT"},
	                                                       {"file_size_in_bytes", "BIGINT"},
	                                                       {"column_sizes", "MAP(INTEGER, BIGINT)"},
	                                                       {"value_counts", "MAP(INTEGER, BIGINT)"},
	                                                       {"null_value_counts", "MAP(INTEGER, BIGINT)"},
	                                                       {"nan_value_counts", "MAP(INTEGER, BIGINT)"},
	                                                       {"lower_bounds", "MAP(INTEGER, BLOB)"},
	                                                       {"upper_bounds", "MAP(INTEGER, BLOB)"},
	                                                       {"key_metadata", "BLOB"},
	                                                       {"split_offsets", "BIGINT[]"},
	                                                       {"equality_ids", "INTEGER[]"},
	                                                       {"sort_order_id", "INTEGER"},
	                                                       {"first_row_id", "BIGINT"},
	                                                       {"referenced_data_file", "VARCHAR"},
	                                                       {"content_offset", "BIGINT"},
	                                                       {"content_size_in_bytes", "BIGINT"}};
	columns.insert(columns.end(), rest.begin(), rest.end());
	// an empty struct has no type name to cast to
	columns.emplace_back("readable_metrics",
	                     metrics_fields.empty() ? "STRUCT(\"_\" INTEGER)" : "STRUCT(" + metrics_type + ")");
	std::vector<std::vector<std::string>> rows;
	if (scan.snapshot) {
		for (auto &manifest : ReadSnapshotManifests(context, table, *scan.snapshot, options)) {
			auto &spec = ManifestSpec(metadata, manifest.manifest);
			for (auto &entry : manifest.entries) {
				if (entry.status == EntryStatus::DELETED) {
					continue;
				}
				auto &file = entry.data_file;
				std::vector<std::string> row {std::to_string(static_cast<int>(file.content)), SQLString(file.file_path),
				                              SQLString(file.file_format),
				                              std::to_string(manifest.manifest.partition_spec_id)};
				if (!partition_fields.empty()) {
					row.push_back(PartitionStructLiteral(partition_fields, spec, file));
				}
				row.push_back(Literal(file.record_count));
				row.push_back(Literal(file.file_size_in_bytes));
				// as the original, a metric without entries is NULL
				auto metric_map = [](const auto &metrics, const char *type) {
					return metrics.empty() ? std::string("NULL") : FieldIdMapLiteral(metrics, type);
				};
				row.push_back(metric_map(file.column_sizes, "MAP(INTEGER, BIGINT)"));
				row.push_back(metric_map(file.value_counts, "MAP(INTEGER, BIGINT)"));
				row.push_back(metric_map(file.null_value_counts, "MAP(INTEGER, BIGINT)"));
				row.push_back(metric_map(file.nan_value_counts, "MAP(INTEGER, BIGINT)"));
				row.push_back(metric_map(file.lower_bounds, "MAP(INTEGER, BLOB)"));
				row.push_back(metric_map(file.upper_bounds, "MAP(INTEGER, BLOB)"));
				row.push_back("NULL");
				std::string split_offsets;
				for (auto offset : file.split_offsets) {
					split_offsets += (split_offsets.empty() ? "" : ", ") + std::to_string(offset);
				}
				row.push_back(file.split_offsets.empty() ? "NULL" : "[" + split_offsets + "]::BIGINT[]");
				std::string equality;
				for (auto id : file.equality_ids) {
					equality += (equality.empty() ? "" : ", ") + std::to_string(id);
				}
				row.push_back(file.equality_ids.empty() ? "NULL" : "[" + equality + "]");
				row.push_back(file.sort_order_id ? std::to_string(*file.sort_order_id) : std::string("NULL"));
				row.push_back(Literal(file.first_row_id));
				row.push_back(file.referenced_data_file ? SQLString(*file.referenced_data_file) : "NULL");
				row.push_back(Literal(file.content_offset));
				row.push_back(Literal(file.content_size_in_bytes));
				std::string metrics;
				for (auto &field : metrics_fields) {
					auto id = field.second->id;
					auto metric = [&](const std::map<int32_t, int64_t> &values) {
						auto found = values.find(id);
						return found == values.end() ? std::string("NULL") : std::to_string(found->second);
					};
					auto bound = [&](const std::map<int32_t, std::string> &values) {
						auto found = values.find(id);
						if (found == values.end()) {
							return std::string("NULL");
						}
						auto text = DecodeIcebergBound(factory, *field.second, found->second);
						return text ? "TRY_CAST(" + SQLString(*text) + " AS " + DuckDBTypeSQLWithoutCrs(*field.second) +
						                  ")"
						            : std::string("NULL");
					};
					metrics += (metrics.empty() ? "" : ", ") + SQLString(field.first) +
					           ": {'column_size': " + metric(file.column_sizes) +
					           ", 'value_count': " + metric(file.value_counts) +
					           ", 'null_value_count': " + metric(file.null_value_counts) +
					           ", 'nan_value_count': " + metric(file.nan_value_counts) +
					           ", 'lower_bound': " + bound(file.lower_bounds) +
					           ", 'upper_bound': " + bound(file.upper_bounds) + "}";
				}
				row.push_back(metrics_fields.empty() ? "NULL" : "{" + metrics + "}");
				rows.push_back(std::move(row));
			}
		}
	}
	auto query = ValuesQuery(columns, rows);
	if (metrics_fields.empty()) {
		// replace the placeholder by an empty struct
		std::string select;
		for (auto &column : columns) {
			if (column.first != "readable_metrics") {
				select += (select.empty() ? "" : ", ") + SQLIdentifier(column.first);
			}
		}
		query = "SELECT " + select + ", {} AS readable_metrics FROM (" + query + ")";
	}
	input.ReplaceWithQuery(query);
}

//! The top-level fields of every schema, by schema id and field order; the type is the DuckDB type the field is read
//! as, which keeps nested types whole, as DESCRIBE shows it
void SchemasBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto &metadata = table.metadata;
	std::vector<std::vector<std::string>> rows;
	for (auto &schema : metadata.schemas) {
		auto current = schema.first == metadata.current_schema_id ? "true" : "false";
		for (auto &column : schema.second.columns) {
			rows.push_back({Literal(schema.first), SQLString(column.name), Literal(column.id),
			                SQLString(DuckDBType(factory, column).ToText()), column.required ? "true" : "false",
			                column.doc ? SQLString(*column.doc) : std::string("NULL"), current});
		}
	}
	input.ReplaceWithQuery(ValuesQuery({{"schema_id", "INTEGER"},
	                                    {"name", "VARCHAR"},
	                                    {"field_id", "INTEGER"},
	                                    {"type", "VARCHAR"},
	                                    {"required", "BOOLEAN"},
	                                    {"doc", "VARCHAR"},
	                                    {"is_current", "BOOLEAN"}},
	                                   rows));
}

//! The totals of the live files of each partition, as Iceberg's PartitionsTable has them
void PartitionsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveTableMetadata(context, PathArgument(input), options);
	auto scan = table.GetSnapshot(options);
	auto &metadata = table.metadata;
	auto partition_fields = GetPartitionStructFields(metadata, metadata.GetSchema(scan.schema_id));
	struct PartitionRow {
		std::string partition;
		int32_t spec_id = 0;
		int64_t record_count = 0;
		int64_t file_count = 0;
		int64_t total_data_file_size_in_bytes = 0;
		int64_t position_delete_record_count = 0;
		int64_t position_delete_file_count = 0;
		int64_t equality_delete_record_count = 0;
		int64_t equality_delete_file_count = 0;
		const IcebergSnapshot *last_updated_snapshot = nullptr;
	};
	std::vector<PartitionRow> partitions;
	// files of specs with other fields are other partitions, even with the same values
	std::map<std::pair<idx_t, std::string>, idx_t> partition_index;
	if (scan.snapshot) {
		for (auto &manifest : ReadSnapshotManifests(context, table, *scan.snapshot, options)) {
			auto &spec = ManifestSpec(metadata, manifest.manifest);
			idx_t field_count = 0;
			for (auto &field : spec.fields) {
				field_count += partition_fields.count(field.field_id);
			}
			for (auto &entry : manifest.entries) {
				if (entry.status == EntryStatus::DELETED) {
					continue;
				}
				auto &file = entry.data_file;
				auto partition =
				    partition_fields.empty() ? std::string() : PartitionStructLiteral(partition_fields, spec, file);
				auto key = std::make_pair(field_count, partition);
				auto found = partition_index.find(key);
				if (found == partition_index.end()) {
					found = partition_index.emplace(std::move(key), partitions.size()).first;
					partitions.emplace_back();
					partitions.back().partition = std::move(partition);
				}
				auto &row = partitions[found->second];
				// the spec and snapshot of the newest file; an expired snapshot is not found
				auto snapshot = metadata.FindSnapshot(entry.snapshot_id);
				if (snapshot &&
				    (!row.last_updated_snapshot || snapshot->timestamp_ms > row.last_updated_snapshot->timestamp_ms)) {
					row.spec_id = manifest.manifest.partition_spec_id;
					row.last_updated_snapshot = snapshot;
				}
				switch (file.content) {
				case FileContent::DATA:
					row.record_count += file.record_count;
					row.file_count++;
					row.total_data_file_size_in_bytes += file.file_size_in_bytes;
					break;
				case FileContent::POSITION_DELETES:
					row.position_delete_record_count += file.record_count;
					row.position_delete_file_count++;
					break;
				case FileContent::EQUALITY_DELETES:
					row.equality_delete_record_count += file.record_count;
					row.equality_delete_file_count++;
					break;
				}
			}
		}
	}
	// an unpartitioned table has no `partition` and `spec_id`, as in Iceberg
	std::vector<std::pair<std::string, std::string>> columns;
	if (!partition_fields.empty()) {
		columns.emplace_back("partition", PartitionStructType(partition_fields));
		columns.emplace_back("spec_id", "INTEGER");
	}
	std::vector<std::pair<std::string, std::string>> rest {{"record_count", "BIGINT"},
	                                                       {"file_count", "INTEGER"},
	                                                       {"total_data_file_size_in_bytes", "BIGINT"},
	                                                       {"position_delete_record_count", "BIGINT"},
	                                                       {"position_delete_file_count", "INTEGER"},
	                                                       {"equality_delete_record_count", "BIGINT"},
	                                                       {"equality_delete_file_count", "INTEGER"},
	                                                       {"last_updated_at", "TIMESTAMP_MS"},
	                                                       {"last_updated_snapshot_id", "BIGINT"}};
	columns.insert(columns.end(), rest.begin(), rest.end());
	std::vector<std::vector<std::string>> rows;
	for (auto &partition : partitions) {
		std::vector<std::string> row;
		if (!partition_fields.empty()) {
			row.push_back(partition.partition);
			row.push_back(Literal(partition.spec_id));
		}
		auto snapshot = partition.last_updated_snapshot;
		for (auto value : {partition.record_count, partition.file_count, partition.total_data_file_size_in_bytes,
		                   partition.position_delete_record_count, partition.position_delete_file_count,
		                   partition.equality_delete_record_count, partition.equality_delete_file_count}) {
			row.push_back(Literal(value));
		}
		row.push_back(snapshot ? "epoch_ms(" + Literal(snapshot->timestamp_ms) + ")" : std::string("NULL"));
		row.push_back(snapshot ? Literal(snapshot->snapshot_id) : std::string("NULL"));
		rows.push_back(std::move(row));
	}
	input.ReplaceWithQuery(ValuesQuery(columns, rows));
}

//===--------------------------------------------------------------------===//
// iceberg_table_stats and iceberg_partition_statistics: the statistics files the table metadata registers
// (function/metadata/iceberg_table_stats.cpp, iceberg_partition_statistics.cpp)
//===--------------------------------------------------------------------===//
constexpr const char *THETA_SKETCH_BLOB_TYPE = "apache-datasketches-theta-v1";

struct StatisticsBlob {
	std::string type;
	int64_t snapshot_id = 0;
	int64_t sequence_number = 0;
	std::vector<int32_t> fields;
	std::map<std::string, std::string> properties;
	//! For a footer entry: whether it has properties at all
	bool has_properties = false;
};

struct StatisticsFile {
	int64_t snapshot_id = 0;
	std::string path;
	int64_t file_size_in_bytes = 0;
	int64_t file_footer_size_in_bytes = 0;
	std::vector<StatisticsBlob> blobs;
};

struct JsonDoc {
	JsonDoc(const char *data, size_t size) : doc(yyjson_read(data, size, 0)) {
	}
	~JsonDoc() {
		if (doc) {
			yyjson_doc_free(doc);
		}
	}
	JsonDoc(const JsonDoc &) = delete;
	JsonDoc &operator=(const JsonDoc &) = delete;
	yyjson_val *Root() const {
		return doc ? yyjson_doc_get_root(doc) : nullptr;
	}
	yyjson_doc *doc;
};

int64_t JsonInteger(yyjson_val *object, const char *key) {
	auto value = yyjson_obj_get(object, key);
	return yyjson_is_int(value) ? yyjson_get_sint(value) : 0;
}

std::string JsonText(yyjson_val *object, const char *key) {
	auto value = yyjson_obj_get(object, key);
	return yyjson_is_str(value) ? std::string(yyjson_get_str(value), yyjson_get_len(value)) : std::string();
}

std::map<std::string, std::string> JsonStringMap(yyjson_val *object) {
	std::map<std::string, std::string> result;
	size_t index, max;
	yyjson_val *key, *value;
	yyjson_obj_foreach(object, index, max, key, value) {
		if (yyjson_is_str(value)) {
			result[yyjson_get_str(key)] = std::string(yyjson_get_str(value), yyjson_get_len(value));
		}
	}
	return result;
}

std::vector<int32_t> JsonFieldIds(yyjson_val *array) {
	std::vector<int32_t> result;
	size_t index, max;
	yyjson_val *value;
	yyjson_arr_foreach(array, index, max, value) {
		result.push_back(static_cast<int32_t>(yyjson_get_sint(value)));
	}
	return result;
}

//! The `statistics` or `partition-statistics` entries of a table's metadata
std::vector<StatisticsFile> RegisteredStatisticsFiles(const std::string &metadata_json, const char *key) {
	std::vector<StatisticsFile> result;
	JsonDoc doc(metadata_json.data(), metadata_json.size());
	size_t index, max;
	yyjson_val *entry;
	yyjson_arr_foreach(yyjson_obj_get(doc.Root(), key), index, max, entry) {
		StatisticsFile file;
		file.snapshot_id = JsonInteger(entry, "snapshot-id");
		file.path = JsonText(entry, "statistics-path");
		file.file_size_in_bytes = JsonInteger(entry, "file-size-in-bytes");
		file.file_footer_size_in_bytes = JsonInteger(entry, "file-footer-size-in-bytes");
		size_t b_index, b_max;
		yyjson_val *blob_entry;
		yyjson_arr_foreach(yyjson_obj_get(entry, "blob-metadata"), b_index, b_max, blob_entry) {
			StatisticsBlob blob;
			blob.type = JsonText(blob_entry, "type");
			blob.snapshot_id = JsonInteger(blob_entry, "snapshot-id");
			blob.sequence_number = JsonInteger(blob_entry, "sequence-number");
			blob.fields = JsonFieldIds(yyjson_obj_get(blob_entry, "fields"));
			blob.properties = JsonStringMap(yyjson_obj_get(blob_entry, "properties"));
			file.blobs.push_back(std::move(blob));
		}
		result.push_back(std::move(file));
	}
	return result;
}

//! As upstream (iceberg_catalog_lookup.cpp), a metadata file argument resolves statistics paths against the table's
//! location, or with `allow_moved_paths` (or a v4 table without one) against the directory above metadata/
IcebergResolvedTable ResolveStatisticsTable(Context &context, const std::string &path, const IcebergOptions &options) {
	auto table = ResolveTableMetadata(context, path, options);
	if (table.table_location != path || !EndsWith(path, ".json")) {
		return table;
	}
	table.table_location = table.metadata.location;
	if (options.allow_moved_paths || (table.metadata.format_version >= 4 && table.metadata.location.empty())) {
		auto end = path.find_last_not_of("/\\");
		auto slash = end == std::string::npos ? std::string::npos : path.find_last_of("/\\", end);
		if (slash != std::string::npos) {
			auto parent = path.substr(0, slash);
			auto parent_slash = parent.find_last_of("/\\");
			auto name = parent_slash == std::string::npos ? parent : parent.substr(parent_slash + 1);
			if (name == "metadata") {
				table.table_location =
				    parent_slash == std::string::npos ? std::string() : parent.substr(0, parent_slash);
			}
		}
	}
	return table;
}

//! A statistics path relative to the table location, or one `allow_moved_paths` relocates
std::string ResolveStatisticsPath(const IcebergResolvedTable &table, const IcebergOptions &options,
                                  const std::string &path) {
	bool absolute = StartsWith(path, "/") || path.find("://") != std::string::npos ||
	                (path.size() > 2 && std::isalpha(static_cast<unsigned char>(path[0])) && path[1] == ':' &&
	                 (path[2] == '/' || path[2] == '\\'));
	if (!absolute) {
		auto &location = table.table_location;
		return EndsWith(location, "/") || location.empty() ? location + path : location + "/" + path;
	}
	return options.ResolvePath(table.table_location, path);
}

//! Why a Puffin footer blob entry is invalid, or empty
std::string ParsePuffinBlob(yyjson_val *object, StatisticsBlob &blob) {
	auto type = yyjson_obj_get(object, "type");
	if (!yyjson_is_str(type)) {
		return "Puffin blob metadata property 'type' is missing or not a string";
	}
	blob.type = yyjson_get_str(type);
	auto fields = yyjson_obj_get(object, "fields");
	if (!yyjson_is_arr(fields)) {
		return "Puffin blob metadata property 'fields' is missing or not an array";
	}
	size_t index, max;
	yyjson_val *field;
	yyjson_arr_foreach(fields, index, max, field) {
		if (!yyjson_is_int(field)) {
			return "Puffin blob metadata field-id is not an integer";
		}
		blob.fields.push_back(static_cast<int32_t>(yyjson_get_sint(field)));
	}
	int64_t ignored;
	for (auto entry :
	     {std::make_pair("snapshot-id", &blob.snapshot_id), std::make_pair("sequence-number", &blob.sequence_number),
	      std::make_pair("offset", &ignored), std::make_pair("length", &ignored)}) {
		auto value = yyjson_obj_get(object, entry.first);
		if (!value) {
			return std::string("Puffin blob metadata property '") + entry.first + "' is missing";
		}
		if (!yyjson_is_int(value)) {
			return std::string("Puffin blob metadata property '") + entry.first + "' is not an integer";
		}
		*entry.second = yyjson_get_sint(value);
	}
	auto codec = yyjson_obj_get(object, "compression-codec");
	if (codec && !yyjson_is_null(codec) && !yyjson_is_str(codec)) {
		return "Puffin blob metadata property 'compression-codec' is not a string";
	}
	auto properties = yyjson_obj_get(object, "properties");
	if (properties && !yyjson_is_null(properties)) {
		if (!yyjson_is_obj(properties)) {
			return "Puffin blob metadata properties is not an object";
		}
		size_t p_index, p_max;
		yyjson_val *key, *value;
		yyjson_obj_foreach(properties, p_index, p_max, key, value) {
			if (!yyjson_is_str(value)) {
				return "Puffin blob metadata property value is not a string";
			}
			blob.properties.emplace(yyjson_get_str(key), std::string(yyjson_get_str(value), yyjson_get_len(value)));
		}
		blob.has_properties = true;
	}
	return std::string();
}

uint32_t LoadLittleEndian32(const char *data) {
	uint32_t result = 0;
	for (idx_t i = 0; i < 4; i++) {
		result |= static_cast<uint32_t>(static_cast<uint8_t>(data[i])) << (8 * i);
	}
	return result;
}

//! The blob entries of a Puffin file's footer, or why the footer does not match the registration
std::string ReadPuffinFooter(Context &context, const std::string &path, int64_t expected_file_size,
                             int64_t expected_footer_size, std::vector<StatisticsBlob> &blobs) {
	static constexpr const char MAGIC[] = "PFA1";
	static constexpr idx_t TRAILER_SIZE = 12;
	static constexpr idx_t FIXED_SIZE = 4 + TRAILER_SIZE;
	auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::READ});
	auto file_size = static_cast<int64_t>(handle.Size());
	if (file_size != expected_file_size) {
		return "Puffin file '" + path + "' size mismatch: expected " + std::to_string(expected_file_size) +
		       " bytes, found " + std::to_string(file_size) + " bytes";
	}
	if (file_size < static_cast<int64_t>(4 + FIXED_SIZE)) {
		return "Puffin file '" + path + "' is too small to be valid";
	}
	char trailer[TRAILER_SIZE];
	if (handle.ReadAt(trailer, TRAILER_SIZE, static_cast<idx_t>(file_size) - TRAILER_SIZE) != TRAILER_SIZE) {
		return "Puffin file '" + path + "' is too small to be valid";
	}
	if (std::memcmp(trailer + 8, MAGIC, 4) != 0) {
		return "Puffin file '" + path + "' has invalid trailing magic";
	}
	if (LoadLittleEndian32(trailer + 4) & 0x1) {
		return "Puffin file '" + path + "' uses a compressed footer payload, which is not supported";
	}
	auto payload_size = static_cast<int32_t>(LoadLittleEndian32(trailer));
	if (payload_size < 0) {
		return "Puffin file '" + path + "' has a negative footer payload size";
	}
	auto footer_size = static_cast<idx_t>(payload_size) + FIXED_SIZE;
	if (footer_size != static_cast<idx_t>(expected_footer_size)) {
		return "Puffin file '" + path + "' footer size mismatch: expected " + std::to_string(expected_footer_size) +
		       " bytes, found " + std::to_string(footer_size) + " bytes";
	}
	if (footer_size > static_cast<idx_t>(file_size)) {
		return "Puffin file '" + path + "' footer extends past the end of the file";
	}
	auto payload_start = file_size - static_cast<int64_t>(TRAILER_SIZE) - payload_size;
	if (payload_start < 4) {
		return "Puffin file '" + path + "' has an invalid footer payload offset";
	}
	std::string footer(4 + static_cast<idx_t>(payload_size), '\0');
	handle.ReadAt(&footer[0], footer.size(), static_cast<idx_t>(payload_start - 4));
	if (std::memcmp(footer.data(), MAGIC, 4) != 0) {
		return "Puffin file '" + path + "' has invalid footer leading magic";
	}
	yyjson_read_err error;
	auto doc = yyjson_read_opts(&footer[4], static_cast<size_t>(payload_size), 0, nullptr, &error);
	if (!doc) {
		return "Puffin file '" + path + "' has invalid footer JSON at byte " + std::to_string(error.pos) + ": " +
		       error.msg;
	}
	std::string message;
	auto root = yyjson_doc_get_root(doc);
	auto entries = yyjson_obj_get(root, "blobs");
	if (!yyjson_is_arr(entries)) {
		message = "Puffin file metadata property 'blobs' is missing or not an array";
	} else {
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(entries, index, max, entry) {
			StatisticsBlob blob;
			message = ParsePuffinBlob(entry, blob);
			if (!message.empty()) {
				break;
			}
			blobs.push_back(std::move(blob));
		}
	}
	yyjson_doc_free(doc);
	return message.empty() ? message : "Puffin file '" + path + "' has invalid metadata: " + message;
}

bool BlobMatches(const StatisticsBlob &registered, const StatisticsBlob &in_file) {
	if (registered.type != in_file.type || registered.snapshot_id != in_file.snapshot_id ||
	    registered.sequence_number != in_file.sequence_number || registered.fields != in_file.fields) {
		return false;
	}
	// Iceberg permits the registration to contain a subset of the Puffin blob's properties
	for (auto &property : registered.properties) {
		auto entry = in_file.properties.find(property.first);
		if (!in_file.has_properties || entry == in_file.properties.end() || entry->second != property.second) {
			return false;
		}
	}
	return true;
}

//! Assigns a distinct footer entry to each registration, reassigning earlier ones along a chain when needed
bool MatchBlob(idx_t index, const std::vector<StatisticsBlob> &registered, const std::vector<StatisticsBlob> &footer,
               std::vector<std::optional<idx_t>> &owners) {
	if (index < footer.size() && !owners[index] && BlobMatches(registered[index], footer[index])) {
		owners[index] = index;
		return true;
	}
	const auto root = footer.size();
	std::vector<idx_t> pending {root};
	std::vector<std::optional<idx_t>> parent(footer.size());
	for (idx_t next = 0; next < pending.size(); next++) {
		auto from = pending[next];
		auto &blob = registered[from == root ? index : *owners[from]];
		for (idx_t i = 0; i < footer.size(); i++) {
			if (parent[i] || !BlobMatches(blob, footer[i])) {
				continue;
			}
			parent[i] = from;
			if (owners[i]) {
				pending.push_back(i);
				continue;
			}
			auto slot = i;
			while (from != root) {
				owners[slot] = owners[from];
				slot = from;
				from = *parent[slot];
			}
			owners[slot] = index;
			return true;
		}
	}
	return false;
}

//! The registered blobs of a statistics file, with the properties of the footer entries they match
std::vector<StatisticsBlob> ReadStatisticsBlobs(Context &context, const StatisticsFile &file, const std::string &path) {
	std::vector<StatisticsBlob> in_file;
	auto error = ReadPuffinFooter(context, path, file.file_size_in_bytes, file.file_footer_size_in_bytes, in_file);
	if (!error.empty()) {
		throw InvalidConfigurationException("Statistics file of snapshot " + std::to_string(file.snapshot_id) + ": " +
		                                    error);
	}
	std::vector<std::optional<idx_t>> owners(in_file.size());
	for (idx_t i = 0; i < file.blobs.size(); i++) {
		if (!MatchBlob(i, file.blobs, in_file, owners)) {
			auto &blob = file.blobs[i];
			throw InvalidConfigurationException("Statistics file '" + path +
			                                    "' has no distinct footer entry matching registered blob '" +
			                                    blob.type + "' for snapshot " + std::to_string(blob.snapshot_id) +
			                                    ", sequence number " + std::to_string(blob.sequence_number));
		}
	}
	auto result = file.blobs;
	for (idx_t i = 0; i < owners.size(); i++) {
		if (owners[i] && in_file[i].has_properties) {
			result[*owners[i]].properties = std::move(in_file[i].properties);
		}
	}
	return result;
}

std::optional<int64_t> DistinctCount(const StatisticsBlob &blob) {
	if (blob.type != THETA_SKETCH_BLOB_TYPE || blob.fields.size() != 1) {
		return std::nullopt;
	}
	auto property = blob.properties.find("ndv");
	if (property == blob.properties.end() || property->second.empty()) {
		return std::nullopt;
	}
	errno = 0;
	char *end = nullptr;
	auto value = std::strtoll(property->second.c_str(), &end, 10);
	if (errno != 0 || *end != '\0' || value < 0 || std::isspace(static_cast<unsigned char>(property->second[0]))) {
		return std::nullopt;
	}
	return static_cast<int64_t>(value);
}

void CollectFullNames(const IcebergColumn &column, const std::string &parent, std::map<int32_t, std::string> &result) {
	auto name = parent.empty() ? column.name : parent + "." + column.name;
	result.emplace(column.id, name);
	for (auto &child : column.children) {
		CollectFullNames(child, name, result);
	}
}

//! The snapshot a lookup option selects, if one; `found` is false when it selects none
std::optional<int64_t> SelectedStatisticsSnapshot(const IcebergResolvedTable &table, const IcebergOptions &options,
                                                  bool &found) {
	found = true;
	if (options.snapshot_source == SnapshotSource::LATEST) {
		return std::nullopt;
	}
	auto scan = table.GetSnapshot(options);
	if (!scan.snapshot) {
		found = false;
		return std::nullopt;
	}
	return scan.snapshot->snapshot_id;
}

void TableStatsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveStatisticsTable(context, PathArgument(input), options);
	auto &metadata = table.metadata;
	bool found;
	auto snapshot_id = SelectedStatisticsSnapshot(table, options, found);
	std::map<int32_t, std::string> full_names;
	for (auto &column : metadata.GetSchema(metadata.current_schema_id).columns) {
		CollectFullNames(column, std::string(), full_names);
	}
	std::vector<std::vector<std::string>> rows;
	for (auto &file :
	     found ? RegisteredStatisticsFiles(metadata.metadata_json, "statistics") : std::vector<StatisticsFile>()) {
		if (snapshot_id && file.snapshot_id != *snapshot_id) {
			continue;
		}
		auto path = ResolveStatisticsPath(table, options, file.path);
		for (auto &blob : ReadStatisticsBlobs(context, file, path)) {
			std::string field_ids;
			std::string field_names;
			bool names_known = true;
			for (auto field_id : blob.fields) {
				field_ids += (field_ids.empty() ? "" : ", ") + std::to_string(field_id);
				auto name = full_names.find(field_id);
				if (name == full_names.end()) {
					names_known = false;
				} else {
					field_names += (field_names.empty() ? "" : ", ") + SQLString(name->second);
				}
			}
			std::string properties;
			for (auto &property : blob.properties) {
				properties +=
				    (properties.empty() ? "" : ", ") + SQLString(property.first) + ": " + SQLString(property.second);
			}
			auto ndv = DistinctCount(blob);
			rows.push_back({Literal(file.snapshot_id), SQLString(path), Literal(file.file_size_in_bytes),
			                Literal(file.file_footer_size_in_bytes), SQLString(blob.type), Literal(blob.snapshot_id),
			                Literal(blob.sequence_number), "[" + field_ids + "]::INTEGER[]",
			                names_known ? "[" + field_names + "]::VARCHAR[]" : std::string("NULL"), Literal(ndv),
			                "MAP {" + properties + "}::MAP(VARCHAR, VARCHAR)"});
		}
	}
	input.ReplaceWithQuery(ValuesQuery({{"statistics_snapshot_id", "BIGINT"},
	                                    {"statistics_path", "VARCHAR"},
	                                    {"file_size_in_bytes", "BIGINT"},
	                                    {"file_footer_size_in_bytes", "BIGINT"},
	                                    {"blob_type", "VARCHAR"},
	                                    {"blob_snapshot_id", "BIGINT"},
	                                    {"blob_sequence_number", "BIGINT"},
	                                    {"field_ids", "INTEGER[]"},
	                                    {"field_names", "VARCHAR[]"},
	                                    {"ndv", "BIGINT"},
	                                    {"properties", "MAP(VARCHAR, VARCHAR)"}},
	                                   rows));
}

//! A column of a Parquet file's schema, with its nested columns
struct ParquetSchemaColumn {
	std::string name;
	std::optional<int64_t> field_id;
	std::string physical_type;
	std::string converted_type;
	std::string logical_type;
	std::vector<ParquetSchemaColumn> children;
};

std::vector<ParquetSchemaColumn> ReadParquetColumns(Context &context, const std::string &path) {
	auto rows = QueryInTransaction(context, "SELECT name, field_id, num_children, type, converted_type, logical_type "
	                                        "FROM parquet_schema(" +
	                                            SQLString(path) + ")");
	idx_t next = 0;
	std::function<ParquetSchemaColumn()> read = [&]() {
		ParquetSchemaColumn column;
		auto &row = rows[next++];
		column.name = row[0].ToText();
		if (!row[1].IsNull()) {
			column.field_id = GetInt(row[1]);
		}
		auto children = GetInt(row[2], 0);
		column.physical_type = row[3].IsNull() ? std::string() : row[3].ToText();
		column.converted_type = row[4].IsNull() ? std::string() : row[4].ToText();
		column.logical_type = row[5].IsNull() ? std::string() : row[5].ToText();
		for (int64_t i = 0; i < children && next < rows.size(); i++) {
			column.children.push_back(read());
		}
		return column;
	};
	if (rows.empty()) {
		return {};
	}
	return read().children;
}

//! Parquet field IDs survive renames; a column without one, from an older writer, is found by its name
const ParquetSchemaColumn *FindParquetColumn(const std::vector<ParquetSchemaColumn> &columns, int64_t id,
                                             const std::string &name) {
	const ParquetSchemaColumn *by_name = nullptr;
	for (auto &column : columns) {
		if (column.field_id) {
			if (*column.field_id == id) {
				return &column;
			}
		} else if (Lower(column.name) == Lower(name)) {
			by_name = &column;
		}
	}
	return by_name;
}

void PartitionStatisticsBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto options = IcebergOptions::FromArguments(input);
	auto table = ResolveStatisticsTable(context, PathArgument(input), options);
	auto &metadata = table.metadata;
	bool found;
	auto snapshot_id = SelectedStatisticsSnapshot(table, options, found);
	std::vector<StatisticsFile> files;
	for (auto &file : found ? RegisteredStatisticsFiles(metadata.metadata_json, "partition-statistics")
	                        : std::vector<StatisticsFile>()) {
		if (snapshot_id && file.snapshot_id != *snapshot_id) {
			continue;
		}
		file.path = ResolveStatisticsPath(table, options, file.path);
		if (!EndsWith(Lower(file.path), ".parquet")) {
			throw NotImplementedException("Partition statistics file '" + file.path + "' is not a Parquet file");
		}
		// the file must be the one the table metadata registered
		auto handle = context.GetFileSystem().OpenFile(file.path, {FileFlags::READ});
		auto actual_size = static_cast<int64_t>(handle.Size());
		if (actual_size != file.file_size_in_bytes) {
			throw InvalidConfigurationException(
			    "Partition statistics file '" + file.path + "' has " + std::to_string(actual_size) +
			    " bytes, but the table metadata registers " + std::to_string(file.file_size_in_bytes) + " bytes");
		}
		files.push_back(std::move(file));
	}
	auto partition_fields = GetPartitionStructFields(metadata, metadata.GetSchema(metadata.current_schema_id));
	//! The field IDs and names Iceberg's partition statistics file schema defines
	static constexpr std::pair<int32_t, const char *> FILE_COLUMNS[] = {{2, "spec_id"},
	                                                                    {3, "data_record_count"},
	                                                                    {4, "data_file_count"},
	                                                                    {5, "total_data_file_size_in_bytes"},
	                                                                    {6, "position_delete_record_count"},
	                                                                    {7, "position_delete_file_count"},
	                                                                    {8, "equality_delete_record_count"},
	                                                                    {9, "equality_delete_file_count"},
	                                                                    {10, "total_record_count"},
	                                                                    {11, "last_updated_at"},
	                                                                    {12, "last_updated_snapshot_id"},
	                                                                    {13, "dv_count"}};
	static constexpr const char *FILE_COLUMN_TYPES[] = {"INTEGER", "BIGINT",       "INTEGER", "BIGINT",
	                                                    "BIGINT",  "INTEGER",      "BIGINT",  "INTEGER",
	                                                    "BIGINT",  "TIMESTAMP_MS", "BIGINT",  "INTEGER"};
	std::vector<std::pair<std::string, std::string>> columns {
	    {"statistics_snapshot_id", "BIGINT"}, {"statistics_path", "VARCHAR"}, {"file_size_in_bytes", "BIGINT"}};
	if (!partition_fields.empty()) {
		columns.emplace_back("partition", PartitionStructType(partition_fields));
	}
	for (idx_t i = 0; i < 12; i++) {
		columns.emplace_back(FILE_COLUMNS[i].second, FILE_COLUMN_TYPES[i]);
	}
	if (files.empty()) {
		input.ReplaceWithQuery(ValuesQuery(columns, {}));
		return;
	}
	std::string query;
	for (auto &file : files) {
		auto parquet_columns = ReadParquetColumns(context, file.path);
		std::string select = Literal(file.snapshot_id) + "::BIGINT AS statistics_snapshot_id, " + SQLString(file.path) +
		                     " AS statistics_path, " + Literal(file.file_size_in_bytes) +
		                     "::BIGINT AS file_size_in_bytes";
		if (!partition_fields.empty()) {
			auto partition = FindParquetColumn(parquet_columns, 1, "partition");
			std::string values;
			for (auto &field : partition_fields) {
				std::string value = "NULL";
				if (partition && !partition->children.empty()) {
					if (auto child = FindParquetColumn(partition->children, field.first, field.second.first)) {
						value =
						    "struct_extract(t." + SQLIdentifier(partition->name) + ", " + SQLString(child->name) + ")";
					}
				}
				values += (values.empty() ? "" : ", ") + SQLString(field.second.first) + ": CAST(" + value + " AS " +
				          field.second.second + ")";
			}
			select += ", {" + values + "} AS partition";
		}
		for (idx_t i = 0; i < 12; i++) {
			auto type = std::string(FILE_COLUMN_TYPES[i]);
			std::string value = "NULL";
			if (auto column = FindParquetColumn(parquet_columns, FILE_COLUMNS[i].first, FILE_COLUMNS[i].second)) {
				value = "t." + SQLIdentifier(column->name);
				// the spec stores last_updated_at as milliseconds since the epoch
				bool integral = (column->physical_type == "INT32" || column->physical_type == "INT64") &&
				                column->converted_type.find("TIMESTAMP") == std::string::npos &&
				                column->logical_type.find("Timestamp") == std::string::npos &&
				                column->logical_type.find("TIMESTAMP") == std::string::npos;
				if (type == "TIMESTAMP_MS" && integral) {
					value = "epoch_ms(" + value + "::BIGINT)";
				}
			}
			select += ", CAST(" + value + " AS " + type + ") AS " + SQLIdentifier(FILE_COLUMNS[i].second);
		}
		query += (query.empty() ? "" : " UNION ALL ") + std::string("SELECT ") + select + " FROM read_parquet(" +
		         SQLString(file.path) + ", hive_partitioning = false, union_by_name = false) t";
	}
	input.ReplaceWithQuery(query);
}

void RegisterBindReplace(Extension &extension, Factory &factory, const std::string &name,
                         TableFunction::BindReplaceCallback callback, bool with_snapshot,
                         bool with_expected_uuid = false) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		AddIcebergOptions(signature, factory, with_snapshot);
		if (with_expected_uuid) {
			signature.AddTypedKwarg("options", "expected_table_uuid", factory.ParseType("VARCHAR"));
		}
	});
	function.SetBindReplaceCallback(callback);
	function.SetBindCallback(UnreachableBind);
	function.SetExecCallback(UnreachableExec);
	extension.Register(function);
}

} // namespace

std::optional<std::string> DecodeIcebergBound(Factory &factory, const IcebergColumn &column, const std::string &bytes) {
	return DecodeBound(factory, column, bytes);
}

std::optional<std::string> DecodeIcebergPruningBound(Factory &factory, const IcebergColumn &column,
                                                     const std::string &bytes, bool upper) {
	auto &type = column.type;
	auto size = bytes.size();
	if (type == "string") {
		auto prefix = ValidUTF8Prefix(bytes);
		if (prefix.size() == size) {
			return prefix;
		}
		// a writer cut the bound inside a character: the prefix bounds the values from below only
		if (!upper) {
			return prefix.empty() ? std::nullopt : std::optional<std::string>(prefix);
		}
		while (!prefix.empty()) {
			idx_t last = prefix.size() - 1;
			while (last > 0 && (static_cast<uint8_t>(prefix[last]) & 0xC0) == 0x80) {
				last--;
			}
			auto lead = static_cast<uint8_t>(prefix[last]);
			auto length = prefix.size() - last;
			uint32_t code_point = length == 1 ? lead : lead & (0xFF >> (length + 1));
			for (idx_t k = last + 1; k < prefix.size(); k++) {
				code_point = (code_point << 6) | (static_cast<uint8_t>(prefix[k]) & 0x3F);
			}
			code_point++;
			if (code_point >= 0xD800 && code_point <= 0xDFFF) {
				code_point = 0xE000;
			}
			if (code_point <= 0x10FFFF) {
				std::string encoded;
				if (code_point < 0x80) {
					encoded += static_cast<char>(code_point);
				} else if (code_point < 0x800) {
					encoded += static_cast<char>(0xC0 | (code_point >> 6));
					encoded += static_cast<char>(0x80 | (code_point & 0x3F));
				} else if (code_point < 0x10000) {
					encoded += static_cast<char>(0xE0 | (code_point >> 12));
					encoded += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
					encoded += static_cast<char>(0x80 | (code_point & 0x3F));
				} else {
					encoded += static_cast<char>(0xF0 | (code_point >> 18));
					encoded += static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
					encoded += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
					encoded += static_cast<char>(0x80 | (code_point & 0x3F));
				}
				return prefix.substr(0, last) + encoded;
			}
			// U+10FFFF has no successor: carry to the code point before it
			prefix.resize(last);
		}
		return std::nullopt;
	}
	bool valid;
	if (type == "boolean") {
		valid = size == 1;
	} else if (type == "int" || type == "date" || type == "float") {
		valid = size == 4;
	} else if (type == "long" || type == "double" || StartsWith(type, "timestamp")) {
		// a field promoted from int, float or date keeps the 4 bytes of its old bounds
		valid = size == 8 || size == 4;
	} else if (type == "time") {
		valid = size == 8;
	} else if (type == "uuid") {
		valid = size == 16;
	} else if (StartsWith(type, "decimal")) {
		// at most the bytes the precision needs: the digits n bytes of two's complement hold, n = 1 to 16
		static constexpr int64_t DIGITS[] = {2, 4, 6, 9, 11, 14, 16, 18, 21, 24, 26, 28, 31, 33, 35, 38};
		auto open = type.find('(');
		int64_t precision = open == std::string::npos ? 38 : std::atoll(type.c_str() + open + 1);
		idx_t max_size = 16;
		for (idx_t n = 0; n < 16; n++) {
			if (DIGITS[n] >= precision) {
				max_size = n + 1;
				break;
			}
		}
		valid = size >= 1 && size <= max_size;
	} else if (type == "binary" || StartsWith(type, "fixed")) {
		// bytes compare unsigned and lexicographically, so a truncated bound bounds as it is
		valid = true;
	} else {
		valid = false;
	}
	if (!valid) {
		return std::nullopt;
	}
	return DecodeBound(factory, column, bytes);
}

void RegisterMetadataFunctions(Extension &extension, Factory &factory) {
	RegisterBindReplace(extension, factory, "iceberg_metadata", MetadataBindReplace, true, true);
	RegisterBindReplace(extension, factory, "iceberg_snapshots", SnapshotsBindReplace, false);
	RegisterBindReplace(extension, factory, "iceberg_refs", RefsBindReplace, false);
	RegisterBindReplace(extension, factory, "iceberg_history", HistoryBindReplace, false);
	RegisterBindReplace(extension, factory, "iceberg_column_stats", ColumnStatsBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_partition_specs", PartitionSpecsBindReplace, false);
	RegisterBindReplace(extension, factory, "iceberg_manifests", ManifestsBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_partition_stats", PartitionStatsBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_files", FilesBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_partitions", PartitionsBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_schemas", SchemasBindReplace, false);
	RegisterBindReplace(extension, factory, "iceberg_table_stats", TableStatsBindReplace, true);
	RegisterBindReplace(extension, factory, "iceberg_partition_statistics", PartitionStatisticsBindReplace, true);
}

} // namespace iceberg_v2
