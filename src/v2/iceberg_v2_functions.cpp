#include "iceberg_v2.hpp"

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cmath>
#include <cstring>
#include <set>
#include <type_traits>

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
	if (scan.snapshot) {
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
	input.ReplaceWithQuery(
	    ValuesQuery({{"content", "INTEGER"},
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
	                 // modified and replaced counts only come from v4 root manifests, which the port does not read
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
//! The fields of the `partition` struct: those of every spec, by field id, with their names and types; a name two
//! specs use for other fields gets the field id
using PartitionStructFields = std::map<int32_t, std::pair<std::string, std::string>>;

PartitionStructFields GetPartitionStructFields(const IcebergTableMetadata &metadata, const IcebergSchema &schema) {
	PartitionStructFields partition_fields;
	std::set<std::string> partition_names;
	for (auto &spec : metadata.partition_specs) {
		for (auto &field : spec.second.fields) {
			if (partition_fields.count(field.field_id)) {
				continue;
			}
			auto name = field.name;
			if (!partition_names.insert(Lower(name)).second) {
				name += "_" + std::to_string(field.field_id);
				partition_names.insert(Lower(name));
			}
			std::string type;
			try {
				type = PartitionResultType(field, schema);
			} catch (std::exception &) {
				type = "VARCHAR";
			}
			partition_fields.emplace(field.field_id, std::make_pair(name, type));
		}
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
}

} // namespace iceberg_v2
