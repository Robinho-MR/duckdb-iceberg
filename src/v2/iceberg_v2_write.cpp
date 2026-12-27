#include "iceberg_v2.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstring>
#include <limits>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <random>
#include <set>

namespace iceberg_v2 {

namespace {

//===--------------------------------------------------------------------===//
// Identifiers, paths and JSON text
//===--------------------------------------------------------------------===//
uint64_t RandomBits() {
	static thread_local std::mt19937_64 engine(std::random_device {}());
	return engine();
}

std::string FieldIdLiteral(int32_t id, bool nullable) {
	return "{'__duckdb_field_id': " + std::to_string(id) + ", '__duckdb_nullable': " + (nullable ? "true" : "false") +
	       "}";
}

std::string FieldIdsForMap(int32_t id, int32_t key_id, int32_t value_id) {
	return "{'__duckdb_field_id': " + std::to_string(id) + ", 'key': " + FieldIdLiteral(key_id, false) +
	       ", 'value': " + FieldIdLiteral(value_id, false) + "}";
}

std::string FieldIdsForList(int32_t id, int32_t element_id) {
	return "{'list': " + FieldIdLiteral(element_id, false) + ", '__duckdb_field_id': " + std::to_string(id) + "}";
}

//===--------------------------------------------------------------------===//
// The schema of a new table
//===--------------------------------------------------------------------===//
struct TypeMapping {
	std::string iceberg_type;
	int32_t minimum_version = 1;
};

TypeMapping MapPrimitive(const LogicalType &type) {
	if (type.GetName() == "JSON") {
		throw InvalidInputException("Type JSON is not a valid Iceberg Type");
	}
	if (type.GetName() == "ICEBERG_FIXED") {
		auto length = std::to_string(type.GetParam(0).GetValue().Get<int32_t>());
		return {"fixed[" + length + "]"};
	}
	switch (type.GetTypeId()) {
	// Iceberg has no 8- or 16-bit integers: they are widened losslessly
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::INTEGER:
		return {"int"};
	case LogicalTypeId::BOOLEAN:
		return {"boolean"};
	case LogicalTypeId::VARCHAR:
		return {"string"};
	case LogicalTypeId::DATE:
		return {"date"};
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::BIGINT:
		return {"long"};
	case LogicalTypeId::HUGEINT:
		return {"decimal(38, 0)"};
	case LogicalTypeId::FLOAT:
		return {"float"};
	case LogicalTypeId::DOUBLE:
		return {"double"};
	case LogicalTypeId::DECIMAL: {
		// DuckDB decimals can be wider than what Iceberg can store
		VerifyIcebergDecimal(type);
		auto params = std::to_string(type.GetDecimalWidth()) + ", " + std::to_string(type.GetDecimalScale());
		return {"decimal(" + params + ")"};
	}
	case LogicalTypeId::UUID:
		return {"uuid"};
	case LogicalTypeId::BLOB:
		return {"binary"};
	case LogicalTypeId::TIME:
		return {"time"};
	case LogicalTypeId::TIMESTAMP:
		return {"timestamp"};
	case LogicalTypeId::TIMESTAMP_TZ:
		return {"timestamptz"};
	case LogicalTypeId::TIMESTAMP_NS:
		return {"timestamp_ns", 3};
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return {"timestamptz_ns", 3};
	case LogicalTypeId::VARIANT:
		return {"variant", 3};
	case LogicalTypeId::SQLNULL:
		return {"unknown", 3};
	case LogicalTypeId::GEOMETRY: {
		// a geometry without a coordinate system is in Iceberg's default one
		auto identifier = type.GetCrsIdentifier();
		if (!identifier) {
			return {"geometry(ogc:crs84)", 3};
		}
		// Iceberg names the coordinate system by its identifier, also for a full PROJJSON definition
		return {"geometry(" + std::string(*identifier) + ")", 3};
	}
	case LogicalTypeId::GEOGRAPHY: {
		// as the original (iceberg_type.cpp:82-87): DuckDB's GEOGRAPHY has spherical edges, the Iceberg default, but
		// both the coordinate system and the algorithm are written out, as Spark writes them
		auto identifier = type.GetCrsIdentifier();
		return {"geography(" + (identifier ? std::string(*identifier) : std::string("OGC:CRS84")) + ", spherical)", 3};
	}
	default:
		// the type name without its parameters, e.g. ENUM
		auto name = type.ToText();
		throw InvalidInputException("Column type " + name.substr(0, name.find('(')) + " is not a valid Iceberg Type.");
	}
}

IcebergColumn MakeColumn(const std::string &name, const LogicalType &type, int32_t &next_id, int32_t &minimum) {
	IcebergColumn column;
	column.id = next_id++;
	column.name = name;
	switch (type.GetTypeId()) {
	case LogicalTypeId::STRUCT: {
		column.type = "struct";
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			column.children.push_back(
			    MakeColumn(type.GetStructChildName(i), type.GetStructChildType(i), next_id, minimum));
		}
		break;
	}
	case LogicalTypeId::ARRAY:
		throw InvalidConfigurationException("Array type not supported in Iceberg type. Please cast to LIST");
	case LogicalTypeId::LIST: {
		column.type = "list";
		column.children.push_back(MakeColumn("element", type.GetListChildType(), next_id, minimum));
		break;
	}
	case LogicalTypeId::MAP: {
		column.type = "map";
		column.children.push_back(MakeColumn("key", type.GetMapKeyType(), next_id, minimum));
		column.children[0].required = true;
		column.children.push_back(MakeColumn("value", type.GetMapValueType(), next_id, minimum));
		break;
	}
	default: {
		auto mapping = MapPrimitive(type);
		column.type = mapping.iceberg_type;
		minimum = std::max(minimum, mapping.minimum_version);
		break;
	}
	}
	return column;
}

std::string FieldTypeJSON(const IcebergColumn &column);

std::string FieldJSON(const IcebergColumn &column) {
	std::string defaults;
	if (column.initial_default_json) {
		defaults += ", \"initial-default\": " + *column.initial_default_json;
	}
	if (column.write_default_json) {
		defaults += ", \"write-default\": " + *column.write_default_json;
	}
	if (column.doc) {
		defaults += ", \"doc\": " + JsonQuote(*column.doc);
	}
	return "{\"id\": " + std::to_string(column.id) + ", \"name\": " + JsonQuote(column.name) +
	       ", \"required\": " + (column.required ? "true" : "false") + ", \"type\": " + FieldTypeJSON(column) +
	       defaults + "}";
}

std::string FieldTypeJSON(const IcebergColumn &column) {
	if (column.type == "struct") {
		std::string fields;
		for (auto &child : column.children) {
			fields += (fields.empty() ? "" : ", ") + FieldJSON(child);
		}
		return "{\"type\": \"struct\", \"fields\": [" + fields + "]}";
	}
	if (column.type == "list") {
		auto &element = column.children[0];
		return "{\"type\": \"list\", \"element-id\": " + std::to_string(element.id) +
		       ", \"element\": " + FieldTypeJSON(element) +
		       ", \"element-required\": " + (element.required ? "true" : "false") + "}";
	}
	if (column.type == "map") {
		auto &key = column.children[0];
		auto &value = column.children[1];
		return "{\"type\": \"map\", \"key-id\": " + std::to_string(key.id) + ", \"key\": " + FieldTypeJSON(key) +
		       ", \"value-id\": " + std::to_string(value.id) + ", \"value\": " + FieldTypeJSON(value) +
		       ", \"value-required\": " + (value.required ? "true" : "false") + "}";
	}
	return JsonQuote(CanonicalPrimitiveType(column.type));
}

std::string ColumnFieldIds(const IcebergColumn &column) {
	if (column.children.empty()) {
		return std::to_string(column.id);
	}
	std::string result = "{'__duckdb_field_id': " + std::to_string(column.id);
	for (auto &child : column.children) {
		result += ", " + SQLString(child.name) + ": " + ColumnFieldIds(child);
	}
	return result + "}";
}

//! A field whose metrics a manifest records: a primitive outside of lists and
//! maps
struct MetricsField {
	int32_t id;
	//! The key of the field in the column statistics of a parquet COPY ...
	//! (RETURN_STATS)
	std::string stats_key;
	bool floating;
	std::string mode;
	//! The Iceberg type of the field
	std::string type;
};

//! A write.metadata.metrics mode in lower case, validated as Iceberg's MetricsModes parses it
std::string ParseMetricsMode(const std::string &raw) {
	auto mode = Lower(raw);
	if (mode == "none" || mode == "counts" || mode == "full") {
		return mode;
	}
	if (StartsWith(mode, "truncate(") && mode.size() > 10 && mode.back() == ')') {
		auto inner = mode.substr(9, mode.size() - 10);
		auto digits = !inner.empty() && inner.find_first_not_of("0123456789") == std::string::npos;
		if (!digits || inner.size() > 9 || std::stoll(inner) <= 0) {
			throw InvalidConfigurationException("Invalid metrics mode '" + raw +
			                                    "': truncate length must be a positive integer");
		}
		return "truncate(" + std::to_string(std::stoll(inner)) + ")";
	}
	throw InvalidConfigurationException("Invalid write.metadata.metrics mode '" + raw +
	                                    "': expected 'none', 'counts', 'truncate(<n>)', or 'full'");
}

//! Containers get counts of their own; fields in a list or map get no NaN counts, as Iceberg's Java writer
void CollectMetricsFields(const IcebergColumn &column, const std::string &stats_prefix, const std::string &name_prefix,
                          const std::map<std::string, std::string> &properties, const std::string &default_mode,
                          bool in_collection, std::vector<MetricsField> &result) {
	auto stats_key = stats_prefix + SQLIdentifier(column.name);
	auto full_name = name_prefix + column.name;
	auto mode = default_mode;
	// the column is matched case-insensitively, an exact match first
	auto key = "write.metadata.metrics.column." + full_name;
	auto entry = properties.find(key);
	if (entry == properties.end()) {
		for (auto it = properties.begin(); it != properties.end(); ++it) {
			if (Lower(it->first) == Lower(key)) {
				entry = it;
				break;
			}
		}
	}
	if (entry != properties.end()) {
		mode = ParseMetricsMode(entry->second);
	}
	if (column.type == "struct" || column.type == "list" || column.type == "map") {
		auto collection = in_collection || column.type != "struct";
		for (auto &child : column.children) {
			CollectMetricsFields(child, stats_key + ".", full_name + ".", properties, default_mode, collection, result);
		}
	}
	if (mode == "none") {
		return;
	}
	auto floating = !in_collection && (column.type == "float" || column.type == "double");
	result.push_back({column.id, stats_key, floating, mode, column.type});
}

//! The column statistics a parquet COPY ... (RETURN_STATS) reports, from its MAP(VARCHAR, MAP(VARCHAR, VARCHAR))
std::map<std::string, std::map<std::string, std::string>> StatisticsFromValue(const Value &value) {
	std::map<std::string, std::map<std::string, std::string>> result;
	if (value.IsNull()) {
		return result;
	}
	for (idx_t i = 0; i + 1 < value.GetChildCount(); i += 2) {
		auto column = value.GetChild(i + 1);
		if (column.IsNull()) {
			continue;
		}
		auto &statistics = result[value.GetChild(i).ToText()];
		for (idx_t k = 0; k + 1 < column.GetChildCount(); k += 2) {
			auto statistic = column.GetChild(k + 1);
			if (!statistic.IsNull()) {
				statistics[column.GetChild(k).ToText()] = statistic.ToText();
			}
		}
	}
	return result;
}

//! The fields whose metrics the manifest of the data files of a table records
std::vector<MetricsField> DataMetricsFields(const IcebergTableWrite &table) {
	std::vector<MetricsField> metrics;
	auto entry = table.properties.find("write.metadata.metrics.default");
	auto mode = entry != table.properties.end() ? ParseMetricsMode(entry->second) : std::string("truncate(16)");
	for (auto &column : table.schema.columns) {
		CollectMetricsFields(column, "", "", table.properties, mode, false, metrics);
	}
	return metrics;
}

//===--------------------------------------------------------------------===//
// Bounds in the binary single-value serialization, from the text of the min and max a parquet COPY reports
//===--------------------------------------------------------------------===//
template <class T>
std::string LittleEndian(T value) {
	std::string result(sizeof(T), '\0');
	auto bits = static_cast<uint64_t>(value);
	if (std::is_floating_point<T>::value) {
		bits = 0;
		std::memcpy(&bits, &value, sizeof(T));
	}
	for (idx_t i = 0; i < sizeof(T); i++) {
		result[i] = static_cast<char>((bits >> (8 * i)) & 0xFF);
	}
	return result;
}

std::optional<int64_t> ParseInteger(const std::string &text, idx_t &pos, idx_t min_digits, idx_t max_digits) {
	int64_t result = 0;
	idx_t digits = 0;
	while (pos < text.size() && digits < max_digits && text[pos] >= '0' && text[pos] <= '9') {
		result = result * 10 + (text[pos] - '0');
		pos++;
		digits++;
	}
	if (digits < min_digits) {
		return std::nullopt;
	}
	return result;
}

int64_t DaysFromCivil(int64_t year, int64_t month, int64_t day) {
	year -= month <= 2;
	auto era = (year >= 0 ? year : year - 399) / 400;
	auto year_of_era = year - era * 400;
	auto day_of_year = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
	auto day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
	return era * 146097 + day_of_era - 719468;
}

//! A time of day "HH:MM:SS[.fraction]" from `pos`, in nanoseconds
std::optional<int64_t> ParseTimeOfDay(const std::string &text, idx_t &pos) {
	auto hour = ParseInteger(text, pos, 2, 2);
	if (!hour || pos >= text.size() || text[pos++] != ':') {
		return std::nullopt;
	}
	auto minute = ParseInteger(text, pos, 2, 2);
	if (!minute || pos >= text.size() || text[pos++] != ':') {
		return std::nullopt;
	}
	auto second = ParseInteger(text, pos, 2, 2);
	if (!second) {
		return std::nullopt;
	}
	int64_t nanos = ((*hour * 60 + *minute) * 60 + *second) * 1000000000;
	if (pos < text.size() && text[pos] == '.') {
		pos++;
		int64_t scale = 100000000;
		auto start = pos;
		while (pos < text.size() && text[pos] >= '0' && text[pos] <= '9') {
			nanos += (text[pos] - '0') * scale;
			scale /= 10;
			pos++;
		}
		if (pos == start) {
			return std::nullopt;
		}
	}
	return nanos;
}

//! A date, time or timestamp as DuckDB prints it: (days since the epoch, nanoseconds of the day in UTC)
std::optional<std::pair<int64_t, int64_t>> ParseTemporal(const std::string &text, bool date, bool time) {
	idx_t pos = 0;
	int64_t days = 0;
	int64_t nanos = 0;
	if (!time) {
		auto year = ParseInteger(text, pos, 4, 9);
		if (!year || pos >= text.size() || text[pos++] != '-') {
			return std::nullopt;
		}
		auto month = ParseInteger(text, pos, 2, 2);
		if (!month || pos >= text.size() || text[pos++] != '-') {
			return std::nullopt;
		}
		auto day = ParseInteger(text, pos, 2, 2);
		if (!day) {
			return std::nullopt;
		}
		days = DaysFromCivil(*year, *month, *day);
		if (date) {
			return pos == text.size() ? std::optional<std::pair<int64_t, int64_t>>({days, 0}) : std::nullopt;
		}
		if (pos >= text.size() || (text[pos] != ' ' && text[pos] != 'T')) {
			return std::nullopt;
		}
		pos++;
	}
	auto time_of_day = ParseTimeOfDay(text, pos);
	if (!time_of_day) {
		return std::nullopt;
	}
	nanos = *time_of_day;
	if (pos < text.size() && (text[pos] == '+' || text[pos] == '-')) {
		auto sign = text[pos++] == '-' ? -1 : 1;
		auto hours = ParseInteger(text, pos, 2, 2);
		if (!hours) {
			return std::nullopt;
		}
		int64_t minutes = 0;
		if (pos < text.size() && text[pos] == ':') {
			pos++;
			auto parsed = ParseInteger(text, pos, 2, 2);
			if (!parsed) {
				return std::nullopt;
			}
			minutes = *parsed;
		}
		nanos -= sign * (*hours * 60 + minutes) * 60 * 1000000000;
	}
	if (pos != text.size()) {
		return std::nullopt;
	}
	return std::make_pair(days, nanos);
}

//! The big-endian two's complement of the unscaled value of a decimal, in as few bytes as possible
std::optional<std::string> DecimalBytes(const std::string &text) {
	uint8_t bytes[16] = {};
	bool negative = false;
	bool any_digit = false;
	for (idx_t i = 0; i < text.size(); i++) {
		auto c = text[i];
		if (i == 0 && c == '-') {
			negative = true;
			continue;
		}
		if (c == '.') {
			continue;
		}
		if (c < '0' || c > '9') {
			return std::nullopt;
		}
		any_digit = true;
		uint32_t carry = static_cast<uint32_t>(c - '0');
		for (idx_t b = 16; b-- > 0;) {
			auto value = static_cast<uint32_t>(bytes[b]) * 10 + carry;
			bytes[b] = static_cast<uint8_t>(value & 0xFF);
			carry = value >> 8;
		}
	}
	if (!any_digit) {
		return std::nullopt;
	}
	if (negative) {
		uint32_t carry = 1;
		for (idx_t b = 16; b-- > 0;) {
			auto value = static_cast<uint32_t>(static_cast<uint8_t>(~bytes[b])) + carry;
			bytes[b] = static_cast<uint8_t>(value & 0xFF);
			carry = value >> 8;
		}
	}
	idx_t start = 0;
	while (start < 15 &&
	       ((bytes[start] == 0 && !(bytes[start + 1] & 0x80)) || (bytes[start] == 0xFF && (bytes[start + 1] & 0x80)))) {
		start++;
	}
	return std::string(reinterpret_cast<const char *>(bytes + start), 16 - start);
}

std::optional<std::string> HexToBytes(const std::string &text) {
	if (text.size() % 2 != 0) {
		return std::nullopt;
	}
	auto digit = [](char c) -> int {
		if (c >= '0' && c <= '9') {
			return c - '0';
		}
		if (c >= 'a' && c <= 'f') {
			return c - 'a' + 10;
		}
		if (c >= 'A' && c <= 'F') {
			return c - 'A' + 10;
		}
		return -1;
	};
	std::string result;
	for (idx_t i = 0; i < text.size(); i += 2) {
		auto high = digit(text[i]);
		auto low = digit(text[i + 1]);
		if (high < 0 || low < 0) {
			return std::nullopt;
		}
		result += static_cast<char>(high * 16 + low);
	}
	return result;
}

//! The code points of UTF-8 text, nullopt if it is not valid UTF-8
std::optional<std::vector<uint32_t>> DecodeUTF8(const std::string &text) {
	std::vector<uint32_t> result;
	for (idx_t i = 0; i < text.size();) {
		auto byte = static_cast<uint8_t>(text[i]);
		idx_t length = byte < 0x80 ? 1 : (byte >> 5) == 6 ? 2 : (byte >> 4) == 14 ? 3 : (byte >> 3) == 30 ? 4 : 0;
		if (length == 0 || i + length > text.size()) {
			return std::nullopt;
		}
		uint32_t code_point = length == 1 ? byte : byte & (0xFF >> (length + 1));
		for (idx_t k = 1; k < length; k++) {
			code_point = (code_point << 6) | (static_cast<uint8_t>(text[i + k]) & 0x3F);
		}
		result.push_back(code_point);
		i += length;
	}
	return result;
}

std::string EncodeUTF8(const std::vector<uint32_t> &code_points) {
	std::string result;
	for (auto code_point : code_points) {
		if (code_point < 0x80) {
			result += static_cast<char>(code_point);
		} else if (code_point < 0x800) {
			result += static_cast<char>(0xC0 | (code_point >> 6));
			result += static_cast<char>(0x80 | (code_point & 0x3F));
		} else if (code_point < 0x10000) {
			result += static_cast<char>(0xE0 | (code_point >> 12));
			result += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
			result += static_cast<char>(0x80 | (code_point & 0x3F));
		} else {
			result += static_cast<char>(0xF0 | (code_point >> 18));
			result += static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
			result += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
			result += static_cast<char>(0x80 | (code_point & 0x3F));
		}
	}
	return result;
}

//! Truncates a string bound to `length` code points; an upper bound then gets its last code point incremented
std::optional<std::string> TruncateString(const std::string &text, int64_t length, bool upper) {
	auto code_points = DecodeUTF8(text);
	if (!code_points) {
		return std::nullopt;
	}
	if (length < 0 || code_points->size() <= static_cast<idx_t>(length)) {
		return text;
	}
	code_points->resize(static_cast<idx_t>(length));
	if (!upper) {
		return EncodeUTF8(*code_points);
	}
	while (!code_points->empty()) {
		auto next = code_points->back() + 1;
		if (next >= 0xD800 && next <= 0xDFFF) {
			next = 0xE000;
		}
		if (next <= 0x10FFFF) {
			code_points->back() = next;
			return EncodeUTF8(*code_points);
		}
		code_points->pop_back();
	}
	return std::nullopt;
}

//! A string bound truncated to at most `max_bytes` bytes on a code point boundary, as the original's partition
//! summaries are; nullopt for an upper bound with no representable truncation
std::optional<std::string> TruncateStringBytes(const std::string &text, idx_t max_bytes, bool upper) {
	if (text.size() <= max_bytes) {
		return text;
	}
	auto length = max_bytes;
	while (length > 0 && (static_cast<uint8_t>(text[length]) & 0xC0) == 0x80) {
		length--;
	}
	auto code_points = DecodeUTF8(text.substr(0, length));
	if (!code_points) {
		return std::nullopt;
	}
	return TruncateString(text, static_cast<int64_t>(code_points->size()), upper);
}

std::optional<std::string> TruncateBinary(std::string bytes, int64_t length, bool upper) {
	if (length < 0 || bytes.size() <= static_cast<idx_t>(length)) {
		return bytes;
	}
	bytes.resize(static_cast<idx_t>(length));
	if (!upper) {
		return bytes;
	}
	while (!bytes.empty()) {
		auto last = static_cast<uint8_t>(bytes.back());
		if (last != 0xFF) {
			bytes.back() = static_cast<char>(last + 1);
			return bytes;
		}
		bytes.pop_back();
	}
	return std::nullopt;
}

//! The bound of a field in the binary single-value serialization from the text of its min or max, nullopt when it
//! has none
std::optional<std::string> EncodeBound(const MetricsField &field, const std::string &text, bool upper) {
	auto &type = field.type;
	if (field.mode == "counts") {
		return std::nullopt;
	}
	int64_t truncate = -1;
	if (StartsWith(field.mode, "truncate(")) {
		truncate = std::stoll(field.mode.substr(9));
	} else if (field.mode != "full") {
		return std::nullopt;
	}
	if (text == "infinity" || text == "-infinity") {
		// as the original: Iceberg has no representation of infinite dates and timestamps
		if (type == "date" || type == "timestamptz") {
			throw ConversionException("Cannot write infinity/-infinity for date type");
		}
		if (type == "timestamp" || type == "timestamp_ns" || type == "timestamptz_ns") {
			throw ConversionException("Cannot write infinity/-infinity for " + type + " type");
		}
	}
	try {
		if (type == "boolean") {
			return std::string(1, text == "1" || text == "true" ? '\1' : '\0');
		} else if (type == "int") {
			return LittleEndian<int32_t>(static_cast<int32_t>(std::stoll(text)));
		} else if (type == "long") {
			return LittleEndian<int64_t>(std::stoll(text));
		} else if (type == "float" || type == "double") {
			auto value = std::strtod(text.c_str(), nullptr);
			if (std::isnan(value)) {
				return std::nullopt;
			}
			if (type == "float") {
				return LittleEndian<float>(static_cast<float>(value));
			}
			return LittleEndian<double>(value);
		} else if (type == "date") {
			auto parsed = ParseTemporal(text, true, false);
			return parsed ? std::optional<std::string>(LittleEndian<int32_t>(static_cast<int32_t>(parsed->first)))
			              : std::nullopt;
		} else if (type == "time") {
			auto parsed = ParseTemporal(text, false, true);
			return parsed ? std::optional<std::string>(LittleEndian<int64_t>(parsed->second / 1000)) : std::nullopt;
		} else if (type == "timestamp" || type == "timestamptz" || type == "timestamp_ns" || type == "timestamptz_ns") {
			auto parsed = ParseTemporal(text, false, false);
			if (!parsed) {
				return std::nullopt;
			}
			auto nanos = type == "timestamp_ns" || type == "timestamptz_ns";
			auto per_day = nanos ? int64_t(86400000000000) : int64_t(86400000000);
			auto of_day = nanos ? parsed->second : parsed->second / 1000;
			auto limit = std::numeric_limits<int64_t>::max() / per_day - 1;
			if (parsed->first > limit || parsed->first < -limit) {
				return std::nullopt;
			}
			return LittleEndian<int64_t>(parsed->first * per_day + of_day);
		} else if (type == "string") {
			// as the original, truncate(n) keeps at most n bytes, on a code point boundary
			return truncate < 0 ? std::optional<std::string>(text)
			                    : TruncateStringBytes(text, static_cast<idx_t>(truncate), upper);
		} else if (type == "uuid") {
			std::string hex;
			for (auto c : text) {
				if (c != '-') {
					hex += c;
				}
			}
			auto bytes = HexToBytes(hex);
			return bytes && bytes->size() == 16 ? bytes : std::nullopt;
		} else if (type == "binary" || StartsWith(type, "fixed")) {
			auto bytes = HexToBytes(text);
			if (!bytes) {
				return std::nullopt;
			}
			return TruncateBinary(*bytes, truncate, upper);
		} else if (StartsWith(type, "decimal")) {
			return DecimalBytes(text);
		}
	} catch (std::exception &) {
		return std::nullopt;
	}
	return std::nullopt;
}

//! The bound of a geometry field as Iceberg's Appendix D encodes it, from the bounding box the parquet writer reports:
//! x and y, then z and m when present, as little-endian doubles. As the original, an XYM box pads z with NaN.
std::optional<std::string> GeometryBound(const MetricsField &field, const std::map<std::string, std::string> &stats,
                                         bool upper) {
	if (field.mode != "full" && !StartsWith(field.mode, "truncate(")) {
		return std::nullopt;
	}
	auto edge = std::string(upper ? "max" : "min");
	auto get = [&](const char *axis) -> std::optional<double> {
		auto entry = stats.find(std::string("bbox_") + axis + edge);
		if (entry == stats.end()) {
			return std::nullopt;
		}
		try {
			return std::stod(entry->second);
		} catch (std::exception &) {
			return std::nullopt;
		}
	};
	auto x = get("x");
	auto y = get("y");
	// a file of only NULL or empty geometries has no box: the writer reports infinite extremes
	if (!x || !y || !std::isfinite(*x) || !std::isfinite(*y)) {
		return std::nullopt;
	}
	auto z = get("z");
	auto m = get("m");
	auto result = LittleEndian<double>(*x) + LittleEndian<double>(*y);
	if (z) {
		result += LittleEndian<double>(*z);
	} else if (m) {
		result += LittleEndian<double>(std::numeric_limits<double>::quiet_NaN());
	}
	if (m) {
		result += LittleEndian<double>(*m);
	}
	return result;
}

std::string BlobLiteral(const std::string &bytes) {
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

//===--------------------------------------------------------------------===//
// Bounds of a shredded VARIANT, as the original: a parquet-variant object of the leaf bounds keyed by JSON path
//===--------------------------------------------------------------------===//
//! The identifiers of a dotted list of quoted identifiers, e.g. "v"."typed_value" -> {v, typed_value}
std::vector<std::string> ParseQuotedPath(const std::string &text) {
	std::vector<std::string> result;
	std::string current;
	bool quoted = false;
	for (idx_t i = 0; i < text.size(); i++) {
		auto c = text[i];
		if (quoted) {
			if (c == '"' && i + 1 < text.size() && text[i + 1] == '"') {
				current += '"';
				i++;
			} else if (c == '"') {
				quoted = false;
			} else {
				current += c;
			}
		} else if (c == '"') {
			quoted = true;
		} else if (c == '.') {
			result.push_back(std::move(current));
			current.clear();
		} else {
			current += c;
		}
	}
	result.push_back(std::move(current));
	return result;
}

std::string JoinNames(const std::vector<std::string> &parts) {
	std::string result;
	for (auto &part : parts) {
		result += (result.empty() ? "" : ".") + part;
	}
	return result;
}

//! The variant field names of a stats path inside a variant, which alternates typed_value and a field name
std::vector<std::string> VariantFieldNames(const std::vector<std::string> &path) {
	std::vector<std::string> names;
	for (idx_t i = 0; i + 1 < path.size(); i += 2) {
		if (path[i] != "typed_value") {
			throw InvalidInputException("Expected typed_value at position " + std::to_string(i + 1) +
			                            " in variant stats path " + JoinNames(path));
		}
		names.push_back(path[i + 1]);
	}
	return names;
}

//! The type of a shredded field in the shredding type of a variant
LogicalType VariantLeafType(const LogicalType &type, const std::vector<std::string> &names, idx_t index = 0) {
	if (type.GetTypeId() != LogicalTypeId::STRUCT) {
		throw InvalidInputException("Expected variant shredding type to be a struct, found " + type.ToText());
	}
	for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
		if (type.GetStructChildName(i) != "typed_value") {
			continue;
		}
		auto typed = type.GetStructChildType(i);
		if (index >= names.size()) {
			return typed;
		}
		auto &name = names[index];
		if (typed.GetTypeId() == LogicalTypeId::LIST) {
			if (name != "element") {
				throw InvalidInputException("Found a list while resolving variant field " + JoinNames(names));
			}
			return VariantLeafType(typed.GetListChildType(), names, index + 1);
		}
		if (typed.GetTypeId() != LogicalTypeId::STRUCT) {
			throw InvalidInputException("Expected struct while resolving variant field " + JoinNames(names));
		}
		for (idx_t k = 0; k < typed.GetStructChildCount(); k++) {
			if (typed.GetStructChildName(k) == name) {
				return VariantLeafType(typed.GetStructChildType(k), names, index + 1);
			}
		}
		throw InvalidInputException("Could not find variant field " + JoinNames(names));
	}
	throw InvalidInputException("Could not find typed_value in variant shredding type " + type.ToText());
}

//! A normalized JSON path, e.g. {person, age} -> $['person']['age']; list elements share the path of their list
std::string VariantJsonPath(const std::vector<std::string> &names) {
	std::string result = "$";
	for (auto &name : names) {
		if (name != "element") {
			result += "['" + name + "']";
		}
	}
	return result;
}

std::optional<idx_t> StatisticCount(const std::map<std::string, std::string> &statistics, const std::string &name) {
	auto entry = statistics.find(name);
	if (entry == statistics.end()) {
		return std::nullopt;
	}
	try {
		return static_cast<idx_t>(std::stoull(entry->second));
	} catch (std::exception &) {
		return std::nullopt;
	}
}

//! The lower and upper bound of a shredded variant field as SQL BLOB expressions, if the file has any
std::pair<std::optional<std::string>, std::optional<std::string>>
VariantBounds(Factory &factory, const MetricsField &field, const IcebergDataFileWritten &file) {
	struct FieldBound {
		std::vector<std::string> names;
		std::optional<std::string> min;
		std::optional<std::string> max;
	};
	std::optional<std::string> variant_type;
	std::vector<FieldBound> fields;
	std::vector<std::vector<std::string>> partial_paths;
	std::set<std::vector<std::string>> non_null_containers;
	auto prefix = field.stats_key + ".";
	for (auto &entry : file.statistics) {
		if (!StartsWith(entry.first, prefix)) {
			continue;
		}
		auto path = ParseQuotedPath(entry.first.substr(prefix.size()));
		auto &statistics = entry.second;
		auto &leaf = path.back();
		if (path.size() == 1 && leaf == "metadata") {
			auto type = statistics.find("variant_type");
			if (type != statistics.end()) {
				variant_type = type->second;
			}
			continue;
		}
		// even-length paths are the groups of object fields and list elements
		if (path.size() % 2 == 0) {
			continue;
		}
		if (leaf == "value") {
			auto null_count = StatisticCount(statistics, "null_count");
			auto num_values = StatisticCount(statistics, "num_values");
			if (!num_values || !null_count || *num_values != *null_count) {
				// a field with unshredded values is not fully described by its typed bounds
				partial_paths.push_back(VariantFieldNames(path));
			}
		}
		if (leaf != "typed_value") {
			continue;
		}
		FieldBound bound;
		bound.names = VariantFieldNames(path);
		auto min = statistics.find("min");
		if (min != statistics.end()) {
			bound.min = min->second;
		}
		auto max = statistics.find("max");
		if (max != statistics.end()) {
			bound.max = max->second;
		}
		auto null_count = StatisticCount(statistics, "null_count");
		auto num_values = StatisticCount(statistics, "num_values");
		// containers have no column size, and their counts exclude absent parents
		auto is_leaf = statistics.count("column_size_bytes") > 0;
		if (!is_leaf && num_values && null_count && *null_count == 0) {
			non_null_containers.insert(bound.names);
		}
		if (bound.min || bound.max) {
			fields.push_back(std::move(bound));
		}
	}
	if (!variant_type || fields.empty()) {
		return {};
	}
	std::optional<LogicalType> shredding_type;
	try {
		shredding_type.emplace(factory.ParseType(*variant_type));
	} catch (std::exception &) {
		return {};
	}
	std::string lower_entries, upper_entries;
	for (auto &bound : fields) {
		bool drop = false;
		for (auto &partial : partial_paths) {
			// a present typed container can have unshredded object fields without invalidating its children
			if (non_null_containers.count(partial) || partial.size() > bound.names.size()) {
				continue;
			}
			if (std::equal(partial.begin(), partial.end(), bound.names.begin())) {
				drop = true;
				break;
			}
		}
		if (drop) {
			continue;
		}
		std::optional<LogicalType> leaf_type;
		try {
			leaf_type.emplace(VariantLeafType(*shredding_type, bound.names));
		} catch (std::exception &) {
			continue;
		}
		auto key = SQLString(VariantJsonPath(bound.names));
		auto add = [&](const std::optional<std::string> &text, std::string &entries) {
			if (!text) {
				return;
			}
			try {
				Value::Create(factory, varchar_t(*text)).Cast(factory, *leaf_type);
			} catch (std::exception &) {
				return;
			}
			entries +=
			    (entries.empty() ? "" : ", ") + key + ": CAST(" + SQLString(*text) + " AS " + leaf_type->ToText() + ")";
		};
		add(bound.min, lower_entries);
		add(bound.max, upper_entries);
	}
	auto serialize = [](const std::string &entries) -> std::optional<std::string> {
		if (entries.empty()) {
			return std::nullopt;
		}
		auto variant = "variant_to_parquet_variant({" + entries + "}::VARIANT)::STRUCT(metadata BLOB, value BLOB)";
		return "struct_extract(" + variant + ", 'metadata') || struct_extract(" + variant + ", 'value')";
	};
	return {serialize(lower_entries), serialize(upper_entries)};
}

//! The lower or upper bounds of a file as a SQL MAP(INTEGER, BLOB)
std::string BoundsMap(Factory &factory, const std::vector<MetricsField> &fields, const IcebergDataFileWritten &file,
                      bool upper) {
	std::string entries;
	if (file.referenced_data_file) {
		// a positional delete file of a single data file
		entries = "2147483546: " + BlobLiteral(*file.referenced_data_file);
	} else {
		for (auto &field : fields) {
			if (field.type == "variant") {
				if (field.mode == "counts") {
					continue;
				}
				auto bounds = VariantBounds(factory, field, file);
				auto &bound = upper ? bounds.second : bounds.first;
				if (bound) {
					entries += (entries.empty() ? "" : ", ") + std::to_string(field.id) + ": " + *bound;
				}
				continue;
			}
			if (field.type == "uuid") {
				// as the original: Java compares UUIDs as two signed longs and parquet as unsigned bytes, so the
				// extrema of a file do not bound it for both
				continue;
			}
			auto stats = file.statistics.find(field.stats_key);
			if (stats == file.statistics.end()) {
				continue;
			}
			if (StartsWith(field.type, "geometry") || StartsWith(field.type, "geography")) {
				// as the original (iceberg_data_file_stats.cpp:170-173): a geography box that crosses the antimeridian
				// keeps x min > x max, as DuckDB's geography extents wrap
				auto bound = GeometryBound(field, stats->second, upper);
				if (bound) {
					entries += (entries.empty() ? "" : ", ") + std::to_string(field.id) + ": " + BlobLiteral(*bound);
				}
				continue;
			}
			auto text = stats->second.find(upper ? "max" : "min");
			if (text == stats->second.end()) {
				continue;
			}
			auto bound_text = text->second;
			if ((field.type == "float" || field.type == "double") && std::strtod(bound_text.c_str(), nullptr) == 0) {
				// the statistics compare by SQL, which ties the signed zeros: a zero extremum bounds both
				bound_text = upper ? "0.0" : "-0.0";
			}
			auto bound = EncodeBound(field, bound_text, upper);
			if (bound) {
				entries += (entries.empty() ? "" : ", ") + std::to_string(field.id) + ": " + BlobLiteral(*bound);
			}
		}
	}
	// as the original, a file without bounds has an empty map, not a NULL one
	return "CAST(MAP {" + entries + "} AS MAP(INTEGER, BLOB))";
}

//! A MAP(INTEGER, BIGINT) of a statistic of the fields, from the
//! column_statistics of a parquet COPY. A floating point field without NaNs has
//! an explicit NaN count of 0.
std::string MetricsMap(const std::vector<MetricsField> &fields, const std::string &statistic) {
	auto nan_counts = statistic == "nan_count";
	std::string entries;
	for (auto &field : fields) {
		if (nan_counts && !field.floating) {
			continue;
		}
		auto value =
		    "TRY_CAST(column_statistics[" + SQLString(field.stats_key) + "][" + SQLString(statistic) + "] AS BIGINT)";
		if (nan_counts) {
			value = "COALESCE(" + value + ", 0)";
		}
		entries += (entries.empty() ? "" : ", ") + std::string("{'key': ") + std::to_string(field.id) +
		           ", 'value': " + value + "}";
	}
	if (entries.empty()) {
		// as the original, an empty map rather than a NULL one
		return "CAST(MAP {} AS MAP(INTEGER, BIGINT))";
	}
	return "map_from_entries(list_filter([" + entries +
	       "]::STRUCT(key INTEGER, value BIGINT)[], lambda e: e.value IS NOT "
	       "NULL))";
}

int64_t NowMs() {
	return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
	    .count();
}

idx_t FileSize(Context &context, const std::string &path) {
	auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::READ});
	return handle.Size();
}

void WriteTextFile(Context &context, const std::string &path, const std::string &contents) {
	auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::WRITE, FileFlags::FILE_CREATE_NEW});
	handle.Write(contents.data(), contents.size());
}

//! Creates a file that must not exist yet: false when it does
bool CreateExclusive(Context &context, const std::string &path, const std::string &contents) {
	auto fs = context.GetFileSystem();
	if (fs.Exists(path)) {
		return false;
	}
	try {
		auto handle = fs.OpenFile(path, {FileFlags::WRITE, FileFlags::FILE_CREATE, FileFlags::EXCLUSIVE_CREATE});
		handle.Write(contents.data(), contents.size());
	} catch (std::exception &) {
		if (fs.Exists(path)) {
			return false;
		}
		throw;
	}
	return true;
}

void RemoveFilesBestEffort(Context &context, const std::vector<std::string> &files) {
	auto fs = context.GetFileSystem();
	for (auto &file : files) {
		try {
			fs.Remove(file);
		} catch (...) {
		}
	}
}

} // namespace

std::string JsonQuote(const std::string &text) {
	std::string result = "\"";
	for (unsigned char c : text) {
		switch (c) {
		case '"':
			result += "\\\"";
			break;
		case '\\':
			result += "\\\\";
			break;
		case '\n':
			result += "\\n";
			break;
		case '\r':
			result += "\\r";
			break;
		case '\t':
			result += "\\t";
			break;
		default:
			if (c < 0x20) {
				char buffer[8];
				snprintf(buffer, sizeof(buffer), "\\u%04x", c);
				result += buffer;
			} else {
				result += static_cast<char>(c);
			}
		}
	}
	return result + "\"";
}

//===--------------------------------------------------------------------===//
// Writing tables
//===--------------------------------------------------------------------===//
std::string WrittenFilePath(const std::string &directory, const std::string &reported) {
	if (StartsWith(reported, directory)) {
		return reported;
	}
	auto slash = reported.find_last_of('/');
	return JoinPath(directory, slash == std::string::npos ? reported : reported.substr(slash + 1));
}

std::string GenerateUUID() {
	auto high = RandomBits();
	auto low = RandomBits();
	high = (high & ~0xF000ULL) | 0x4000ULL;
	low = (low & ~(0xC000000000000000ULL)) | 0x8000000000000000ULL;
	char buffer[40];
	snprintf(buffer, sizeof(buffer), "%08llx-%04llx-%04llx-%04llx-%012llx", static_cast<unsigned long long>(high >> 32),
	         static_cast<unsigned long long>((high >> 16) & 0xFFFF), static_cast<unsigned long long>(high & 0xFFFF),
	         static_cast<unsigned long long>(low >> 48), static_cast<unsigned long long>(low & 0xFFFFFFFFFFFFULL));
	return buffer;
}

int64_t GenerateSnapshotId() {
	return static_cast<int64_t>(RandomBits() >> 1);
}

std::string QualifyTableLocation(Context &context, const std::string &raw_path) {
	auto fs = context.GetFileSystem();
	auto path = raw_path;
	if (fs.IsRemote(path)) {
		while (path.size() > 1 && path.back() == '/') {
			path.pop_back();
		}
		return path;
	}
	path = fs.Expand(path);
	if (StartsWith(path, "file://")) {
		path = path.substr(7);
	} else if (StartsWith(path, "file:")) {
		path = path.substr(5);
	}
	auto absolute = std::filesystem::absolute(std::filesystem::path(path)).lexically_normal().generic_string();
	while (absolute.size() > 1 && absolute.back() == '/') {
		absolute.pop_back();
	}
	if (!StartsWith(absolute, "/")) {
		absolute = "/" + absolute;
	}
	return "file://" + absolute;
}

IcebergSchema BuildIcebergSchema(const std::vector<std::string> &names, const std::vector<LogicalType> &types,
                                 int32_t format_version, int32_t &last_column_id) {
	IcebergSchema schema;
	schema.schema_id = 0;
	int32_t next_id = 1;
	for (idx_t i = 0; i < names.size(); i++) {
		int32_t minimum = 1;
		schema.columns.push_back(MakeColumn(names[i], types[i], next_id, minimum));
		if (minimum > format_version) {
			throw InvalidInputException("Column '" + names[i] + "' of type " + types[i].ToText() +
			                            " requires Iceberg format-version " + std::to_string(minimum) +
			                            ", the table uses " + std::to_string(format_version));
		}
	}
	last_column_id = next_id - 1;
	return schema;
}

IcebergColumn MakeIcebergColumn(const std::string &name, const LogicalType &type, int32_t format_version,
                                int32_t &last_column_id) {
	int32_t next_id = last_column_id + 1;
	int32_t minimum = 1;
	auto column = MakeColumn(name, type, next_id, minimum);
	if (minimum > format_version) {
		throw InvalidInputException("Column '" + name + "' of type " + type.ToText() +
		                            " requires Iceberg format-version " + std::to_string(minimum) +
		                            ", the table uses " + std::to_string(format_version));
	}
	last_column_id = next_id - 1;
	return column;
}

std::string SchemaToJSON(const IcebergSchema &schema) {
	std::string fields;
	for (auto &column : schema.columns) {
		fields += (fields.empty() ? "" : ", ") + FieldJSON(column);
	}
	std::string identifiers;
	if (!schema.identifier_field_ids.empty()) {
		for (auto id : schema.identifier_field_ids) {
			identifiers += (identifiers.empty() ? "" : ", ") + std::to_string(id);
		}
		identifiers = ", \"identifier-field-ids\": [" + identifiers + "]";
	}
	return "{\"type\": \"struct\", \"schema-id\": " + std::to_string(schema.schema_id) + identifiers +
	       ", \"fields\": [" + fields + "]}";
}

std::string ParquetFieldIds(const IcebergSchema &schema) {
	std::string result;
	for (auto &column : schema.columns) {
		result += (result.empty() ? "" : ", ") + SQLString(column.name) + ": " + ColumnFieldIds(column);
	}
	return "{" + result + "}";
}

Value ParquetFieldIdsValue(Factory &factory, const IcebergColumn &column) {
	if (column.children.empty()) {
		return Value::Create(factory, column.id);
	}
	std::vector<std::pair<std::string, Value>> fields;
	fields.emplace_back("__duckdb_field_id", Value::Create(factory, column.id));
	for (auto &child : column.children) {
		fields.emplace_back(child.name, ParquetFieldIdsValue(factory, child));
	}
	return Value::CreateStruct(factory, fields);
}

Value ParquetFieldIdsValue(Factory &factory, const IcebergSchema &schema) {
	std::vector<std::pair<std::string, Value>> fields;
	for (auto &column : schema.columns) {
		fields.emplace_back(column.name, ParquetFieldIdsValue(factory, column));
	}
	return Value::CreateStruct(factory, fields);
}

std::vector<std::pair<std::string, std::string>>
ParquetPropertyOptions(const IcebergSchema &schema, const std::map<std::string, std::string> &properties) {
	static const std::pair<const char *, const char *> MAPPING[] = {
	    {"write.parquet.compression-codec", "compression"},
	    {"write.parquet.compression-level", "compression_level"},
	    {"write.parquet.dict-size-bytes", "string_dictionary_page_size_limit"},
	    {"write.parquet.page-size-bytes", "data_page_size_limit"},
	    {"write.parquet.row-group-size-bytes", "row_group_size_bytes"},
	    {"write.parquet.row-group-size", "row_group_size"},
	    {"write.parquet.row-groups-per-file", "row_groups_per_file"}};
	std::vector<std::pair<std::string, std::string>> result;
	for (auto &mapping : MAPPING) {
		auto entry = properties.find(mapping.first);
		if (entry == properties.end()) {
			continue;
		}
		auto value = entry->second;
		// Iceberg gives a byte count, DuckDB a memory size with a unit
		if (std::string(mapping.second) == "row_group_size_bytes" && !value.empty() &&
		    value.find_first_not_of("0123456789") == std::string::npos) {
			value += " bytes";
		}
		result.emplace_back(mapping.second, value);
	}
	return result;
}

std::string UnshreddedVariants(const IcebergSchema &schema, const std::map<std::string, std::string> &properties) {
	auto shred = properties.find("write.parquet.shred-variants");
	auto shred_variants = shred != properties.end() && (Lower(shred->second) == "true" || shred->second == "1");
	std::string unshredded;
	if (!shred_variants) {
		for (auto &column : schema.columns) {
			if (column.type == "variant") {
				unshredded += (unshredded.empty() ? "" : ", ") + SQLString(column.name) + ": 'VARIANT'";
			}
		}
	}
	return unshredded.empty() ? std::string() : "{" + unshredded + "}";
}

std::string ColumnStatisticsSQL(const std::map<std::string, std::map<std::string, std::string>> &statistics) {
	std::string result;
	for (auto &column : statistics) {
		std::string values;
		for (auto &entry : column.second) {
			values += (values.empty() ? "" : ", ") + SQLString(entry.first) + ": " + SQLString(entry.second);
		}
		result += (result.empty() ? "" : ", ") + SQLString(column.first) + ": MAP {" + values + "}";
	}
	return "CAST(MAP {" + result + "} AS MAP(VARCHAR, MAP(VARCHAR, VARCHAR)))";
}

//! The partition tuple of a file written with the spec of a table, as SQL
std::string PartitionTupleSQL(const IcebergTableWrite &table, const IcebergDataFileWritten &file) {
	if (table.spec.fields.empty()) {
		return "{'__duckdb_empty_struct_marker': NULL::INTEGER}";
	}
	if (file.partition.size() != table.spec.fields.size()) {
		throw InternalException("The data file " + file.path + " has no value for every partition field");
	}
	std::string result;
	for (idx_t i = 0; i < table.spec.fields.size(); i++) {
		auto &field = table.spec.fields[i];
		auto &value = file.partition[i];
		result += (result.empty() ? "" : ", ") + SQLString(field.name) + ": CAST(" +
		          (value ? SQLString(*value) : std::string("NULL")) + " AS " +
		          PartitionResultType(field, table.PartitionSchema()) + ")";
	}
	return "{" + result + "}";
}

std::string DataFilesRelation(Context &context, const IcebergTableWrite &table,
                              const std::vector<IcebergDataFileWritten> &files) {
	auto metrics = DataMetricsFields(table);
	auto &factory = context.GetFactory();
	std::string rows;
	for (auto &file : files) {
		rows += (rows.empty() ? "" : ", ") + std::string("(") + SQLString(file.path) + ", " +
		        std::to_string(file.record_count) + ", " + std::to_string(file.file_size) + ", " +
		        file.column_statistics + ", " + PartitionTupleSQL(table, file) + ", " +
		        (file.referenced_data_file ? SQLString(*file.referenced_data_file) : std::string("NULL")) +
		        "::VARCHAR, " + BoundsMap(factory, metrics, file, false) + ", " +
		        BoundsMap(factory, metrics, file, true) + ", " + SQLString(file.file_format) + ", " +
		        (file.content_offset ? std::to_string(*file.content_offset) : std::string("NULL")) + "::BIGINT, " +
		        (file.content_size_in_bytes ? std::to_string(*file.content_size_in_bytes) : std::string("NULL")) +
		        "::BIGINT)";
	}
	return "(SELECT * FROM (VALUES " + rows +
	       ") t(file_path, record_count, file_size, column_statistics, "
	       "partition_tuple, referenced_data_file, lower_bounds, upper_bounds, file_format, content_offset, "
	       "content_size_in_bytes))";
}

std::string ParquetWriteOptions(const IcebergSchema &schema, const std::map<std::string, std::string> &properties) {
	// geometries are written as Parquet's own GEOMETRY type alone, which holds any coordinate system
	std::string result = "FORMAT parquet, FIELD_IDS " + ParquetFieldIds(schema) + ", GEOPARQUET_VERSION 'NONE'";
	for (auto &option : ParquetPropertyOptions(schema, properties)) {
		result += ", " + option.first + " " + SQLString(option.second);
	}
	auto unshredded = UnshreddedVariants(schema, properties);
	if (!unshredded.empty()) {
		result += ", SHREDDING " + unshredded;
	}
	return result;
}

std::optional<ColumnDataCollection> CastToTableTypes(Factory &factory, const ColumnDataCollection &rows,
                                                     const std::vector<LogicalType> &row_types,
                                                     const IcebergSchema &schema) {
	std::vector<LogicalType> types;
	std::vector<bool> cast;
	for (idx_t i = 0; i < row_types.size(); i++) {
		auto &column = schema.columns[i];
		auto type = DuckDBType(factory, column);
		cast.push_back(!DuckDBTypeSQL(column) && type != row_types[i]);
		types.push_back(cast.back() ? std::move(type) : row_types[i].Copy());
	}
	if (std::find(cast.begin(), cast.end(), true) == cast.end()) {
		return std::nullopt;
	}
	ColumnDataCollection result(factory, types);
	auto append = result.CreateAppendState();
	auto shared = rows.CreateSharedScanState();
	auto worker = rows.CreateWorkerScanState();
	DataChunk input(factory, row_types);
	DataChunk output(factory, types);
	while (rows.Scan(shared, worker, input)) {
		output.Clear();
		for (idx_t i = 0; i < types.size(); i++) {
			auto target = output.GetVector(i);
			if (cast[i]) {
				input.GetVector(i).Cast(factory, target);
			} else {
				target.Reference(input.GetVector(i));
			}
		}
		result.Append(append, output);
	}
	return result;
}

//! Whether the column or one of its children has a fixed type
bool HasFixed(const IcebergColumn &column) {
	if (StartsWith(column.type, "fixed")) {
		return true;
	}
	for (auto &child : column.children) {
		if (HasFixed(child)) {
			return true;
		}
	}
	return false;
}

//! The column with its fixed types as binary
IcebergColumn FixedAsBinary(IcebergColumn column) {
	if (StartsWith(column.type, "fixed")) {
		column.type = "binary";
	}
	for (auto &child : column.children) {
		child = FixedAsBinary(std::move(child));
	}
	return column;
}

//! The expression of a write column: the column, cast to the type of the table when `cast` is set
std::string WriteColumnSQL(const IcebergColumn &column, bool cast) {
	auto name = SQLIdentifier(column.name);
	// a type SQL can't spell is the one the rows already have
	auto type = WrittenTypeSQL(column);
	// a geography in OGC:CRS84 is always written without its coordinate system
	cast = cast || HasDefaultCrsGeography(column);
	if (type && HasFixed(column)) {
		// as the original, a fixed value is cast to BLOB and back, which checks its length: a conversion of a nested
		// value, e.g. from JSON, builds the fixed values of its children without that cast
		auto binary = DuckDBTypeSQL(FixedAsBinary(column));
		if (binary) {
			return "CAST(CAST(" + name + " AS " + *binary + ") AS " + *type + ")";
		}
	}
	return cast && type ? "CAST(" + name + " AS " + *type + ")" : name;
}

std::string CastToSchema(const IcebergSchema &schema) {
	std::string result;
	for (auto &column : schema.columns) {
		// a type SQL can't spell is the one the rows already have, see CastToTableTypes
		auto expression = WriteColumnSQL(column, true);
		auto name = SQLIdentifier(column.name);
		result += (result.empty() ? "" : ", ") + (expression == name ? name : expression + " AS " + name);
	}
	return result;
}

std::string ManifestEntriesQuery(const IcebergTableWrite &table, int64_t snapshot_id, const std::string &files,
                                 bool deletes, std::optional<int64_t> data_sequence_number) {
	// the metrics of a delete file are those of its file_path and pos, which are optional
	std::vector<MetricsField> metrics;
	if (!deletes) {
		metrics = DataMetricsFields(table);
	}
	std::string data_file = "{'file_path': file_path, 'file_format': file_format, 'partition': "
	                        "partition_tuple, "
	                        "'record_count': record_count::BIGINT, 'file_size_in_bytes': "
	                        "file_size::BIGINT";
	data_file += ", 'column_sizes': " + MetricsMap(metrics, "column_size_bytes");
	data_file += ", 'value_counts': " + MetricsMap(metrics, "num_values");
	data_file += ", 'null_value_counts': " + MetricsMap(metrics, "null_count");
	data_file += ", 'nan_value_counts': " + MetricsMap(metrics, "nan_count");
	auto sort_order_id = table.sort_order_id && !deletes ? std::to_string(*table.sort_order_id) : "NULL";
	data_file += ", 'lower_bounds': lower_bounds, 'upper_bounds': upper_bounds"
	             ", 'split_offsets': NULL::BIGINT[], 'equality_ids': "
	             "NULL::INTEGER[], 'sort_order_id': " +
	             sort_order_id +
	             "::INTEGER"
	             ", 'content': " +
	             std::string(deletes ? "1, 'referenced_data_file': referenced_data_file::VARCHAR"
	                                 : "0, 'referenced_data_file': NULL::VARCHAR");
	if (table.format_version >= 3) {
		data_file += ", 'first_row_id': NULL::BIGINT, 'content_offset': content_offset::BIGINT"
		             ", 'content_size_in_bytes': content_size_in_bytes::BIGINT";
	}
	data_file += "}";
	return "SELECT 1::INTEGER AS status, " + std::to_string(snapshot_id) + "::BIGINT AS snapshot_id, " +
	       (data_sequence_number ? std::to_string(*data_sequence_number) : std::string("NULL")) +
	       "::BIGINT AS sequence_number, "
	       "NULL::BIGINT AS file_sequence_number, " +
	       data_file + " AS data_file FROM " + files;
}

//! The fields of a partition spec as the JSON array a manifest's metadata holds
std::string PartitionFieldsJSON(const IcebergPartitionSpec &spec) {
	auto json = PartitionSpecJSON(spec);
	auto start = json.find('[');
	return json.substr(start, json.rfind(']') - start + 1);
}

//! The CODEC option of the Avro COPY for `write.manifest.compression-codec`: deflate unless it says none
static std::string ManifestCodecOption(const IcebergTableWrite &table) {
	auto entry = table.properties.find("write.manifest.compression-codec");
	auto codec = entry == table.properties.end() ? std::string("deflate") : Lower(entry->second);
	if (codec.empty() || codec == "gzip" || codec == "deflate") {
		return ", CODEC 'deflate'";
	}
	if (codec == "none" || codec == "null" || codec == "uncompressed") {
		return std::string();
	}
	throw NotImplementedException("Unsupported value '" + entry->second +
	                              "' for 'write.manifest.compression-codec'; supported: 'gzip'/'deflate' and "
	                              "'none'/'uncompressed'");
}

std::string ManifestCopyOptions(const IcebergTableWrite &table, bool deletes) {
	std::string partition_ids;
	for (auto &field : table.spec.fields) {
		partition_ids += SQLString(field.name) + ": " + FieldIdLiteral(field.field_id, true) + ", ";
	}
	std::string data_file =
	    "'file_path': " + FieldIdLiteral(100, false) + ", 'file_format': " + FieldIdLiteral(101, false) +
	    ", 'partition': {" + partition_ids + "'__duckdb_field_id': 102, '__duckdb_nullable': false}" +
	    ", 'record_count': " + FieldIdLiteral(103, false) + ", 'file_size_in_bytes': " + FieldIdLiteral(104, false) +
	    ", 'column_sizes': " + FieldIdsForMap(108, 117, 118) + ", 'value_counts': " + FieldIdsForMap(109, 119, 120) +
	    ", 'null_value_counts': " + FieldIdsForMap(110, 121, 122) +
	    ", 'nan_value_counts': " + FieldIdsForMap(137, 138, 139) +
	    ", 'lower_bounds': " + FieldIdsForMap(125, 126, 127) + ", 'upper_bounds': " + FieldIdsForMap(128, 129, 130) +
	    ", 'split_offsets': " + FieldIdsForList(132, 133) + ", 'equality_ids': " + FieldIdsForList(135, 136) +
	    ", 'sort_order_id': " + FieldIdLiteral(140, true) + ", 'content': " + FieldIdLiteral(134, false) +
	    ", 'referenced_data_file': " + FieldIdLiteral(143, true);
	if (table.format_version >= 3) {
		data_file += ", 'first_row_id': " + FieldIdLiteral(142, true) +
		             ", 'content_offset': " + FieldIdLiteral(144, true) +
		             ", 'content_size_in_bytes': " + FieldIdLiteral(145, true);
	}
	auto field_ids = "{'status': " + FieldIdLiteral(0, false) + ", 'snapshot_id': 1, 'sequence_number': 3" +
	                 ", 'file_sequence_number': 4, 'data_file': {" + data_file +
	                 ", '__duckdb_field_id': 2, '__duckdb_nullable': false}}";
	auto metadata = "{'schema': " + SQLString(SchemaToJSON(table.schema)) +
	                ", 'schema-id': " + SQLString(std::to_string(table.schema.schema_id)) +
	                ", 'partition-spec': " + SQLString(PartitionFieldsJSON(table.spec)) +
	                ", 'partition-spec-id': " + SQLString(std::to_string(table.spec.spec_id)) +
	                ", 'format-version': " + SQLString(std::to_string(table.format_version)) +
	                ", 'content': " + SQLString(deletes ? "deletes" : "data") + "}";
	return "FORMAT avro, ROOT_NAME 'manifest_entry', FIELD_IDS " + field_ids + ", METADATA " + metadata +
	       ", SANITIZE_FIELD_NAMES true" + ManifestCodecOption(table);
}

static std::string PartitionSummariesSQL(const std::vector<IcebergPartitionSummary> &summaries);

//! `previous_positions`: the position of each manifest in the manifest list of the snapshot before.
//! `previous_columns`: the columns of that list. `previous_source`: the relation its rows are read from, read_avro of
//! `previous_list` when empty
std::string ManifestListQuery(const IcebergTableWrite &table, const std::vector<IcebergWrittenManifest> &manifests,
                              const std::string &previous_list, const std::set<std::string> &replaced,
                              const std::optional<std::map<std::string, int64_t>> &previous_row_ids,
                              const std::map<std::string, int64_t> &previous_positions,
                              const std::set<std::string> &previous_columns, const std::string &previous_source = "") {
	std::string rows;
	if (!previous_list.empty()) {
		// the manifests of the snapshot before stay in the new one
		static const std::pair<const char *, const char *> COLUMNS[] = {
		    {"manifest_path", "VARCHAR"},
		    {"manifest_length", "BIGINT"},
		    {"partition_spec_id", "INTEGER"},
		    {"added_snapshot_id", "BIGINT"},
		    {"added_files_count", "INTEGER"},
		    {"existing_files_count", "INTEGER"},
		    {"deleted_files_count", "INTEGER"},
		    {"added_rows_count", "BIGINT"},
		    {"existing_rows_count", "BIGINT"},
		    {"deleted_rows_count", "BIGINT"},
		    {"partitions", "STRUCT(contains_null BOOLEAN, contains_nan BOOLEAN, "
		                   "lower_bound BLOB, upper_bound BLOB)[]"},
		    {"content", "INTEGER"},
		    {"sequence_number", "BIGINT"},
		    {"min_sequence_number", "BIGINT"},
		    {"first_row_id", "BIGINT"}};
		for (auto &column : COLUMNS) {
			if (std::string(column.first) == "first_row_id") {
				if (table.format_version < 3) {
					continue;
				}
				if (previous_row_ids) {
					std::string cases;
					for (auto &row_id : *previous_row_ids) {
						cases += " WHEN " + SQLString(row_id.first) + " THEN " + std::to_string(row_id.second);
					}
					rows += ", " + (cases.empty() ? std::string("NULL") : "CASE l.manifest_path" + cases + " END") +
					        "::BIGINT AS first_row_id";
					continue;
				}
			}
			auto name = SQLIdentifier(column.first);
			// a field the list omits is read as the original reads it (storage/metadata/avro/
			// iceberg_manifest_list_reader.cpp:123-134): a v1 list has DATA content and sequence numbers 0, and an
			// optional field is NULL. It is selected from the list, qualified, so that it never names its own alias.
			std::string value = "l." + name;
			if (!previous_columns.count(column.first)) {
				auto v1_default = std::string(column.first) == "content" ||
				                  std::string(column.first) == "sequence_number" ||
				                  std::string(column.first) == "min_sequence_number";
				value = v1_default ? "0" : "NULL";
			}
			rows += (rows.empty() ? "SELECT " : ", ") + std::string("CAST(") + value + " AS " + column.second +
			        ") AS " + name;
		}
		std::string positions;
		for (auto &entry : previous_positions) {
			positions += " WHEN " + SQLString(entry.first) + " THEN " + std::to_string(entry.second);
		}
		rows += ", 0 AS __list_part, " +
		        (positions.empty() ? std::string("NULL") : "CASE l.manifest_path" + positions + " END") +
		        "::BIGINT AS __list_position FROM " +
		        (previous_source.empty() ? "read_avro(" + SQLString(previous_list) + ")" : previous_source) + " l";
		std::string conditions;
		if (!replaced.empty()) {
			std::string paths;
			for (auto &path : replaced) {
				paths += (paths.empty() ? "" : ", ") + SQLString(path);
			}
			conditions = "l.manifest_path NOT IN (" + paths + ")";
		}
		// as Iceberg Java, a manifest whose files earlier snapshots all deleted is not carried forward: the snapshot
		// that deleted them still lists it. Manifests with unknown counts stay.
		if (previous_columns.count("added_files_count") && previous_columns.count("existing_files_count")) {
			conditions += std::string(conditions.empty() ? "" : " AND ") +
			              "coalesce(l.added_files_count <> 0 OR l.existing_files_count <> 0, true)";
		}
		if (!conditions.empty()) {
			rows += " WHERE " + conditions;
		}
	}
	int64_t position = 0;
	for (auto &manifest : manifests) {
		std::string row = "SELECT " + SQLString(manifest.path) + " AS manifest_path, " +
		                  std::to_string(manifest.length) + "::BIGINT AS manifest_length, " +
		                  std::to_string(manifest.partition_spec_id) + "::INTEGER AS partition_spec_id, " +
		                  std::to_string(manifest.snapshot_id) + "::BIGINT AS added_snapshot_id, " +
		                  std::to_string(manifest.added_files) + "::INTEGER AS added_files_count, " +
		                  std::to_string(manifest.existing_files) + "::INTEGER AS existing_files_count, " +
		                  std::to_string(manifest.deleted_files) + "::INTEGER AS deleted_files_count, " +
		                  std::to_string(manifest.added_rows) + "::BIGINT AS added_rows_count, " +
		                  std::to_string(manifest.existing_rows) + "::BIGINT AS existing_rows_count, " +
		                  std::to_string(manifest.deleted_rows) + "::BIGINT AS deleted_rows_count, " +
		                  PartitionSummariesSQL(manifest.partitions) + " AS partitions, " +
		                  std::to_string(manifest.content) + "::INTEGER AS content, " +
		                  std::to_string(manifest.sequence_number) + "::BIGINT AS sequence_number, " +
		                  std::to_string(manifest.min_sequence_number) + "::BIGINT AS min_sequence_number";
		if (table.format_version >= 3) {
			row += ", " + (manifest.first_row_id ? std::to_string(*manifest.first_row_id) : std::string("NULL")) +
			       "::BIGINT AS first_row_id";
		}
		auto replaced_position = previous_positions.find(manifest.replaces);
		if (!manifest.replaces.empty() && replaced_position != previous_positions.end()) {
			// a rewritten manifest takes the place of the one it replaces, as the original writes it
			row += ", 0 AS __list_part, " + std::to_string(replaced_position->second) + "::BIGINT AS __list_position";
		} else {
			row += ", 1 AS __list_part, " + std::to_string(++position) + "::BIGINT AS __list_position";
		}
		rows += (rows.empty() ? "" : " UNION ALL ") + row;
	}
	if (rows.empty()) {
		// a snapshot without manifests, e.g. of a CREATE OR REPLACE TABLE ... AS of no rows: an empty list
		std::string empty =
		    "SELECT NULL::VARCHAR AS manifest_path, NULL::BIGINT AS manifest_length, NULL::INTEGER AS "
		    "partition_spec_id, NULL::BIGINT AS added_snapshot_id, NULL::INTEGER AS added_files_count, "
		    "NULL::INTEGER AS existing_files_count, NULL::INTEGER AS deleted_files_count, NULL::BIGINT "
		    "AS added_rows_count, NULL::BIGINT AS existing_rows_count, NULL::BIGINT AS "
		    "deleted_rows_count, " +
		    PartitionSummariesSQL({}) +
		    " AS partitions, NULL::INTEGER AS content, NULL::BIGINT AS sequence_number, NULL::BIGINT AS "
		    "min_sequence_number";
		if (table.format_version >= 3) {
			empty += ", NULL::BIGINT AS first_row_id";
		}
		return empty + " LIMIT 0";
	}
	// the branches of a UNION ALL come out in any order: the manifests of the snapshot before keep theirs, and the
	// new ones follow, in the order they were written
	return "SELECT * EXCLUDE (__list_part, __list_position) FROM (" + rows + ") ORDER BY __list_part, __list_position";
}

std::string ManifestListCopyOptions(const IcebergTableWrite &table) {
	auto partitions =
	    "{'list': {'contains_null': " + FieldIdLiteral(509, false) + ", 'contains_nan': " + FieldIdLiteral(518, true) +
	    ", 'lower_bound': " + FieldIdLiteral(510, true) + ", 'upper_bound': " + FieldIdLiteral(511, true) +
	    ", '__duckdb_field_id': 508, '__duckdb_nullable': false}, "
	    "'__duckdb_field_id': 507}";
	auto counts_nullable = table.format_version == 1;
	std::string field_ids =
	    "{'manifest_path': " + FieldIdLiteral(500, false) + ", 'manifest_length': " + FieldIdLiteral(501, false) +
	    ", 'partition_spec_id': " + FieldIdLiteral(502, false) +
	    ", 'added_snapshot_id': " + FieldIdLiteral(503, false) +
	    ", 'added_files_count': " + FieldIdLiteral(504, counts_nullable) +
	    ", 'existing_files_count': " + FieldIdLiteral(505, counts_nullable) +
	    ", 'deleted_files_count': " + FieldIdLiteral(506, counts_nullable) +
	    ", 'added_rows_count': " + FieldIdLiteral(512, counts_nullable) +
	    ", 'existing_rows_count': " + FieldIdLiteral(513, counts_nullable) +
	    ", 'deleted_rows_count': " + FieldIdLiteral(514, counts_nullable) + ", 'partitions': " + partitions +
	    ", 'content': " + FieldIdLiteral(517, false) + ", 'sequence_number': " + FieldIdLiteral(515, false) +
	    ", 'min_sequence_number': " + FieldIdLiteral(516, false);
	if (table.format_version >= 3) {
		field_ids += ", 'first_row_id': " + FieldIdLiteral(520, true);
	}
	field_ids += "}";
	return "FORMAT avro, ROOT_NAME 'manifest_file', FIELD_IDS " + field_ids + ", SANITIZE_FIELD_NAMES true" +
	       ManifestCodecOption(table);
}

std::string SnapshotJSON(const IcebergNewSnapshot &snapshot, int32_t format_version) {
	std::string summary = "\"operation\": " + JsonQuote(snapshot.operation);
	for (auto &entry : snapshot.summary) {
		summary += ", " + JsonQuote(entry.first) + ": " + JsonQuote(entry.second);
	}
	std::string result = "{\"snapshot-id\": " + std::to_string(snapshot.snapshot_id);
	if (snapshot.parent_snapshot_id) {
		result += ", \"parent-snapshot-id\": " + std::to_string(*snapshot.parent_snapshot_id);
	}
	result += ", \"sequence-number\": " + std::to_string(snapshot.sequence_number) +
	          ", \"timestamp-ms\": " + std::to_string(snapshot.timestamp_ms);
	if (snapshot.root_manifest) {
		result += ", \"root-manifest\": " + JsonQuote(*snapshot.root_manifest) +
		          ", \"root-size-in-bytes\": " + std::to_string(snapshot.root_size_in_bytes);
	} else {
		result += ", \"manifest-list\": " + JsonQuote(snapshot.manifest_list);
	}
	result += ", \"summary\": {" + summary + "}" + ", \"schema-id\": " + std::to_string(snapshot.schema_id);
	if (format_version >= 3) {
		result += ", \"first-row-id\": " + std::to_string(snapshot.first_row_id) +
		          ", \"added-rows\": " + std::to_string(snapshot.added_rows);
	}
	return result + "}";
}

//! The partition summaries of the files of a manifest: per field of the spec, whether a value is NULL or NaN, and the
//! bounds of the values
static std::vector<IcebergPartitionSummary> PartitionSummaries(Connection &connection, const IcebergTableWrite &table,
                                                               const std::string &files,
                                                               const ColumnDataCollection *collection,
                                                               const std::string &collection_name) {
	std::vector<IcebergPartitionSummary> result;
	if (table.spec.fields.empty()) {
		return result;
	}
	std::vector<std::string> types;
	std::string select;
	for (auto &field : table.spec.fields) {
		auto type = PartitionResultIcebergType(field, table.PartitionSchema());
		types.push_back(type);
		auto value = "partition_tuple." + SQLIdentifier(field.name);
		auto floating = type == "float" || type == "double";
		auto valid = floating ? value + " IS NOT NULL AND NOT isnan(" + value + ")" : value + " IS NOT NULL";
		// the bounds as text EncodeBound parses, temporal values as their numbers
		std::string text = value + "::VARCHAR";
		if (type == "date") {
			text = "(" + value + "::DATE - DATE '1970-01-01')::VARCHAR";
		} else if (type == "timestamp" || type == "timestamptz") {
			text = "epoch_us(" + value + ")::VARCHAR";
		} else if (type == "timestamp_ns" || type == "timestamptz_ns") {
			text = "epoch_ns(" + value + ")::VARCHAR";
		} else if (type == "binary" || StartsWith(type, "fixed")) {
			text = "hex(" + value + ")";
		}
		// Iceberg orders -0 before +0, which SQL ties: the sign breaks the tie
		auto order = floating ? "{'v': " + value + ", 's': NOT signbit(" + value + ")}" : value;
		select += std::string(select.empty() ? "" : ", ") + "bool_or(" + value + " IS NULL), " +
		          (floating ? "coalesce(bool_or(isnan(" + value + ")), false)" : std::string("false")) + ", arg_min(" +
		          text + ", " + order + ") FILTER (WHERE " + valid + "), arg_max(" + text + ", " + order +
		          ") FILTER (WHERE " + valid + ")";
	}
	// Iceberg compares UUIDs as two signed longs, DuckDB as unsigned bytes: when the lowest or highest values of the
	// two orders differ, no summary holds for both, and the manifest gets none
	std::string uuid_checks;
	for (idx_t i = 0; i < types.size(); i++) {
		if (types[i] != "uuid") {
			continue;
		}
		auto value = "partition_tuple." + SQLIdentifier(table.spec.fields[i].name);
		auto hex = "replace(" + value + "::VARCHAR, '-', '')";
		auto flip = [&](const std::string &digit) {
			return "translate(" + digit + ", '0123456789abcdef', '89abcdef01234567')";
		};
		auto signed_key = flip("substr(" + hex + ", 1, 1)") + " || substr(" + hex + ", 2, 15) || " +
		                  flip("substr(" + hex + ", 17, 1)") + " || substr(" + hex + ", 18, 15)";
		uuid_checks += " AND coalesce(arg_min(" + value + ", " + signed_key + ") = min(" + value + ") AND arg_max(" +
		               value + ", " + signed_key + ") = max(" + value + "), true)";
	}
	if (!uuid_checks.empty()) {
		select += ", true" + uuid_checks;
	}
	auto statements = connection.ParseSQL("SELECT " + select + " FROM " + files);
	auto statement = statements.Next();
	if (collection) {
		statement.AddCollection(collection_name, *collection);
	}
	auto rows = FetchAll(connection.Execute(statement));
	if (rows.empty()) {
		return result;
	}
	auto &row = rows[0];
	if (!uuid_checks.empty()) {
		auto &orders_agree = row[types.size() * 4];
		if (orders_agree.IsNull() || !orders_agree.Get<bool>()) {
			return result;
		}
	}
	for (idx_t i = 0; i < types.size(); i++) {
		IcebergPartitionSummary summary;
		auto &type = types[i];
		summary.contains_null = !row[i * 4].IsNull() && row[i * 4].Get<bool>();
		if (!row[i * 4 + 1].IsNull()) {
			summary.contains_nan = row[i * 4 + 1].Get<bool>();
		}
		auto encode = [&](const Value &text, bool upper) -> std::optional<std::string> {
			if (text.IsNull()) {
				return std::nullopt;
			}
			auto string = text.ToText();
			try {
				if (type == "date") {
					return LittleEndian<int32_t>(static_cast<int32_t>(std::stoll(string)));
				}
				if (StartsWith(type, "timestamp")) {
					return LittleEndian<int64_t>(std::stoll(string));
				}
			} catch (std::exception &) {
				return std::nullopt;
			}
			if (type == "string") {
				return TruncateStringBytes(string, 16, upper);
			}
			MetricsField field {0, std::string(), type == "float" || type == "double", "full", type};
			return EncodeBound(field, string, upper);
		};
		summary.lower_bound = encode(row[i * 4 + 2], false);
		summary.upper_bound = encode(row[i * 4 + 3], true);
		// null bounds say a field holds only nulls and NaNs: when a bound of other values is unavailable, the
		// manifest gets no summaries at all, as a partial list would lose the positions of the fields
		if ((!row[i * 4 + 2].IsNull() && !summary.lower_bound) || (!row[i * 4 + 3].IsNull() && !summary.upper_bound)) {
			return {};
		}
		result.push_back(std::move(summary));
	}
	return result;
}

//! The partition summaries of a manifest as a SQL list
static std::string PartitionSummariesSQL(const std::vector<IcebergPartitionSummary> &summaries) {
	constexpr const char *TYPE = "STRUCT(contains_null BOOLEAN, contains_nan BOOLEAN, lower_bound BLOB, "
	                             "upper_bound BLOB)[]";
	if (summaries.empty()) {
		return std::string("NULL::") + TYPE;
	}
	std::string result;
	for (auto &summary : summaries) {
		result += std::string(result.empty() ? "" : ", ") +
		          "{'contains_null': " + (summary.contains_null ? "true" : "false") + ", 'contains_nan': " +
		          (summary.contains_nan ? (*summary.contains_nan ? "true" : "false") : "NULL::BOOLEAN") +
		          ", 'lower_bound': " + (summary.lower_bound ? BlobLiteral(*summary.lower_bound) : "NULL::BLOB") +
		          ", 'upper_bound': " + (summary.upper_bound ? BlobLiteral(*summary.upper_bound) : "NULL::BLOB") + "}";
	}
	return "[" + result + "]::" + TYPE;
}

//! The directory of the metadata files of a table: its write.metadata.path, as the original's GetMetadataPath, or the
//! metadata directory of its location
static std::string MetadataDirectory(const std::string &location,
                                     const std::map<std::string, std::string> &properties) {
	auto entry = properties.find("write.metadata.path");
	if (entry != properties.end()) {
		return entry->second;
	}
	return JoinPath(location, "metadata");
}

IcebergWrittenManifest WriteDataManifest(Context &context, Connection &connection, const IcebergTableWrite &table,
                                         int64_t snapshot_id, int64_t sequence_number, const std::string &files,
                                         const ColumnDataCollection *collection, const std::string &collection_name,
                                         bool deletes, std::optional<int64_t> data_sequence_number) {
	IcebergWrittenManifest result;
	result.path = JoinPath(MetadataDirectory(table.location, table.properties), GenerateUUID() + "-m0.avro");
	auto sql = "COPY (" + ManifestEntriesQuery(table, snapshot_id, files, deletes, data_sequence_number) + ") TO " +
	           SQLString(result.path) + " (" + ManifestCopyOptions(table, deletes) + ")";
	auto statements = connection.ParseSQL(sql);
	auto statement = statements.Next();
	if (collection) {
		statement.AddCollection(collection_name, *collection);
	}
	FetchAll(connection.Execute(statement));
	result.partitions = PartitionSummaries(connection, table, files, collection, collection_name);
	result.length = static_cast<int64_t>(FileSize(context, result.path));
	result.snapshot_id = snapshot_id;
	result.partition_spec_id = table.spec.spec_id;
	result.sequence_number = sequence_number;
	result.min_sequence_number = sequence_number;
	result.content = deletes ? 1 : 0;
	return result;
}

//! `rows` as a collection of their types
static ColumnDataCollection RowsCollection(Factory &factory, const IcebergNamedRows &rows) {
	ColumnDataCollection result(factory, rows.types);
	auto append = result.CreateAppendState();
	DataChunk chunk(factory, rows.types);
	auto capacity = chunk.GetCapacity();
	for (idx_t start = 0; start < rows.rows.size(); start += capacity) {
		auto count = std::min<idx_t>(capacity, rows.rows.size() - start);
		chunk.Clear();
		for (idx_t c = 0; c < rows.types.size(); c++) {
			auto vector = chunk.GetVector(c);
			vector.SetSize(count);
			for (idx_t r = 0; r < count; r++) {
				vector.SetValue(r, rows.rows[start + r][c]);
			}
		}
		result.Append(append, chunk);
	}
	return result;
}

std::shared_ptr<const IcebergNamedRows>
WriteManifestList(Connection &connection, const IcebergTableWrite &table,
                  const std::vector<IcebergWrittenManifest> &manifests, const std::string &path,
                  const std::string &previous_list, const std::set<std::string> &replaced,
                  const std::optional<std::map<std::string, int64_t>> &previous_row_ids,
                  const IcebergNamedRows *previous_rows, bool keep_rows) {
	static constexpr const char *PREVIOUS_LIST = "__iceberg_previous_manifest_list";
	static constexpr const char *NEW_LIST = "__iceberg_manifest_list";
	if (previous_list.empty() || (previous_rows && !previous_rows->Find("manifest_path"))) {
		previous_rows = nullptr;
	}
	// the manifests of the snapshot before, in the order of its list: a scan of one file without ORDER BY returns its
	// rows in file order (insertion order is preserved)
	std::map<std::string, int64_t> previous_positions;
	if (previous_rows) {
		auto path_column = *previous_rows->Find("manifest_path");
		for (auto &row : previous_rows->rows) {
			previous_positions.emplace(GetText(row[path_column]), static_cast<int64_t>(previous_positions.size()));
		}
	} else if (!previous_list.empty()) {
		auto rows =
		    FetchAll(connection.Execute("SELECT manifest_path FROM read_avro(" + SQLString(previous_list) + ")"));
		for (auto &row : rows) {
			previous_positions.emplace(GetText(row[0]), static_cast<int64_t>(previous_positions.size()));
		}
	}
	std::set<std::string> previous_columns;
	if (previous_rows) {
		previous_columns.insert(previous_rows->names.begin(), previous_rows->names.end());
	} else if (!previous_list.empty()) {
		for (auto &row : FetchAll(connection.Execute("SELECT column_name FROM (DESCRIBE SELECT * FROM read_avro(" +
		                                             SQLString(previous_list) + "))"))) {
			previous_columns.insert(GetText(row[0]));
		}
	}
	auto query = ManifestListQuery(table, manifests, previous_list, replaced, previous_row_ids, previous_positions,
	                               previous_columns, previous_rows ? PREVIOUS_LIST : "");
	auto &factory = connection.GetFactory();
	std::optional<ColumnDataCollection> previous;
	if (previous_rows) {
		previous.emplace(RowsCollection(factory, *previous_rows));
	}
	auto parse = [&](const std::string &sql) {
		auto statement = connection.ParseSQL(sql).Next();
		if (previous) {
			statement.AddCollection(PREVIOUS_LIST, *previous, previous_rows->names);
		}
		return statement;
	};
	auto copy_options = " (" + ManifestListCopyOptions(table) + ")";
	if (!keep_rows) {
		FetchAll(connection.Execute(parse("COPY (" + query + ") TO " + SQLString(path) + copy_options)));
		return nullptr;
	}
	// the rows of the new list are kept, and written as they are kept
	auto result = connection.Execute(parse(query));
	auto rows = std::make_shared<IcebergNamedRows>();
	auto schema = result.GetSchema();
	for (idx_t i = 0; i < schema.GetFieldCount(); i++) {
		rows->names.emplace_back(schema.GetFieldName(i));
		rows->types.push_back(schema.GetFieldType(i));
	}
	rows->rows = FetchAll(std::move(result));
	auto written = RowsCollection(factory, *rows);
	auto statement =
	    connection.ParseSQL("COPY (SELECT * FROM " + std::string(NEW_LIST) + ") TO " + SQLString(path) + copy_options)
	        .Next();
	statement.AddCollection(NEW_LIST, written, rows->names);
	FetchAll(connection.Execute(statement));
	return rows;
}

//! `row_id` moved by `delta`, which must stay a BIGINT
static int64_t MoveRowId(int64_t row_id, int64_t delta) {
	if ((delta > 0 && row_id > std::numeric_limits<int64_t>::max() - delta) ||
	    (delta < 0 && row_id < std::numeric_limits<int64_t>::min() - delta)) {
		throw InvalidConfigurationException("Iceberg row ID allocation exceeds the nonnegative BIGINT range");
	}
	return row_id + delta;
}

std::optional<std::map<std::string, int64_t>>
PreviousManifestRowIds(Connection &connection, const std::string &previous_list, const std::set<std::string> &replaced,
                       int64_t &next_row_id, const IcebergNamedRows *previous_rows) {
	if (previous_list.empty()) {
		return std::nullopt;
	}
	if (previous_rows) {
		auto path_column = previous_rows->Find("manifest_path");
		auto content_column = previous_rows->Find("content");
		auto added_column = previous_rows->Find("added_rows_count");
		auto existing_column = previous_rows->Find("existing_rows_count");
		if (previous_rows->Find("first_row_id")) {
			return std::nullopt;
		}
		if (path_column && content_column && added_column && existing_column) {
			std::map<std::string, int64_t> result;
			for (auto &row : previous_rows->rows) {
				auto &content = row[*content_column];
				if (content.IsNull() || GetInt(content) != 0) {
					continue;
				}
				auto path = GetText(row[*path_column]);
				if (replaced.count(path)) {
					continue;
				}
				auto &added = row[*added_column];
				auto &existing = row[*existing_column];
				result[path] = next_row_id;
				// a NULL count makes the sum NULL, as the query below adds them
				next_row_id = MoveRowId(next_row_id, added.IsNull()      ? GetInt(added)
				                                     : existing.IsNull() ? GetInt(existing)
				                                                         : MoveRowId(GetInt(added), GetInt(existing)));
			}
			return result;
		}
	}
	auto list = "read_avro(" + SQLString(previous_list) + ")";
	for (auto &row : FetchAll(connection.Execute("SELECT column_name FROM (DESCRIBE SELECT * FROM " + list + ")"))) {
		if (GetText(row[0]) == "first_row_id") {
			return std::nullopt;
		}
	}
	std::map<std::string, int64_t> result;
	auto sql = "SELECT manifest_path, added_rows_count + existing_rows_count FROM " + list + " WHERE content = 0";
	for (auto &row : FetchAll(connection.Execute(sql))) {
		auto path = GetText(row[0]);
		if (replaced.count(path)) {
			continue;
		}
		result[path] = next_row_id;
		next_row_id = MoveRowId(next_row_id, GetInt(row[1]));
	}
	return result;
}

//! The entries of `manifest` as a query of manifest entries, as the original rewrites them: the live entries of the
//! `removed` paths DELETED by `snapshot_id` and the other live ones EXISTING with their sequence numbers and row ids.
//! Earlier DELETED entries are dropped: a tombstone belongs to the snapshot that deleted the file alone. A data file
//! without a row id inherits it from `first_row_id`, the row id of the manifest, if given. Adds them to the counts of
//! `result`.
static std::string RewrittenEntriesQuery(const IcebergTableWrite &table, const IcebergManifestWithEntries &manifest,
                                         const std::string &path, const std::set<std::string> &removed,
                                         int64_t snapshot_id, std::optional<int64_t> first_row_id,
                                         IcebergWrittenManifest &result, const IcebergIdentityShift *shift = nullptr) {
	auto deletes = manifest.manifest.content == ManifestContent::DELETES;
	auto next_row_id = deletes || table.format_version < 3 ? std::nullopt : first_row_id;
	auto shift_sequence = [&](int64_t sequence) {
		return shift && sequence > shift->pending_sequence_number ? sequence + shift->sequence_delta : sequence;
	};
	std::string entries;
	std::optional<int64_t> min_sequence_number;
	for (auto &entry : manifest.entries) {
		auto &file = entry.data_file;
		auto was_deleted = entry.status == EntryStatus::DELETED;
		if (was_deleted && !shift && entry.snapshot_id != snapshot_id) {
			// as the original, only the tombstones of this snapshot stay; they never take inherited row ids, so the
			// live files keep their ranges
			continue;
		}
		auto row_id = file.first_row_id;
		if (!row_id && next_row_id) {
			row_id = next_row_id;
			*next_row_id = MoveRowId(*next_row_id, file.record_count);
		}
		if (shift && row_id && *row_id >= shift->pending_row_id) {
			*row_id = MoveRowId(*row_id, shift->row_id_delta);
		}
		auto is_removed = !was_deleted && removed.count(RemovedFileKey(file)) > 0;
		auto sequence_number = shift_sequence(entry.sequence_number);
		if (was_deleted || is_removed) {
			result.deleted_files++;
			result.deleted_rows += file.record_count;
		} else {
			result.existing_files++;
			result.existing_rows += file.record_count;
			min_sequence_number = std::min(min_sequence_number.value_or(sequence_number), sequence_number);
		}
		auto entry_snapshot = is_removed ? snapshot_id : entry.snapshot_id;
		// a shifted manifest keeps the status of every entry
		auto status = shift ? static_cast<int>(entry.status) : (was_deleted || is_removed ? 2 : 0);
		entries += (entries.empty() ? "" : ", ") + std::string("(") + SQLString(file.file_path) + ", " +
		           (was_deleted ? "true" : "false") + ", " + std::to_string(status) + ", " +
		           std::to_string(entry_snapshot) + ", " + std::to_string(sequence_number) + ", " +
		           std::to_string(shift_sequence(entry.file_sequence_number)) + ", " +
		           (row_id ? std::to_string(*row_id) : std::string("NULL")) + ", " +
		           (file.content_offset ? std::to_string(*file.content_offset) : std::string("NULL")) + "::BIGINT)";
	}
	auto min_sequence = min_sequence_number.value_or(shift_sequence(manifest.manifest.min_sequence_number));
	result.min_sequence_number =
	    result.min_sequence_number == 0 ? min_sequence : std::min(result.min_sequence_number, min_sequence);
	if (entries.empty()) {
		return std::string();
	}
	auto field_type = [&](const std::string &name) -> std::optional<LogicalTypeId> {
		for (auto &field : manifest.data_file_fields) {
			if (field.first == name) {
				return field.second;
			}
		}
		return std::nullopt;
	};
	static const std::pair<const char *, const char *> FIELDS[] = {{"file_path", "VARCHAR"},
	                                                               {"file_format", "VARCHAR"},
	                                                               {"partition", ""},
	                                                               {"record_count", "BIGINT"},
	                                                               {"file_size_in_bytes", "BIGINT"},
	                                                               {"column_sizes", "MAP(INTEGER, BIGINT)"},
	                                                               {"value_counts", "MAP(INTEGER, BIGINT)"},
	                                                               {"null_value_counts", "MAP(INTEGER, BIGINT)"},
	                                                               {"nan_value_counts", "MAP(INTEGER, BIGINT)"},
	                                                               {"lower_bounds", "MAP(INTEGER, BLOB)"},
	                                                               {"upper_bounds", "MAP(INTEGER, BLOB)"},
	                                                               {"split_offsets", "BIGINT[]"},
	                                                               {"equality_ids", "INTEGER[]"},
	                                                               {"sort_order_id", "INTEGER"},
	                                                               {"content", "INTEGER"},
	                                                               {"referenced_data_file", "VARCHAR"},
	                                                               {"first_row_id", "BIGINT"},
	                                                               {"content_offset", "BIGINT"},
	                                                               {"content_size_in_bytes", "BIGINT"}};
	std::string data_file;
	for (auto &field : FIELDS) {
		std::string name = field.first;
		if (table.format_version < 3 &&
		    (name == "first_row_id" || name == "content_offset" || name == "content_size_in_bytes")) {
			continue;
		}
		std::string value;
		if (name == "partition") {
			if (table.spec.fields.empty()) {
				value = "{'__duckdb_empty_struct_marker': NULL::INTEGER}";
			} else {
				for (idx_t i = 0; i < table.spec.fields.size(); i++) {
					auto &partition_field = table.spec.fields[i];
					value += (value.empty() ? "" : ", ") + SQLString(partition_field.name) +
					         ": CAST(struct_extract_at(a.data_file.partition, " + std::to_string(i + 1) + ") AS " +
					         PartitionResultType(partition_field, table.PartitionSchema()) + ")";
				}
				value = "{" + value + "}";
			}
		} else if (name == "first_row_id") {
			value = deletes ? "NULL::BIGINT" : "m.first_row_id::BIGINT";
		} else {
			auto type = field_type(name);
			auto source = "a.data_file." + SQLIdentifier(name);
			if (!type) {
				value = "NULL::" + std::string(field.second);
			} else if (*type == LogicalTypeId::LIST && StartsWith(field.second, "MAP")) {
				value = "CAST(map_from_entries(" + source + ") AS " + field.second + ")";
			} else {
				value = "CAST(" + source + " AS " + field.second + ")";
			}
		}
		data_file += (data_file.empty() ? "" : ", ") + SQLString(name) + ": " + value;
	}
	return "SELECT m.status::INTEGER AS status, m.snapshot_id::BIGINT AS snapshot_id, m.sequence_number::BIGINT "
	       "AS sequence_number, m.file_sequence_number::BIGINT AS file_sequence_number, {" +
	       data_file + "} AS data_file FROM read_avro(" + SQLString(path) + ") a JOIN (VALUES " + entries +
	       ") m(file_path, was_deleted, status, snapshot_id, sequence_number, file_sequence_number, first_row_id, "
	       "content_offset) ON a.data_file.file_path = m.file_path AND (a.status = 2) = m.was_deleted" +
	       // the deletion vectors of a Puffin file share its path
	       (field_type("content_offset") ? " AND a.data_file.content_offset IS NOT DISTINCT FROM m.content_offset"
	                                     : "");
}

IcebergWrittenManifest RewriteManifest(Context &context, Connection &connection, const IcebergTableWrite &table,
                                       const IcebergManifestWithEntries &manifest, const std::string &path,
                                       const std::set<std::string> &removed, int64_t snapshot_id,
                                       std::optional<int64_t> first_row_id) {
	auto deletes = manifest.manifest.content == ManifestContent::DELETES;
	IcebergWrittenManifest result;
	result.path = JoinPath(MetadataDirectory(table.location, table.properties), GenerateUUID() + "-m0.avro");
	result.snapshot_id = snapshot_id;
	result.partition_spec_id = table.spec.spec_id;
	result.content = deletes ? 1 : 0;
	result.partitions = manifest.manifest.partitions;
	result.rewritten = true;
	result.replaces = manifest.manifest.manifest_path;
	// as the original, the replacement keeps the row id of the manifest it replaces
	if (!deletes && table.format_version >= 3) {
		result.first_row_id = first_row_id;
	}
	auto query = RewrittenEntriesQuery(table, manifest, path, removed, snapshot_id, first_row_id, result);
	if (query.empty()) {
		throw InternalException("The manifest " + manifest.manifest.manifest_path + " has no live entries to rewrite");
	}
	auto sql = "COPY (" + query + ") TO " + SQLString(result.path) + " (" + ManifestCopyOptions(table, deletes) + ")";
	FetchAll(connection.Execute(sql));
	result.length = static_cast<int64_t>(FileSize(context, result.path));
	return result;
}

IcebergWrittenManifest ShiftManifestIdentities(Context &context, Connection &connection, const IcebergTableWrite &table,
                                               const IcebergManifestWithEntries &manifest, const std::string &path,
                                               const IcebergWrittenManifest &written,
                                               const IcebergIdentityShift &shift) {
	auto deletes = manifest.manifest.content == ManifestContent::DELETES;
	auto result = written;
	result.path = JoinPath(MetadataDirectory(table.location, table.properties), GenerateUUID() + "-m0.avro");
	result.min_sequence_number = 0;
	result.added_files = result.existing_files = result.deleted_files = 0;
	result.added_rows = result.existing_rows = result.deleted_rows = 0;
	if (result.first_row_id && *result.first_row_id >= shift.pending_row_id) {
		*result.first_row_id = MoveRowId(*result.first_row_id, shift.row_id_delta);
	}
	auto query = RewrittenEntriesQuery(table, manifest, path, {}, written.snapshot_id, std::nullopt, result, &shift);
	if (query.empty()) {
		throw InternalException("The manifest " + written.path + " has no entries to write again");
	}
	auto sql = "COPY (" + query + ") TO " + SQLString(result.path) + " (" + ManifestCopyOptions(table, deletes) + ")";
	FetchAll(connection.Execute(sql));
	result.length = static_cast<int64_t>(FileSize(context, result.path));
	return result;
}

std::optional<IcebergWrittenManifest> MergeManifests(Context &context, Connection &connection,
                                                     const IcebergTableWrite &table,
                                                     const std::vector<const IcebergManifestWithEntries *> &manifests,
                                                     const std::vector<std::string> &paths, int64_t snapshot_id,
                                                     const std::vector<std::optional<int64_t>> &first_row_ids) {
	auto deletes = manifests[0]->manifest.content == ManifestContent::DELETES;
	IcebergWrittenManifest result;
	result.path = JoinPath(MetadataDirectory(table.location, table.properties), GenerateUUID() + "-m0.avro");
	result.snapshot_id = snapshot_id;
	result.partition_spec_id = table.spec.spec_id;
	result.content = deletes ? 1 : 0;
	result.rewritten = true;
	result.replaces = manifests[0]->manifest.manifest_path;
	std::string query;
	for (idx_t i = 0; i < manifests.size(); i++) {
		auto &manifest = *manifests[i];
		auto &first_row_id = first_row_ids[i];
		if (!deletes && table.format_version >= 3 && first_row_id) {
			result.first_row_id = std::min(result.first_row_id.value_or(*first_row_id), *first_row_id);
		}
		auto part = RewrittenEntriesQuery(table, manifest, paths[i], {}, snapshot_id, first_row_id, result);
		if (!part.empty()) {
			query += (query.empty() ? "" : " UNION ALL ") + part;
		}
	}
	if (query.empty()) {
		return std::nullopt;
	}
	auto sql = "COPY (" + query + ") TO " + SQLString(result.path) + " (" + ManifestCopyOptions(table, deletes) + ")";
	FetchAll(connection.Execute(sql));
	result.length = static_cast<int64_t>(FileSize(context, result.path));
	// the partition summaries of the merged entries, against the spec of the manifests
	std::string tuple;
	for (idx_t i = 0; i < table.spec.fields.size(); i++) {
		tuple += (tuple.empty() ? "" : ", ") + SQLString(table.spec.fields[i].name) +
		         ": struct_extract_at(data_file.partition, " + std::to_string(i + 1) + ")";
	}
	if (!tuple.empty()) {
		result.partitions = PartitionSummaries(
		    connection, table,
		    "(SELECT {" + tuple + "} AS partition_tuple FROM read_avro(" + SQLString(result.path) + "))", nullptr, "");
	}
	return result;
}

std::string TableMetadataJSON(const IcebergTableWrite &table, const std::vector<IcebergNewSnapshot> &snapshots,
                              int64_t last_updated_ms, int64_t next_row_id) {
	auto version = table.format_version;
	int64_t last_sequence_number = 0;
	for (auto &snapshot : snapshots) {
		last_sequence_number = std::max(last_sequence_number, snapshot.sequence_number);
	}
	std::string result = "{\"format-version\": " + std::to_string(version) +
	                     ", \"table-uuid\": " + JsonQuote(table.table_uuid) +
	                     ", \"location\": " + JsonQuote(table.location);
	if (version >= 2) {
		result += ", \"last-sequence-number\": " + std::to_string(last_sequence_number);
	}
	result += ", \"last-updated-ms\": " + std::to_string(last_updated_ms) +
	          ", \"last-column-id\": " + std::to_string(table.last_column_id) + ", \"schemas\": [" +
	          SchemaToJSON(table.schema) + "], \"current-schema-id\": " + std::to_string(table.schema.schema_id) +
	          ", \"partition-specs\": [{\"spec-id\": 0, \"fields\": []}], "
	          "\"default-spec-id\": 0" +
	          ", \"last-partition-id\": 999";
	std::string properties;
	for (auto &property : table.properties) {
		properties += (properties.empty() ? "" : ", ") + JsonQuote(property.first) + ": " + JsonQuote(property.second);
	}
	result += ", \"properties\": {" + properties + "}";
	std::string snapshot_list;
	std::string snapshot_log;
	for (auto &snapshot : snapshots) {
		snapshot_list += (snapshot_list.empty() ? "" : ", ") + SnapshotJSON(snapshot, version);
		snapshot_log += std::string(snapshot_log.empty() ? "" : ", ") +
		                "{\"timestamp-ms\": " + std::to_string(snapshot.timestamp_ms) +
		                ", \"snapshot-id\": " + std::to_string(snapshot.snapshot_id) + "}";
	}
	if (!snapshots.empty()) {
		auto current = std::to_string(snapshots.back().snapshot_id);
		result += ", \"current-snapshot-id\": " + current + ", \"refs\": {\"main\": {\"snapshot-id\": " + current +
		          ", \"type\": \"branch\"}}";
	}
	result += ", \"snapshots\": [" + snapshot_list + "], \"snapshot-log\": [" + snapshot_log +
	          "], \"metadata-log\": [], \"sort-orders\": [{\"order-id\": 0, "
	          "\"fields\": []}]" +
	          ", \"default-sort-order-id\": 0";
	if (version >= 3) {
		result += ", \"next-row-id\": " + std::to_string(next_row_id);
	}
	return result + "}";
}

//===--------------------------------------------------------------------===//
// COPY ... TO ... (FORMAT iceberg)
//===--------------------------------------------------------------------===//
namespace {

struct CopyBindData {
	std::string raw_path;
	IcebergTableWrite table;
	//! The types of the rows the COPY writes
	std::vector<LogicalType> types;
};

struct CopyState {
	std::mutex lock;
	std::optional<ColumnDataCollection> rows;
};

[[noreturn]] void ThrowTableExists(const std::string &path) {
	throw IOException("Cannot COPY to \"" + path +
	                  "\": an Iceberg table already exists at this location, and "
	                  "COPY ... (FORMAT ICEBERG) only "
	                  "creates new tables");
}

bool HasFiles(Context &context, const std::string &directory) {
	try {
		return !context.GetFileSystem().Glob(JoinPath(directory, "*")).empty();
	} catch (std::exception &) {
		return false;
	}
}

int32_t ParseFormatVersion(const Value &value) {
	int64_t version = 0;
	try {
		size_t end = 0;
		auto text = value.ToText();
		version = std::stoll(text, &end);
		if (end != text.size()) {
			throw std::invalid_argument(text);
		}
	} catch (std::exception &) {
		throw InvalidInputException("Can't cast COPY option \"format-version\" (" + value.ToText() + ") to BIGINT");
	}
	if (version == 1) {
		throw NotImplementedException("Writing Iceberg tables with format-version "
		                              "1 is not supported, use 2 or 3");
	}
	if (version != 2 && version != 3) {
		throw InvalidInputException("\"format-version\" must be 2 or 3, got " + std::to_string(version));
	}
	return static_cast<int32_t>(version);
}

void CopyBind(CopyFunction::CopyToBindInput &input) {
	auto &context = input.GetContext();
	CopyBindData data;
	data.raw_path = input.GetFilePath();
	auto &table = data.table;
	table.format_version = 2;
	for (idx_t i = 0; i < input.GetOptionCount(); i++) {
		auto name = input.GetOptionName(i);
		auto value = input.GetOptionValue(i);
		if (Lower(name) == "format-version") {
			table.format_version = ParseFormatVersion(value);
			continue;
		}
		if (value.IsNull()) {
			continue;
		}
		auto text = value.ToText();
		if (Lower(name) == "write.data.path" || Lower(name) == "write.metadata.path") {
			text = QualifyTableLocation(context, text);
		}
		table.properties[name] = text;
	}
	table.properties.emplace("write.parquet.shred-variants", "true");
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		names.push_back(input.GetColumnName(i));
		types.push_back(input.GetColumnType(i));
	}
	table.schema = BuildIcebergSchema(names, types, table.format_version, table.last_column_id);
	data.types = std::move(types);
	table.location = QualifyTableLocation(context, data.raw_path);
	table.table_uuid = GenerateUUID();
	// fail before any data is written; the commit checks again
	if (HasFiles(context, MetadataDirectory(table.location, table.properties))) {
		ThrowTableExists(data.raw_path);
	}
	input.SetBindData<CopyBindData>(std::move(data));
}

void CopyInit(CopyFunction::CopyToInitInput &input) {
	input.SetInitData<CopyState>();
}

void CopyBatch(CopyFunction::CopyToBatchInput &input) {
	input.SetBatchData<ColumnDataCollection>(input.TakeBatch());
}

void CopyFlush(CopyFunction::CopyToFlushInput &input) {
	auto &state = input.GetInitData<CopyState>();
	auto &batch = input.GetBatchData<ColumnDataCollection>();
	std::lock_guard<std::mutex> guard(state.lock);
	if (!state.rows) {
		state.rows.emplace(std::move(batch));
	} else {
		state.rows->Combine(std::move(batch));
	}
}

void CopyFinalize(CopyFunction::CopyToFinalizeInput &input) {
	auto &context = input.GetContext();
	auto &data = input.GetBindData<CopyBindData>();
	auto &state = input.GetInitData<CopyState>();
	auto &table = data.table;
	auto fs = context.GetFileSystem();
	auto metadata_dir = MetadataDirectory(table.location, table.properties);
	auto data_dir = table.properties.count("write.data.path") ? table.properties.at("write.data.path")
	                                                          : JoinPath(table.location, "data");
	auto connection = context.ConnectInTransaction();

	std::vector<std::string> files_written;
	std::vector<IcebergNewSnapshot> snapshots;
	int64_t next_row_id = 0;
	auto row_count = state.rows ? state.rows->GetRowCount() : 0;
	int64_t data_file_count = 0;
	try {
		std::string files;
		int64_t file_size = 0;
		if (row_count > 0) {
			// with a target file size the data is rotated over files in the data
			// directory
			auto target_size = table.properties.find("write.target-file-size-bytes");
			std::string target;
			std::string options = ParquetWriteOptions(table.schema, table.properties) + ", RETURN_STATS";
			if (target_size != table.properties.end()) {
				if (!fs.Exists(data_dir)) {
					CreateMissingParents(fs, data_dir);
					fs.CreateDirectory(data_dir);
				}
				target = data_dir;
				auto &size = target_size->second;
				VerifyTargetFileSize(size);
				auto digits = !size.empty() && size.find_first_not_of("0123456789") == std::string::npos;
				options += ", FILE_SIZE_BYTES " + (digits ? size : SQLString(size)) +
				           ", FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE true";
			} else {
				CreateMissingParents(fs, data_dir);
				fs.CreateDirectory(data_dir);
				target = JoinPath(data_dir, GenerateUUID() + ".parquet");
				files_written.push_back(target);
			}
			auto sql = "COPY (SELECT " + CastToSchema(table.schema) + " FROM __iceberg_rows) TO " + SQLString(target) +
			           " (" + options + ")";
			auto statements = connection.ParseSQL(sql);
			auto statement = statements.Next();
			std::vector<std::string> column_names;
			for (auto &column : table.schema.columns) {
				column_names.push_back(column.name);
			}
			auto cast_rows = CastToTableTypes(context.GetFactory(), *state.rows, data.types, table.schema);
			statement.AddCollection("__iceberg_rows", cast_rows ? *cast_rows : *state.rows, column_names);
			std::vector<IcebergDataFileWritten> written;
			for (auto &stats : FetchAll(connection.Execute(statement))) {
				IcebergDataFileWritten file;
				// the copy reports local paths without their file:// scheme
				file.path = WrittenFilePath(data_dir, GetText(stats[0]));
				file.record_count = GetInt(stats[1]);
				file.file_size = GetInt(stats[2]);
				file.column_statistics = "CAST(" + stats[4].ToSQLString() + " AS MAP(VARCHAR, MAP(VARCHAR, VARCHAR)))";
				file.statistics = StatisticsFromValue(stats[4]);
				file_size += file.file_size;
				if (target_size != table.properties.end()) {
					files_written.push_back(file.path);
				}
				written.push_back(std::move(file));
			}
			data_file_count = static_cast<int64_t>(written.size());
			files = DataFilesRelation(context, table, written);
		}
		// a table may have been created at this location while the data was written
		if (HasFiles(context, metadata_dir)) {
			ThrowTableExists(data.raw_path);
		}
		fs.CreateDirectory(metadata_dir);
		auto timestamp_ms = NowMs();
		if (row_count > 0) {
			auto snapshot_id = GenerateSnapshotId();
			auto manifest = WriteDataManifest(context, connection, table, snapshot_id, 1, files, nullptr, "");
			files_written.push_back(manifest.path);
			manifest.added_files = static_cast<int32_t>(data_file_count);
			manifest.added_rows = static_cast<int64_t>(row_count);
			if (table.format_version >= 3) {
				manifest.first_row_id = 0;
			}
			IcebergNewSnapshot snapshot;
			snapshot.snapshot_id = snapshot_id;
			snapshot.sequence_number = 1;
			snapshot.timestamp_ms = timestamp_ms;
			snapshot.operation = "append";
			snapshot.manifest_list =
			    JoinPath(metadata_dir, "snap-" + std::to_string(snapshot_id) + "-1-" + GenerateUUID() + ".avro");
			snapshot.first_row_id = 0;
			snapshot.added_rows = static_cast<int64_t>(row_count);
			auto rows = std::to_string(row_count);
			auto size = std::to_string(file_size);
			auto file_count = std::to_string(data_file_count);
			snapshot.summary = {{"added-data-files", file_count}, {"added-records", rows},
			                    {"added-files-size", size},       {"changed-partition-count", "1"},
			                    {"total-data-files", file_count}, {"total-records", rows},
			                    {"total-files-size", size},       {"total-delete-files", "0"},
			                    {"total-position-deletes", "0"},  {"total-equality-deletes", "0"}};
			WriteManifestList(connection, table, {manifest}, snapshot.manifest_list, "");
			files_written.push_back(snapshot.manifest_list);
			snapshots.push_back(std::move(snapshot));
			next_row_id = static_cast<int64_t>(row_count);
		}
		auto version_hint = GenerateUUID();
		auto metadata_path = JoinPath(metadata_dir, version_hint + ".metadata.json");
		WriteTextFile(context, metadata_path, TableMetadataJSON(table, snapshots, timestamp_ms, next_row_id));
		files_written.push_back(metadata_path);
		// the version hint commits the table: of two COPYs creating it, only one
		// creates the hint
		if (!CreateExclusive(context, JoinPath(metadata_dir, DEFAULT_VERSION_HINT_FILE), version_hint)) {
			ThrowTableExists(data.raw_path);
		}
	} catch (...) {
		RemoveFilesBestEffort(context, files_written);
		throw;
	}
}

} // namespace

void RegisterWriteFunctions(Extension &extension, Factory &factory) {
	auto copy = CopyFunction::Create(factory);
	copy.SetName("iceberg")
	    .SetCopyToBindCallback(CopyBind)
	    .SetCopyToInitCallback(CopyInit)
	    .SetCopyToBatchCallback(CopyBatch)
	    .SetCopyToFlushCallback(CopyFlush)
	    .SetCopyToFinalizeCallback(CopyFinalize);
	extension.Register(copy);
}

} // namespace iceberg_v2
