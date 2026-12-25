//===----------------------------------------------------------------------===//
// The partition spec and sort order of a new table, from the keys of
// PARTITIONED BY and SORTED BY, and the SQL that computes the partition values
// of the rows written to it.
//===----------------------------------------------------------------------===//
#include "iceberg_v2.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <functional>

namespace iceberg_v2 {

namespace {

//! A key of PARTITIONED BY or SORTED BY: a column, or a transform of one
struct ParsedKey {
	std::string transform = "identity";
	std::vector<std::string> column;
	std::vector<std::string> arguments;
};

class KeyParser {
public:
	explicit KeyParser(const std::string &sql) : sql(sql) {
	}

	ParsedKey Parse() {
		ParsedKey result;
		auto first = ParseName();
		SkipSpace();
		if (Peek() == '(') {
			position++;
			result.transform = Lower(first);
			static constexpr const char *TRANSFORMS[] = {"identity", "bucket", "truncate", "year",
			                                             "month",    "day",    "hour",     "void"};
			auto known = false;
			for (auto transform : TRANSFORMS) {
				known = known || result.transform == transform;
			}
			if (!known) {
				throw NotImplementedException("Unrecognized transform ('" + result.transform + "')");
			}
			SkipSpace();
			if (Peek() == ')') {
				// a function without arguments, e.g. random(), is no transform
				throw NotImplementedException("Unrecognized transform ('" + result.transform + "')");
			}
			do {
				SkipSpace();
				if (std::isdigit(static_cast<unsigned char>(Peek())) || Peek() == '-') {
					auto start = position++;
					while (std::isdigit(static_cast<unsigned char>(Peek()))) {
						position++;
					}
					result.arguments.push_back(sql.substr(start, position - start));
				} else {
					if (!result.column.empty()) {
						throw InvalidInputException("Multi-argument transforms are not supported yet!");
					}
					result.column = ParsePath(ParseName());
				}
				SkipSpace();
			} while (Accept(','));
			if (!Accept(')')) {
				Fail();
			}
		} else {
			result.column = ParsePath(first);
		}
		SkipSpace();
		if (position != sql.size()) {
			Fail();
		}
		return result;
	}

private:
	char Peek() const {
		return position < sql.size() ? sql[position] : '\0';
	}

	bool Accept(char c) {
		SkipSpace();
		if (Peek() != c) {
			return false;
		}
		position++;
		return true;
	}

	void SkipSpace() {
		while (std::isspace(static_cast<unsigned char>(Peek()))) {
			position++;
		}
	}

	[[noreturn]] void Fail() const {
		// an operator where a transform or column was expected
		auto start = position;
		while (start < sql.size() && std::isspace(static_cast<unsigned char>(sql[start]))) {
			start++;
		}
		auto end = start;
		while (end < sql.size() && std::strchr("+-*/%|&<>=!^~", sql[end])) {
			end++;
		}
		if (end > start) {
			throw NotImplementedException("Unrecognized transform ('" + sql.substr(start, end - start) + "')");
		}
		throw NotImplementedException("Unsupported partition key type: " + sql);
	}

	std::string ParseName() {
		SkipSpace();
		// a struct field may come as (s).f
		if (Peek() == '(') {
			position++;
			auto name = ParseName();
			if (!Accept(')')) {
				Fail();
			}
			return name;
		}
		std::string name;
		if (Peek() == '"') {
			position++;
			while (true) {
				if (position >= sql.size()) {
					Fail();
				}
				if (sql[position] == '"') {
					if (position + 1 < sql.size() && sql[position + 1] == '"') {
						name += '"';
						position += 2;
						continue;
					}
					position++;
					break;
				}
				name += sql[position++];
			}
			return name;
		}
		while (std::isalnum(static_cast<unsigned char>(Peek())) || Peek() == '_' || Peek() == '$') {
			name += sql[position++];
		}
		if (name.empty()) {
			Fail();
		}
		return name;
	}

	std::vector<std::string> ParsePath(std::string first) {
		std::vector<std::string> path {std::move(first)};
		while (Accept('.')) {
			path.push_back(ParseName());
		}
		return path;
	}

	const std::string &sql;
	idx_t position = 0;
};

const IcebergColumn &FindPath(const IcebergSchema &schema, const std::vector<std::string> &path) {
	auto *columns = &schema.columns;
	const IcebergColumn *result = nullptr;
	for (auto &name : path) {
		result = nullptr;
		for (auto &column : *columns) {
			if (Lower(column.name) == Lower(name)) {
				result = &column;
				break;
			}
		}
		if (!result) {
			std::string joined;
			for (auto &part : path) {
				joined += (joined.empty() ? "" : ".") + part;
			}
			throw InvalidInputException("No column by the name '" + joined + "' exists in the current schema (id: " +
			                            std::to_string(schema.schema_id) + ")");
		}
		columns = &result->children;
	}
	return *result;
}

//! The names leading to a field of a schema, or empty when it has none
bool FindPathById(const std::vector<IcebergColumn> &columns, int32_t id, std::vector<std::string> &path) {
	for (auto &column : columns) {
		path.push_back(column.name);
		if (column.id == id || FindPathById(column.children, id, path)) {
			return true;
		}
		path.pop_back();
	}
	return false;
}

std::vector<std::string> SourcePath(const IcebergPartitionField &field, const IcebergSchema &schema) {
	std::vector<std::string> path;
	if (!FindPathById(schema.columns, field.source_id, path)) {
		throw InvalidInputException("The source column " + std::to_string(field.source_id) + " of partition field '" +
		                            field.name + "' is not in the schema");
	}
	return path;
}

//! The transform of a key as Iceberg names it, e.g. bucket[16]
std::string TransformOf(const ParsedKey &key) {
	auto &transform = key.transform;
	if (transform == "identity" && key.arguments.empty()) {
		return transform;
	}
	if (transform == "bucket" || transform == "truncate") {
		if (key.arguments.empty() || key.column.empty()) {
			throw InvalidInputException(transform + " requires two arguments, e.g. " + transform + "(16, col)");
		}
		auto value = std::stoll(key.arguments[0]);
		if (value <= 0) {
			throw InvalidInputException(transform + " requires a positive integer argument, got " +
			                            std::to_string(value));
		}
		return transform + "[" + std::to_string(value) + "]";
	}
	if (transform == "year" || transform == "month" || transform == "day" || transform == "hour") {
		if (!key.arguments.empty()) {
			throw InvalidInputException("Encountered a non-column source for the transform (" + transform + ")");
		}
		return transform;
	}
	throw NotImplementedException("Unrecognized transform ('" + transform + "')");
}

//! The parameter of bucket[N] or truncate[W]
std::string TransformParameter(const std::string &transform) {
	auto open = transform.find('[');
	return transform.substr(open + 1, transform.size() - open - 2);
}

bool IsTemporalTimestamp(const std::string &type) {
	return type == "timestamp" || type == "timestamptz" || type == "timestamp_ns" || type == "timestamptz_ns";
}

//! Whether a transform accepts a source of the type, as the spec's table of partition transforms lists them
bool CanTransform(const std::string &transform, const IcebergColumn &source) {
	auto &type = source.type;
	if (transform == "identity") {
		return type != "struct" && type != "list" && type != "map" && type != "variant" &&
		       !StartsWith(type, "geometry") && !StartsWith(type, "geography");
	}
	if (StartsWith(transform, "bucket")) {
		return type == "int" || type == "long" || StartsWith(type, "decimal") || type == "date" || type == "time" ||
		       IsTemporalTimestamp(type) || type == "string" || type == "uuid" || StartsWith(type, "fixed") ||
		       type == "binary";
	}
	if (StartsWith(transform, "truncate")) {
		return type == "int" || type == "long" || StartsWith(type, "decimal") || type == "string" || type == "binary";
	}
	if (transform == "year" || transform == "month" || transform == "day") {
		return type == "date" || IsTemporalTimestamp(type);
	}
	if (transform == "hour") {
		return IsTemporalTimestamp(type);
	}
	return transform == "void";
}

void VerifyTransformSource(const std::string &key_sql, const std::string &transform, const IcebergColumn &source,
                           const char *operation) {
	if (!CanTransform(transform, source)) {
		throw InvalidInputException(std::string("Cannot ") + operation + " by '" + key_sql + "': the " + transform +
		                            " transform doesn't accept " + DuckDBTypeSQLWithoutCrs(source) + " columns");
	}
}

} // namespace

namespace {

//! The name Iceberg Java's partition update gives a field, e.g. `ts_day` or `id_bucket_16`
std::string DefaultPartitionFieldName(const std::string &transform, const std::string &column_name) {
	if (transform == "identity" || transform == "void") {
		return column_name;
	}
	if (StartsWith(transform, "bucket")) {
		return column_name + "_bucket_" + TransformParameter(transform);
	}
	if (StartsWith(transform, "truncate")) {
		return column_name + "_trunc_" + TransformParameter(transform);
	}
	if (transform == "year" || transform == "month" || transform == "day" || transform == "hour") {
		return column_name + "_" + transform;
	}
	throw NotImplementedException("No default partition field name for transform '" + transform + "'");
}

std::string SourceFullName(const IcebergPartitionField &field, const IcebergSchema &schema) {
	std::string result;
	for (auto &name : SourcePath(field, schema)) {
		result += (result.empty() ? "" : ".") + name;
	}
	return result;
}

} // namespace

IcebergPartitionSpec BuildPartitionSpecFields(const std::vector<std::string> &keys, const IcebergSchema &schema,
                                              int32_t spec_id, int32_t first_field_id) {
	IcebergPartitionSpec spec;
	spec.spec_id = spec_id;
	for (auto &key_sql : keys) {
		auto key = KeyParser(key_sql).Parse();
		auto transform = TransformOf(key);
		auto &source = FindPath(schema, key.column);
		VerifyTransformSource(key_sql, transform, source, "partition");
		IcebergPartitionField field;
		field.source_id = source.id;
		field.field_id = first_field_id + static_cast<int32_t>(spec.fields.size());
		field.transform = transform;
		// as Iceberg Java's partition update names the fields
		field.name = DefaultPartitionFieldName(transform, SourceFullName(field, schema));
		spec.fields.push_back(std::move(field));
	}
	return spec;
}

void FinalizePartitionFieldNames(IcebergPartitionSpec &spec, const IcebergSchema &schema, int32_t first_new_field_id) {
	std::map<std::string, int32_t> schema_field_ids;
	std::set<std::string> reserved;
	std::function<void(const std::vector<IcebergColumn> &, const std::string &)> index;
	index = [&](const std::vector<IcebergColumn> &columns, const std::string &parent) {
		for (auto &column : columns) {
			auto name = parent.empty() ? column.name : parent + "." + column.name;
			schema_field_ids.emplace(Lower(name), column.id);
			reserved.insert(Lower(name));
			index(column.children, name);
		}
	};
	index(schema.columns, std::string());
	std::set<std::string> assigned;
	std::map<int32_t, std::set<std::string>> source_transforms;
	for (auto &field : spec.fields) {
		// another name must not turn a repeated expression into a second partition field
		if (!source_transforms[field.source_id].insert(field.transform).second) {
			throw InvalidInputException("Cannot use partition name more than once: " + field.name);
		}
		reserved.insert(Lower(field.name));
		if (field.field_id < first_new_field_id && !assigned.insert(Lower(field.name)).second) {
			throw InvalidInputException("Cannot use partition name more than once: " + field.name);
		}
	}
	for (auto &field : spec.fields) {
		if (field.field_id < first_new_field_id) {
			continue;
		}
		auto column = schema_field_ids.find(Lower(field.name));
		auto schema_conflict =
		    column != schema_field_ids.end() && (field.transform != "identity" || column->second != field.source_id);
		if (schema_conflict || assigned.count(Lower(field.name))) {
			auto source_name = SourceFullName(field, schema);
			auto base_suffix = "_" + std::to_string(field.field_id);
			auto suffix = base_suffix;
			idx_t attempt = 0;
			do {
				field.name = DefaultPartitionFieldName(field.transform, source_name) + suffix;
				suffix = base_suffix + "_" + std::to_string(++attempt);
			} while (reserved.count(Lower(field.name)));
		}
		assigned.insert(Lower(field.name));
		reserved.insert(Lower(field.name));
	}
}

IcebergPartitionSpec BuildPartitionSpec(const std::vector<std::string> &keys, const IcebergSchema &schema,
                                        int32_t spec_id, int32_t first_field_id) {
	auto spec = BuildPartitionSpecFields(keys, schema, spec_id, first_field_id);
	FinalizePartitionFieldNames(spec, schema, first_field_id);
	return spec;
}

std::string PartitionSpecJSON(const IcebergPartitionSpec &spec) {
	std::string fields;
	for (auto &field : spec.fields) {
		fields += (fields.empty() ? "" : ", ") + std::string("{\"name\": ") + JsonQuote(field.name) +
		          ", \"transform\": " + JsonQuote(field.transform) +
		          ", \"source-id\": " + std::to_string(field.source_id) +
		          ", \"field-id\": " + std::to_string(field.field_id) + "}";
	}
	return "{\"spec-id\": " + std::to_string(spec.spec_id) + ", \"fields\": [" + fields + "]}";
}

std::string SortOrderJSON(const std::vector<std::string> &keys, const IcebergSchema &schema, int32_t order_id,
                          const std::string &default_order, const std::string &default_null_order) {
	std::string fields;
	for (auto &item : keys) {
		// an ORDER BY item: the key, then its direction and null order
		auto key_sql = item;
		auto direction = Lower(default_order) == "desc" ? std::string("desc") : std::string("asc");
		std::string null_order;
		auto strip = [&](const std::string &suffix) {
			if (key_sql.size() > suffix.size() && Lower(key_sql.substr(key_sql.size() - suffix.size())) == suffix) {
				key_sql = key_sql.substr(0, key_sql.size() - suffix.size());
				while (!key_sql.empty() && key_sql.back() == ' ') {
					key_sql.pop_back();
				}
				return true;
			}
			return false;
		};
		if (strip(" nulls first")) {
			null_order = "nulls-first";
		} else if (strip(" nulls last")) {
			null_order = "nulls-last";
		}
		if (strip(" desc")) {
			direction = "desc";
		} else if (strip(" asc")) {
			direction = "asc";
		}
		if (null_order.empty()) {
			auto mode = Lower(default_null_order);
			if (mode == "nulls_first" || mode == "nulls first") {
				null_order = "nulls-first";
			} else if (mode == "nulls_first_on_asc_last_on_desc") {
				null_order = direction == "asc" ? "nulls-first" : "nulls-last";
			} else if (mode == "nulls_last_on_asc_first_on_desc") {
				null_order = direction == "asc" ? "nulls-last" : "nulls-first";
			} else {
				null_order = "nulls-last";
			}
		}
		auto key = KeyParser(key_sql).Parse();
		auto transform = TransformOf(key);
		auto &source = FindPath(schema, key.column);
		VerifyTransformSource(key_sql, transform, source, "sort");
		fields += (fields.empty() ? "" : ", ") + std::string("{\"transform\": ") + JsonQuote(transform) +
		          ", \"source-id\": " + std::to_string(source.id) + ", \"direction\": " + JsonQuote(direction) +
		          ", \"null-order\": " + JsonQuote(null_order) + "}";
	}
	return "{\"order-id\": " + std::to_string(order_id) + ", \"fields\": [" + fields + "]}";
}

std::string PartitionResultIcebergType(const IcebergPartitionField &field, const IcebergSchema &schema) {
	auto &transform = field.transform;
	if (transform == "year" || transform == "month" || transform == "hour" || StartsWith(transform, "bucket")) {
		return "int";
	}
	if (transform == "day") {
		return "date";
	}
	auto source = schema.FindColumn(field.source_id);
	if (!source && transform == "void") {
		// a retired field whose source is dropped holds only nulls
		return "int";
	}
	return source ? source->type : std::string();
}

std::string PartitionResultType(const IcebergPartitionField &field, const IcebergSchema &schema) {
	auto &transform = field.transform;
	if (transform == "year" || transform == "month" || transform == "hour" || StartsWith(transform, "bucket")) {
		return "INTEGER";
	}
	if (transform == "day") {
		return "DATE";
	}
	auto source = schema.FindColumn(field.source_id);
	if (!source && transform == "void") {
		return "INTEGER";
	}
	if (!source) {
		throw InvalidInputException("The source column of partition field '" + field.name + "' is not in the schema");
	}
	// Iceberg partitions no geometry, whose coordinate system SQL might not spell
	return DuckDBTypeSQLWithoutCrs(*source);
}

std::string SortOrderBy(const IcebergSortOrder &order, const IcebergSchema &schema) {
	std::string result;
	for (idx_t i = 0; i < order.source_ids.size() && i < order.transforms.size(); i++) {
		IcebergPartitionField field;
		field.source_id = order.source_ids[i];
		field.transform = order.transforms[i];
		field.name = "sort_" + std::to_string(i);
		if (field.transform == "void") {
			continue;
		}
		auto suffix = std::string(Lower(order.directions[i]) == "desc" ? " DESC" : " ASC") +
		              (Lower(order.null_orders[i]) == "nulls-last" ? " NULLS LAST" : " NULLS FIRST");
		auto key = PartitionExpression(field, schema);
		auto type = PartitionResultIcebergType(field, schema);
		if (type == "float" || type == "double") {
			// Iceberg orders -NaN before -Infinity, -0 before +0 and NaN after Infinity; SQL ties the zeros and puts
			// every NaN last. The keys: the NaN sign, the value, then the sign of a zero.
			result += (result.empty() ? "" : ", ") + std::string("CASE WHEN isnan(") + key +
			          ") THEN CASE WHEN signbit(" + key + ") THEN 0 ELSE 2 END WHEN " + key +
			          " IS NOT NULL THEN 1 END" + suffix + ", " + key + suffix + ", NOT signbit(" + key + ")" + suffix;
			continue;
		}
		result += (result.empty() ? "" : ", ") + key + suffix;
	}
	return result;
}

bool IdentityPartitionsOnly(const IcebergPartitionSpec &spec, const IcebergSchema &schema) {
	bool any = false;
	for (auto &field : spec.fields) {
		if (field.transform == "void") {
			continue;
		}
		any = true;
		if (field.transform != "identity") {
			return false;
		}
		auto top_level = std::find_if(schema.columns.begin(), schema.columns.end(),
		                              [&](const IcebergColumn &column) { return column.id == field.source_id; });
		// COPY groups floating keys by SQL equality, which merges the signed zeros: they get a computed key
		if (top_level == schema.columns.end() || !top_level->children.empty() || top_level->type == "float" ||
		    top_level->type == "double") {
			return false;
		}
	}
	return any;
}

std::string PartitionColumnName(const IcebergPartitionField &field, const IcebergSchema &schema, bool identity_only) {
	if (identity_only) {
		auto source = schema.FindColumn(field.source_id);
		if (source) {
			return source->name;
		}
	}
	// the computed column is written next to the columns of the table: an identity field named after its column
	// takes another name
	auto name = field.name;
	auto taken = [&]() {
		for (auto &column : schema.columns) {
			if (Lower(column.name) == Lower(name)) {
				return true;
			}
		}
		return false;
	};
	while (taken()) {
		name += "_" + std::to_string(field.field_id);
	}
	return name;
}

std::string PartitionExpression(const IcebergPartitionField &field, const IcebergSchema &schema) {
	if (field.transform == "void") {
		// a retired field is always null: its source may be dropped
		return PartitionTransformExpression(field, schema, std::string());
	}
	std::string column;
	for (auto &name : SourcePath(field, schema)) {
		column += (column.empty() ? "" : ".") + SQLIdentifier(name);
	}
	// the column as the table stores it, also when a CREATE TABLE ... AS writes a query of other types
	auto source = schema.FindColumn(field.source_id);
	auto type = source && source->children.empty() ? DuckDBTypeSQL(*source) : std::nullopt;
	if (type) {
		column = "CAST(" + column + " AS " + *type + ")";
	}
	return PartitionTransformExpression(field, schema, column);
}

std::string PartitionDirectoryExpression(const IcebergPartitionField &field, const IcebergSchema &schema) {
	auto expression = PartitionExpression(field, schema);
	if (field.transform == "day") {
		return "CAST(date_diff('day', DATE '1970-01-01', " + expression + ") AS INTEGER)";
	}
	auto type = PartitionResultIcebergType(field, schema);
	if (type == "float" || type == "double") {
		// the key is the round-trip text, which tells the signed zeros apart, with one spelling of NaN
		return "CASE WHEN isnan(" + expression + ") THEN 'nan' ELSE CAST(" + expression + " AS VARCHAR) END";
	}
	return expression;
}

//! The human readable form of a temporal partition value, as Iceberg's Transform::toHumanString writes it into
//! partition paths: year `2026`, month `2026-11`, day `2026-11-12`, hour `2026-11-12-10`
std::string TemporalPartitionValueSQL(const std::string &transform, const std::string &value) {
	auto v = "CAST(" + value + " AS BIGINT)";
	// the remainder and quotient rounded towards negative infinity, so that values before the epoch count back
	auto remainder = [&](int64_t divisor) {
		auto d = std::to_string(divisor);
		return "((" + v + " % " + d + " + " + d + ") % " + d + ")";
	};
	auto quotient = [&](int64_t divisor) {
		return "((" + v + " - " + remainder(divisor) + ") // " + std::to_string(divisor) + ")";
	};
	auto date = [&](const std::string &days) {
		return "(DATE '1970-01-01' + CAST(" + days + " AS INTEGER))";
	};
	std::string result;
	if (transform == "year") {
		result = "format('{:04d}', 1970 + " + v + ")";
	} else if (transform == "month") {
		result = "format('{:04d}-{:02d}', 1970 + " + quotient(12) + ", " + remainder(12) + " + 1)";
	} else if (transform == "day") {
		auto d = date(v);
		result = "format('{:04d}-{:02d}-{:02d}', year(" + d + "), month(" + d + "), day(" + d + "))";
	} else if (transform == "hour") {
		auto d = date(quotient(24));
		result = "format('{:04d}-{:02d}-{:02d}-{:02d}', year(" + d + "), month(" + d + "), day(" + d + "), " +
		         remainder(24) + ")";
	} else {
		throw InternalException("Partition transform " + transform + " has no temporal partition value");
	}
	return "CASE WHEN " + v + " IS NULL THEN NULL ELSE " + result + " END";
}

std::optional<std::string> PartitionPathExpression(const IcebergPartitionSpec &spec, const IcebergSchema &schema) {
	if (IdentityPartitionsOnly(spec, schema)) {
		return std::nullopt;
	}
	// the directories are named by the partition fields, as the original names them, which the computed columns of a
	// field named after a table column are not
	bool custom = false;
	std::string components;
	for (auto &field : spec.fields) {
		auto name = PartitionColumnName(field, schema, false);
		auto value = SQLIdentifier(name);
		if (field.transform == "year" || field.transform == "month" || field.transform == "day" ||
		    field.transform == "hour") {
			custom = true;
			value = TemporalPartitionValueSQL(field.transform, value);
		}
		custom = custom || name != field.name;
		components += (components.empty() ? "" : ", ") + std::string("hive_partition_component(") +
		              SQLString(field.name) + ", " + value + ")";
	}
	if (!custom) {
		return std::nullopt;
	}
	return "path_join(" + components + ")";
}

std::string FloatPartitionText(float value) {
	if (std::isnan(value)) {
		return "nan";
	}
	char buffer[64];
	snprintf(buffer, sizeof(buffer), "%.17g", static_cast<double>(value));
	return buffer;
}

std::string PartitionValueOfDirectory(const IcebergPartitionField &field, const std::string &directory_value) {
	if (field.transform != "day" || directory_value.empty() ||
	    directory_value.find_first_not_of("-0123456789") != std::string::npos) {
		return directory_value;
	}
	// the civil date of a day count, after Howard Hinnant's days_from_civil inverse
	auto floor_div = [](int64_t a, int64_t b) {
		return a / b - ((a % b != 0) && ((a < 0) != (b < 0)));
	};
	auto z = static_cast<int64_t>(std::stoll(directory_value)) + 719468;
	auto era = floor_div(z, 146097);
	auto doe = z - era * 146097;
	auto yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
	auto doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	auto mp = (5 * doy + 2) / 153;
	auto day = doy - (153 * mp + 2) / 5 + 1;
	auto month = mp < 10 ? mp + 3 : mp - 9;
	auto year = yoe + era * 400 + (month <= 2 ? 1 : 0);
	char buffer[64];
	snprintf(buffer, sizeof(buffer), "%04lld-%02lld-%02lld", static_cast<long long>(year),
	         static_cast<long long>(month), static_cast<long long>(day));
	return buffer;
}

std::string PartitionTransformExpression(const IcebergPartitionField &field, const IcebergSchema &schema,
                                         const std::string &column) {
	auto &transform = field.transform;
	if (transform == "void") {
		return "CAST(NULL AS " + PartitionResultType(field, schema) + ")";
	}
	auto source = schema.FindColumn(field.source_id);
	if (transform == "identity") {
		return column;
	}
	if (StartsWith(transform, "bucket")) {
		return "iceberg_bucket(" + TransformParameter(transform) + ", " + column + ")";
	}
	if (StartsWith(transform, "truncate")) {
		return "iceberg_truncate(" + TransformParameter(transform) + ", " + column + ")";
	}
	// temporal transforms are computed in UTC, from the microseconds rounded down: a cast to microseconds rounds
	auto micros = "epoch_us(" + column + ")";
	if (source && (source->type == "timestamptz_ns" || source->type == "timestamp_ns")) {
		auto nanos = "epoch_ns(" + column + ")";
		micros = "((" + nanos + " - ((" + nanos + " % 1000) + 1000) % 1000) // 1000)";
	}
	auto utc = "make_timestamp(" + micros + ")";
	if (transform == "year") {
		return "CAST(year(" + utc + ") - 1970 AS INTEGER)";
	}
	if (transform == "month") {
		return "CAST((year(" + utc + ") - 1970) * 12 + month(" + utc + ") - 1 AS INTEGER)";
	}
	if (transform == "day") {
		return "CAST(" + utc + " AS DATE)";
	}
	if (transform == "hour") {
		return "CAST(floor(" + micros + " / 3600000000.0) AS INTEGER)";
	}
	throw NotImplementedException("Writing with the partition transform '" + transform + "' is not supported");
}

std::string PartitionSourceStatsKey(const IcebergPartitionField &field, const IcebergSchema &schema) {
	std::string key;
	for (auto &name : SourcePath(field, schema)) {
		key += (key.empty() ? "" : ".") + SQLIdentifier(name);
	}
	return key;
}

} // namespace iceberg_v2
