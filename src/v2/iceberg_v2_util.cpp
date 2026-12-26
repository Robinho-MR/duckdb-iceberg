#include "iceberg_v2.hpp"

#include <algorithm>
#include <cctype>
#include <cstdio>

namespace iceberg_v2 {

std::string SQLString(const std::string &text) {
	std::string result = "'";
	for (auto c : text) {
		if (c == '\'') {
			result += "''";
		} else {
			result += c;
		}
	}
	return result + "'";
}

std::string SQLIdentifier(const std::string &text) {
	std::string result = "\"";
	for (auto c : text) {
		if (c == '"') {
			result += "\"\"";
		} else {
			result += c;
		}
	}
	return result + "\"";
}

std::string Lower(std::string text) {
	std::transform(text.begin(), text.end(), text.begin(),
	               [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
	return text;
}

std::string Trim(const std::string &text) {
	auto start = text.find_first_not_of(" \t");
	if (start == std::string::npos) {
		return std::string();
	}
	return text.substr(start, text.find_last_not_of(" \t") - start + 1);
}

bool EndsWith(const std::string &text, const std::string &suffix) {
	return text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool StartsWith(const std::string &text, const std::string &prefix) {
	return text.size() >= prefix.size() && text.compare(0, prefix.size(), prefix) == 0;
}

void VerifyIcebergDecimal(const LogicalType &type) {
	if (type.GetDecimalWidth() > ICEBERG_DECIMAL_MAX_PRECISION) {
		throw InvalidInputException("Iceberg decimals support at most " +
		                            std::to_string(ICEBERG_DECIMAL_MAX_PRECISION) + " digits of precision, got " +
		                            type.ToText());
	}
}

std::vector<std::string> Split(const std::string &text, char delimiter) {
	std::vector<std::string> result;
	size_t start = 0;
	while (true) {
		auto pos = text.find(delimiter, start);
		if (pos == std::string::npos) {
			result.push_back(text.substr(start));
			return result;
		}
		result.push_back(text.substr(start, pos - start));
		start = pos + 1;
	}
}

std::string JoinPath(const std::string &a, const std::string &b) {
	if (a.empty()) {
		return b;
	}
	if (a.back() == '/') {
		return a + b;
	}
	return a + "/" + b;
}

void CreateMissingParents(const FileSystem &fs, const std::string &path) {
	// as the original (execution/operator/copy/iceberg_copy_to_file.cpp:63-70)
	if (fs.IsRemote(path)) {
		return;
	}
	try {
		for (auto pos = path.find_first_of("/\\", 1); pos != std::string::npos;
		     pos = path.find_first_of("/\\", pos + 1)) {
			auto parent = path.substr(0, pos);
			if (parent.back() != ':' && !fs.Exists(parent)) {
				fs.CreateDirectory(parent);
			}
		}
	} catch (std::exception &) {
	}
}

std::string FormatPattern(const std::string &pattern, const std::vector<std::string> &values) {
	std::string result;
	idx_t next = 0;
	for (idx_t i = 0; i < pattern.size(); i++) {
		if (pattern[i] == '%' && i + 1 < pattern.size()) {
			if (pattern[i + 1] == 's') {
				result += next < values.size() ? values[next] : std::string();
				next++;
				i++;
				continue;
			}
			if (pattern[i + 1] == '%') {
				result += '%';
				i++;
				continue;
			}
		}
		result += pattern[i];
	}
	return result;
}

idx_t CountOccurrences(const std::string &text, const std::string &needle) {
	idx_t count = 0;
	for (auto pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size())) {
		count++;
	}
	return count;
}

std::string ReadFile(Context &context, const std::string &path, bool immutable) {
	// The file is read whole: a full download lets httpfs skip the HEAD that would ask for its size and fetch it
	// with one GET. File systems that do not know the hints ignore them.
	auto metadata = FileMetadata::Create();
	metadata.SetValue("force_full_download", Value::Create(context.GetFactory(), true));
	if (immutable) {
		metadata.SetValue("validate_external_file_cache", Value::Create(context.GetFactory(), false));
	}
	auto handle = context.GetFileSystem().OpenFile(path, {FileFlags::READ}, metadata.AsView());
	std::string result;
	idx_t size = 0;
	result.resize(32768);
	while (true) {
		if (size == result.size()) {
			result.resize(result.size() * 2);
		}
		auto read = handle.Read(&result[size], result.size() - size);
		if (read == 0) {
			break;
		}
		size += read;
	}
	result.resize(size);
	return result;
}

std::string ReadGzipFile(Context &context, const std::string &path) {
	// The json reader decompresses the file; its unstructured format returns the
	// document as one value
	auto rows = QueryInTransaction(context, "SELECT json::VARCHAR FROM read_json_objects(" + SQLString(path) +
	                                            ", compression = 'gzip', format = 'unstructured')");
	if (rows.size() != 1) {
		throw InvalidConfigurationException("Iceberg metadata file " + path + " does not hold a single JSON document");
	}
	return GetText(rows[0][0]);
}

std::vector<std::vector<Value>> FetchAll(QueryResult result) {
	std::vector<std::vector<Value>> rows;
	while (true) {
		auto chunk = result.FetchChunk();
		if (!chunk || chunk.GetRowCount() == 0) {
			break;
		}
		std::vector<Vector> vectors;
		for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
			vectors.push_back(chunk.GetVector(c));
		}
		for (idx_t r = 0; r < chunk.GetRowCount(); r++) {
			std::vector<Value> row;
			row.reserve(vectors.size());
			for (auto &vector : vectors) {
				row.push_back(vector.GetValue(r));
			}
			rows.push_back(std::move(row));
		}
	}
	return rows;
}

std::vector<std::vector<Value>> QueryInTransaction(Context &context, const std::string &sql) {
	auto connection = context.ConnectInTransaction();
	return FetchAll(connection.Execute(sql));
}

int64_t GetInt(const Value &value, int64_t null_value) {
	if (value.IsNull()) {
		return null_value;
	}
	return std::stoll(value.ToText());
}

std::string GetText(const Value &value) {
	if (value.IsNull()) {
		return std::string();
	}
	return value.ToText();
}

int64_t TimestampMillis(const Value &value) {
	auto floor_millis = [](int64_t micros) {
		return micros / 1000 - (micros % 1000 < 0 ? 1 : 0);
	};
	switch (value.GetLogicalType().GetTypeId()) {
	case LogicalTypeId::TIMESTAMP_TZ:
		return floor_millis(value.Get<timestamp_tz_t>().micros);
	case LogicalTypeId::TIMESTAMP:
		return floor_millis(value.Get<timestamp_t>().micros);
	default:
		return value.Get<timestamp_ms_t>().millis;
	}
}

std::optional<Value> StructGet(const Value &value, const std::string &name) {
	if (value.IsNull()) {
		return std::nullopt;
	}
	auto type = value.GetLogicalType();
	if (type.GetTypeId() != LogicalTypeId::STRUCT) {
		return std::nullopt;
	}
	for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
		if (type.GetStructChildName(i) == name) {
			return value.GetChild(i);
		}
	}
	return std::nullopt;
}

std::string GetFullPath(const std::string &table_path, const std::string &file_path) {
	auto lower = Lower(file_path);
	auto found = lower.rfind("/metadata/");
	if (found != std::string::npos) {
		return JoinPath(table_path, file_path.substr(found + 1));
	}
	if (StartsWith(lower, "data")) {
		return JoinPath(table_path, file_path);
	}
	found = lower.rfind("/data/");
	if (found != std::string::npos) {
		return JoinPath(table_path, file_path.substr(found + 1));
	}
	throw InvalidConfigurationException("Could not create full path from Iceberg Path (" + table_path +
	                                    ") and the relative path (" + file_path + ")");
}

std::string FormatTimestampMs(int64_t timestamp_ms) {
	auto days = timestamp_ms / 86400000;
	auto ms_of_day = timestamp_ms % 86400000;
	if (ms_of_day < 0) {
		ms_of_day += 86400000;
		days--;
	}
	// civil date from days since the epoch (Howard Hinnant)
	auto z = days + 719468;
	auto era = (z >= 0 ? z : z - 146096) / 146097;
	auto doe = z - era * 146097;
	auto yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
	auto y = yoe + era * 400;
	auto doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	auto mp = (5 * doy + 2) / 153;
	auto d = doy - (153 * mp + 2) / 5 + 1;
	auto m = mp < 10 ? mp + 3 : mp - 9;
	if (m <= 2) {
		y++;
	}
	char buffer[64];
	snprintf(buffer, sizeof(buffer), "%04lld-%02lld-%02lld %02lld:%02lld:%02lld", static_cast<long long>(y),
	         static_cast<long long>(m), static_cast<long long>(d), static_cast<long long>(ms_of_day / 3600000),
	         static_cast<long long>(ms_of_day / 60000 % 60), static_cast<long long>(ms_of_day / 1000 % 60));
	std::string result(buffer);
	auto millis = ms_of_day % 1000;
	if (millis != 0) {
		snprintf(buffer, sizeof(buffer), ".%03lld", static_cast<long long>(millis));
		std::string fraction(buffer);
		while (fraction.back() == '0') {
			fraction.pop_back();
		}
		result += fraction;
	}
	return result;
}

} // namespace iceberg_v2
