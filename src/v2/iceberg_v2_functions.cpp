#include "iceberg_v2.hpp"

#include <algorithm>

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
	RegisterBindReplace(extension, factory, "iceberg_partition_specs", PartitionSpecsBindReplace, false);
}

} // namespace iceberg_v2
