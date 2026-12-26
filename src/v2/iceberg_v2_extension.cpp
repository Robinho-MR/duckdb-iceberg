#include "iceberg_v2.hpp"

namespace iceberg_v2 {

namespace {

void LoadRequiredExtension(Context &context, const std::string &name) {
	try {
		context.AutoloadExtension(name);
	} catch (std::exception &ex) {
		throw MissingExtensionException("The iceberg extension requires the " + name +
		                                " extension, but it could not be loaded. Try running \"INSTALL " + name +
		                                "; LOAD " + name + ";\" first.\nCause: " + ex.what());
	}
}

void CheckClockSkew(CustomOption::UpdateInput &input) {
	auto value = input.GetValue();
	if (value.IsNull() || value.Get<int64_t>() < 0) {
		throw InvalidConfigurationException(std::string("'") + METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE +
		                                    "' must be a non-negative number of milliseconds");
	}
}

void CheckMaxReservedManifestEntries(CustomOption::UpdateInput &input) {
	auto value = input.GetValue();
	if (value.IsNull() || value.Get<uint64_t>() == 0 || value.Get<uint64_t>() > MAX_MAX_RESERVED_MANIFEST_ENTRIES) {
		throw InvalidConfigurationException(std::string("'") + MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE +
		                                    "' must be between 1 and " +
		                                    std::to_string(MAX_MAX_RESERVED_MANIFEST_ENTRIES) + " (the maximum), got " +
		                                    (value.IsNull() ? std::string("NULL") : value.ToText()));
	}
}

void CheckStructNullDefaultInterpretation(CustomOption::UpdateInput &input) {
	auto value = input.GetValue();
	if (value.IsNull()) {
		return;
	}
	auto interpretation = value.ToText();
	if (interpretation != "{}") {
		throw InvalidConfigurationException(
		    "'__iceberg_unsafe_struct_null_default_interp' must be NULL or '{}', got '" + interpretation + "'");
	}
}

void CheckDefaultFormatVersion(CustomOption::UpdateInput &input) {
	auto value = input.GetValue();
	if (value.IsNull()) {
		return;
	}
	auto version = value.Get<uint64_t>();
	if (version == 1) {
		throw NotImplementedException("Writing Iceberg tables with format-version 1 is not supported, use 2, 3 or 4");
	}
	if (version < 2 || version > static_cast<uint64_t>(iceberg_v2::MAX_ICEBERG_APPEND_VERSION)) {
		throw InvalidConfigurationException("'iceberg_default_format_version' must be 2, 3 or 4, got " +
		                                    std::to_string(version));
	}
}

void CheckPartitionOverwriteMode(CustomOption::UpdateInput &input) {
	auto value = input.GetValue();
	if (value.IsNull()) {
		throw InvalidConfigurationException(
		    "'iceberg_partition_overwrite_mode' must be 'static' or 'dynamic', got NULL");
	}
	auto mode = Lower(value.ToText());
	if (mode != "static" && mode != "dynamic") {
		throw InvalidConfigurationException("'iceberg_partition_overwrite_mode' must be 'static' or 'dynamic', got '" +
		                                    value.ToText() + "'");
	}
}

void RegisterOption(Extension &extension, Factory &factory, const std::string &name, const std::string &type,
                    const Value &default_value, const std::string &description, bool global_only = false,
                    CustomOption::UpdateCallback update = nullptr) {
	auto option = CustomOption::Create(factory);
	option.SetName(name).SetType(factory.ParseType(type)).SetDefaultValue(default_value).SetDescription(description);
	if (global_only) {
		option.SetDefaultScope(SettingScope::GLOBAL).SetSupportsScope(SettingScope::SESSION, false);
	}
	if (update) {
		option.SetUpdateCallback(update);
	}
	extension.Register(option);
}

void RegisterOptions(Extension &extension, Factory &factory) {
	auto boolean = [&](bool value) {
		return Value::Create(factory, value);
	};
	RegisterOption(extension, factory, VERSION_GUESSING_CONFIG_VARIABLE, "BOOLEAN", boolean(false),
	               "Enable globbing the filesystem (if possible) to find the "
	               "latest version metadata. This could result "
	               "in reading an uncommitted version.");
	RegisterOption(extension, factory, SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE, "BOOLEAN", boolean(true),
	               "When true (default), trust the deletion-vector offset and length recorded in the manifest and skip "
	               "structural Puffin footer verification. Set to false to require a valid Puffin footer; this rejects "
	               "Delta deletion-vector files referenced by UniForm and legacy DuckDB bare-blob files.",
	               true);
	RegisterOption(extension, factory, "iceberg_enable_manifest_cache", "BOOLEAN", boolean(true),
	               "Cache immutable parsed Iceberg manifests");
	RegisterOption(extension, factory, "iceberg_enable_multi_file_scan_tasks", "BOOLEAN", boolean(true),
	               "Accepted for compatibility and ignored: iceberg_scan_tasks has one way of reading its files");
	RegisterOption(extension, factory, "iceberg_test_force_token_expiry", "BOOLEAN", boolean(false),
	               "DEBUG SETTING: force OAuth2 token expiry for testing automatic refresh");
	RegisterOption(extension, factory, "iceberg_default_format_version", "UBIGINT",
	               Value::Create(factory, static_cast<uint64_t>(2)),
	               "The Iceberg format version used when creating a new table "
	               "without an explicit 'format-version' "
	               "property. Valid values are 2, 3 and 4.",
	               false, CheckDefaultFormatVersion);
	RegisterOption(extension, factory, iceberg_v2::ROOT_MANIFEST_MAX_INLINED_DATA_FILES, "UBIGINT",
	               Value::Create(factory, iceberg_v2::DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES),
	               "Maximum number of live data files to inline in a V4 root manifest on append. Set to 0 to write "
	               "all data files to leaf manifests.");
	RegisterOption(extension, factory, ENABLE_TABLE_STATISTICS_CONFIG_VARIABLE, "BOOLEAN", boolean(true),
	               "Give the optimizer the distinct counts recorded in a table's statistics files");
	RegisterOption(extension, factory, "iceberg_use_metadata_log", "BOOLEAN", boolean(true),
	               "Use metadata-log to select table metadata as of the "
	               "transaction start for snapshot isolation. "
	               "Disable to accept the latest table metadata resolved by the "
	               "transaction instead",
	               true);
	RegisterOption(extension, factory, METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE, "BIGINT",
	               Value::Create(factory, static_cast<int64_t>(0)),
	               "Clock-skew allowance in milliseconds when "
	               "iceberg_use_metadata_log is enabled. Table metadata up "
	               "to this far after transaction start is considered visible. "
	               "Set to 0 for strict timestamp "
	               "comparisons.",
	               true, CheckClockSkew);
	RegisterOption(extension, factory, MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE, "UBIGINT",
	               Value::Create(factory, DEFAULT_MAX_RESERVED_MANIFEST_ENTRIES),
	               "The maximum number of manifest entries the manifest-list file counts may reserve up front for a "
	               "single manifest. Scanning a manifest that declares more entries fails; the setting can be raised "
	               "up to 100000000.",
	               false, CheckMaxReservedManifestEntries);
	RegisterOption(extension, factory, "iceberg_use_server_side_scan_planning", "BOOLEAN", boolean(false),
	               "Whether or not to use server-side scanning planning (if available)", true);
	RegisterOption(extension, factory, "iceberg_logging_post_body_truncate_limit", "UBIGINT",
	               Value::Create(factory, static_cast<uint64_t>(10000)),
	               "Maximum number of characters of a REST catalog POST body to "
	               "include in Iceberg log messages. "
	               "Bodies longer than this are truncated with a trailing '... "
	               "(truncated)' marker. Set to 0 to omit "
	               "the body.");
	RegisterOption(extension, factory, "iceberg_test_disable_file_pruning", "BOOLEAN", boolean(false),
	               "DEBUG SETTING: skip the manifest and data file pruning of filter pushdown, to compare results "
	               "with and without it");
	RegisterOption(extension, factory, "__iceberg_unsafe_struct_null_default_interp", "VARCHAR",
	               Value::CreateNull(factory, factory.ParseType("VARCHAR")),
	               "DANGEROUS TESTING-ONLY SETTING: interpret a null Iceberg STRUCT default as an empty struct whose "
	               "fields use their own defaults. The only non-null value accepted is '{}'.",
	               true, CheckStructNullDefaultInterpretation);
	RegisterOption(
	    extension, factory, "iceberg_partition_overwrite_mode", "VARCHAR",
	    Value::Create(factory, varchar_t(std::string("static"))),
	    "Which rows INSERT OVERWRITE replaces in an Iceberg table: 'static' replaces the rows that match the "
	    "static values of its PARTITION clause, every row when there are none; 'dynamic' replaces the "
	    "partitions that receive rows",
	    false, CheckPartitionOverwriteMode);
	RegisterOption(extension, factory, "iceberg_equality_delete_fast_filter", "BOOLEAN", boolean(true),
	               "Apply byte-comparable equality deletes through a shared "
	               "columnar flat hash filter instead of a "
	               "bound expression per delete row. Unsupported types retain "
	               "the upstream expression path.",
	               true);
	RegisterOption(extension, factory, "iceberg_store_written_files", "BOOLEAN", boolean(false),
	               "Add the data files each Iceberg write stages to the temporary table "
	               "iceberg_written_files, with their operation and written_at time, in the write's transaction");
}

//! INSERT OVERWRITE [TABLE] t [PARTITION (...)] ... stands for DuckDB's INSERT INTO t OVERWRITE [PARTITION (...)] ...
void RewriteInsertOverwrite(GrammarExtension::StatementInput &input) {
	auto match = input.GetMatch();
	if (match.GetChildCount() != 9) {
		throw InternalException("IcebergInsertOverwrite matched " + std::to_string(match.GetChildCount()) +
		                        " elements instead of 9");
	}
	auto values = match.GetChild(8);
	if (values.Find("DefaultValues")) {
		throw Exception(DUCKDB_V2_ERROR_QUERY_PARSER,
		                "INSERT OVERWRITE needs a query, DEFAULT VALUES is not supported");
	}
	// the WITH clause, the table, the PARTITION clause, BY NAME or POSITION, the column list and the query
	std::string sql(match.GetChild(0).GetText());
	sql += " INSERT INTO " + std::string(match.GetChild(4).GetText()) + " OVERWRITE";
	for (idx_t i = 5; i < 9; i++) {
		sql += " " + std::string(match.GetChild(i).GetText());
	}
	input.SetSql(sql);
}

void RegisterInsertOverwriteGrammar(Extension &extension, Factory &factory) {
	auto grammar = GrammarExtension::Create(factory);
	grammar.SetName("iceberg_insert_overwrite")
	    .SetDescription("INSERT OVERWRITE for Iceberg tables")
	    .AddRule("IcebergOverwritePartitionClause <- 'PARTITION' Parens(List(IcebergOverwritePartitionEntry))")
	    .AddRule("IcebergOverwritePartitionEntry <- ColId IcebergOverwritePartitionValue?")
	    .AddRule("IcebergOverwritePartitionValue <- '=' Expression")
	    .AddStatement("IcebergInsertOverwrite <- WithClause? 'INSERT' 'OVERWRITE' 'TABLE'? BaseTableName "
	                  "IcebergOverwritePartitionClause? ByNameOrPosition? InsertColumnList? InsertValues",
	                  RewriteInsertOverwrite);
	extension.Register(grammar);
}

} // namespace

} // namespace iceberg_v2

using namespace duckdb::cxx;

DUCKDB_CPP_EXTENSION_ENTRYPOINT(Extension &extension, Context &context) {
	// The scans read parquet files and avro manifests through the readers of
	// these extensions
	iceberg_v2::LoadRequiredExtension(context, "parquet");
	iceberg_v2::LoadRequiredExtension(context, "avro");
	// gzip-compressed metadata is read through read_json_objects
	iceberg_v2::LoadRequiredExtension(context, "json");
	auto &factory = context.GetFactory();
	iceberg_v2::RegisterOptions(extension, factory);
	auto log_type = LogType::Create(factory);
	log_type.SetName("Iceberg").SetLevel(LogLevel::LOG_DEBUG);
	extension.Register(log_type);
	// one structured entry per data file a write staged, as iceberg_store_written_files stores them
	auto written_log_type = LogType::Create(factory);
	written_log_type.SetName("IcebergDataFileWritten")
	    .SetLevel(LogLevel::LOG_INFO)
	    .SetMessageType(factory.ParseType("STRUCT(\"table\" VARCHAR, file_path VARCHAR, record_count BIGINT, "
	                                      "file_size_in_bytes BIGINT, operation VARCHAR, written_at TIMESTAMPTZ)"));
	extension.Register(written_log_type);
	iceberg_v2::RegisterScanFunctions(extension, factory);
	iceberg_v2::RegisterMetadataFunctions(extension, factory);
	iceberg_v2::RegisterTransformFunctions(extension, factory);
	iceberg_v2::RegisterCatalog(extension, factory);
	iceberg_v2::RegisterWriteFunctions(extension, factory);
	iceberg_v2::RegisterMumblingFunctions(extension, factory);
	iceberg_v2::RegisterInsertOverwriteGrammar(extension, factory);
}
