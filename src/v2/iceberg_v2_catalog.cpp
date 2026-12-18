//===----------------------------------------------------------------------===//
// ATTACH '<warehouse>' AS c (TYPE iceberg, ENDPOINT '<url>', ...): an Iceberg
// REST catalog as a virtual catalog. Namespaces are schemas, tables are read
// with the scan of iceberg_scan. Tables take INSERT and CREATE TABLE ... AS,
// whose files a write stage writes, DELETE and UPDATE through positional
// delete files (v2), ALTER TABLE and DROP TABLE.
//===----------------------------------------------------------------------===//
#include "iceberg_v2.hpp"

#include "yyjson.hpp"

#include <cctype>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <set>

namespace iceberg_v2 {

using namespace duckdb_yyjson; // NOLINT

namespace {

//===--------------------------------------------------------------------===//
// JSON and HTTP
//===--------------------------------------------------------------------===//
struct JsonDocument {
	JsonDocument(const std::string &text, const std::string &what) {
		yyjson_read_err error;
		doc = yyjson_read_opts(const_cast<char *>(text.data()), text.size(), YYJSON_READ_NOFLAG, nullptr, &error);
		if (!doc) {
			throw IOException("Could not parse the " + what + " as JSON: " + error.msg);
		}
	}
	~JsonDocument() {
		yyjson_doc_free(doc);
	}
	JsonDocument(const JsonDocument &) = delete;
	JsonDocument &operator=(const JsonDocument &) = delete;

	yyjson_val *Root() const {
		return yyjson_doc_get_root(doc);
	}

	yyjson_doc *doc;
};

std::string JsonString(yyjson_val *object, const char *key) {
	auto value = yyjson_obj_get(object, key);
	return yyjson_is_str(value) ? std::string(yyjson_get_str(value), yyjson_get_len(value)) : std::string();
}

std::string JsonWrite(yyjson_val *value) {
	size_t length = 0;
	auto text = yyjson_val_write(value, YYJSON_WRITE_NOFLAG, &length);
	if (!text) {
		throw IOException("Could not write JSON");
	}
	std::string result(text, length);
	free(text);
	return result;
}

std::string UrlEncode(const std::string &text) {
	static constexpr const char *HEX = "0123456789ABCDEF";
	std::string result;
	for (auto c : text) {
		auto byte = static_cast<unsigned char>(c);
		if (isalnum(byte) || c == '-' || c == '_' || c == '.' || c == '~') {
			result += c;
		} else {
			result += '%';
			result += HEX[byte >> 4];
			result += HEX[byte & 15];
		}
	}
	return result;
}

struct RestOptions {
	std::string warehouse;
	std::string endpoint;
	std::string prefix;
	std::string token;
	std::string access_delegation_mode = "vended_credentials";
	bool support_nested_namespaces = true;
	std::string default_region;
	std::string namespace_separator = "\x1F";
	bool purge_requested = false;
};

//! The namespace levels as a REST path component: the levels joined by the
//! namespace separator
std::string EncodeNamespace(const RestOptions &options, const std::vector<std::string> &levels) {
	std::string joined;
	for (idx_t i = 0; i < levels.size(); i++) {
		joined += (i ? options.namespace_separator : "") + levels[i];
	}
	return UrlEncode(joined);
}

struct RestResponse {
	bool missing = false;
	std::string body;
};

RestResponse Request(Context &context, const RestOptions &options, const std::string &url, bool load_table = false,
                     bool allow_missing = false, HttpMethod method = HttpMethod::HTTP_GET,
                     const std::string &body = std::string()) {
	HttpRequest request;
	request.method = method;
	request.url = url;
	if (!body.empty()) {
		request.body = body;
		request.content_type = "application/json";
	}
	if (!options.token.empty()) {
		request.headers.emplace_back("Authorization", "Bearer " + options.token);
	}
	if (load_table && options.access_delegation_mode == "vended_credentials") {
		request.headers.emplace_back("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	auto response = context.SendHttpRequest(request);
	if (response.status == 0) {
		throw IOException("Request to '" + url + "' failed: " + response.error);
	}
	RestResponse result;
	if (allow_missing && response.status == 404) {
		result.missing = true;
		return result;
	}
	if (response.status < 200 || response.status >= 300) {
		std::string message = response.body;
		try {
			JsonDocument doc(response.body, "error response");
			auto error = yyjson_obj_get(doc.Root(), "error");
			if (yyjson_is_obj(error)) {
				message = JsonString(error, "message");
			}
		} catch (std::exception &) {
		}
		throw IOException("Request to '" + url + "' returned status " + std::to_string(response.status) + ": " +
		                  message);
	}
	result.body = std::move(response.body);
	return result;
}

//! Gets a token with the OAuth2 client credentials flow
std::string FetchToken(Context &context, const std::string &server_uri, const std::string &client_id,
                       const std::string &client_secret, const std::string &scope, const std::string &grant_type) {
	HttpRequest request;
	request.method = HttpMethod::HTTP_POST;
	request.url = server_uri;
	request.headers.emplace_back("Content-Type", "application/x-www-form-urlencoded");
	request.body = "grant_type=" + UrlEncode(grant_type) + "&client_id=" + UrlEncode(client_id) +
	               "&client_secret=" + UrlEncode(client_secret) + "&scope=" + UrlEncode(scope);
	request.content_type = "application/x-www-form-urlencoded";
	auto response = context.SendHttpRequest(request);
	if (response.status != 200) {
		throw IOException("Could not get a token from '" + server_uri + "' (status " + std::to_string(response.status) +
		                  "): " + (response.error.empty() ? response.body : response.error));
	}
	JsonDocument doc(response.body, "token response");
	auto token = JsonString(doc.Root(), "access_token");
	if (token.empty()) {
		throw IOException("The token response of '" + server_uri + "' has no access_token");
	}
	return token;
}

std::string TokenEndpoint(const std::string &endpoint) {
	return JoinPath(endpoint, "v1/oauth/tokens");
}

//===--------------------------------------------------------------------===//
// The iceberg secret: OAuth2 credentials, exchanged for a token when created
//===--------------------------------------------------------------------===//
std::optional<std::string> SecretText(const Secret &secret, const char *key) {
	auto value = secret.GetValue(key);
	if (!value || value->IsNull()) {
		return std::nullopt;
	}
	return value->ToText();
}

void CreateIcebergSecret(SecretFunction::CreateInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto &in = input.GetInput();
	auto &out = input.GetOutput();
	auto token = SecretText(in, "token");
	if (!token) {
		auto client_id = SecretText(in, "client_id");
		auto client_secret = SecretText(in, "client_secret");
		if (!client_id || !client_secret) {
			throw InvalidInputException("Iceberg secret requires a 'token', or "
			                            "'client_id' and 'client_secret'");
		}
		auto server_uri = SecretText(in, "oauth2_server_uri");
		if (!server_uri) {
			auto endpoint = SecretText(in, "endpoint");
			if (!endpoint) {
				throw InvalidInputException("Iceberg secret requires 'oauth2_server_uri' or 'endpoint' to get "
				                            "a token from");
			}
			server_uri = TokenEndpoint(*endpoint);
		}
		token = FetchToken(context, *server_uri, *client_id, *client_secret,
		                   SecretText(in, "oauth2_scope").value_or("PRINCIPAL_ROLE:ALL"),
		                   SecretText(in, "oauth2_grant_type").value_or("client_credentials"));
	}
	for (auto key :
	     {"client_id", "client_secret", "oauth2_server_uri", "oauth2_scope", "oauth2_grant_type", "endpoint"}) {
		if (auto value = in.GetValue(key)) {
			out.SetValue(key, *value);
		}
	}
	out.SetValue("token", Value::Create(factory, varchar_t(*token)));
	out.AddRedactedKey("token").AddRedactedKey("client_secret");
}

//===--------------------------------------------------------------------===//
// Catalog objects
//===--------------------------------------------------------------------===//
class IcebergRestDatabase;

struct LoadedTable {
	std::string metadata_location;
	IcebergResolvedTable table;
};

class IcebergRestTransaction : public VirtualCatalogTransaction {
public:
	void Commit(Context &) override {
	}
	void Rollback(Context &) override {
	}

	//! Tables loaded in the transaction, by namespace and name; null when the
	//! catalog has no such table
	std::mutex lock;
	std::map<std::pair<std::string, std::string>, std::shared_ptr<LoadedTable>> tables;
};

class IcebergRestSchema;

//! The files a snapshot adds
struct IcebergFileChanges {
	//! Written with the default spec
	std::vector<IcebergDataFileWritten> data_files;
	//! Positional delete files, by the spec of the data files they delete from
	std::map<int32_t, std::vector<IcebergDataFileWritten>> delete_files;
};

//! The names of the row identity of a table among the columns of a DELETE or
//! UPDATE
constexpr const char *FILENAME_COLUMN = "__iceberg_filename";
constexpr const char *POSITION_COLUMN = "__iceberg_position";

class IcebergRestTable : public VirtualTableEntry {
public:
	IcebergRestTable(VirtualSchemaEntry &schema, const VirtualTableInfo &info, std::string name_p,
	                 std::shared_ptr<LoadedTable> loaded_p, IcebergOptions options_p)
	    : VirtualTableEntry(schema, info), name(std::move(name_p)), loaded(std::move(loaded_p)),
	      options(std::move(options_p)) {
	}

	void BindScan(ScanBindInput &input) override {
		iceberg_v2::BindScan(input, loaded->table, options);
	}
	void PlanModification(ModifyPlanInput &input) override;
	std::unique_ptr<VirtualTableModification> BeginModification(ModifyBeginInput &input) override;

	IcebergRestSchema &GetRestSchema();
	//! Adds a snapshot with the files to the table, in the catalog
	void CommitChanges(Context &context, IcebergRestTransaction &transaction, const IcebergFileChanges &changes);
	//! Writes the delete files of the rows of a DELETE or UPDATE, and the new rows of an UPDATE, and commits them
	void CommitRowChanges(Context &context, IcebergRestTransaction &transaction, const ColumnDataCollection &rows,
	                      const std::vector<std::string> &names, bool update);
	//! Commits updates of the metadata of the table, with requirements besides its uuid, to the catalog
	void CommitUpdates(Context &context, IcebergRestTransaction &transaction, const std::string &requirements,
	                   const std::string &updates);

	std::string name;
	std::shared_ptr<LoadedTable> loaded;
	IcebergOptions options;
};

class IcebergRestSchema : public VirtualSchemaEntry {
public:
	IcebergRestSchema(IcebergRestDatabase &database, std::vector<std::string> levels, const std::string &name);

	VirtualCatalogEntry *FindTable(TableFindInput &input) override;
	void ListTables(TableListInput &input) override;
	VirtualTableEntry &CreateTable(TableCreateInput &input) override;
	void PlanCreateTableAs(ModifyPlanInput &input) override;
	void DropTable(VirtualTableEntry &table, TableDropInput &input) override;
	void AlterTable(VirtualTableEntry &table, TableAlterInput &input) override;

	IcebergRestDatabase &GetRestDatabase();
	VirtualTableEntry &GetTableEntry(Context &context, const std::string &name,
	                                 const std::shared_ptr<LoadedTable> &loaded, const IcebergOptions &options);

	std::vector<std::string> levels;
	std::string encoded;

private:
	std::mutex lock;
	//! Entries by table name, metadata location and snapshot: an entry outlives
	//! the transactions it is used in
	std::map<std::string, std::unique_ptr<IcebergRestTable>> entries;
};

class IcebergRestDatabase : public VirtualDatabase {
public:
	explicit IcebergRestDatabase(VirtualCatalog::AttachInput &input);

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &) override {
		return std::make_unique<IcebergRestTransaction>();
	}
	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override;
	void ListSchemas(SchemaListInput &input) override;
	VirtualSchemaEntry &CreateSchema(SchemaCreateInput &input) override;
	void DropSchema(VirtualSchemaEntry &schema, SchemaDropInput &input) override;

	std::string Url(const std::string &path) const;
	std::vector<std::vector<std::string>> ListNamespaces(Context &context, const std::vector<std::string> &parent);
	std::vector<std::string> ListTableNames(Context &context, IcebergRestSchema &schema);
	std::shared_ptr<LoadedTable> LoadTable(Context &context, IcebergRestTransaction &transaction,
	                                       IcebergRestSchema &schema, const std::string &name);
	//! The table a load, create or commit response describes
	std::shared_ptr<LoadedTable> ParseLoadResult(Context &context, const std::string &body, const std::string &name);
	//! Makes the transaction see the table as it is now, or as missing for null
	void CacheTable(IcebergRestTransaction &transaction, IcebergRestSchema &schema, const std::string &name,
	                std::shared_ptr<LoadedTable> table);
	//! Makes the transaction load the table again
	void ForgetTable(IcebergRestTransaction &transaction, IcebergRestSchema &schema, const std::string &name);
	IcebergRestSchema &GetSchemaEntry(const std::vector<std::string> &levels);

	RestOptions options;
	VirtualScanFunction scan_function;

private:
	std::mutex lock;
	std::map<std::string, std::unique_ptr<IcebergRestSchema>> schemas;
};

//===--------------------------------------------------------------------===//
// The database
//===--------------------------------------------------------------------===//
std::optional<std::string> AttachText(VirtualCatalog::AttachInput &input, const char *name) {
	auto value = input.GetOption(name);
	if (!value || value->IsNull()) {
		return std::nullopt;
	}
	return value->ToText();
}

std::string WithSlash(std::string url) {
	if (!EndsWith(url, "/")) {
		url += "/";
	}
	return url;
}

IcebergRestDatabase::IcebergRestDatabase(VirtualCatalog::AttachInput &input)
    : VirtualDatabase(input), scan_function(*this, MakeScanFunction(input.GetContext().GetFactory(), "iceberg_scan")) {
	auto &context = input.GetContext();
	options.warehouse = std::string(input.GetPath());
	if (auto endpoint_type = AttachText(input, "endpoint_type")) {
		throw NotImplementedException("ENDPOINT_TYPE '" + *endpoint_type +
		                              "' is not supported yet: give the ENDPOINT of the REST catalog");
	}
	auto endpoint = AttachText(input, "uri");
	if (auto deprecated_endpoint = AttachText(input, "endpoint")) {
		if (!endpoint) {
			endpoint = deprecated_endpoint;
		}
	}
	if (auto prefix = AttachText(input, "prefix")) {
		options.prefix = *prefix;
	}
	if (auto separator = AttachText(input, "namespace_separator")) {
		if (separator->empty()) {
			throw InvalidConfigurationException("'namespace_separator' cannot be empty");
		}
		options.namespace_separator = *separator;
	}
	if (auto purge = input.GetOption("purge_requested")) {
		options.purge_requested = !purge->IsNull() && purge->Get<bool>();
	}
	// Options of writes this implementation does not use
	for (auto name : {"stage_create_tables", "remove_files_on_delete", "disable_multi_table_commit",
	                  "skip_create_table_metadata_updates", "default_table_location_from_namespace",
	                  "use_metadata_location", "table_resolution", "max_table_staleness", "encode_entire_prefix"}) {
		input.GetOption(name);
	}
	auto secret_name = AttachText(input, "secret");
	auto authorization_type = Lower(AttachText(input, "authorization_type").value_or("oauth2"));
	if (authorization_type != "oauth2" && authorization_type != "none") {
		throw NotImplementedException("AUTHORIZATION_TYPE '" + authorization_type + "' is not supported yet");
	}
	if (auto mode = AttachText(input, "access_delegation_mode")) {
		options.access_delegation_mode = Lower(*mode);
		if (options.access_delegation_mode != "vended_credentials" && options.access_delegation_mode != "none") {
			throw InvalidInputException("Unrecognized access delegation mode '" + *mode +
			                            "': expected 'vended_credentials' or 'none'");
		}
	}
	if (auto nested = input.GetOption("support_nested_namespaces")) {
		options.support_nested_namespaces = !nested->IsNull() && nested->Get<bool>();
	}
	if (auto region = AttachText(input, "default_region")) {
		options.default_region = *region;
	}
	if (auto default_schema = AttachText(input, "default_schema")) {
		input.SetDefaultSchema(*default_schema);
	}
	auto client_id = AttachText(input, "client_id");
	auto client_secret = AttachText(input, "client_secret");
	auto server_uri = AttachText(input, "oauth2_server_uri");
	auto scope = AttachText(input, "oauth2_scope");
	auto grant_type = AttachText(input, "oauth2_grant_type");
	auto token = AttachText(input, "token");

	std::optional<Secret> secret;
	if (secret_name) {
		secret = context.GetSecretByName(*secret_name);
		if (!secret) {
			throw InvalidConfigurationException("Secret '" + *secret_name + "' does not exist");
		}
		if (Lower(secret->GetType()) != "iceberg") {
			throw InvalidConfigurationException("Secret '" + *secret_name + "' is not an iceberg secret");
		}
	} else if (authorization_type == "oauth2" && !token && !client_id) {
		secret = context.LookupSecret(options.warehouse, "iceberg");
	}
	if (!endpoint && secret) {
		endpoint = SecretText(*secret, "endpoint");
	}
	if (!endpoint) {
		throw InvalidInputException("No 'uri' was given for the Iceberg REST catalog");
	}
	options.endpoint = *endpoint;
	if (authorization_type == "oauth2") {
		if (token) {
			options.token = *token;
		} else if (client_id || client_secret) {
			if (!client_id || !client_secret) {
				throw InvalidInputException("Both 'client_id' and 'client_secret' are required for OAuth2");
			}
			options.token =
			    FetchToken(context, server_uri.value_or(TokenEndpoint(*endpoint)), *client_id, *client_secret,
			               scope.value_or("PRINCIPAL_ROLE:ALL"), grant_type.value_or("client_credentials"));
		} else if (secret) {
			options.token = SecretText(*secret, "token").value_or("");
		}
	}
	// The prefix of the warehouse, among the defaults and overrides of the
	// catalog's config
	auto url = WithSlash(options.endpoint) + "v1/config";
	if (!options.warehouse.empty()) {
		url += "?warehouse=" + UrlEncode(options.warehouse);
	}
	auto explicit_prefix = !options.prefix.empty();
	JsonDocument doc(Request(context, options, url).body, "catalog config");
	for (auto section : {"defaults", "overrides"}) {
		auto prefix = JsonString(yyjson_obj_get(doc.Root(), section), "prefix");
		if (!prefix.empty() && !explicit_prefix) {
			options.prefix = prefix;
		}
	}
}

std::string IcebergRestDatabase::Url(const std::string &path) const {
	auto url = WithSlash(options.endpoint) + "v1/";
	if (!options.prefix.empty()) {
		url += UrlEncode(options.prefix) + "/";
	}
	return url + path;
}

std::vector<std::vector<std::string>> IcebergRestDatabase::ListNamespaces(Context &context,
                                                                          const std::vector<std::string> &parent) {
	std::vector<std::vector<std::string>> result;
	std::string page_token;
	do {
		auto url = Url("namespaces");
		std::string separator = "?";
		if (!parent.empty()) {
			url += separator + "parent=" + EncodeNamespace(options, parent);
			separator = "&";
		}
		if (!page_token.empty()) {
			url += separator + "pageToken=" + UrlEncode(page_token);
		}
		JsonDocument doc(Request(context, options, url).body, "namespace list");
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "namespaces"), index, max, entry) {
			std::vector<std::string> levels;
			size_t level_index, level_max;
			yyjson_val *level;
			yyjson_arr_foreach(entry, level_index, level_max, level) {
				levels.emplace_back(yyjson_get_str(level), yyjson_get_len(level));
			}
			result.push_back(levels);
			if (options.support_nested_namespaces) {
				for (auto &child : ListNamespaces(context, levels)) {
					result.push_back(std::move(child));
				}
			}
		}
		page_token = JsonString(doc.Root(), "next-page-token");
	} while (!page_token.empty());
	return result;
}

std::vector<std::string> IcebergRestDatabase::ListTableNames(Context &context, IcebergRestSchema &schema) {
	std::vector<std::string> result;
	std::string page_token;
	do {
		auto url = Url("namespaces/" + schema.encoded + "/tables");
		if (!page_token.empty()) {
			url += "?pageToken=" + UrlEncode(page_token);
		}
		JsonDocument doc(Request(context, options, url).body, "table list");
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "identifiers"), index, max, entry) {
			result.push_back(JsonString(entry, "name"));
		}
		page_token = JsonString(doc.Root(), "next-page-token");
	} while (!page_token.empty());
	return result;
}

//! Makes the storage credentials the catalog vended for a table available to
//! the reads of its files
void CreateVendedSecret(Context &context, const RestOptions &options, const std::string &location, yyjson_val *config) {
	auto key_id = JsonString(config, "s3.access-key-id");
	if (key_id.empty()) {
		return;
	}
	auto &factory = context.GetFactory();
	auto secret = Secret::Create(factory);
	secret.SetType("s3").SetProvider("config").SetPersistType("temporary");
	secret.SetName("__internal_iceberg_" + std::to_string(std::hash<std::string>()(location)));
	secret.AddScope(location);
	auto set = [&](const char *key, const std::string &value) {
		if (!value.empty()) {
			secret.SetValue(key, Value::Create(factory, varchar_t(value)));
		}
	};
	set("key_id", key_id);
	set("secret", JsonString(config, "s3.secret-access-key"));
	set("session_token", JsonString(config, "s3.session-token"));
	auto region = JsonString(config, "s3.region");
	if (region.empty()) {
		region = JsonString(config, "client.region");
	}
	set("region", region.empty() ? options.default_region : region);
	auto endpoint = JsonString(config, "s3.endpoint");
	if (!endpoint.empty()) {
		auto scheme = endpoint.find("://");
		if (scheme != std::string::npos) {
			if (endpoint.substr(0, scheme) == "http") {
				secret.SetValue("use_ssl", Value::Create(factory, false));
			}
			endpoint = endpoint.substr(scheme + 3);
		}
		set("endpoint", endpoint);
		set("url_style", "path");
	}
	context.CreateSecret(secret, SecretOnConflict::REPLACE);
}

std::shared_ptr<LoadedTable> IcebergRestDatabase::LoadTable(Context &context, IcebergRestTransaction &transaction,
                                                            IcebergRestSchema &schema, const std::string &name) {
	auto key = std::make_pair(schema.encoded, name);
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto entry = transaction.tables.find(key);
		if (entry != transaction.tables.end()) {
			return entry->second;
		}
	}
	auto response =
	    Request(context, options, Url("namespaces/" + schema.encoded + "/tables/" + UrlEncode(name)), true, true);
	std::shared_ptr<LoadedTable> result;
	if (!response.missing) {
		result = ParseLoadResult(context, response.body, name);
	}
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.tables[key] = result;
	return result;
}

std::shared_ptr<LoadedTable> IcebergRestDatabase::ParseLoadResult(Context &context, const std::string &body,
                                                                  const std::string &name) {
	JsonDocument doc(body, "table load response");
	auto result = std::make_shared<LoadedTable>();
	result->metadata_location = JsonString(doc.Root(), "metadata-location");
	auto metadata = yyjson_obj_get(doc.Root(), "metadata");
	if (!yyjson_is_obj(metadata)) {
		throw IOException("The load response of table '" + name + "' has no metadata");
	}
	result->table.metadata = ParseTableMetadata(JsonWrite(metadata));
	result->table.table_location = result->table.metadata.location;
	auto config = yyjson_obj_get(doc.Root(), "config");
	if (yyjson_is_obj(config)) {
		CreateVendedSecret(context, options, result->table.table_location, config);
	}
	return result;
}

void IcebergRestDatabase::CacheTable(IcebergRestTransaction &transaction, IcebergRestSchema &schema,
                                     const std::string &name, std::shared_ptr<LoadedTable> table) {
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.tables[std::make_pair(schema.encoded, name)] = std::move(table);
}

void IcebergRestDatabase::ForgetTable(IcebergRestTransaction &transaction, IcebergRestSchema &schema,
                                      const std::string &name) {
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.tables.erase(std::make_pair(schema.encoded, name));
}

IcebergRestSchema &IcebergRestDatabase::GetSchemaEntry(const std::vector<std::string> &levels) {
	std::string name;
	for (idx_t i = 0; i < levels.size(); i++) {
		name += (i ? "." : "") + levels[i];
	}
	std::lock_guard<std::mutex> guard(lock);
	auto &entry = schemas[name];
	if (!entry) {
		entry = std::make_unique<IcebergRestSchema>(*this, levels, name);
	}
	return *entry;
}

VirtualSchemaEntry *IcebergRestDatabase::FindSchema(SchemaFindInput &input) {
	auto name = std::string(input.GetName());
	auto levels = options.support_nested_namespaces ? Split(name, '.') : std::vector<std::string> {name};
	auto response =
	    Request(input.GetContext(), options, Url("namespaces/" + EncodeNamespace(options, levels)), false, true);
	if (response.missing) {
		return nullptr;
	}
	return &GetSchemaEntry(levels);
}

void IcebergRestDatabase::ListSchemas(SchemaListInput &input) {
	for (auto &levels : ListNamespaces(input.GetContext(), {})) {
		input.Add(GetSchemaEntry(levels));
	}
}

//===--------------------------------------------------------------------===//
// Schemas and tables
//===--------------------------------------------------------------------===//
IcebergRestSchema::IcebergRestSchema(IcebergRestDatabase &database, std::vector<std::string> levels_p,
                                     const std::string &name)
    : VirtualSchemaEntry(database, name), levels(std::move(levels_p)),
      encoded(EncodeNamespace(database.options, levels)) {
}

IcebergRestDatabase &IcebergRestSchema::GetRestDatabase() {
	return GetDatabase().Cast<IcebergRestDatabase>();
}

//! The options of a scan at the snapshot an AT clause names
IcebergOptions AtClauseOptions(const AtClause *at_clause) {
	IcebergOptions options;
	if (!at_clause) {
		return options;
	}
	auto unit = Lower(std::string(at_clause->GetUnit()));
	auto value = at_clause->GetValue();
	if (unit == "version") {
		options.snapshot_source = SnapshotSource::FROM_ID;
		options.snapshot_id = value.Get<int64_t>();
	} else if (unit == "timestamp") {
		options.snapshot_source = SnapshotSource::FROM_TIMESTAMP;
		options.snapshot_timestamp_ms = value.Get<timestamp_ms_t>().millis;
	} else {
		throw NotImplementedException("Unit '" + unit + "' for time travel is not supported");
	}
	return options;
}

VirtualTableEntry &IcebergRestSchema::GetTableEntry(Context &context, const std::string &name,
                                                    const std::shared_ptr<LoadedTable> &loaded,
                                                    const IcebergOptions &options) {
	auto snapshot = loaded->table.GetSnapshot(options);
	auto key = name + "\n" + loaded->metadata_location + "\n" +
	           std::to_string(snapshot.snapshot ? snapshot.snapshot->snapshot_id : -1);
	std::lock_guard<std::mutex> guard(lock);
	auto &entry = entries[key];
	if (!entry) {
		auto &factory = context.GetFactory();
		auto &schema = loaded->table.metadata.GetSchema(snapshot.schema_id);
		VirtualTableInfo info(name);
		for (idx_t i = 0; i < schema.columns.size(); i++) {
			auto &column = schema.columns[i];
			info.AddColumn(column.name, factory.ParseType(column.duckdb_type));
			if (column.required) {
				info.SetColumnNotNull(i);
			}
		}
		info.SetScanFunction(GetRestDatabase().scan_function);
		// DELETE and UPDATE find their rows by the file and position the reader read them at
		bool has_reader_names = false;
		for (auto &column : schema.columns) {
			auto lower = Lower(column.name);
			has_reader_names = has_reader_names || lower == "filename" || lower == "file_row_number";
		}
		if (!has_reader_names) {
			auto filename = info.AddVirtualColumn("filename", factory.ParseType("VARCHAR"));
			auto position = info.AddVirtualColumn("file_row_number", factory.ParseType("BIGINT"));
			info.SetRowIdentity({filename, position});
			info.SetUpdateAllColumns();
		}
		// Pin the scan to the snapshot the entry was built for
		IcebergOptions pinned = options;
		if (snapshot.snapshot) {
			pinned.snapshot_source = SnapshotSource::FROM_ID;
			pinned.snapshot_id = snapshot.snapshot->snapshot_id;
		}
		entry = std::make_unique<IcebergRestTable>(*this, info, name, loaded, pinned);
	}
	return *entry;
}

VirtualCatalogEntry *IcebergRestSchema::FindTable(TableFindInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto name = std::string(input.GetName());
	auto loaded = GetRestDatabase().LoadTable(context, transaction, *this, name);
	if (!loaded) {
		return nullptr;
	}
	return &GetTableEntry(context, name, loaded, AtClauseOptions(input.GetAtClause()));
}

void IcebergRestSchema::ListTables(TableListInput &input) {
	if (input.GetKind() != TableListInput::Kind::TABLE) {
		return;
	}
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto &database = GetRestDatabase();
	for (auto &name : database.ListTableNames(context, *this)) {
		auto loaded = database.LoadTable(context, transaction, *this, name);
		if (loaded) {
			input.Add(GetTableEntry(context, name, loaded, IcebergOptions()));
		}
	}
}

//===--------------------------------------------------------------------===//
// Writes: INSERT and CREATE TABLE ... AS write parquet files in a write stage,
// whose files the modification commits as a snapshot; DROP TABLE.
//===--------------------------------------------------------------------===//
IcebergTableWrite TableWrite(const IcebergTableMetadata &metadata) {
	IcebergTableWrite result;
	result.location = metadata.location;
	result.table_uuid = metadata.table_uuid;
	result.format_version = metadata.format_version;
	result.schema = metadata.GetSchema(metadata.current_schema_id);
	result.spec = metadata.GetPartitionSpec(metadata.default_spec_id);
	result.last_column_id = metadata.last_column_id;
	result.properties = metadata.properties;
	return result;
}

std::string DataDirectory(const IcebergTableMetadata &metadata) {
	auto entry = metadata.properties.find("write.data.path");
	if (entry != metadata.properties.end()) {
		return entry->second;
	}
	return JoinPath(metadata.location, "data");
}

void CheckWritable(const IcebergTableMetadata &metadata, const std::string &name) {
	if (metadata.format_version < 2) {
		throw NotImplementedException("Writing to the Iceberg v1 table '" + name + "' is not supported");
	}
	auto &schema = metadata.GetSchema(metadata.current_schema_id);
	for (auto &field : metadata.GetPartitionSpec(metadata.default_spec_id).fields) {
		PartitionExpression(field, schema);
	}
}

int32_t DefaultFormatVersion(Context &context) {
	auto rows = QueryInTransaction(context, "SELECT current_setting('iceberg_default_format_version')");
	auto version = rows.empty() ? 2 : GetInt(rows[0][0], 2);
	if (version != 2 && version != 3) {
		throw InvalidInputException("iceberg_default_format_version must be 2 or 3, got " + std::to_string(version));
	}
	return static_cast<int32_t>(version);
}

//! What CREATE TABLE ... WITH (...) sets: the format version, the location and
//! the other table properties
struct CreateOptions {
	int32_t format_version = 2;
	std::string location;
	std::map<std::string, std::string> properties;
};

CreateOptions ParseCreateOptions(Context &context, const std::vector<std::pair<std::string, Value>> &options) {
	static constexpr const char *RESERVED[] = {"uuid",
	                                           "snapshot-count",
	                                           "current-snapshot-id",
	                                           "current-snapshot-summary",
	                                           "current-snapshot-timestamp-ms",
	                                           "current-schema",
	                                           "default-partition-spec",
	                                           "default-sort-order"};
	auto &factory = context.GetFactory();
	CreateOptions result;
	result.format_version = DefaultFormatVersion(context);
	for (auto &option : options) {
		auto name = Lower(option.first);
		if (option.second.IsNull()) {
			throw InvalidInputException("NULL is not supported as a valid option for '" + option.first + "'");
		}
		if (name == "format-version") {
			auto version = option.second.Cast(factory, factory.ParseType("INTEGER")).Get<int32_t>();
			if (version < 1) {
				throw InvalidInputException("The lowest supported iceberg version is 1!");
			}
			if (version > MAX_ICEBERG_FORMAT_VERSION) {
				throw InvalidInputException("The highest supported iceberg version is " +
				                            std::to_string(MAX_ICEBERG_FORMAT_VERSION) + "!");
			}
			result.format_version = version;
			continue;
		}
		if (name == "location") {
			result.location = option.second.ToText();
			continue;
		}
		for (auto reserved : RESERVED) {
			if (name == reserved) {
				throw InvalidInputException("'" + option.first +
				                            "' is a reserved Iceberg table property and can't be changed with "
				                            "CREATE TABLE ... WITH");
			}
		}
		result.properties[option.first] = option.second.ToText();
	}
	// new tables shred their variants unless the statement says otherwise
	result.properties.emplace("write.parquet.shred-variants", "true");
	return result;
}

//! Adds the columns that partition the files of an insert to its write stage
void PlanPartitionedWrite(ModifyPlanInput &input, const IcebergSchema &schema, const IcebergPartitionSpec &spec,
                          bool cast) {
	auto &factory = input.GetContext().GetFactory();
	for (auto &column : schema.columns) {
		auto name = SQLIdentifier(column.name);
		input.AddWriteColumn(column.name, cast ? "CAST(" + name + " AS " + column.duckdb_type + ")" : name);
	}
	for (auto &field : spec.fields) {
		input.AddWriteColumn(field.name, PartitionExpression(field, schema));
		input.SetWriteOption("PARTITION_BY", Value::Create(factory, varchar_t(field.name)));
	}
	input.SetWriteOption("WRITE_PARTITION_COLUMNS", Value::Create(factory, false));
}

//! Declares the write stage of an insert: parquet files with the field ids of
//! the schema in a directory
void PlanWrite(ModifyPlanInput &input, const IcebergSchema &schema, const IcebergPartitionSpec &spec,
               const std::map<std::string, std::string> &properties, const std::string &directory, bool cast) {
	auto &factory = input.GetContext().GetFactory();
	auto partitioned = !spec.fields.empty();
	input.WriteFiles("parquet", directory);
	if (!partitioned) {
		input.SetWriteOption("PER_THREAD_OUTPUT", Value::Create(factory, true));
	}
	input.SetWriteOption("FILENAME_PATTERN", Value::Create(factory, varchar_t("{uuidv7}")));
	input.SetWriteOption("OVERWRITE_OR_IGNORE", Value::Create(factory, true));
	input.SetWriteOption("FIELD_IDS", ParquetFieldIdsValue(factory, schema));
	auto target_size = properties.find("write.target-file-size-bytes");
	if (target_size != properties.end() && !partitioned) {
		input.SetWriteOption("FILE_SIZE_BYTES", Value::Create(factory, varchar_t(target_size->second)));
	}
	for (auto &option : ParquetPropertyOptions(schema, properties)) {
		input.SetWriteOption(option.first, Value::Create(factory, varchar_t(option.second)));
	}
	std::vector<std::pair<std::string, Value>> unshredded;
	if (!UnshreddedVariants(schema, properties).empty()) {
		for (auto &column : schema.columns) {
			if (column.type == "variant") {
				unshredded.emplace_back(column.name, Value::Create(factory, varchar_t("VARIANT")));
			}
		}
		input.SetWriteOption("SHREDDING", Value::CreateStruct(factory, unshredded));
	}
	if (partitioned) {
		PlanPartitionedWrite(input, schema, spec, cast);
	} else if (cast) {
		for (auto &column : schema.columns) {
			auto name = SQLIdentifier(column.name);
			input.AddWriteColumn(column.name, "CAST(" + name + " AS " + column.duckdb_type + ")");
		}
	}
}

//! The partition tuple of a file written with a spec, from the statistics and
//! the partition keys the copy reported: NULL where the source column is
std::vector<std::optional<std::string>>
PartitionValues(const IcebergPartitionSpec &spec, const IcebergSchema &schema,
                const std::map<std::string, std::map<std::string, std::string>> &statistics,
                const std::map<std::string, std::string> &partition_keys, idx_t row_count) {
	std::vector<std::optional<std::string>> result;
	for (auto &field : spec.fields) {
		auto stats = statistics.find(PartitionSourceStatsKey(field, schema));
		bool all_null = false;
		if (stats != statistics.end()) {
			auto null_count = stats->second.find("null_count");
			all_null = null_count != stats->second.end() && null_count->second == std::to_string(row_count);
		}
		auto value = partition_keys.find(field.name);
		if (field.transform == "void" || all_null || value == partition_keys.end()) {
			result.emplace_back(std::nullopt);
		} else {
			result.emplace_back(value->second);
		}
	}
	return result;
}

//! The entries of a MAP value with VARCHAR keys, without the NULL values
std::map<std::string, Value> MapEntries(const Value &value) {
	std::map<std::string, Value> result;
	if (value.IsNull()) {
		return result;
	}
	for (idx_t i = 0; i + 1 < value.GetChildCount(); i += 2) {
		auto entry = value.GetChild(i + 1);
		if (!entry.IsNull()) {
			result.emplace(value.GetChild(i).ToText(), std::move(entry));
		}
	}
	return result;
}

//! A file a COPY ... (RETURN_STATS) wrote
struct CopiedFile {
	IcebergDataFileWritten file;
	std::map<std::string, std::map<std::string, std::string>> statistics;
	std::map<std::string, std::string> partition_keys;
};

//! Runs a COPY ... (RETURN_STATS) of a query over `rows`, named
//! `__iceberg_rows` with the column names `names`, into `directory`
std::vector<CopiedFile> CopyRows(Connection &connection, const std::string &sql, const ColumnDataCollection &rows,
                                 const std::vector<std::string> &names, const std::string &directory) {
	auto statements = connection.ParseSQL(sql);
	auto statement = statements.Next();
	statement.AddCollection("__iceberg_rows", rows, names);
	std::vector<CopiedFile> result;
	for (auto &stats : FetchAll(connection.Execute(statement))) {
		CopiedFile copied;
		copied.file.path = WrittenFilePath(directory, GetText(stats[0]));
		copied.file.record_count = GetInt(stats[1]);
		copied.file.file_size = GetInt(stats[2]);
		copied.file.column_statistics = "CAST(" + stats[4].ToSQLString() + " AS MAP(VARCHAR, MAP(VARCHAR, VARCHAR)))";
		for (auto &column : MapEntries(stats[4])) {
			for (auto &statistic : MapEntries(column.second)) {
				copied.statistics[column.first][statistic.first] = statistic.second.ToText();
			}
		}
		if (stats.size() > 5) {
			for (auto &key : MapEntries(stats[5])) {
				copied.partition_keys[key.first] = key.second.ToText();
			}
		}
		result.push_back(std::move(copied));
	}
	return result;
}

class IcebergRestInsert : public VirtualTableModification {
public:
	explicit IcebergRestInsert(IcebergRestTable &table) : table(table) {
	}

	void Sink(SinkInput &input) override {
		auto &metadata = table.loaded->table.metadata;
		auto &schema = metadata.GetSchema(metadata.current_schema_id);
		auto &spec = metadata.GetPartitionSpec(metadata.default_spec_id);
		for (auto &file : input.GetWrittenFiles()) {
			IcebergDataFileWritten written;
			written.path = WrittenFilePath(DataDirectory(metadata), file.path);
			written.record_count = static_cast<int64_t>(file.row_count);
			written.file_size = static_cast<int64_t>(file.file_size);
			written.column_statistics = ColumnStatisticsSQL(file.column_statistics);
			written.partition =
			    PartitionValues(spec, schema, file.column_statistics, file.partition_keys, file.row_count);
			files.push_back(std::move(written));
		}
	}

	void Finalize(FinalizeInput &input) override {
		if (files.empty()) {
			return;
		}
		IcebergFileChanges changes;
		changes.data_files = std::move(files);
		table.CommitChanges(input.GetContext(), input.GetTransaction().Cast<IcebergRestTransaction>(), changes);
	}

private:
	IcebergRestTable &table;
	std::vector<IcebergDataFileWritten> files;
};

//! A DELETE or UPDATE: collects the rows, then writes positional delete files
//! for them, and data files with the new rows of an update
class IcebergRestRowChange : public VirtualTableModification {
public:
	IcebergRestRowChange(IcebergRestTable &table, VirtualTableEntry::ModifyBeginInput &input)
	    : table(table), update(input.GetKind() == VirtualTableEntry::Modification::UPDATE_ROWS) {
		auto &factory = input.GetContext().GetFactory();
		auto column_count = input.GetColumnCount();
		if (input.GetIdentityCount() != 2 || (update && column_count != table.GetColumnCount())) {
			throw InternalException("A change of the Iceberg table '" + table.name +
			                        "' does not receive every column and the row identity");
		}
		for (idx_t position = 0; position < column_count; position++) {
			auto index = input.GetColumnIndex(position);
			names.emplace_back(table.GetColumnName(index));
			types.push_back(table.GetColumnType(index));
		}
		names.emplace_back(FILENAME_COLUMN);
		types.push_back(factory.ParseType("VARCHAR"));
		names.emplace_back(POSITION_COLUMN);
		types.push_back(factory.ParseType("BIGINT"));
		rows.emplace(factory, types);
	}

	void Sink(SinkInput &input) override {
		std::lock_guard<std::mutex> guard(lock);
		rows->Append(input.GetChunk());
	}

	void Finalize(FinalizeInput &input) override {
		if (rows->GetRowCount() == 0) {
			return;
		}
		table.CommitRowChanges(input.GetContext(), input.GetTransaction().Cast<IcebergRestTransaction>(), *rows, names,
		                       update);
	}

private:
	IcebergRestTable &table;
	bool update;
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	std::mutex lock;
	std::optional<ColumnDataCollection> rows;
};

IcebergRestSchema &IcebergRestTable::GetRestSchema() {
	return GetSchema().Cast<IcebergRestSchema>();
}

void IcebergRestTable::PlanModification(ModifyPlanInput &input) {
	auto &metadata = loaded->table.metadata;
	CheckWritable(metadata, name);
	auto write = TableWrite(metadata);
	PlanWrite(input, write.schema, write.spec, write.properties, DataDirectory(metadata), false);
}

std::unique_ptr<VirtualTableModification> IcebergRestTable::BeginModification(ModifyBeginInput &input) {
	if (input.GetKind() != Modification::INSERT_ROWS) {
		auto &metadata = loaded->table.metadata;
		CheckWritable(metadata, name);
		if (metadata.format_version >= 3) {
			throw NotImplementedException("Deleting rows of the Iceberg v3 table '" + name +
			                              "' takes deletion vectors, which are not supported yet");
		}
		return std::make_unique<IcebergRestRowChange>(*this, input);
	}
	if (!input.WritesFiles()) {
		throw InternalException("An insert into the Iceberg table '" + name + "' was planned without a write stage");
	}
	auto &metadata = loaded->table.metadata;
	CheckWritable(metadata, name);
	// a CREATE TABLE ... AS learns the location and the field ids once the
	// catalog created the table
	auto &factory = input.GetContext().GetFactory();
	input.SetWritePath(DataDirectory(metadata));
	input.SetWriteOption("field_ids", ParquetFieldIdsValue(factory, metadata.GetSchema(metadata.current_schema_id)));
	return std::make_unique<IcebergRestInsert>(*this);
}

int64_t SummaryValue(const IcebergSnapshot *snapshot, const std::string &key) {
	if (!snapshot) {
		return 0;
	}
	for (auto &entry : snapshot->summary) {
		if (entry.first == key) {
			try {
				return std::stoll(entry.second);
			} catch (std::exception &) {
				return 0;
			}
		}
	}
	return 0;
}

std::string NamespaceJSON(const std::vector<std::string> &levels) {
	std::string result;
	for (auto &level : levels) {
		result += (result.empty() ? "" : ", ") + JsonQuote(level);
	}
	return "[" + result + "]";
}

void IcebergRestTable::CommitUpdates(Context &context, IcebergRestTransaction &transaction,
                                     const std::string &requirements, const std::string &updates) {
	auto &metadata = loaded->table.metadata;
	auto &schema = GetRestSchema();
	auto &database = schema.GetRestDatabase();
	auto body = "{\"identifier\": {\"namespace\": " + NamespaceJSON(schema.levels) + ", \"name\": " + JsonQuote(name) +
	            "}, \"requirements\": [{\"type\": \"assert-table-uuid\", \"uuid\": " + JsonQuote(metadata.table_uuid) +
	            "}" + requirements + "], \"updates\": [" + updates + "]}";
	auto response =
	    Request(context, database.options, database.Url("namespaces/" + schema.encoded + "/tables/" + UrlEncode(name)),
	            false, false, HttpMethod::HTTP_POST, body);
	database.CacheTable(transaction, schema, name, database.ParseLoadResult(context, response.body, name));
}

void IcebergRestTable::CommitChanges(Context &context, IcebergRestTransaction &transaction,
                                     const IcebergFileChanges &changes) {
	auto &metadata = loaded->table.metadata;
	auto write = TableWrite(metadata);
	const IcebergSnapshot *current =
	    metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	if (current && current->manifest_list.empty()) {
		throw NotImplementedException("Changing the Iceberg table '" + name +
		                              "', whose snapshot has no manifest list, is not supported");
	}
	auto &files = changes.data_files;
	int64_t added_rows = 0;
	int64_t added_size = 0;
	std::set<std::pair<int32_t, std::vector<std::optional<std::string>>>> partitions;
	for (auto &file : files) {
		added_rows += file.record_count;
		added_size += file.file_size;
		partitions.emplace(write.spec.spec_id, file.partition);
	}
	int64_t delete_file_count = 0;
	int64_t deleted_positions = 0;
	int64_t delete_size = 0;
	for (auto &spec_files : changes.delete_files) {
		for (auto &file : spec_files.second) {
			delete_file_count++;
			deleted_positions += file.record_count;
			delete_size += file.file_size;
			partitions.emplace(spec_files.first, file.partition);
		}
	}
	auto connection = context.ConnectInTransaction();
	auto snapshot_id = GenerateSnapshotId();
	auto sequence_number = metadata.last_sequence_number + 1;
	auto first_row_id = metadata.next_row_id.value_or(0);
	std::vector<IcebergWrittenManifest> manifests;
	if (!files.empty()) {
		auto manifest = WriteDataManifest(context, connection, write, snapshot_id, sequence_number,
		                                  DataFilesRelation(write, files), nullptr, "");
		manifest.added_files = static_cast<int32_t>(files.size());
		manifest.added_rows = added_rows;
		if (write.format_version >= 3) {
			manifest.first_row_id = first_row_id;
		}
		manifests.push_back(std::move(manifest));
	}
	for (auto &spec_files : changes.delete_files) {
		auto delete_write = write;
		delete_write.spec = metadata.GetPartitionSpec(spec_files.first);
		auto manifest = WriteDataManifest(context, connection, delete_write, snapshot_id, sequence_number,
		                                  DataFilesRelation(delete_write, spec_files.second), nullptr, "", true);
		manifest.added_files = static_cast<int32_t>(spec_files.second.size());
		for (auto &file : spec_files.second) {
			manifest.added_rows += file.record_count;
		}
		manifests.push_back(std::move(manifest));
	}

	IcebergNewSnapshot snapshot;
	snapshot.snapshot_id = snapshot_id;
	if (current) {
		snapshot.parent_snapshot_id = current->snapshot_id;
	}
	snapshot.sequence_number = sequence_number;
	snapshot.timestamp_ms =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
	        .count();
	snapshot.operation = delete_file_count == 0 ? "append" : files.empty() ? "delete" : "overwrite";
	snapshot.schema_id = metadata.current_schema_id;
	snapshot.first_row_id = first_row_id;
	snapshot.added_rows = added_rows;
	snapshot.manifest_list = JoinPath(JoinPath(metadata.location, "metadata"),
	                                  "snap-" + std::to_string(snapshot_id) + "-1-" + GenerateUUID() + ".avro");
	auto total = [&](const char *key, int64_t added) {
		return std::to_string(SummaryValue(current, key) + added);
	};
	if (!files.empty()) {
		snapshot.summary = {{"added-data-files", std::to_string(files.size())},
		                    {"added-records", std::to_string(added_rows)},
		                    {"added-files-size", std::to_string(added_size)}};
	}
	if (delete_file_count > 0) {
		snapshot.summary.emplace_back("added-delete-files", std::to_string(delete_file_count));
		snapshot.summary.emplace_back("added-position-delete-files", std::to_string(delete_file_count));
		snapshot.summary.emplace_back("added-position-deletes", std::to_string(deleted_positions));
		if (files.empty()) {
			snapshot.summary.emplace_back("added-files-size", std::to_string(delete_size));
		}
	}
	snapshot.summary.emplace_back("changed-partition-count", std::to_string(partitions.size()));
	snapshot.summary.emplace_back("total-data-files", total("total-data-files", static_cast<int64_t>(files.size())));
	snapshot.summary.emplace_back("total-records", total("total-records", added_rows));
	snapshot.summary.emplace_back("total-files-size", total("total-files-size", added_size + delete_size));
	snapshot.summary.emplace_back("total-delete-files", total("total-delete-files", delete_file_count));
	snapshot.summary.emplace_back("total-position-deletes", total("total-position-deletes", deleted_positions));
	snapshot.summary.emplace_back("total-equality-deletes", total("total-equality-deletes", 0));
	WriteManifestList(connection, write, manifests, snapshot.manifest_list, current ? current->manifest_list : "");

	auto current_id = current ? std::to_string(current->snapshot_id) : std::string("null");
	CommitUpdates(context, transaction,
	              ", {\"type\": \"assert-ref-snapshot-id\", \"ref\": \"main\", \"snapshot-id\": " + current_id + "}",
	              "{\"action\": \"add-snapshot\", \"snapshot\": " + SnapshotJSON(snapshot, write.format_version) +
	                  "}, {\"action\": \"set-snapshot-ref\", \"ref-name\": \"main\", \"type\": "
	                  "\"branch\", \"snapshot-id\": " +
	                  std::to_string(snapshot_id) + "}");
}

void IcebergRestTable::CommitRowChanges(Context &context, IcebergRestTransaction &transaction,
                                        const ColumnDataCollection &rows, const std::vector<std::string> &names,
                                        bool update) {
	auto &metadata = loaded->table.metadata;
	const IcebergSnapshot *current =
	    metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	if (!current) {
		throw InternalException("Rows of the Iceberg table '" + name + "', which has no snapshot, were changed");
	}
	// the data files of the snapshot, by the path the scan read them at
	struct DataFileEntry {
		int32_t spec_id;
		const IcebergDataFile *file;
	};
	auto manifests = ReadSnapshotManifests(context, loaded->table, *current, options);
	std::vector<DataFileEntry> data_files;
	std::string paths;
	for (auto &manifest : manifests) {
		if (manifest.manifest.content != ManifestContent::DATA) {
			continue;
		}
		for (auto &entry : manifest.entries) {
			if (entry.status == EntryStatus::DELETED || entry.data_file.content != FileContent::DATA) {
				continue;
			}
			paths += (paths.empty() ? "" : ", ") + std::string("(") +
			         SQLString(options.ResolvePath(loaded->table.table_location, entry.data_file.file_path)) + ", " +
			         SQLString(entry.data_file.file_path) + ", " + std::to_string(data_files.size()) + ")";
			data_files.push_back({manifest.manifest.partition_spec_id, &entry.data_file});
		}
	}
	if (data_files.empty()) {
		throw InternalException("Rows of the Iceberg table '" + name + "' were changed in a snapshot without files");
	}
	auto connection = context.ConnectInTransaction();
	auto directory = DataDirectory(metadata);
	auto fs = context.GetFileSystem();
	if (!fs.Exists(directory)) {
		fs.CreateDirectory(directory);
	}
	IcebergFileChanges changes;
	// a positional delete file for each data file rows are deleted from, in its partition
	auto deletes_sql = "COPY (SELECT m.file_path AS file_path, r." + std::string(POSITION_COLUMN) +
	                   " AS pos, m.file_index AS __iceberg_file FROM __iceberg_rows r JOIN (VALUES " + paths +
	                   ") m(scan_path, file_path, file_index) ON r." + FILENAME_COLUMN +
	                   " = m.scan_path ORDER BY file_path, pos) TO " + SQLString(directory) +
	                   " (FORMAT parquet, FIELD_IDS {file_path: 2147483546, pos: 2147483545}, "
	                   "PARTITION_BY (__iceberg_file), WRITE_PARTITION_COLUMNS false, "
	                   "FILENAME_PATTERN '{uuidv7}-deletes', OVERWRITE_OR_IGNORE true, RETURN_STATS)";
	int64_t deleted = 0;
	for (auto &copied : CopyRows(connection, deletes_sql, rows, names, directory)) {
		auto key = copied.partition_keys.find("__iceberg_file");
		if (key == copied.partition_keys.end()) {
			throw InternalException("A delete file of the Iceberg table '" + name + "' has no data file");
		}
		auto &data = data_files.at(std::stoull(key->second));
		auto &spec = metadata.GetPartitionSpec(data.spec_id);
		auto &file = copied.file;
		file.referenced_data_file = data.file->file_path;
		file.column_statistics = "NULL::MAP(VARCHAR, MAP(VARCHAR, VARCHAR))";
		for (auto &field : spec.fields) {
			std::optional<std::string> value;
			for (auto &partition : data.file->partition) {
				if (partition.first == field.name) {
					value = partition.second;
				}
			}
			file.partition.push_back(value);
		}
		deleted += file.record_count;
		changes.delete_files[spec.spec_id].push_back(std::move(file));
	}
	if (deleted != static_cast<int64_t>(rows.GetRowCount())) {
		throw InternalException("The Iceberg table '" + name +
		                        "' had rows changed in files its snapshot does not list");
	}
	if (update) {
		auto write = TableWrite(metadata);
		auto select = CastToSchema(write.schema);
		auto copy_options = ParquetWriteOptions(write.schema, write.properties) + ", RETURN_STATS";
		std::string target;
		if (write.spec.fields.empty()) {
			target = JoinPath(directory, GenerateUUID() + ".parquet");
		} else {
			std::string partition_by;
			for (auto &field : write.spec.fields) {
				select += ", " + PartitionExpression(field, write.schema) + " AS " + SQLIdentifier(field.name);
				partition_by += (partition_by.empty() ? "" : ", ") + SQLIdentifier(field.name);
			}
			target = directory;
			copy_options += ", PARTITION_BY (" + partition_by +
			                "), WRITE_PARTITION_COLUMNS false, FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE true";
		}
		auto sql =
		    "COPY (SELECT " + select + " FROM __iceberg_rows) TO " + SQLString(target) + " (" + copy_options + ")";
		for (auto &copied : CopyRows(connection, sql, rows, names, directory)) {
			copied.file.partition = PartitionValues(write.spec, write.schema, copied.statistics, copied.partition_keys,
			                                        static_cast<idx_t>(copied.file.record_count));
			changes.data_files.push_back(std::move(copied.file));
		}
	}
	CommitChanges(context, transaction, changes);
}

VirtualSchemaEntry &IcebergRestDatabase::CreateSchema(SchemaCreateInput &input) {
	auto name = std::string(input.GetName());
	auto levels = options.support_nested_namespaces ? Split(name, '.') : std::vector<std::string> {name};
	auto body = "{\"namespace\": " + NamespaceJSON(levels) + ", \"properties\": {}}";
	Request(input.GetContext(), options, Url("namespaces"), false, false, HttpMethod::HTTP_POST, body);
	return GetSchemaEntry(levels);
}

void IcebergRestDatabase::DropSchema(VirtualSchemaEntry &schema, SchemaDropInput &input) {
	auto &rest_schema = schema.Cast<IcebergRestSchema>();
	Request(input.GetContext(), options, Url("namespaces/" + rest_schema.encoded), false, false,
	        HttpMethod::HTTP_DELETE);
}

VirtualTableEntry &IcebergRestSchema::CreateTable(TableCreateInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto name = std::string(input.GetName());
	if (input.GetConstraintCount() > 0) {
		throw NotImplementedException("Constraints other than NOT NULL are not supported for Iceberg tables");
	}
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		if (input.GetColumnDefault(i) || input.GetColumnGenerated(i)) {
			throw NotImplementedException("Column defaults and generated columns are not supported for Iceberg "
			                              "tables yet");
		}
		names.emplace_back(input.GetColumnName(i));
		types.push_back(input.GetColumnType(i));
	}
	auto options = ParseCreateOptions(context, input.GetOptions());
	int32_t last_column_id = 0;
	auto iceberg_schema = BuildIcebergSchema(names, types, options.format_version, last_column_id);
	for (idx_t i = 0; i < iceberg_schema.columns.size(); i++) {
		iceberg_schema.columns[i].required = input.IsColumnNotNull(i);
	}
	auto spec = BuildPartitionSpec(input.GetKeys(TableClause::PARTITIONED_BY), iceberg_schema, 0, 1000);
	auto sort_keys = input.GetKeys(TableClause::SORTED_BY);
	auto properties = "\"format-version\": \"" + std::to_string(options.format_version) + "\"";
	for (auto &property : options.properties) {
		properties += ", " + JsonQuote(property.first) + ": " + JsonQuote(property.second);
	}
	auto body = "{\"name\": " + JsonQuote(name) + ", \"schema\": " + SchemaToJSON(iceberg_schema) +
	            ", \"partition-spec\": " + PartitionSpecJSON(spec) +
	            ", \"write-order\": " + SortOrderJSON(sort_keys, iceberg_schema, sort_keys.empty() ? 0 : 1) +
	            ", \"stage-create\": false, \"properties\": {" + properties + "}" +
	            (options.location.empty() ? std::string() : ", \"location\": " + JsonQuote(options.location)) + "}";
	auto &database = GetRestDatabase();
	auto response = Request(context, database.options, database.Url("namespaces/" + encoded + "/tables"), true, false,
	                        HttpMethod::HTTP_POST, body);
	auto loaded = database.ParseLoadResult(context, response.body, name);
	database.CacheTable(transaction, *this, name, loaded);
	return GetTableEntry(context, name, loaded, IcebergOptions());
}

void IcebergRestSchema::PlanCreateTableAs(ModifyPlanInput &input) {
	auto &context = input.GetContext();
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		names.emplace_back(input.GetColumnName(i));
		types.push_back(input.GetColumnType(i));
	}
	int32_t last_column_id = 0;
	auto options = ParseCreateOptions(context, input.GetOptions());
	auto schema = BuildIcebergSchema(names, types, options.format_version, last_column_id);
	auto spec = BuildPartitionSpec(input.GetKeys(TableClause::PARTITIONED_BY), schema, 0, 1000);
	// the table has no location yet: the begin of the modification sets the path
	// once the catalog created it
	PlanWrite(input, schema, spec, options.properties, "iceberg-table-location-of-create-table-as", true);
}

void IcebergRestSchema::DropTable(VirtualTableEntry &table, TableDropInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto &rest_table = table.Cast<IcebergRestTable>();
	auto &database = GetRestDatabase();
	auto url = database.Url("namespaces/" + encoded + "/tables/" + UrlEncode(rest_table.name));
	if (database.options.purge_requested) {
		url += "?purgeRequested=true";
	}
	Request(context, database.options, url, false, false, HttpMethod::HTTP_DELETE);
	database.CacheTable(transaction, *this, rest_table.name, nullptr);
}

//===--------------------------------------------------------------------===//
// ALTER TABLE: a new schema, partition spec or sort order, or a rename
//===--------------------------------------------------------------------===//
//! A Catalog Error
Exception CatalogError(const std::string &message) {
	return Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, message);
}

//! Rebuilds the DuckDB type of a nested field from its children
void RefreshDuckDBType(IcebergColumn &column) {
	for (auto &child : column.children) {
		RefreshDuckDBType(child);
	}
	if (column.type == "struct") {
		std::string children;
		for (auto &child : column.children) {
			children += (children.empty() ? "" : ", ") + SQLIdentifier(child.name) + " " + child.duckdb_type;
		}
		column.duckdb_type = "STRUCT(" + children + ")";
	} else if (column.type == "list") {
		column.duckdb_type = column.children[0].duckdb_type + "[]";
	} else if (column.type == "map") {
		column.duckdb_type = "MAP(" + column.children[0].duckdb_type + ", " + column.children[1].duckdb_type + ")";
	}
}

std::string DottedPath(const std::vector<std::string> &path) {
	std::string result;
	for (auto &name : path) {
		result += (result.empty() ? "" : ".") + name;
	}
	return result;
}

//! The column or field at a path of a schema, with the columns or fields it is
//! in
IcebergColumn &FindField(IcebergSchema &schema, const std::vector<std::string> &path, const std::string &table) {
	auto *fields = &schema.columns;
	IcebergColumn *result = nullptr;
	for (idx_t i = 0; i < path.size(); i++) {
		if (result && result->type == "map" && Lower(path[i]) == "key") {
			throw CatalogError("Cannot alter '" + DottedPath(path) + "': map keys can't be changed");
		}
		result = nullptr;
		for (auto &field : *fields) {
			if (Lower(field.name) == Lower(path[i])) {
				result = &field;
			}
		}
		if (!result) {
			throw BinderException("Table \"" + table + "\" does not have a column with name \"" + DottedPath(path) +
			                      "\"");
		}
		fields = &result->children;
	}
	return *result;
}

//! Removes the column or field at a path of a schema
void RemoveField(IcebergSchema &schema, const std::vector<std::string> &path, const std::string &table) {
	auto *fields = &schema.columns;
	if (path.size() > 1) {
		auto parent = path;
		parent.pop_back();
		fields = &FindField(schema, parent, table).children;
	}
	for (idx_t i = 0; i < fields->size(); i++) {
		if (Lower((*fields)[i].name) == Lower(path.back())) {
			fields->erase(fields->begin() + static_cast<std::ptrdiff_t>(i));
			return;
		}
	}
	throw BinderException("Table \"" + table + "\" does not have a column with name \"" + DottedPath(path) + "\"");
}

bool ReferencesField(const IcebergColumn &column, int32_t field_id) {
	if (column.id == field_id) {
		return true;
	}
	for (auto &child : column.children) {
		if (ReferencesField(child, field_id)) {
			return true;
		}
	}
	return false;
}

//! Throws unless a primitive may be promoted to a type, as the Iceberg spec allows
void VerifyPromotion(const IcebergTableMetadata &metadata, const IcebergColumn &column, const IcebergColumn &target) {
	std::string extra_info;
	auto source = column.type;
	auto allowed = false;
	if (source == "int") {
		allowed = target.type == "long";
	} else if (source == "float") {
		allowed = target.type == "double";
	} else if (StartsWith(source, "decimal") && StartsWith(target.type, "decimal")) {
		auto scale = [](const std::string &type) {
			return std::stoi(type.substr(type.find(',') + 1));
		};
		auto precision = [](const std::string &type) {
			return std::stoi(type.substr(type.find('(') + 1));
		};
		if (scale(source) != scale(target.type)) {
			extra_info = "(DECIMAL evolution has to preserve the original scale, for reference: DECIMAL(width, scale))";
		} else if (precision(target.type) < precision(source)) {
			extra_info =
			    "(DECIMAL evolution can only increase the width, not lower it, for reference: DECIMAL(width, scale))";
		} else {
			allowed = true;
		}
	} else if (source == "date" && (target.type == "timestamp" || target.type == "timestamp_ns")) {
		auto &spec = metadata.GetPartitionSpec(metadata.default_spec_id);
		for (auto &field : spec.fields) {
			if (field.source_id == column.id) {
				extra_info = " (there is a partition field that refers to the column (name: " + field.name +
				             ", partition_field_id: " + std::to_string(field.field_id) + "))";
			}
		}
		if (extra_info.empty()) {
			allowed = metadata.format_version >= 3;
			if (!allowed) {
				extra_info = std::string(" (DATE to ") +
				             (target.type == "timestamp_ns" ? "TIMESTAMP_NS" : "TIMESTAMP") +
				             " is an Iceberg V3 feature)";
			}
		}
	}
	for (auto &order : metadata.sort_orders) {
		if (order.order_id != metadata.default_sort_order_id) {
			continue;
		}
		for (auto source_id : order.source_ids) {
			if (source_id == column.id) {
				allowed = false;
				extra_info = " (there is a sort order that refers to the column (sort_order_id: " +
				             std::to_string(order.order_id) + "))";
			}
		}
	}
	if (!allowed) {
		throw CatalogError("Column '" + column.name + "' of type '" + column.duckdb_type +
		                   "' can't be altered to type '" + target.duckdb_type + "'" + extra_info);
	}
}

void IcebergRestSchema::AlterTable(VirtualTableEntry &table, TableAlterInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto &database = GetRestDatabase();
	auto table_name = table.Cast<IcebergRestTable>().name;
	auto loaded = database.LoadTable(context, transaction, *this, table_name);
	if (!loaded) {
		throw CatalogError("Table with name " + table_name + " does not exist!");
	}
	auto &metadata = loaded->table.metadata;
	auto &rest_table = GetTableEntry(context, table_name, loaded, IcebergOptions()).Cast<IcebergRestTable>();
	auto kind = input.GetKind();
	// only some alterations have a new name and a column
	std::string new_name;
	if (kind == Alteration::RENAME_TABLE || kind == Alteration::RENAME_COLUMN || kind == Alteration::RENAME_FIELD ||
	    kind == Alteration::ADD_COLUMN || kind == Alteration::ADD_FIELD) {
		new_name = std::string(input.GetNewName());
	}
	std::vector<std::string> path;
	if (kind != Alteration::RENAME_TABLE && kind != Alteration::ADD_COLUMN && kind != Alteration::SET_PARTITIONED_BY &&
	    kind != Alteration::SET_SORTED_BY) {
		for (auto &name : input.GetColumnPath()) {
			path.emplace_back(name);
		}
	}
	if (kind == Alteration::RENAME_TABLE) {
		auto identifier = [&](const std::string &name) {
			return "{\"namespace\": " + NamespaceJSON(levels) + ", \"name\": " + JsonQuote(name) + "}";
		};
		auto body = "{\"source\": " + identifier(table_name) + ", \"destination\": " + identifier(new_name) + "}";
		Request(context, database.options, database.Url("tables/rename"), false, false, HttpMethod::HTTP_POST, body);
		database.CacheTable(transaction, *this, table_name, nullptr);
		database.ForgetTable(transaction, *this, new_name);
		return;
	}
	auto requirement = [](const char *type, const char *key, int64_t value) {
		return ", {\"type\": \"" + std::string(type) + "\", \"" + key + "\": " + std::to_string(value) + "}";
	};
	std::vector<std::string> key_sql;
	if (kind == Alteration::SET_PARTITIONED_BY || kind == Alteration::SET_SORTED_BY) {
		for (auto &key : input.GetKeys()) {
			key_sql.emplace_back(key);
		}
	}
	auto schema = metadata.GetSchema(metadata.current_schema_id);
	if (kind == Alteration::SET_PARTITIONED_BY) {
		if (metadata.format_version < 2) {
			throw NotImplementedException("Partition evolution on Iceberg V" + std::to_string(metadata.format_version) +
			                              " tables");
		}
		int32_t spec_id = 0;
		for (auto &spec : metadata.partition_specs) {
			spec_id = std::max(spec_id, spec.first + 1);
		}
		auto spec = BuildPartitionSpec(key_sql, schema, spec_id, metadata.last_partition_id + 1);
		rest_table.CommitUpdates(
		    context, transaction,
		    requirement("assert-current-schema-id", "current-schema-id", metadata.current_schema_id) +
		        requirement("assert-last-assigned-partition-id", "last-assigned-partition-id",
		                    metadata.last_partition_id),
		    "{\"action\": \"add-spec\", \"spec\": " + PartitionSpecJSON(spec) +
		        "}, {\"action\": \"set-default-spec\", \"spec-id\": -1}");
		return;
	}
	if (kind == Alteration::SET_SORTED_BY) {
		auto requirements = requirement("assert-current-schema-id", "current-schema-id", metadata.current_schema_id);
		if (key_sql.empty()) {
			rest_table.CommitUpdates(context, transaction, requirements,
			                         "{\"action\": \"set-default-sort-order\", \"sort-order-id\": 0}");
			return;
		}
		int32_t order_id = 1;
		for (auto &order : metadata.sort_orders) {
			order_id = std::max(order_id, order.order_id + 1);
		}
		rest_table.CommitUpdates(
		    context, transaction, requirements,
		    "{\"action\": \"add-sort-order\", \"sort-order\": " + SortOrderJSON(key_sql, schema, order_id) +
		        "}, {\"action\": \"set-default-sort-order\", \"sort-order-id\": -1}");
		return;
	}
	auto last_column_id = metadata.last_column_id;
	auto has_default = [&]() {
		auto value = input.GetColumnDefault();
		return value && Lower(std::string(*value)) != "null";
	};
	switch (kind) {
	case Alteration::ADD_COLUMN:
	case Alteration::ADD_FIELD: {
		if (has_default()) {
			throw NotImplementedException("Column defaults and generated columns are not supported for Iceberg "
			                              "tables yet");
		}
		auto type = input.GetColumnType();
		auto nested = type.GetTypeId() == LogicalTypeId::STRUCT || type.GetTypeId() == LogicalTypeId::LIST ||
		              type.GetTypeId() == LogicalTypeId::MAP || type.GetTypeId() == LogicalTypeId::ARRAY;
		if (kind == Alteration::ADD_COLUMN && nested) {
			throw NotImplementedException("ADD COLUMN for Nested Types not supported for Iceberg tables");
		}
		auto column = MakeIcebergColumn(new_name, type, metadata.format_version, last_column_id);
		if (kind == Alteration::ADD_COLUMN) {
			schema.columns.push_back(std::move(column));
		} else {
			auto &parent = FindField(schema, path, table_name);
			if (parent.type != "struct") {
				throw CatalogError("Can't add field '" + new_name + "' to column '" + DottedPath(path) +
				                   "', because the parent is not a struct");
			}
			parent.children.push_back(std::move(column));
		}
		break;
	}
	case Alteration::DROP_COLUMN:
	case Alteration::DROP_FIELD: {
		auto &field = FindField(schema, path, table_name);
		auto &spec = metadata.GetPartitionSpec(metadata.default_spec_id);
		for (auto &partition_field : spec.fields) {
			if (ReferencesField(field, partition_field.source_id)) {
				throw CatalogError("Can't drop column '" + DottedPath(path) +
				                   "' as it is referenced by the current partition spec's field: '" +
				                   partition_field.name + "' (field id: " + std::to_string(partition_field.field_id) +
				                   ")");
			}
		}
		for (auto &order : metadata.sort_orders) {
			if (order.order_id != metadata.default_sort_order_id) {
				continue;
			}
			for (auto source_id : order.source_ids) {
				if (ReferencesField(field, source_id)) {
					throw CatalogError("Can't drop column '" + DottedPath(path) +
					                   "' as it is referenced by sort order " + std::to_string(order.order_id));
				}
			}
		}
		RemoveField(schema, path, table_name);
		if (schema.columns.empty()) {
			throw CatalogError("Cannot drop column: table '" + table_name + "' only has one column remaining!");
		}
		break;
	}
	case Alteration::RENAME_COLUMN:
	case Alteration::RENAME_FIELD:
		FindField(schema, path, table_name).name = new_name;
		break;
	case Alteration::SET_COLUMN_TYPE: {
		if (input.GetUsingExpression()) {
			throw NotImplementedException("ALTER TYPE with a USING expression is not supported for Iceberg tables");
		}
		auto &column = FindField(schema, path, table_name);
		int32_t unused_id = 0;
		auto target = MakeIcebergColumn(column.name, input.GetColumnType(), metadata.format_version, unused_id);
		VerifyPromotion(metadata, column, target);
		column.type = target.type;
		column.duckdb_type = target.duckdb_type;
		break;
	}
	case Alteration::SET_COLUMN_NOT_NULL:
		throw InvalidInputException("Cannot change nullable column to non-nullable");
	case Alteration::DROP_COLUMN_NOT_NULL:
		FindField(schema, path, table_name).required = false;
		break;
	case Alteration::SET_COLUMN_DEFAULT:
		throw NotImplementedException("Column defaults and generated columns are not supported for Iceberg tables yet");
	default:
		throw NotImplementedException("This ALTER TABLE is not supported for Iceberg tables");
	}
	for (auto &column : schema.columns) {
		RefreshDuckDBType(column);
	}
	int32_t schema_id = 0;
	for (auto &existing : metadata.schemas) {
		schema_id = std::max(schema_id, existing.first + 1);
	}
	schema.schema_id = schema_id;
	rest_table.CommitUpdates(context, transaction,
	                         requirement("assert-current-schema-id", "current-schema-id", metadata.current_schema_id),
	                         "{\"action\": \"add-schema\", \"schema\": " + SchemaToJSON(schema) +
	                             ", \"last-column-id\": " + std::to_string(last_column_id) +
	                             "}, {\"action\": \"set-current-schema\", \"schema-id\": -1}");
}

} // namespace

void RegisterCatalog(Extension &extension, Factory &factory) {
	auto secret = SecretFunction::Create(factory);
	secret.SetType("iceberg").SetProvider("config").SetDefault();
	auto varchar = factory.ParseType("VARCHAR");
	for (auto name : {"client_id", "client_secret", "oauth2_server_uri", "oauth2_scope", "oauth2_grant_type",
	                  "endpoint", "token"}) {
		secret.AddNamedParameter(name, varchar);
	}
	secret.SetCreateCallback(CreateIcebergSecret);
	extension.Register(secret);

	auto catalog = VirtualCatalog::Create<IcebergRestDatabase>(factory, "iceberg");
	catalog.SetTimeTravel(true);
	catalog.SetTableClauseSupported(TableClause::PARTITIONED_BY)
	    .SetTableClauseSupported(TableClause::SORTED_BY)
	    .SetTableClauseSupported(TableClause::WITH_OPTIONS);
	extension.Register(catalog);
}

} // namespace iceberg_v2
