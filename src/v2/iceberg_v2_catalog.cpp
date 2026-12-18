//===----------------------------------------------------------------------===//
// ATTACH '<warehouse>' AS c (TYPE iceberg, ENDPOINT '<url>', ...): an Iceberg
// REST catalog as a virtual catalog. Namespaces are schemas, tables are read
// with the scan of iceberg_scan. Read-only.
//===----------------------------------------------------------------------===//
#include "iceberg_v2.hpp"

#include "yyjson.hpp"

#include <cctype>
#include <cstdlib>
#include <functional>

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
                     bool allow_missing = false) {
	HttpRequest request;
	request.method = HttpMethod::HTTP_GET;
	request.url = url;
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

class IcebergRestTable : public VirtualTableEntry {
public:
	IcebergRestTable(VirtualSchemaEntry &schema, const VirtualTableInfo &info, std::shared_ptr<LoadedTable> loaded_p,
	                 IcebergOptions options_p)
	    : VirtualTableEntry(schema, info), loaded(std::move(loaded_p)), options(std::move(options_p)) {
	}

	void BindScan(ScanBindInput &input) override {
		iceberg_v2::BindScan(input, loaded->table, options);
	}

	std::shared_ptr<LoadedTable> loaded;
	IcebergOptions options;
};

class IcebergRestSchema : public VirtualSchemaEntry {
public:
	IcebergRestSchema(IcebergRestDatabase &database, std::vector<std::string> levels, const std::string &name);

	VirtualCatalogEntry *FindTable(TableFindInput &input) override;
	void ListTables(TableListInput &input) override;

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

	std::string Url(const std::string &path) const;
	std::vector<std::vector<std::string>> ListNamespaces(Context &context, const std::vector<std::string> &parent);
	std::vector<std::string> ListTableNames(Context &context, IcebergRestSchema &schema);
	std::shared_ptr<LoadedTable> LoadTable(Context &context, IcebergRestTransaction &transaction,
	                                       IcebergRestSchema &schema, const std::string &name);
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
	// Options of writes: the database is read-only
	for (auto name : {"stage_create_tables", "purge_requested", "remove_files_on_delete", "disable_multi_table_commit",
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
	input.SetReadOnly();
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
		JsonDocument doc(response.body, "table load response");
		result = std::make_shared<LoadedTable>();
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
	}
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.tables[key] = result;
	return result;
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
		// Pin the scan to the snapshot the entry was built for
		IcebergOptions pinned = options;
		if (snapshot.snapshot) {
			pinned.snapshot_source = SnapshotSource::FROM_ID;
			pinned.snapshot_id = snapshot.snapshot->snapshot_id;
		}
		entry = std::make_unique<IcebergRestTable>(*this, info, loaded, pinned);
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
	extension.Register(catalog);
}

} // namespace iceberg_v2
