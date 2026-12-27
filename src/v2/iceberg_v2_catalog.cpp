//===----------------------------------------------------------------------===//
// ATTACH '<warehouse>' AS c (TYPE iceberg, ENDPOINT '<url>', ...): an Iceberg
// REST catalog as a virtual catalog. Namespaces are schemas, tables are read
// with the scan of iceberg_scan. Tables take INSERT and CREATE TABLE ... AS,
// whose files a write stage writes, DELETE and UPDATE through positional
// delete files (v2), ALTER TABLE and DROP TABLE.
//===----------------------------------------------------------------------===//
#include "iceberg_v2.hpp"

#include "yyjson.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstring>
#include <cstdlib>
#include <functional>
#include <limits>
#include <random>
#include <regex>
#include <set>
#include <thread>
#include <tuple>

#ifndef _WIN32
#include <sys/stat.h>
#endif

namespace iceberg_v2 {

using namespace duckdb_yyjson; // NOLINT

namespace {

Exception CatalogError(const std::string &message);
Exception TransactionError(const std::string &message);
std::string NamespaceJSON(const std::vector<std::string> &levels);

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

int64_t JsonInt(yyjson_val *object, const char *key, int64_t default_value) {
	auto value = yyjson_obj_get(object, key);
	return yyjson_is_int(value) ? yyjson_get_sint(value) : default_value;
}

//! A version of a table that only a transaction sees
std::string NewLocalVersion() {
	static std::atomic<uint64_t> counter {0};
	return "transaction-local:" + std::to_string(++counter);
}

//===--------------------------------------------------------------------===//
// Table updates, applied to the metadata as the catalog applies them on commit,
// so that a transaction sees its own changes
//===--------------------------------------------------------------------===//
void MutPut(yyjson_mut_doc *doc, yyjson_mut_val *object, const char *key, yyjson_mut_val *value) {
	yyjson_mut_obj_put(object, yyjson_mut_strcpy(doc, key), value);
}

int64_t MutInt(yyjson_mut_val *object, const char *key, int64_t default_value) {
	auto value = yyjson_mut_obj_get(object, key);
	return yyjson_mut_is_int(value) ? yyjson_mut_get_sint(value) : default_value;
}

//! The member of an object that holds a container, created when missing
yyjson_mut_val *MutContainer(yyjson_mut_doc *doc, yyjson_mut_val *object, const char *key, bool array) {
	auto value = yyjson_mut_obj_get(object, key);
	if (array ? !yyjson_mut_is_arr(value) : !yyjson_mut_is_obj(value)) {
		value = array ? yyjson_mut_arr(doc) : yyjson_mut_obj(doc);
		MutPut(doc, object, key, value);
	}
	return value;
}

std::string ApplyTableUpdates(const std::string &metadata_json, const std::vector<std::string> &updates) {
	JsonDocument source(metadata_json, "table metadata");
	std::unique_ptr<yyjson_mut_doc, void (*)(yyjson_mut_doc *)> holder(yyjson_doc_mut_copy(source.doc, nullptr),
	                                                                   yyjson_mut_doc_free);
	auto doc = holder.get();
	if (!doc) {
		throw IOException("Could not copy the table metadata");
	}
	auto root = yyjson_mut_doc_get_root(doc);
	std::map<std::string, int64_t> last_added;
	for (auto &text : updates) {
		JsonDocument update_doc(text, "table update");
		auto update = update_doc.Root();
		auto action = JsonString(update, "action");
		auto copy = [&](yyjson_val *value) {
			return yyjson_val_mut_copy(doc, value);
		};
		if (action == "assign-uuid") {
			continue;
		}
		if (action == "upgrade-format-version") {
			auto version = JsonInt(update, "format-version", 2);
			if (version >= 3 && !yyjson_mut_obj_get(root, "next-row-id")) {
				MutPut(doc, root, "next-row-id", yyjson_mut_sint(doc, 0));
			}
			MutPut(doc, root, "format-version", yyjson_mut_sint(doc, version));
		} else if (action == "set-location") {
			MutPut(doc, root, "location", copy(yyjson_obj_get(update, "location")));
		} else if (action == "add-schema" || action == "add-spec" || action == "add-sort-order") {
			auto schema = action == "add-schema";
			auto spec = action == "add-spec";
			auto argument = schema ? "schema" : spec ? "spec" : "sort-order";
			auto collection = schema ? "schemas" : spec ? "partition-specs" : "sort-orders";
			auto id_key = schema ? "schema-id" : spec ? "spec-id" : "order-id";
			auto item = yyjson_obj_get(update, argument);
			auto id = JsonInt(item, id_key, 0);
			auto list = MutContainer(doc, root, collection, true);
			bool found = false;
			size_t index, max;
			yyjson_mut_val *existing;
			yyjson_mut_arr_foreach(list, index, max, existing) {
				found = found || MutInt(existing, id_key, -1) == id;
			}
			if (!found) {
				yyjson_mut_arr_append(list, copy(item));
			}
			last_added[collection] = id;
			if (schema) {
				auto last_column_id = std::max(MutInt(root, "last-column-id", 0), JsonInt(update, "last-column-id", 0));
				MutPut(doc, root, "last-column-id", yyjson_mut_sint(doc, last_column_id));
			} else if (spec) {
				auto last_partition_id = MutInt(root, "last-partition-id", 999);
				size_t field_index, field_max;
				yyjson_val *field;
				yyjson_arr_foreach(yyjson_obj_get(item, "fields"), field_index, field_max, field) {
					last_partition_id = std::max(last_partition_id, JsonInt(field, "field-id", 0));
				}
				MutPut(doc, root, "last-partition-id", yyjson_mut_sint(doc, last_partition_id));
			}
		} else if (action == "set-current-schema" || action == "set-default-spec" ||
		           action == "set-default-sort-order") {
			auto schema = action == "set-current-schema";
			auto spec = action == "set-default-spec";
			auto argument = schema ? "schema-id" : spec ? "spec-id" : "sort-order-id";
			auto collection = schema ? "schemas" : spec ? "partition-specs" : "sort-orders";
			auto target = schema ? "current-schema-id" : spec ? "default-spec-id" : "default-sort-order-id";
			auto id = JsonInt(update, argument, -1);
			if (id == -1) {
				auto added = last_added.find(collection);
				if (added == last_added.end()) {
					throw InternalException(std::string("No ") + collection + " was added before " + action);
				}
				id = added->second;
			}
			MutPut(doc, root, target, yyjson_mut_sint(doc, id));
		} else if (action == "set-properties") {
			auto properties = MutContainer(doc, root, "properties", false);
			size_t index, max;
			yyjson_val *key, *value;
			yyjson_obj_foreach(yyjson_obj_get(update, "updates"), index, max, key, value) {
				MutPut(doc, properties, yyjson_get_str(key), copy(value));
			}
		} else if (action == "remove-properties") {
			auto properties = MutContainer(doc, root, "properties", false);
			size_t index, max;
			yyjson_val *key;
			yyjson_arr_foreach(yyjson_obj_get(update, "removals"), index, max, key) {
				yyjson_mut_obj_remove_key(properties, yyjson_get_str(key));
			}
		} else if (action == "add-snapshot") {
			auto snapshot = yyjson_obj_get(update, "snapshot");
			yyjson_mut_arr_append(MutContainer(doc, root, "snapshots", true), copy(snapshot));
			MutPut(doc, root, "last-sequence-number", yyjson_mut_sint(doc, JsonInt(snapshot, "sequence-number", 0)));
			if (yyjson_obj_get(snapshot, "first-row-id")) {
				MutPut(doc, root, "next-row-id",
				       yyjson_mut_sint(doc, JsonInt(snapshot, "first-row-id", 0) + JsonInt(snapshot, "added-rows", 0)));
			}
		} else if (action == "set-snapshot-ref") {
			auto snapshot_id = JsonInt(update, "snapshot-id", -1);
			auto ref = yyjson_mut_obj(doc);
			MutPut(doc, ref, "snapshot-id", yyjson_mut_sint(doc, snapshot_id));
			MutPut(doc, ref, "type", yyjson_mut_strcpy(doc, JsonString(update, "type").c_str()));
			auto ref_name = JsonString(update, "ref-name");
			MutPut(doc, MutContainer(doc, root, "refs", false), ref_name.c_str(), ref);
			if (ref_name == "main") {
				int64_t timestamp_ms = 0;
				size_t index, max;
				yyjson_mut_val *snapshot;
				yyjson_mut_arr_foreach(MutContainer(doc, root, "snapshots", true), index, max, snapshot) {
					if (MutInt(snapshot, "snapshot-id", -1) == snapshot_id) {
						timestamp_ms = MutInt(snapshot, "timestamp-ms", 0);
					}
				}
				auto entry = yyjson_mut_obj(doc);
				MutPut(doc, entry, "snapshot-id", yyjson_mut_sint(doc, snapshot_id));
				MutPut(doc, entry, "timestamp-ms", yyjson_mut_sint(doc, timestamp_ms));
				yyjson_mut_arr_append(MutContainer(doc, root, "snapshot-log", true), entry);
				MutPut(doc, root, "current-snapshot-id", yyjson_mut_sint(doc, snapshot_id));
			}
		} else if (action == "remove-snapshots") {
			std::set<int64_t> removed;
			size_t index, max;
			yyjson_val *id;
			yyjson_arr_foreach(yyjson_obj_get(update, "snapshot-ids"), index, max, id) {
				removed.insert(yyjson_get_sint(id));
			}
			auto snapshots = MutContainer(doc, root, "snapshots", true);
			for (size_t i = yyjson_mut_arr_size(snapshots); i > 0; i--) {
				if (removed.count(MutInt(yyjson_mut_arr_get(snapshots, i - 1), "snapshot-id", -1))) {
					yyjson_mut_arr_remove(snapshots, i - 1);
				}
			}
			// the log loses its prefix through the newest removed entry: a lookup by time must not cross a gap
			auto log = MutContainer(doc, root, "snapshot-log", true);
			size_t retained_start = 0;
			for (size_t i = 0; i < yyjson_mut_arr_size(log); i++) {
				if (removed.count(MutInt(yyjson_mut_arr_get(log, i), "snapshot-id", -1))) {
					retained_start = i + 1;
				}
			}
			if (retained_start > 0) {
				yyjson_mut_arr_remove_range(log, 0, retained_start);
			}
		} else if (action == "remove-snapshot-ref") {
			auto ref_name = JsonString(update, "ref-name");
			yyjson_mut_obj_remove_key(MutContainer(doc, root, "refs", false), ref_name.c_str());
			if (ref_name == "main") {
				MutPut(doc, root, "current-snapshot-id", yyjson_mut_sint(doc, -1));
			}
		} else {
			throw InternalException("Unknown Iceberg table update '" + action + "'");
		}
	}
	size_t length = 0;
	auto text = yyjson_mut_write(doc, YYJSON_WRITE_NOFLAG, &length);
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

//! Signs catalog requests with the credentials of an S3 or AWS secret, refreshing the secret every 15 minutes
struct SigV4Signer {
	static constexpr int64_t REFRESH_INTERVAL_SECONDS = 15 * 60;

	//! The secret; empty to look one up as the S3 reads do
	std::string secret_name;
	//! Empty to parse them from the host of the request
	std::string region;
	std::string service;

	std::mutex refresh_lock;
	std::chrono::steady_clock::time_point last_refresh = std::chrono::steady_clock::now();
};

//! The storage secret of a catalog: by name, `__default_s3`/`__default_aws`, or the best match for `s3://`/`aws://`
Secret GetStorageSecret(Context &context, const std::string &secret_name) {
	if (!secret_name.empty()) {
		auto secret = context.GetSecretByName(secret_name);
		if (!secret) {
			throw InvalidConfigurationException("No secret by the name of '" + secret_name +
			                                    "' could be found, consider changing the 'secret'");
		}
		auto type = Lower(secret->GetType());
		if (type != "s3" && type != "aws") {
			throw InvalidConfigurationException("Found a secret by the name of '" + secret_name +
			                                    "', but it is not of an accepted type for a 'secret', accepted types "
			                                    "are: 's3' or 'aws', found '" +
			                                    type + "'");
		}
		return std::move(*secret);
	}
	for (auto name : {"__default_s3", "__default_aws"}) {
		if (auto secret = context.GetSecretByName(name)) {
			return std::move(*secret);
		}
	}
	std::optional<Secret> best;
	int64_t best_score = -1;
	for (auto type : {"s3", "aws"}) {
		auto secret = context.LookupSecret(std::string(type) + "://", type);
		if (!secret) {
			continue;
		}
		auto score = secret->MatchScore(std::string(type) + "://").value_or(0);
		if (score > best_score || (score == best_score && secret->GetName() < best->GetName())) {
			best_score = score;
			best = std::move(secret);
		}
	}
	if (!best) {
		throw InvalidConfigurationException("Could not find a valid storage secret (s3 or aws)");
	}
	return std::move(*best);
}

bool ForceTokenExpiry(Context &context) {
	auto option = context.GetConfig().TryGetOption("iceberg_test_force_token_expiry");
	return option && !option->value.IsNull() && option->value.Get<bool>();
}

//! Replays the options a refreshable secret was created with, as the aws extension stores them in `refresh_info`
void MaybeRefreshSecret(Context &context, SigV4Signer &signer) {
	std::unique_lock<std::mutex> guard(signer.refresh_lock, std::try_to_lock);
	if (!guard.owns_lock()) {
		// another thread refreshes; use the current credentials
		return;
	}
	auto now = std::chrono::steady_clock::now();
	if (!ForceTokenExpiry(context) &&
	    std::chrono::duration_cast<std::chrono::seconds>(now - signer.last_refresh).count() <
	        SigV4Signer::REFRESH_INTERVAL_SECONDS) {
		return;
	}
	auto secret = GetStorageSecret(context, signer.secret_name);
	auto refresh_info = secret.GetValue("refresh_info");
	if (!refresh_info || refresh_info->IsNull()) {
		// static credentials
		signer.last_refresh = now;
		return;
	}
	auto &factory = context.GetFactory();
	auto replacement = Secret::Create(factory);
	replacement.SetType(secret.GetType())
	    .SetName(secret.GetName())
	    .SetProvider(secret.GetProvider())
	    .SetStorage(secret.GetStorage())
	    .SetPersistType("temporary");
	for (auto &scope : secret.GetScopes()) {
		replacement.AddScope(scope);
	}
	auto info_type = refresh_info->GetLogicalType();
	for (idx_t i = 0; i < info_type.GetStructChildCount(); i++) {
		replacement.SetValue(info_type.GetStructChildName(i), refresh_info->GetChild(i));
	}
	try {
		context.CreateSecret(replacement, SecretOnConflict::REPLACE);
		signer.last_refresh = now;
	} catch (std::exception &error) {
		// keep the time, so the next request retries
		context.Log(LogLevel::LOG_DEBUG,
		            "Iceberg SigV4 secret '" + secret.GetName() + "' was not updated, refresh failed: " + error.what());
	}
}

void SignCatalogRequest(Context &context, SigV4Signer &signer, HttpRequest &request) {
	auto service = signer.service.empty() ? GetAwsService(request.url) : signer.service;
	auto region = signer.region.empty() ? GetAwsRegion(request.url) : signer.region;
	MaybeRefreshSecret(context, signer);
	auto secret = GetStorageSecret(context, signer.secret_name);
	AwsCredentials credentials;
	auto key_id = secret.GetValue("key_id");
	auto secret_key = secret.GetValue("secret");
	if (key_id && !key_id->IsNull()) {
		credentials.key_id = key_id->ToText();
	}
	if (secret_key && !secret_key->IsNull()) {
		credentials.secret = secret_key->ToText();
	}
	if (auto token = secret.GetValue("session_token")) {
		if (!token->IsNull()) {
			credentials.session_token = token->ToText();
		}
	}
	SignRequest(request, credentials, region, service, AmzDate());
}

struct RestOptions {
	std::string warehouse;
	std::string endpoint;
	std::string prefix;
	std::string token;
	std::string access_delegation_mode = "vended_credentials";
	bool support_nested_namespaces = false;
	std::string default_region;
	std::string namespace_separator = "\x1F";
	bool purge_requested = false;
	//! Whether CREATE TABLE stages the table, which the transaction then commits
	bool stage_create_tables = true;
	//! Whether table metadata is read from the metadata-location file instead of the inline metadata of a response
	bool use_metadata_location = false;
	//! Whether a table the catalog creates without stage-create gets no metadata updates at commit
	bool skip_create_table_metadata_updates = false;
	//! Whether the prefix is one path segment even when it has slashes
	bool encode_entire_prefix = false;
	//! How long a LoadTable response serves later transactions without a request (MAX_TABLE_STALENESS)
	std::optional<int64_t> max_table_staleness_micros;
	//! Headers every request carries, by lower-case name
	std::map<std::string, std::string> headers;
	//! Set when requests are signed with SigV4 instead of a bearer token
	std::shared_ptr<SigV4Signer> sigv4;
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
	//! For a missing entry, the error a request that did not allow it would have thrown
	std::string missing_error;
	//! The catalog rejected a commit with 409 Conflict: `body` is the error message
	bool conflict = false;
	//! The catalog answered 304 Not Modified to an If-None-Match request
	bool not_modified = false;
	std::string body;
	//! The ETag header of the response, if any
	std::string etag;
};

std::string HttpMethodName(HttpMethod method) {
	switch (method) {
	case HttpMethod::HTTP_GET:
		return "GET";
	case HttpMethod::HTTP_POST:
		return "POST";
	case HttpMethod::HTTP_PUT:
		return "PUT";
	case HttpMethod::HTTP_HEAD:
		return "HEAD";
	case HttpMethod::HTTP_DELETE:
		return "DELETE";
	default:
		return "OPTIONS";
	}
}

RestResponse Request(Context &context, const RestOptions &options, const std::string &url, bool load_table = false,
                     bool allow_missing = false, HttpMethod method = HttpMethod::HTTP_GET,
                     const std::string &body = std::string(), bool allow_conflict = false,
                     const std::string &if_none_match = std::string(), bool access_delegation = false) {
	HttpRequest request;
	request.method = method;
	request.url = url;
	if (!body.empty()) {
		request.body = body;
		request.content_type = "application/json";
	}
	for (auto &header : options.headers) {
		request.headers.emplace_back(header.first, header.second);
	}
	if (!options.sigv4 && !options.token.empty()) {
		request.headers.emplace_back("Authorization", "Bearer " + options.token);
	}
	// as the original (catalog/rest/api/catalog_api.cpp), table loads and creates, commits, namespace loads and table
	// listings ask for vended credentials, which take precedence over a header of the client's
	if ((load_table || access_delegation) && options.access_delegation_mode == "vended_credentials") {
		request.headers.erase(std::remove_if(request.headers.begin(), request.headers.end(),
		                                     [](const std::pair<std::string, std::string> &header) {
			                                     return Lower(header.first) == "x-iceberg-access-delegation";
		                                     }),
		                      request.headers.end());
		request.headers.emplace_back("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	if (!if_none_match.empty()) {
		request.headers.emplace_back("If-None-Match", if_none_match);
	}
	if (options.sigv4) {
		SignCatalogRequest(context, *options.sigv4, request);
	}
	auto response = context.SendHttpRequest(request);
	auto method_name = HttpMethodName(method);
	if (response.status == 0) {
		throw IOException(method_name + " request to endpoint '" + url + "' failed: (ERROR " + response.error + ")");
	}
	RestResponse result;
	for (auto &header : response.headers) {
		if (Lower(header.first) == "etag") {
			result.etag = header.second;
		}
	}
	if (response.status >= 200 && response.status < 300) {
		result.body = std::move(response.body);
		return result;
	}
	// as the original, whose HTTP client throws once a retryable status has used up its retries
	// (HTTPUtil::IsRetryableStatus), before the catalog sees the response
	auto retryable = response.status == 408 || response.status == 418 || response.status == 429 ||
	                 (response.status >= 500 && response.status < 600 && response.status != 501 &&
	                  response.status != 505 && response.status != 511);
	if (retryable) {
		throw HTTPException::FromResponse("Request returned HTTP " + std::to_string(response.status) + " for HTTP " +
		                                      method_name + " to '" + url + "'",
		                                  response.status, std::string(), response.body, response.headers);
	}
	if (load_table && response.status == 304) {
		if (if_none_match.empty()) {
			throw HTTPException::FromResponse("LoadTable returned HTTP 304 without a cached response to revalidate",
			                                  response.status, std::string(), response.body, response.headers);
		}
		result.not_modified = true;
		return result;
	}
	std::string message;
	std::string type;
	try {
		JsonDocument doc(response.body, "error response");
		auto error = yyjson_obj_get(doc.Root(), "error");
		if (yyjson_is_obj(error)) {
			message = JsonString(error, "message");
			type = JsonString(error, "type");
		}
	} catch (std::exception &) {
	}
	// Glue answers 404 NoSuchIcebergTableException for its tables of other formats: not a missing table
	auto error_message = method_name + " request to endpoint '" + url + "' returned an error response (HTTP " +
	                     std::to_string(response.status) + ")";
	if (!type.empty() || !message.empty()) {
		error_message += ". " + type + ": " + message;
	}
	if (allow_missing && response.status == 404 && type != "NoSuchIcebergTableException") {
		result.missing = true;
		result.missing_error = std::move(error_message);
		return result;
	}
	if (allow_conflict && response.status == 409) {
		result.conflict = true;
		result.body = "Request to '" + url + "' returned status 409 (Conflict_409): " + message;
		return result;
	}
	throw HTTPException::FromResponse(error_message, response.status, std::string(), response.body, response.headers);
}

//! Standard base64 with padding
std::string Base64Encode(const std::string &data) {
	static constexpr const char *ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
	std::string result;
	for (size_t i = 0; i < data.size(); i += 3) {
		uint32_t chunk = static_cast<uint8_t>(data[i]) << 16;
		if (i + 1 < data.size()) {
			chunk |= static_cast<uint8_t>(data[i + 1]) << 8;
		}
		if (i + 2 < data.size()) {
			chunk |= static_cast<uint8_t>(data[i + 2]);
		}
		result += ALPHABET[(chunk >> 18) & 0x3F];
		result += ALPHABET[(chunk >> 12) & 0x3F];
		result += i + 1 < data.size() ? ALPHABET[(chunk >> 6) & 0x3F] : '=';
		result += i + 2 < data.size() ? ALPHABET[chunk & 0x3F] : '=';
	}
	return result;
}

//! Gets a token with the OAuth2 client credentials flow
std::string FetchToken(Context &context, const std::string &server_uri, const std::string &client_id,
                       const std::string &client_secret, const std::string &scope, const std::string &grant_type) {
	HttpRequest request;
	request.method = HttpMethod::HTTP_POST;
	request.url = server_uri;
	request.headers.emplace_back("Content-Type", "application/x-www-form-urlencoded");
	// as the original (catalog/rest/storage/authorization/oauth2.cpp:133-141), the client authenticates with HTTP Basic
	request.headers.emplace_back("Authorization", "Basic " + Base64Encode(client_id + ":" + client_secret));
	request.body = "grant_type=" + UrlEncode(grant_type) + "&scope=" + UrlEncode(scope);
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
	// as the original (catalog/rest/storage/authorization/oauth2.cpp:360-394), 'endpoint' is the deprecated
	// spelling of 'uri', and a secret stores it as 'uri' without trailing slashes
	auto uri = SecretText(in, "uri");
	auto deprecated_endpoint = SecretText(in, "endpoint");
	if (uri && deprecated_endpoint) {
		throw InvalidConfigurationException(
		    "Both 'uri' and deprecated 'endpoint' were provided for an ICEBERG secret; use only 'uri'");
	}
	if (deprecated_endpoint) {
		context.Log(LogLevel::LOG_WARNING, "The ICEBERG secret option 'endpoint' is deprecated; use 'uri' instead",
		            "Iceberg");
		uri = deprecated_endpoint;
	}
	if (uri) {
		while (!uri->empty() && uri->back() == '/') {
			uri->pop_back();
		}
	}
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
			if (!uri) {
				throw InvalidInputException("Iceberg secret requires 'oauth2_server_uri' or 'uri' to get "
				                            "a token from");
			}
			server_uri = TokenEndpoint(*uri);
		}
		token = FetchToken(context, *server_uri, *client_id, *client_secret,
		                   SecretText(in, "oauth2_scope").value_or("PRINCIPAL_ROLE:ALL"),
		                   SecretText(in, "oauth2_grant_type").value_or("client_credentials"));
	}
	for (auto key : {"client_id", "client_secret", "oauth2_server_uri", "oauth2_scope", "oauth2_grant_type"}) {
		if (auto value = in.GetValue(key)) {
			out.SetValue(key, *value);
		}
	}
	if (uri) {
		out.SetValue("uri", Value::Create(factory, varchar_t(*uri)));
	}
	out.SetValue("token", Value::Create(factory, varchar_t(*token)));
	out.AddRedactedKey("token").AddRedactedKey("client_secret");
}

//===--------------------------------------------------------------------===//
// Catalog objects
//===--------------------------------------------------------------------===//
class IcebergRestDatabase;
class IcebergRestSchema;

struct LoadedTable {
	std::string metadata_location;
	//! The metadata as JSON, to apply the updates of a transaction to
	std::string metadata_json;
	//! The metadata the LoadTable response embeds, which metadata_json replaces under USE_METADATA_LOCATION
	std::string response_metadata_json;
	//! Identifies this state of the table: its metadata location, or a state of a transaction
	std::string version;
	IcebergResolvedTable table;
	//! The S3 server-side encryption the catalog asks for: of the table config, else of the catalog config, and of
	//! each storage credential
	std::vector<std::string> sse_types;
};

//! The metadata of the LoadTable response the table came from, else the table's metadata
const std::string &ResponseMetadataJson(const LoadedTable &table) {
	return table.response_metadata_json.empty() ? table.metadata_json : table.response_metadata_json;
}

//! Refuses a table whose files need an S3 server-side encryption this extension cannot do: a customer-provided key
//! for reads and writes, any encryption but SSE-S3 for writes
void VerifyEncryption(const LoadedTable &table, const std::string &name, bool write) {
	for (auto &sse_type : table.sse_types) {
		auto type = Lower(sse_type);
		if (write ? type != "none" && type != "s3" : type == "custom") {
			throw NotImplementedException(
			    std::string(write ? "Cannot write to" : "Cannot read") + " Iceberg table '" + name +
			    "': the catalog requests S3 server-side encryption with 's3.sse.type'='" + sse_type + "'");
		}
	}
}

//! A table by namespace (encoded) and name
using TableKey = std::pair<std::string, std::string>;

//! A snapshot a statement adds: its manifests, and what it adds to the totals of the table
struct StagedSnapshot {
	int64_t snapshot_id = 0;
	std::vector<IcebergWrittenManifest> manifests;
	int64_t data_files = 0;
	int64_t added_rows = 0;
	int64_t added_size = 0;
	int64_t delete_files = 0;
	int64_t deleted_positions = 0;
	int64_t delete_size = 0;
	int64_t changed_partitions = 0;
	//! Deletion vectors among the delete files, and the files the snapshot removes
	int64_t added_dvs = 0;
	int64_t removed_dvs = 0;
	int64_t removed_delete_files = 0;
	int64_t removed_positions = 0;
	int64_t removed_delete_size = 0;
	int64_t removed_data_files = 0;
	int64_t removed_rows = 0;
	int64_t removed_data_size = 0;
	//! The operation of the snapshot, when it isn't the one its files imply
	std::string operation;
	//! The manifests of the parent that `manifests` holds rewritten copies of
	std::set<std::string> replaced_manifests;
	//! The manifest list, written for the parent the snapshot was last staged on
	std::string manifest_list;
	//! The data manifests carried over that the snapshot gives row ids, after an upgrade to v3
	std::set<std::string> row_id_manifests;
	//! See IcebergFileChanges::partial_rewrite
	bool partial_rewrite = false;
	//! See IcebergFileChanges::replace_partitions
	bool replace_partitions = false;
	//! The format version of the table the snapshot was staged on: from v3 on, its commit assigns row lineage
	int32_t format_version = 0;
	//! V4: the data files the snapshot adds, which each attempt writes into a new root manifest
	std::vector<IcebergV4DataFile> v4_files;
	//! V4: the root manifest and the leaves the last attempt wrote
	std::vector<std::string> v4_written;
	//! V4: the row deletes, and the snapshot their updated leaves were found in
	IcebergV4RowDelta v4_delta;
	std::optional<int64_t> v4_base_snapshot_id;
};

//! The changes a transaction commits to a table: the requirements of the state it started from, and the updates
struct PendingTable {
	std::vector<std::string> levels;
	std::string name;
	//! Created by the transaction: committed with assert-create instead of the other requirements
	bool assert_create = false;
	std::vector<std::string> requirements;
	std::set<std::string> requirement_types;
	std::vector<std::string> updates;
	//! The snapshot `main` ends up at, set once after the other updates
	std::optional<int64_t> main_snapshot_id;
	//! The table as the transaction first saw it
	std::shared_ptr<LoadedTable> base;
	//! Whether the transaction only adds snapshots to the table, so a conflicting commit can add them to a newer
	//! state of the table and commit again
	bool append_only = true;
	std::vector<StagedSnapshot> appends;
	//! Replaced by CREATE OR REPLACE TABLE: `main` is removed, and set again only by a snapshot of the transaction
	bool replaces = false;
	//! The snapshot of `main` the replaced table had
	std::optional<int64_t> replaced_snapshot_id;
	//! Rolled back by iceberg_rollback_to_snapshot: a snapshot added later would undo the rollback
	bool rolls_back = false;
	//! Compacted by iceberg_rewrite_data_files, which plans from the committed files: a later snapshot is refused
	bool rewrites = false;
	//! Snapshots removed by iceberg_expire_snapshots, as they were before, and whether the commit deletes the files
	//! only they reach
	bool expires = false;
	bool clean_expired_files = true;
	std::vector<IcebergSnapshot> expired_snapshots;
};

//! A transaction stages its changes and commits them to the catalog at once, as one request
//! The rows one action of a statement changes: a DELETE or UPDATE, or an action of a MERGE INTO
struct IcebergRowChangePart {
	bool update = false;
	//! The table's write mode for the statement is copy-on-write: the files the rows are in are rewritten without them
	bool copy_on_write = false;
	//! DELETE, UPDATE or MERGE, for the messages
	std::string statement;
	std::vector<std::string> names;
	std::optional<ColumnDataCollection> rows;
};

class IcebergRestTable;

//! What the actions of one statement change in a table, gathered until the last of them ends, so that the statement
//! adds one snapshot, as a MERGE INTO with several actions does in the original
struct IcebergStatementChanges {
	idx_t statement = 0;
	idx_t open = 0;
	IcebergRestTable *table = nullptr;
	std::vector<IcebergRowChangePart> parts;
	std::vector<IcebergDataFileWritten> inserted;
	//! The row-change files recorded in temp.main.iceberg_written_files, which a second staging takes back
	std::vector<std::string> recorded_paths;
	//! Whether the changes were staged, and what the transaction held for the table before
	bool staged = false;
	std::shared_ptr<LoadedTable> before_visible;
	std::optional<PendingTable> before_pending;
	uint8_t before_change = 0;
};

//! Counts the queries of a connection, to tell the modifications of one statement from those of the next
class IcebergStatementCounter : public ContextState {
public:
	void OnQueryBegin(Context &) override {
		count++;
	}
	std::atomic<idx_t> count {0};
};

struct IcebergFileChanges;
//! See IcebergRestTransaction::planned_overwrites
struct IcebergPlannedOverwrite {
	std::optional<int64_t> snapshot_id;
	//! The static values the files were found for
	std::string clause;
	std::shared_ptr<IcebergFileChanges> changes;
};

class IcebergRestTransaction : public VirtualCatalogTransaction {
public:
	explicit IcebergRestTransaction(IcebergRestDatabase &database) : database(database) {
	}

	void Commit(Context &context) override;
	void Rollback(Context &context) override {
		ReleaseTableEntries();
		CleanupWrittenFiles(context);
		if (!commit_attempted) {
			DropCreatedTables(context);
		}
	}
	//! Records files a statement of the transaction wrote for a table, which a rollback deletes
	void AddWrittenFiles(const TableKey &key, const std::vector<std::string> &paths) {
		std::lock_guard<std::mutex> guard(written_lock);
		auto &files = written_files[key];
		for (auto &path : paths) {
			if (std::find(files.begin(), files.end(), path) == files.end()) {
				files.push_back(path);
			}
		}
	}
	//! Records `added` in place of `removed`, files of an attempt a retry staged again
	void ReplaceWrittenFiles(const TableKey &key, const std::vector<std::string> &removed,
	                         const std::vector<std::string> &added) {
		{
			std::lock_guard<std::mutex> guard(written_lock);
			auto &files = written_files[key];
			for (auto &path : removed) {
				files.erase(std::remove(files.begin(), files.end(), path), files.end());
			}
		}
		AddWrittenFiles(key, added);
	}
	//! `rejected`: the commit failed with a known outcome, so the catalog references none of the files
	void CleanupWrittenFiles(Context &context, bool rejected = false);

	//! Makes the changes of a statement to a table part of the transaction, and the transaction see them
	void StageUpdates(IcebergRestSchema &schema, const std::string &name, const std::shared_ptr<LoadedTable> &loaded,
	                  const std::vector<std::string> &requirements, const std::vector<std::string> &updates,
	                  const StagedSnapshot *append = nullptr);
	//! The state of a table as the transaction sees it now, or `fallback` when it has none
	std::shared_ptr<LoadedTable> GetState(const TableKey &key, const std::shared_ptr<LoadedTable> &fallback) {
		std::lock_guard<std::mutex> guard(lock);
		auto entry = tables.find(key);
		return entry != tables.end() && entry->second ? entry->second : fallback;
	}
	//! Throws unless the transaction may change one more table, or drop or rename one
	void CheckChange(const TableKey &key, bool drop_or_rename, bool create = false);
	//! The requests the commit sends to the catalog: the table changes share one, each namespace change takes one
	idx_t CatalogRequestCount() const;
	//! Throws unless the transaction may add a namespace change: the commit could not apply it atomically with
	//! another request
	void CheckNamespaceChange() const;
	//! Throws unless the transaction may add a view change: as the original, each view change is a request of its own
	//! and has to be the only one
	void CheckViewChange() const;

	enum class Change : uint8_t { NONE, UPDATE, DROP, RENAME };

	//! When the transaction began, in milliseconds since the epoch
	int64_t start_ms = 0;
	std::mutex lock;
	//! Held by an operator or function that reads a table and stages a change of it, or creates a table: the ones of
	//! one statement run on several threads. Taken before `lock`.
	std::mutex update_lock;
	//! The state of the tables the transaction used, by namespace and name; null when there is no such table
	std::map<TableKey, std::shared_ptr<LoadedTable>> tables;
	//! What the transaction changes: updates of tables, or the drop or rename of one table
	Change change = Change::NONE;
	std::map<TableKey, PendingTable> pending;
	//! The tables a MERGE INTO of the transaction changed: their commit is not retried as an append
	std::set<TableKey> merged_tables;
	std::mutex written_lock;
	//! Serializes the additions to temp.main.iceberg_written_files of the writes of a query
	std::mutex record_lock;
	//! The files the statements of the transaction wrote, by table
	std::map<TableKey, std::vector<std::string>> written_files;
	//! Once a commit was sent, its outcome may be unknown: a rollback keeps the files it would reference
	bool commit_attempted = false;
	//! Cleared while a commit request is out: a commit that fails otherwise was not applied
	bool commit_outcome_known = true;
	//! A table the catalog created without stage-create, ahead of the commit, and the version it created
	struct CreatedTable {
		std::vector<std::string> levels;
		std::string name;
		std::string metadata_location;
		std::string table_uuid;
	};
	std::vector<CreatedTable> created_tables;
	//! Drops the created tables the catalog still holds as they were created, when the transaction does not commit
	void DropCreatedTables(Context &context);
	//! The table dropped or renamed, and its new name
	TableKey changed_table;
	std::vector<std::string> changed_levels;
	std::string new_name;
	//! Tables the transaction dropped or renamed: they cannot be created again in it
	std::set<TableKey> removed;
	//! Tables whose drop began a CREATE OR REPLACE TABLE, with their state: the create that follows replaces them
	std::map<TableKey, std::shared_ptr<LoadedTable>> replacing;
	//! Schemas created and dropped, by name, with their levels
	std::map<std::string, std::vector<std::string>> created_schemas;
	std::map<std::string, std::vector<std::string>> dropped_schemas;
	//! The created schemas of a CREATE SCHEMA IF NOT EXISTS, which the catalog may have by commit time
	std::set<std::string> keep_existing_schemas;
	//! Schemas a table lookup of the transaction found missing: the transaction keeps not seeing them
	std::set<std::string> missing_schemas;
	//! Property changes of schemas by name: the levels, and each property's new value, or nullopt for a removal
	std::map<std::string, std::pair<std::vector<std::string>, std::map<std::string, std::optional<std::string>>>>
	    schema_properties;
	//! The changes of the statement running, by table
	std::map<TableKey, IcebergStatementChanges> statement_changes;
	//! The files a static INSERT OVERWRITE replaces, found when it was planned, by table: its execution takes them
	//! while the table is at the same snapshot
	std::map<TableKey, IcebergPlannedOverwrite> planned_overwrites;
	//! The manifest lists of the snapshots the statements stage theirs on, read once
	IcebergManifestListCache manifest_lists;
	//! The statement of the connection that first loaded each table in the transaction
	std::map<TableKey, idx_t> first_load_statement;
	//! The tables iceberg_expire_snapshots pinned: an expiration may follow only its own first access
	std::set<TableKey> expiration_initialized;

	//! A view CREATE VIEW staged: its namespace, query and schema, which the commit creates it with
	struct CreatedView {
		std::vector<std::string> levels;
		std::string sql;
		std::string schema_json;
	};
	//! The views the transaction creates and drops when it commits, by namespace and name
	std::map<TableKey, CreatedView> created_views;
	std::set<TableKey> deleted_views;
	//! The views the transaction found or created, by namespace and name
	std::map<TableKey, VirtualViewEntry *> views;
	//! Owns every view entry handed out in the transaction, also one dropped since
	std::vector<std::unique_ptr<VirtualViewEntry>> view_entries;
	//! The names of the views the catalog listed, by namespace
	std::map<std::string, std::set<std::string>> listed_views;

	//! A table entry the transaction uses: by schema and entry key, the table and its state, and the statement of the
	//! connection that last used it
	struct EntryUse {
		std::string name;
		std::string version;
		const void *counter = nullptr;
		idx_t statement = 0;
	};
	std::mutex entry_lock;
	std::map<std::pair<IcebergRestSchema *, std::string>, EntryUse> entry_uses;
	//! Gives up the table entries the transaction used
	void ReleaseTableEntries();

private:
	IcebergRestDatabase &database;
};

//! The files a snapshot adds and removes
struct IcebergFileChanges {
	//! Written with the default spec
	std::vector<IcebergDataFileWritten> data_files;
	//! Positional delete files, by the spec of the data files they delete from
	std::map<int32_t, std::vector<IcebergDataFileWritten>> delete_files;
	//! Files of the parent snapshot the snapshot removes, by the manifest that lists them
	std::map<std::string, std::set<std::string>> removed_files;
	//! The manifests of the parent snapshot, which `removed_files` refers to
	std::shared_ptr<std::vector<IcebergManifestWithEntries>> manifests;
	//! The data sequence number of the data files, when it is not the snapshot's: a rewrite keeps the deletes
	//! applying that applied to the rows before
	std::optional<int64_t> data_sequence_number;
	//! The operation of the snapshot, when it isn't the one its files imply
	std::string operation;
	//! A copy-on-write rewrite that wrote the kept rows of files it removes, for the state it read
	bool partial_rewrite = false;
	//! A dynamic INSERT OVERWRITE: the snapshot replaces the partitions it writes
	bool replace_partitions = false;
	//! V4: the delete files the new deletion vectors supersede, which the root manifest stops listing
	std::vector<IcebergDataFile> v4_superseded;
	//! V4: the DeletePathKeys of the manifests that list the changed data files and the superseded delete files
	std::set<std::string> v4_updated_leaves;
};

//! The names of the row identity of a table among the columns of a DELETE or
//! UPDATE
constexpr const char *FILENAME_COLUMN = "__iceberg_filename";
constexpr const char *POSITION_COLUMN = "__iceberg_position";
constexpr const char *ROW_ID_IDENTITY_COLUMN = "__iceberg_row_id";
//! The sequence number a row a copy-on-write rewrite keeps carries into the new file
constexpr const char *SEQUENCE_NUMBER_KEEP_COLUMN = "__iceberg_sequence_number";

struct IcebergFileChanges;
//! Adds a snapshot with the files to a table, in the transaction
void StageFileChanges(Context &context, IcebergRestTransaction &transaction, IcebergRestSchema &schema,
                      const std::string &name, const std::shared_ptr<LoadedTable> &loaded,
                      const IcebergOptions &options, const IcebergFileChanges &changes);

//! Whether a STRUCT whose write default is NULL takes the write defaults of its fields, as the testing option
//! `__iceberg_unsafe_struct_null_default_interp = '{}'` asks
bool StructNullDefaultAsEmpty(Context &context) {
	auto option = context.GetConfig().TryGetOption("__iceberg_unsafe_struct_null_default_interp");
	return option && !option->value.IsNull();
}

//! The value a field takes when a write leaves it out, as SQL of its type
std::string WriteDefaultSql(const IcebergColumn &column, bool null_struct_as_empty) {
	if (column.write_default) {
		return "CAST(" + SQLString(*column.write_default) + " AS " + DuckDBTypeSQLWithoutCrs(column) + ")";
	}
	// a coordinate system SQL can't spell is left out: the value is cast to the column after
	if (column.type != "struct" || !null_struct_as_empty) {
		return "CAST(NULL AS " + DuckDBTypeSQLWithoutCrs(column) + ")";
	}
	std::string fields;
	for (auto &child : column.children) {
		fields += (fields.empty() ? "" : ", ") + SQLIdentifier(child.name) + " := " + WriteDefaultSql(child, true);
	}
	return "struct_pack(" + fields + ")";
}

//! The STRUCT written for `input`, a value of type `source`: the fields it holds are kept, a nested STRUCT it holds
//! recursively so, and the fields it leaves out take their write defaults. None when `input` holds a field the column
//! does not have, which the cast to the column then refuses.
std::optional<std::string> StructWriteSql(const IcebergColumn &column, const LogicalType &source,
                                          const std::string &input, bool null_struct_as_empty) {
	std::vector<bool> used(source.GetStructChildCount(), false);
	std::string fields;
	for (auto &child : column.children) {
		std::optional<idx_t> found;
		for (idx_t i = 0; i < source.GetStructChildCount(); i++) {
			if (!used[i] && Lower(source.GetStructChildName(i)) == Lower(child.name)) {
				found = i;
				used[i] = true;
				break;
			}
		}
		std::string value;
		if (!found) {
			value = WriteDefaultSql(child, null_struct_as_empty);
		} else {
			auto child_input = "struct_extract(" + input + ", " + SQLString(source.GetStructChildName(*found)) + ")";
			auto child_type = source.GetStructChildType(*found);
			if (child.type == "struct" && child_type.GetTypeId() == LogicalTypeId::STRUCT) {
				auto nested = StructWriteSql(child, child_type, child_input, null_struct_as_empty);
				if (!nested) {
					return std::nullopt;
				}
				value = *nested;
			} else {
				value = child_input;
			}
		}
		fields += (fields.empty() ? "" : ", ") + SQLIdentifier(child.name) + " := " + value;
	}
	for (auto field_used : used) {
		if (!field_used) {
			return std::nullopt;
		}
	}
	return "CASE WHEN " + input + " IS NULL THEN NULL ELSE struct_pack(" + fields + ") END";
}

class IcebergRestTable : public VirtualTableEntry {
public:
	IcebergRestTable(VirtualSchemaEntry &schema, const VirtualTableInfo &info, std::string name_p,
	                 std::shared_ptr<LoadedTable> loaded_p, IcebergOptions options_p,
	                 std::vector<IcebergColumn> columns_p)
	    : VirtualTableEntry(schema, info), name(std::move(name_p)), loaded(std::move(loaded_p)),
	      options(std::move(options_p)), columns(std::move(columns_p)) {
	}

	//! A STRUCT value written keeps the fields it holds; the ones it leaves out take their write defaults
	void BindInsertCast(InsertCastInput &input) override {
		auto &column = columns[input.GetColumnIndex()];
		auto source = input.GetSourceType();
		if (column.type != "struct" || source.GetTypeId() != LogicalTypeId::STRUCT) {
			return;
		}
		auto sql = StructWriteSql(column, source, std::string(InsertCastInput::INPUT),
		                          StructNullDefaultAsEmpty(input.GetContext()));
		if (sql) {
			input.SetExpression(*sql);
		}
	}

	void BindScan(ScanBindInput &input) override;
	void PlanModification(ModifyPlanInput &input) override;
	void PlanRowChanges(RowChangesPlanInput &input) override;
	std::unique_ptr<VirtualTableModification> BeginModification(ModifyBeginInput &input) override;

	IcebergRestSchema &GetRestSchema();
	//! Adds a snapshot with the files to the table, in the transaction
	void StageChanges(Context &context, IcebergRestTransaction &transaction, const IcebergFileChanges &changes);
	//! Writes the delete files of the rows of a DELETE or UPDATE, and the new rows of an UPDATE, and stages them
	void StageRowChanges(Context &context, IcebergRestTransaction &transaction,
	                     const std::vector<IcebergRowChangePart> &parts, std::vector<IcebergDataFileWritten> inserted,
	                     std::vector<std::string> *recorded_paths = nullptr);
	//! A modification of the statement running begins
	void BeginStatementChange(Context &context, IcebergRestTransaction &transaction);
	//! A modification of the statement running ends with its rows or files: the last one stages them all
	void EndStatementChange(Context &context, IcebergRestTransaction &transaction,
	                        std::optional<IcebergRowChangePart> part, std::vector<IcebergDataFileWritten> inserted);
	//! Stages updates of the metadata of the table in the transaction, with requirements of the state the
	//! transaction started from
	void StageUpdates(IcebergRestTransaction &transaction, const std::vector<std::string> &requirements,
	                  const std::vector<std::string> &updates);

	std::string name;
	std::shared_ptr<LoadedTable> loaded;
	IcebergOptions options;
	//! The columns of the schema the entry was built for
	std::vector<IcebergColumn> columns;
};

class IcebergRestSchema : public VirtualSchemaEntry {
public:
	//! A schema of the database itself, named `key`
	IcebergRestSchema(IcebergRestDatabase &database, std::vector<std::string> levels, const std::string &key);
	//! A schema nested in `parent`, named by its last level
	IcebergRestSchema(IcebergRestSchema &parent, std::vector<std::string> levels, const std::string &key);

	VirtualCatalogEntry *FindTable(TableFindInput &input) override;
	void ListTables(TableListInput &input) override;
	VirtualTableEntry &CreateTable(TableCreateInput &input) override;
	void PlanCreateTableAs(ModifyPlanInput &input) override;
	void DropTable(VirtualTableEntry &table, TableDropInput &input) override;
	void AlterTable(VirtualTableEntry &table, TableAlterInput &input) override;
	VirtualViewEntry &CreateView(ViewCreateInput &input) override;
	void DropView(VirtualViewEntry &view, ViewDropInput &input) override;
	void AlterView(VirtualViewEntry &view, TableAlterInput &input) override;
	//! The view of this name as the transaction sees it, or null when the schema has none
	VirtualViewEntry *FindView(Context &context, IcebergRestTransaction &transaction, const std::string &name);
	//! The names of the views of the schema the catalog lists, listed once per transaction
	std::set<std::string> ListViewNames(Context &context, IcebergRestTransaction &transaction);
	//! Adds the tables of the schema to a listing
	void ListTableEntries(TableListInput &input, Context &context, IcebergRestTransaction &transaction);
	//! COMMENT ON COLUMN sets the doc of the field
	void SetComment(VirtualCatalogEntry &entry, CommentInput &input) override;

	IcebergRestDatabase &GetRestDatabase();
	//! The entry of a state of a table, which the transaction uses until it ends or a later statement of the same
	//! connection uses a newer state of the table
	VirtualTableEntry &GetTableEntry(Context &context, IcebergRestTransaction &transaction, const std::string &name,
	                                 const std::shared_ptr<LoadedTable> &loaded, const IcebergOptions &options);
	//! A transaction no longer uses the entry: it is dropped unless another one uses it, or it is the entry of the
	//! table used last
	void ReleaseTableEntry(const std::string &key);
	//! CREATE OR REPLACE TABLE of a table that exists: a new definition of it, without its rows
	VirtualTableEntry &ReplaceTable(TableCreateInput &input, IcebergRestTransaction &transaction,
	                                const std::shared_ptr<LoadedTable> &replaced, const std::vector<std::string> &names,
	                                const std::vector<LogicalType> &types);

	std::vector<std::string> levels;
	//! The levels joined with '.': the name of the namespace in transaction and schema state
	std::string key;
	std::string encoded;

private:
	struct CachedTableEntry {
		std::unique_ptr<IcebergRestTable> entry;
		//! The transactions using the entry
		idx_t users = 0;
		//! When a transaction last took the entry, to keep only the table's latest one when no transaction uses it
		idx_t last_use = 0;
	};
	void DropUnusedEntries(const std::string &name);

	std::mutex lock;
	//! Entries by table name, state of the table, snapshot and schema
	std::map<std::string, CachedTableEntry> entries;
	idx_t use_clock = 0;
};

//! Whether the extension refreshes vended credentials of storage at this location (S3, GCS, R2), not Azure
bool SupportsCredentialRefresh(const std::string &location) {
	auto scheme = Lower(location.substr(0, location.find("://")));
	return scheme == "s3" || scheme == "s3a" || scheme == "s3n" || scheme == "gs" || scheme == "gcs" || scheme == "r2";
}

class IcebergRestDatabase : public VirtualDatabase {
public:
	explicit IcebergRestDatabase(VirtualCatalog::AttachInput &input);

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &input) override {
		auto result = std::make_unique<IcebergRestTransaction>(*this);
		result->start_ms = input.GetStartTime().micros / 1000;
		return result;
	}
	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override;
	void ListSchemas(SchemaListInput &input) override;
	VirtualSchemaEntry &CreateSchema(SchemaCreateInput &input) override;
	void DropSchema(VirtualSchemaEntry &schema, SchemaDropInput &input) override;

	std::string Url(const std::string &path) const;
	std::vector<std::vector<std::string>> ListNamespaces(Context &context, const std::vector<std::string> &parent);
	std::vector<std::string> ListTableNames(Context &context, IcebergRestSchema &schema);
	//! The table as the transaction sees it; with `refresh`, a first load asks the catalog despite MAX_TABLE_STALENESS
	std::shared_ptr<LoadedTable> LoadTable(Context &context, IcebergRestTransaction &transaction,
	                                       IcebergRestSchema &schema, const std::string &name, bool refresh = false);
	//! The table a load, create or commit response describes
	//! Without `allow_fallback`, a metadata-location file that cannot be read fails instead of using inline metadata
	std::shared_ptr<LoadedTable> ParseLoadResult(Context &context, const std::string &body, const std::string &name,
	                                             bool allow_fallback = true);
	//! Makes the transaction see the table as it is now, or as missing for null
	void CacheTable(IcebergRestTransaction &transaction, IcebergRestSchema &schema, const std::string &name,
	                std::shared_ptr<LoadedTable> table);
	//! The schema of the database itself for these levels, whatever their number
	IcebergRestSchema &GetSchemaEntry(const std::vector<std::string> &levels);
	//! The schema for these levels as a nested path reaches it: each level nested in the schema of the one before
	IcebergRestSchema &GetNestedSchemaEntry(const std::vector<std::string> &levels);
	//! Retires the entries of a dropped schema and the schemas in it: a schema created again gets a new entry
	void RetireSchemaEntries(const std::vector<std::string> &levels);
	//! What the catalog knows of a schema, which the original hands out without asking the catalog
	enum class SchemaState { ASSUMED, EXISTS, MISSING };
	SchemaState GetSchemaState(const std::string &name);
	void SetSchemaState(const std::string &name, SchemaState state);
	//! Records whether a statement named a nested schema through this catalog, which lists it from then on
	void SetNamedNestedSchema(const std::string &name, const std::vector<std::string> &levels, bool named);
	//! Asks the catalog whether a schema exists, and records the answer
	bool VerifySchema(Context &context, const std::string &name, const std::vector<std::string> &levels);
	//! The levels of a schema name
	std::vector<std::string> SchemaLevels(const std::string &name) const;
	//! Sends the changes of a transaction to the catalog
	void CommitTransaction(Context &context, IcebergRestTransaction &transaction);
	//! Adds the appends of a transaction to the table as the catalog has it now, after a conflicting commit
	void RestageAppends(Context &context, Connection &connection, IcebergRestTransaction &transaction,
	                    const TableKey &key, PendingTable &table);
	//! The name of the table as the original qualifies it in messages: database, namespace and table
	std::string QualifiedName(const std::vector<std::string> &levels, const std::string &name) const;

	RestOptions options;
	VirtualScanFunction scan_function;
	std::string database_name;
	//! Whether the catalog commits changes of several tables at once
	bool multi_table_commit = true;
	//! The view endpoints /config lists: as the original, a catalog without a list of endpoints has none
	bool list_views = false;
	bool load_views = false;
	bool create_views = false;
	//! Whether a transaction that rolls back deletes the files it wrote; AWS catalogs reject deletes
	bool remove_files_on_delete = true;
	//! Whether /config says the catalog is Nessie, which ignores the removal of `main`
	bool nessie = false;
	//! Whether the catalog is AWS Glue, whose namespace deletes also delete the tables in them
	bool glue = false;
	//! IDENTIFIER_CASE 'lowercase': namespace and table names are lowercased before they reach the catalog, for
	//! catalogs that only accept (S3 Tables) or only store (Glue) lowercase names; column names are never changed
	bool lowercase_identifiers = false;
	//! The DEFAULT_SCHEMA of a DEFAULT_SCHEMA_POLICY 'unenforced' attach, checked on its first lookup instead
	std::string unenforced_default_schema;
	//! The properties of /config, its overrides over its defaults, by lower-case name
	std::map<std::string, std::string> catalog_properties;

	//! Applies IDENTIFIER_CASE to a namespace or table name
	std::string FoldIdentifier(const std::string &name) const {
		return lowercase_identifiers ? Lower(name) : name;
	}

private:
	std::mutex lock;
	std::map<std::string, std::unique_ptr<IcebergRestSchema>> schemas;
	//! The schemas of more than one level that nested paths and listings reach, by key
	std::map<std::string, std::unique_ptr<IcebergRestSchema>> nested_schemas;
	//! The entries of dropped schemas, kept for the transactions that still hold them
	std::vector<std::unique_ptr<IcebergRestSchema>> retired_schemas;
	//! What the catalog said of the schemas it was asked about, for every transaction
	std::map<std::string, SchemaState> schema_states;
	//! The nested schemas statements named through this catalog, by key: without SUPPORT_NESTED_NAMESPACES the
	//! listing adds them to the top-level namespaces
	std::map<std::string, std::vector<std::string>> named_nested_schemas;
	//! The last LoadTable response of a table: later transactions revalidate it with its ETag, or reuse it until it
	//! expires with MAX_TABLE_STALENESS
	struct CachedLoad {
		std::string etag;
		std::string body;
		std::string location;
		//! Milliseconds since the epoch: a transaction that began later revalidates it
		int64_t expire_ms = std::numeric_limits<int64_t>::min();
		//! The table the response describes, before a transaction pins it: a reuse copies it instead of parsing
		std::shared_ptr<const LoadedTable> parsed;
	};
	std::map<TableKey, CachedLoad> load_cache;
	//! The latest load of each table that may still store its response: a change, or a later load, supersedes it
	std::map<TableKey, uint64_t> latest_loads;
	uint64_t load_count = 0;
	//! Caches a LoadTable response, with the expiry of MAX_TABLE_STALENESS
	void StoreLoad(const TableKey &key, std::string etag, std::string body, std::shared_ptr<const LoadedTable> parsed);
	//! The table of a cached response, for one transaction
	std::shared_ptr<LoadedTable> ReuseLoadResult(Context &context, const CachedLoad &cached);

public:
	//! Forgets the cached LoadTable responses of the tables a transaction changes
	void ForgetChangedLoads(IcebergRestTransaction &transaction);
	//! Forgets the cached LoadTable response of a table, and keeps the loads running from storing theirs
	void ForgetLoad(const TableKey &key) {
		std::lock_guard<std::mutex> guard(lock);
		load_cache.erase(key);
		latest_loads.erase(key);
	}
	//! Caches the response the catalog created a table with: other transactions see the table already
	void StoreCreatedLoad(const TableKey &key, const std::string &body, const LoadedTable &created) {
		auto parsed = std::make_shared<const LoadedTable>(created);
		std::lock_guard<std::mutex> guard(lock);
		latest_loads.erase(key);
		StoreLoad(key, std::string(), body, std::move(parsed));
	}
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

//! Option values by their attach option names, as one layer of the catalog's configuration
using OptionLayer = std::map<std::string, std::string>;

bool OptionBool(const Value &value) {
	if (value.GetLogicalType().GetTypeId() == LogicalTypeId::BOOLEAN) {
		return value.Get<bool>();
	}
	auto text = Lower(value.ToText());
	return text == "true" || text == "1";
}

//! The catalog properties of a section of /config that change how DuckDB talks to the catalog
OptionLayer ConfigOptionLayer(yyjson_val *section) {
	OptionLayer result;
	if (!yyjson_is_obj(section)) {
		return result;
	}
	static constexpr const char *NAMES[][2] = {
	    {"rest.auth.type", "authorization_type"},
	    {"authorization_type", "authorization_type"},
	    {"rest.signing-region", "sigv4_region"},
	    {"sigv4_region", "sigv4_region"},
	    {"rest.signing-name", "sigv4_service"},
	    {"sigv4_service", "sigv4_service"},
	    {"token", "token"},
	    {"uri", "uri"},
	    {"default_schema", "default_schema"},
	    {"client.region", "default_region"},
	    {"namespace-separator", "namespace_separator"},
	    {"namespace_separator", "namespace_separator"},
	    {"prefix", "prefix"},
	    {"encode_entire_prefix", "encode_entire_prefix"},
	    {"stage_create_tables", "stage_create_tables"},
	    {"use_metadata_location", "use_metadata_location"},
	    {"skip_create_table_metadata_updates", "skip_create_table_metadata_updates"},
	    {"s3.delete-enabled", "remove_files_on_delete"},
	    {"remove_files_on_delete", "remove_files_on_delete"},
	    {"default_region", "default_region"}};
	size_t index, max;
	yyjson_val *key, *value;
	yyjson_obj_foreach(section, index, max, key, value) {
		auto name = Lower(yyjson_get_str(key));
		std::string text;
		if (yyjson_is_str(value)) {
			text = std::string(yyjson_get_str(value), yyjson_get_len(value));
		} else if (yyjson_is_bool(value)) {
			text = yyjson_get_bool(value) ? "true" : "false";
		} else {
			continue;
		}
		if (StartsWith(name, "header.") && name.size() > 7) {
			result[name] = text;
			continue;
		}
		if (name == "rest.sigv4-enabled") {
			auto enabled = Lower(text) == "true";
			result["authorization_type"] = enabled ? "sigv4" : "oauth2";
			continue;
		}
		for (auto &entry : NAMES) {
			if (name == entry[0]) {
				result[entry[1]] = text;
			}
		}
	}
	return result;
}

void MergeOptions(OptionLayer &target, const OptionLayer &source) {
	for (auto &entry : source) {
		target[entry.first] = entry.second;
	}
}

std::optional<std::string> LayerValue(const OptionLayer &layer, const std::string &name) {
	auto entry = layer.find(name);
	if (entry == layer.end()) {
		return std::nullopt;
	}
	return entry->second;
}

std::string CheckAuthorizationType(const std::string &type) {
	auto lower = Lower(type);
	if (lower != "oauth2" && lower != "sigv4" && lower != "none") {
		throw InvalidConfigurationException("'authorization_type' '" + type +
		                                    "' is not supported, valid options are: none, oauth2, sigv4");
	}
	return lower;
}

//! A URL for an endpoint given without a scheme, as the AWS presets give them
std::string WithScheme(std::string endpoint) {
	while (!endpoint.empty() && endpoint.back() == '/') {
		endpoint.pop_back();
	}
	if (endpoint.find("://") == std::string::npos) {
		return "https://" + endpoint;
	}
	return endpoint;
}

void CheckGlueWarehouse(const std::string &warehouse) {
	// see
	// https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html#prefix-catalog-path-parameters
	static const std::regex PATTERNS[] = {std::regex("^:$"), std::regex("^\\d{12}$"), std::regex("^\\d{12}:[^:/]+$"),
	                                      std::regex("^[^:]+/[^:]+$"), std::regex("^\\d{12}:[^/]+/[^:]+$")};
	for (auto &pattern : PATTERNS) {
		if (std::regex_match(warehouse, pattern)) {
			return;
		}
	}
	throw InvalidConfigurationException("Invalid Glue Catalog Format: '" + warehouse +
	                                    "'. Expected format: ':', '12-digit account ID', 'catalog1/catalog2', or "
	                                    "'12-digit accountId:catalog1/catalog2'.");
}

//! The region of an S3 Tables ARN:
//! arn:<partition>:<service>:<region>:<account-id>:<resource>
std::string S3TablesRegion(const std::string &arn) {
	std::vector<std::string> sections;
	size_t start = 0;
	for (size_t i = 0; i < arn.size() && sections.size() < 5; i++) {
		if (arn[i] == ':') {
			sections.push_back(arn.substr(start, i - start));
			start = i + 1;
		}
	}
	if (sections.size() < 5 || sections[0] != "arn") {
		throw InvalidInputException("Expected an AWS ARN of the form "
		                            "'arn:<partition>:<service>:<region>:<account-"
		                            "id>[:<resource>]', got '" +
		                            arn + "'");
	}
	auto resource = arn.substr(start);
	if (sections[1].empty()) {
		throw InvalidInputException("Invalid PARTITION Section of ARN: '" + sections[1] + "'");
	}
	if (sections[2].empty()) {
		throw InvalidInputException("Invalid SERVICE Section of ARN: '" + sections[2] + "'");
	}
	if (resource.empty()) {
		throw InvalidInputException("Invalid RESOURCE Section of ARN: '" + resource + "'");
	}
	if (sections[3].empty()) {
		throw InvalidInputException("Can't ATTACH to S3Tables with an ARN(" + arn +
		                            ") that has an empty REGION section");
	}
	return sections[3];
}

//! The microseconds of a MAX_TABLE_STALENESS interval, a month counting as 30 days (Interval::TryGetMicro)
int64_t StalenessMicros(Factory &factory, const Value &value) {
	std::vector<LogicalType> types;
	types.push_back(factory.ParseType("INTERVAL"));
	DataChunk chunk(factory, types);
	auto vector = chunk.GetVector(0);
	vector.SetSize(1);
	vector.SetValue(0, value);
	auto interval_value = vector.GetValue(0);
	auto interval = interval_value.Get<interval_t>();
	constexpr int64_t MICROS_PER_DAY = 86400000000LL;
	constexpr int64_t MICROS_PER_MONTH = 30 * MICROS_PER_DAY;
	constexpr auto MAX = std::numeric_limits<int64_t>::max();
	constexpr auto MIN = std::numeric_limits<int64_t>::min();
	auto add = [&](int64_t lhs, int64_t rhs, int64_t &sum) {
		if ((rhs > 0 && lhs > MAX - rhs) || (rhs < 0 && lhs < MIN - rhs)) {
			return false;
		}
		sum = lhs + rhs;
		return true;
	};
	auto months = static_cast<int64_t>(interval.months);
	auto days = static_cast<int64_t>(interval.days);
	int64_t micros = 0;
	if (months > MAX / MICROS_PER_MONTH || months < MIN / MICROS_PER_MONTH || days > MAX / MICROS_PER_DAY ||
	    days < MIN / MICROS_PER_DAY || !add(months * MICROS_PER_MONTH, days * MICROS_PER_DAY, micros) ||
	    !add(micros, interval.micros, micros)) {
		throw ConversionException("Could not get interval information from " + interval_value.ToText());
	}
	if (micros < 0) {
		throw InvalidConfigurationException("'max_table_staleness' cannot be negative");
	}
	return micros;
}

IcebergRestDatabase::IcebergRestDatabase(VirtualCatalog::AttachInput &input)
    : VirtualDatabase(input), scan_function(*this, MakeScanFunction(input.GetContext().GetFactory(), "iceberg_scan")) {
	auto &context = input.GetContext();
	options.warehouse = std::string(input.GetPath());
	database_name = std::string(input.GetName());

	// The options that /config can change, layered as the original does: presets
	// of the endpoint type, then the server's defaults, then the client's options, then the server's overrides
	OptionLayer client;
	auto set_client = [&](const std::string &name, const std::string &value) {
		if (!client.emplace(name, value).second) {
			throw InvalidConfigurationException("Duplicate Iceberg option '" + name +
			                                    "' (possibly supplied through an alias)");
		}
	};
	// as the original (catalog/iceberg_attach_options.cpp:19-56), an option can also be given by its Iceberg catalog
	// property name; giving both spellings is an error
	auto attach_alias = [&](const char *name, const char *alias) {
		auto value = AttachText(input, name);
		auto alias_value = AttachText(input, alias);
		if (value && alias_value) {
			throw InvalidConfigurationException(std::string("Duplicate Iceberg option '") + name +
			                                    "' (possibly supplied through an alias)");
		}
		return value ? value : alias_value;
	};
	if (auto authorization_type = attach_alias("authorization_type", "rest.auth.type")) {
		set_client("authorization_type", CheckAuthorizationType(*authorization_type));
	}
	if (auto enabled = input.GetOption("rest.sigv4-enabled")) {
		if (!enabled->IsNull()) {
			set_client("authorization_type", OptionBool(*enabled) ? "sigv4" : "oauth2");
		}
	}
	for (auto name : {"token", "default_schema"}) {
		if (auto value = AttachText(input, name)) {
			set_client(name, *value);
		}
	}
	for (auto names :
	     {std::make_pair("sigv4_region", "rest.signing-region"), std::make_pair("sigv4_service", "rest.signing-name"),
	      std::make_pair("default_region", "client.region")}) {
		if (auto value = attach_alias(names.first, names.second)) {
			set_client(names.first, *value);
		}
	}
	if (auto headers = input.GetOption("extra_http_headers")) {
		if (!headers->IsNull()) {
			// a MAP's children alternate key and value
			for (idx_t i = 0; i + 1 < headers->GetChildCount(); i += 2) {
				set_client("header." + Lower(headers->GetChild(i).ToText()), headers->GetChild(i + 1).ToText());
			}
		}
	}
	auto endpoint = AttachText(input, "uri");
	if (auto deprecated_endpoint = AttachText(input, "endpoint")) {
		if (!endpoint) {
			endpoint = deprecated_endpoint;
		}
	}
	if (endpoint) {
		client["uri"] = *endpoint;
	}
	auto secret_name = AttachText(input, "secret");
	if (secret_name) {
		*secret_name = Lower(*secret_name);
	}

	OptionLayer fallback;
	fallback["authorization_type"] = "oauth2";
	auto config_warehouse = options.warehouse;
	bool set_stage_create_tables = false;
	bool set_purge_requested = false;
	if (auto endpoint_type_text = AttachText(input, "endpoint_type")) {
		auto endpoint_type = Lower(*endpoint_type_text);
		if (endpoint_type != "glue" && endpoint_type != "s3_tables") {
			throw InvalidConfigurationException("Unrecognized 'endpoint_type' (" + endpoint_type +
			                                    "), accepted options are: glue, s3_tables");
		}
		if (client.count("authorization_type")) {
			throw InvalidConfigurationException("'endpoint_type' can not be combined with 'authorization_type'");
		}
		std::string service;
		std::string region;
		if (endpoint_type == "glue") {
			glue = true;
			CheckGlueWarehouse(options.warehouse);
			auto secret = GetStorageSecret(context, secret_name.value_or(""));
			auto secret_region = secret.GetValue("region");
			if (!secret_region || secret_region->IsNull()) {
				throw InvalidConfigurationException("Assumed catalog secret '" + secret.GetName() + "' for catalog '" +
				                                    database_name + "' does not have a region");
			}
			region = secret_region->ToText();
			service = "glue";
			if (config_warehouse == ":") {
				config_warehouse.clear();
			}
		} else {
			region = S3TablesRegion(options.warehouse);
			fallback["sigv4_region"] = region;
			service = "s3tables";
		}
		fallback["authorization_type"] = "sigv4";
		if (!client.count("uri")) {
			client["uri"] = service + "." + region + ".amazonaws.com/iceberg";
		} else {
			fallback["sigv4_service"] = service;
			fallback["sigv4_region"] = region;
		}
		set_stage_create_tables = set_purge_requested = true;
	} else if (client.count("uri")) {
		// a Glue URL gets the Glue behavior without ENDPOINT_TYPE: the whole authority must be a Glue host, with an
		// optional port, China endpoints included
		auto host = Lower(client["uri"]);
		auto scheme = host.find("://");
		if (scheme != std::string::npos) {
			host = host.substr(scheme + 3);
		}
		host = host.substr(0, host.find_first_of("/?#"));
		const std::regex GLUE_HOST("^glue\\.([a-z0-9-]+)\\.amazonaws\\.com(\\.cn)?(:[0-9]+)?$");
		std::smatch match;
		if (std::regex_match(host, match, GLUE_HOST)) {
			glue = true;
			if (config_warehouse == ":") {
				config_warehouse.clear();
			}
			// only defaults: the attach may name its own authorization and signing
			fallback["authorization_type"] = "sigv4";
			fallback["sigv4_service"] = "glue";
			fallback["sigv4_region"] = match[1].str();
			set_stage_create_tables = set_purge_requested = true;
		}
	}
	for (auto name : {"prefix", "namespace_separator"}) {
		if (auto value = AttachText(input, name)) {
			client[name] = *value;
		}
	}
	if (auto purge = input.GetOption("purge_requested")) {
		options.purge_requested = !purge->IsNull() && purge->Get<bool>();
	} else if (set_purge_requested) {
		options.purge_requested = true;
	}
	// S3 Tables rejects uppercase namespace and table names, and Glue lowercases them
	if (auto identifier_case = AttachText(input, "identifier_case")) {
		auto value = Lower(*identifier_case);
		if (value != "preserve_case" && value != "lowercase") {
			throw InvalidConfigurationException("Unrecognized 'identifier_case' (" + value +
			                                    "), accepted options are: preserve_case, lowercase");
		}
		lowercase_identifiers = value == "lowercase";
	} else {
		lowercase_identifiers = set_purge_requested;
	}
	// how ATTACH treats the DEFAULT_SCHEMA: check it exists, create it, or leave the check to its first lookup
	std::string default_schema_policy = "error";
	if (auto policy = AttachText(input, "default_schema_policy")) {
		default_schema_policy = Lower(*policy);
		if (default_schema_policy != "error" && default_schema_policy != "create" &&
		    default_schema_policy != "unenforced") {
			throw InvalidConfigurationException("Unrecognized 'default_schema_policy' (" + default_schema_policy +
			                                    "), accepted options are: error, create, unenforced");
		}
		auto attach_default_schema = AttachText(input, "default_schema");
		if (!attach_default_schema) {
			throw InvalidConfigurationException("DEFAULT_SCHEMA_POLICY requires DEFAULT_SCHEMA");
		}
		// an empty DEFAULT_SCHEMA means no default schema, which leaves nothing to check or create
		if (attach_default_schema->empty() && default_schema_policy != "unenforced") {
			throw InvalidConfigurationException(
			    "DEFAULT_SCHEMA_POLICY 'error' or 'create' requires a non-empty DEFAULT_SCHEMA");
		}
	}
	// as the other options, the server's defaults apply below ATTACH, and the AWS presets below them
	if (auto skip_updates = input.GetOption("skip_create_table_metadata_updates")) {
		client["skip_create_table_metadata_updates"] =
		    !skip_updates->IsNull() && OptionBool(*skip_updates) ? "true" : "false";
	}
	if (auto use_location = input.GetOption("use_metadata_location")) {
		client["use_metadata_location"] = !use_location->IsNull() && OptionBool(*use_location) ? "true" : "false";
	}
	if (auto stage = input.GetOption("stage_create_tables")) {
		client["stage_create_tables"] = !stage->IsNull() && OptionBool(*stage) ? "true" : "false";
	} else if (set_stage_create_tables) {
		fallback["stage_create_tables"] = "false";
	}
	bool disable_multi_table_commit = false;
	if (auto disable = input.GetOption("disable_multi_table_commit")) {
		disable_multi_table_commit = !disable->IsNull() && disable->Get<bool>();
	}
	// the catalog's /config may set it as s3.delete-enabled; AWS catalogs reject deletes, unless ATTACH says otherwise
	auto remove_files = input.GetOption("remove_files_on_delete");
	if (remove_files) {
		client["remove_files_on_delete"] = !remove_files->IsNull() && OptionBool(*remove_files) ? "true" : "false";
	}
	// Options of writes this implementation does not use
	for (auto name : {"default_table_location_from_namespace", "table_resolution"}) {
		input.GetOption(name);
	}
	if (auto staleness = input.GetOption("max_table_staleness")) {
		if (!staleness->IsNull()) {
			options.max_table_staleness_micros = StalenessMicros(context.GetFactory(), *staleness);
		}
	}
	if (auto encode = input.GetOption("encode_entire_prefix")) {
		if (!encode->IsNull()) {
			client["encode_entire_prefix"] = OptionBool(*encode) ? "true" : "false";
		}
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
	auto client_id = AttachText(input, "client_id");
	auto client_secret = AttachText(input, "client_secret");
	// Iceberg's 'credential' is '<client_id>:<client_secret>', or a secret without a client id
	if (auto credential = AttachText(input, "credential")) {
		if (client_id || client_secret) {
			throw InvalidConfigurationException(std::string("Duplicate Iceberg option '") +
			                                    (client_id ? "client_id" : "client_secret") +
			                                    "' (possibly supplied through an alias)");
		}
		auto separator = credential->find(':');
		client_id = separator == std::string::npos ? std::string() : credential->substr(0, separator);
		client_secret = separator == std::string::npos ? *credential : credential->substr(separator + 1);
	}
	auto server_uri = attach_alias("oauth2_server_uri", "oauth2-server-uri");
	auto scope = attach_alias("oauth2_scope", "scope");
	auto grant_type = AttachText(input, "oauth2_grant_type");

	auto bootstrap = fallback;
	MergeOptions(bootstrap, client);
	for (auto &entry : bootstrap) {
		if (StartsWith(entry.first, "header.")) {
			options.headers[entry.first.substr(7)] = entry.second;
		}
	}
	auto authorization_type = bootstrap["authorization_type"];
	auto token = LayerValue(bootstrap, "token");

	std::optional<Secret> secret;
	if (authorization_type == "oauth2") {
		if (secret_name) {
			secret = context.GetSecretByName(*secret_name);
			if (!secret) {
				throw InvalidConfigurationException("Secret '" + *secret_name + "' does not exist");
			}
			if (Lower(secret->GetType()) != "iceberg") {
				throw InvalidConfigurationException("Secret '" + *secret_name + "' is not an iceberg secret");
			}
		} else if (!token && !client_id) {
			secret = context.LookupSecret(options.warehouse, "iceberg");
		}
	}
	if (!bootstrap.count("uri") && secret) {
		// as the original (catalog/rest/storage/authorization/oauth2.cpp:273-292), with the deprecated 'endpoint'
		// of a secret stored before 'uri'
		auto secret_uri = SecretText(*secret, "uri");
		auto secret_endpoint = SecretText(*secret, "endpoint");
		if (secret_uri && secret_endpoint) {
			throw InvalidConfigurationException("ICEBERG secret '" + secret->GetName() +
			                                    "' contains both 'uri' and deprecated 'endpoint'; use only 'uri'");
		}
		if (secret_endpoint) {
			context.Log(LogLevel::LOG_WARNING, "The ICEBERG secret option 'endpoint' is deprecated; use 'uri' instead",
			            "Iceberg");
			secret_uri = secret_endpoint;
		}
		if (secret_uri) {
			bootstrap["uri"] = *secret_uri;
		}
	}
	if (secret) {
		// as the original (catalog/rest/storage/authorization/oauth2.cpp:293-305), the secret's properties are client
		// options: the /config defaults don't replace them, and its overrides still do
		for (auto &key : secret->GetKeys()) {
			auto value = SecretText(*secret, key.c_str());
			if (!value) {
				continue;
			}
			auto name = Lower(key);
			if (name == "endpoint") {
				name = "uri";
			}
			client.emplace(name, *value);
			bootstrap.emplace(name, *value);
		}
		token = LayerValue(bootstrap, "token");
	}
	if (!bootstrap.count("uri")) {
		throw InvalidInputException("No 'uri' was given for the Iceberg REST catalog");
	}
	options.endpoint = WithScheme(bootstrap["uri"]);
	if (authorization_type == "oauth2") {
		if (token) {
			options.token = *token;
		} else if (client_id || client_secret) {
			if (!client_id || !client_secret) {
				throw InvalidInputException("Both 'client_id' and 'client_secret' are required for OAuth2");
			}
			options.token =
			    FetchToken(context, server_uri.value_or(TokenEndpoint(options.endpoint)), *client_id, *client_secret,
			               scope.value_or("PRINCIPAL_ROLE:ALL"), grant_type.value_or("client_credentials"));
		} else if (secret) {
			options.token = SecretText(*secret, "token").value_or("");
		}
	} else if (authorization_type == "sigv4") {
		options.sigv4 = std::make_shared<SigV4Signer>();
		options.sigv4->secret_name = secret_name.value_or("");
		options.sigv4->region = LayerValue(bootstrap, "sigv4_region").value_or("");
		options.sigv4->service = LayerValue(bootstrap, "sigv4_service").value_or("");
	}

	// /config is requested once, with the bootstrap options; its prefix and URI apply to later requests
	auto url = WithSlash(options.endpoint) + "v1/config";
	if (!config_warehouse.empty()) {
		url += "?warehouse=" + UrlEncode(config_warehouse);
	}
	JsonDocument doc(Request(context, options, url).body, "catalog config");
	for (auto section : {"defaults", "overrides"}) {
		size_t index, max;
		yyjson_val *key, *value;
		yyjson_obj_foreach(yyjson_obj_get(doc.Root(), section), index, max, key, value) {
			if (yyjson_is_str(value)) {
				catalog_properties[Lower(yyjson_get_str(key))] = yyjson_get_str(value);
			}
		}
	}
	auto resolved = fallback;
	MergeOptions(resolved, ConfigOptionLayer(yyjson_obj_get(doc.Root(), "defaults")));
	MergeOptions(resolved, client);
	MergeOptions(resolved, ConfigOptionLayer(yyjson_obj_get(doc.Root(), "overrides")));
	for (auto section : {"defaults", "overrides"}) {
		auto value = yyjson_obj_get(yyjson_obj_get(doc.Root(), section), "nessie.is-nessie-catalog");
		if (yyjson_is_str(value)) {
			nessie = Lower(yyjson_get_str(value)) == "true";
		}
	}
	if (auto uri = LayerValue(resolved, "uri")) {
		if (*uri != bootstrap["uri"]) {
			options.endpoint = WithScheme(*uri);
		}
	}
	auto resolved_type = CheckAuthorizationType(resolved["authorization_type"]);
	if (resolved_type != authorization_type) {
		// the secret belongs to the bootstrap authorization (e.g. an S3 secret for
		// SigV4), not to the one /config chose
		options.sigv4.reset();
		options.token.clear();
		if (resolved_type == "oauth2") {
			if (auto resolved_token = LayerValue(resolved, "token")) {
				options.token = *resolved_token;
			} else if (auto iceberg_secret = context.LookupSecret(options.warehouse, "iceberg")) {
				options.token = SecretText(*iceberg_secret, "token").value_or("");
			}
		} else if (resolved_type == "sigv4") {
			options.sigv4 = std::make_shared<SigV4Signer>();
		}
	} else if (resolved_type == "oauth2") {
		auto resolved_token = LayerValue(resolved, "token");
		if (resolved_token && resolved_token != token) {
			options.token = *resolved_token;
		}
	}
	if (options.sigv4) {
		options.sigv4->region = LayerValue(resolved, "sigv4_region").value_or("");
		options.sigv4->service = LayerValue(resolved, "sigv4_service").value_or("");
	}
	options.prefix = LayerValue(resolved, "prefix").value_or("");
	options.headers.clear();
	for (auto &entry : resolved) {
		if (StartsWith(entry.first, "header.")) {
			options.headers[entry.first.substr(7)] = entry.second;
		}
	}
	if (auto encode = LayerValue(resolved, "encode_entire_prefix")) {
		options.encode_entire_prefix = Lower(*encode) == "true";
	}
	if (auto stage = LayerValue(resolved, "stage_create_tables")) {
		options.stage_create_tables = Lower(*stage) == "true";
	}
	if (auto use_location = LayerValue(resolved, "use_metadata_location")) {
		options.use_metadata_location = Lower(*use_location) == "true";
	}
	if (auto skip_updates = LayerValue(resolved, "skip_create_table_metadata_updates")) {
		options.skip_create_table_metadata_updates = Lower(*skip_updates) == "true";
	}
	if (set_stage_create_tables && !remove_files) {
		remove_files_on_delete = false;
	} else if (auto remove = LayerValue(resolved, "remove_files_on_delete")) {
		remove_files_on_delete = Lower(*remove) == "true";
	}
	if (auto separator = LayerValue(resolved, "namespace_separator")) {
		options.namespace_separator = UrlDecode(*separator);
		if (options.namespace_separator.empty()) {
			throw InvalidConfigurationException("'namespace_separator' cannot be empty");
		}
	}
	if (auto region = LayerValue(resolved, "default_region")) {
		options.default_region = *region;
	}
	// Without a list of endpoints, the catalog supports those of the spec, multi-table commits among them
	auto endpoints = yyjson_obj_get(doc.Root(), "endpoints");
	if (yyjson_is_arr(endpoints)) {
		multi_table_commit = false;
		size_t index, max;
		yyjson_val *endpoint_entry;
		yyjson_arr_foreach(endpoints, index, max, endpoint_entry) {
			if (!yyjson_is_str(endpoint_entry)) {
				continue;
			}
			std::string endpoint = yyjson_get_str(endpoint_entry);
			multi_table_commit = multi_table_commit || endpoint == "POST /v1/{prefix}/transactions/commit";
			list_views = list_views || endpoint == "GET /v1/{prefix}/namespaces/{namespace}/views";
			load_views = load_views || endpoint == "GET /v1/{prefix}/namespaces/{namespace}/views/{view}";
			create_views = create_views || endpoint == "POST /v1/{prefix}/namespaces/{namespace}/views";
		}
	}
	multi_table_commit = multi_table_commit && !disable_multi_table_commit;
	auto default_schema = LayerValue(resolved, "default_schema");
	if (default_schema && !default_schema->empty()) {
		auto schema_name = FoldIdentifier(*default_schema);
		// as the original (iceberg_attach.cpp:145), a dot always separates levels
		auto levels = Split(schema_name, '.');
		input.SetDefaultSchema(schema_name);
		if (default_schema_policy == "unenforced") {
			// no round trip here: the first lookup of the default schema checks it
			unenforced_default_schema = schema_name;
			return;
		}
		auto namespace_url = Url("namespaces/" + EncodeNamespace(options, levels));
		if (Request(context, options, namespace_url, false, true, HttpMethod::HTTP_GET, std::string(), false,
		            std::string(), true)
		        .missing) {
			if (default_schema_policy != "create") {
				throw InvalidConfigurationException("default_schema '" + schema_name +
				                                    "' does not exist. ATTACH with no DEFAULT_SCHEMA to successfully "
				                                    "attach, or with DEFAULT_SCHEMA_POLICY 'create' to create it");
			}
			if (input.IsReadOnly()) {
				throw InvalidConfigurationException("default_schema '" + schema_name +
				                                    "' does not exist, and DEFAULT_SCHEMA_POLICY 'create' cannot "
				                                    "create it on a READ_ONLY attach");
			}
			auto body = "{\"namespace\": " + NamespaceJSON(levels) + ", \"properties\": {}}";
			// a 409 means another client created it in the meantime
			Request(context, options, Url("namespaces"), false, false, HttpMethod::HTTP_POST, body, true);
		}
		SetSchemaState(schema_name, SchemaState::EXISTS);
	}
}

std::string IcebergRestDatabase::Url(const std::string &path) const {
	auto url = WithSlash(options.endpoint) + "v1/";
	if (!options.prefix.empty()) {
		// a prefix with escapes is sent as one segment, as the original does
		auto decoded = UrlDecode(options.prefix);
		if (options.encode_entire_prefix || decoded != options.prefix) {
			url += UrlEncode(decoded) + "/";
		} else {
			for (auto &segment : Split(options.prefix, '/')) {
				url += UrlEncode(segment) + "/";
			}
		}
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
		JsonDocument doc(Request(context, options, url, false, false, HttpMethod::HTTP_GET, std::string(), false,
		                         std::string(), true)
		                     .body,
		                 "table list");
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
	// as the original, the transaction holds the vended secret, which the next load of the table vends again
	secret.SetType("s3").SetProvider("iceberg").SetPersistType("transaction");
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
	auto path_style = yyjson_obj_get(config, "s3.path-style-access");
	if (path_style) {
		auto text = yyjson_is_str(path_style) ? std::string(yyjson_get_str(path_style)) : JsonWrite(path_style);
		if (text != "true" && text != "false") {
			throw InvalidInputException("Unexpected value ('" + text +
			                            "') for 's3.path-style-access' in 'config' property");
		}
		// path-style access only changes where the bucket name goes in the URL; the endpoint's scheme decides ssl
		if (text == "true") {
			set("url_style", "path");
		}
	}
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
	}
	// the vended secret is scoped to the table, so it hides the user's S3 secret: it keeps the user's KMS key
	if (auto user_secret = context.LookupSecret(location, "s3")) {
		set("kms_key_id", SecretText(*user_secret, "kms_key_id").value_or(""));
	}
	// registered as the catalog vended it, without a secret function: CreateSecret is refused when
	// enable_external_access is false, which would fail every read of the table
	context.RegisterSecret(secret, SecretOnConflict::REPLACE);
}

//! Makes the table what it was when the transaction began, by its metadata-log, unless iceberg_use_metadata_log is
//! disabled: a transaction sees the tables as of its start
void PinToTransactionStart(Context &context, int64_t start_ms, LoadedTable &table, const std::string &name) {
	auto &config = context.GetConfig();
	auto use_log = config.TryGetOption("iceberg_use_metadata_log");
	if (use_log && !use_log->value.IsNull() && !use_log->value.Get<bool>()) {
		return;
	}
	int64_t skew_ms = 0;
	auto skew = config.TryGetOption(METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE);
	if (skew && !skew->value.IsNull()) {
		skew_ms = skew->value.Get<int64_t>();
	}
	auto cutoff = start_ms > std::numeric_limits<int64_t>::max() - skew_ms ? std::numeric_limits<int64_t>::max()
	                                                                       : start_ms + skew_ms;
	std::string path;
	{
		JsonDocument doc(table.metadata_json, "table metadata");
		auto root = doc.Root();
		if (JsonInt(root, "last-updated-ms", 0) <= cutoff) {
			return;
		}
		auto log = yyjson_obj_get(root, "metadata-log");
		if (!yyjson_is_arr(log) || yyjson_arr_size(log) == 0) {
			throw InvalidConfigurationException("Cannot reconstruct table '" + name +
			                                    "' at the transaction start because iceberg_use_metadata_log is "
			                                    "enabled, but the table metadata does "
			                                    "not contain a metadata-log. Set iceberg_use_metadata_log = false to "
			                                    "accept the latest table state "
			                                    "resolved by this transaction instead");
		}
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(log, index, max, entry) {
			if (JsonInt(entry, "timestamp-ms", std::numeric_limits<int64_t>::max()) <= cutoff) {
				path = JsonString(entry, "metadata-file");
			}
		}
	}
	if (path.empty()) {
		throw InvalidConfigurationException("Cannot reconstruct table '" + name +
		                                    "' at the transaction start because its metadata-log has no entry from "
		                                    "that time or earlier, including "
		                                    "the clock-skew allowance. Set iceberg_use_metadata_log = false to "
		                                    "accept the latest table state resolved "
		                                    "by this transaction instead");
	}
	table.metadata_json = EndsWith(path, ".gz.metadata.json") || EndsWith(path, ".metadata.json.gz")
	                          ? ReadGzipFile(context, path)
	                          : ReadFile(context, path, true);
	table.metadata_location = path;
	table.version = path;
	table.table.metadata = ParseTableMetadata(table.metadata_json);
	table.table.table_location = table.table.metadata.location;
}

void IcebergRestDatabase::StoreLoad(const TableKey &key, std::string etag, std::string body,
                                    std::shared_ptr<const LoadedTable> parsed) {
	// as the original (LoadTableResultCache::Store), without MAX_TABLE_STALENESS a response is kept only to revalidate
	auto expire_ms = std::numeric_limits<int64_t>::min();
	if (options.max_table_staleness_micros) {
		auto now_micros =
		    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
		        .count();
		auto staleness = *options.max_table_staleness_micros;
		auto expire_micros = now_micros > std::numeric_limits<int64_t>::max() - staleness
		                         ? std::numeric_limits<int64_t>::max()
		                         : now_micros + staleness;
		expire_ms = expire_micros / 1000;
	}
	auto location = parsed->table.table_location;
	load_cache[key] = CachedLoad {std::move(etag), std::move(body), std::move(location), expire_ms, std::move(parsed)};
}

std::shared_ptr<LoadedTable> IcebergRestDatabase::ReuseLoadResult(Context &context, const CachedLoad &cached) {
	// as the original (IcebergLoadTableResponse::GetMetadata), the vended credentials are registered on every use
	JsonDocument doc(cached.body, "table load response");
	auto config = yyjson_obj_get(doc.Root(), "config");
	if (yyjson_is_obj(config)) {
		CreateVendedSecret(context, options, cached.parsed->table.table_location, config);
	}
	context.Log(LogLevel::LOG_INFO,
	            "Iceberg metadata phase=table_metadata_cache scope=catalog_initialization parsed_metadata_hits=1 "
	            "table_metadata_conversions=0 snapshots_converted=0",
	            "Iceberg");
	return std::make_shared<LoadedTable>(*cached.parsed);
}

std::shared_ptr<LoadedTable> IcebergRestDatabase::LoadTable(Context &context, IcebergRestTransaction &transaction,
                                                            IcebergRestSchema &schema, const std::string &name,
                                                            bool refresh) {
	auto key = std::make_pair(schema.encoded, name);
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto entry = transaction.tables.find(key);
		if (entry != transaction.tables.end()) {
			return entry->second;
		}
	}
	std::optional<CachedLoad> cached;
	uint64_t load_id;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto entry = load_cache.find(key);
		if (entry != load_cache.end()) {
			cached = entry->second;
		}
		load_id = ++load_count;
		latest_loads[key] = load_id;
	}
	std::string qualified;
	for (auto &level : schema.levels) {
		qualified += level + ".";
	}
	auto &counter = context.GetOrCreateState<IcebergStatementCounter>(
	    "iceberg_statement_counter", [](Context &) { return std::make_unique<IcebergStatementCounter>(); });
	auto record = [&](std::shared_ptr<LoadedTable> result) {
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.tables[key] = result;
		transaction.first_load_statement.emplace(key, counter.count.load());
		return result;
	};
	// as the original (GetCachedTable), MAX_TABLE_STALENESS serves a transaction that began before the response expired
	if (cached && options.max_table_staleness_micros && !refresh && transaction.start_ms <= cached->expire_ms) {
		{
			std::lock_guard<std::mutex> guard(lock);
			auto latest = latest_loads.find(key);
			if (latest != latest_loads.end() && latest->second == load_id) {
				latest_loads.erase(latest);
			}
		}
		auto result = ReuseLoadResult(context, *cached);
		PinToTransactionStart(context, transaction.start_ms, *result, qualified + name);
		return record(std::move(result));
	}
	std::string if_none_match;
	// an ETag validates the metadata, not the vended credentials: storage without credential refresh needs new ones
	if (cached && !cached->etag.empty() &&
	    (options.access_delegation_mode != "vended_credentials" || SupportsCredentialRefresh(cached->location))) {
		if_none_match = cached->etag;
	}
	auto response = Request(context, options, Url("namespaces/" + schema.encoded + "/tables/" + UrlEncode(name)), true,
	                        true, HttpMethod::HTTP_GET, std::string(), false, if_none_match);
	if (response.not_modified) {
		context.Log(LogLevel::LOG_INFO,
		            "Iceberg table '" + database_name + "." + qualified + name +
		                "' is unchanged (HTTP 304); reusing cached metadata",
		            "Iceberg");
		response.body = cached->body;
		if (response.etag.empty()) {
			response.etag = cached->etag;
		}
	}
	std::shared_ptr<LoadedTable> result;
	if (!response.missing) {
		std::shared_ptr<const LoadedTable> parsed;
		if (response.not_modified) {
			result = ReuseLoadResult(context, *cached);
			parsed = cached->parsed;
		} else {
			result = ParseLoadResult(context, response.body, name);
			parsed = std::make_shared<const LoadedTable>(*result);
		}
		{
			// as the original (LoadTableResultCache::TryPublish), only the latest load since a change stores its
			// response
			std::lock_guard<std::mutex> guard(lock);
			auto latest = latest_loads.find(key);
			if (latest != latest_loads.end() && latest->second == load_id) {
				latest_loads.erase(latest);
				StoreLoad(key, response.etag, response.body, std::move(parsed));
			}
		}
		PinToTransactionStart(context, transaction.start_ms, *result, qualified + name);
	} else {
		ForgetLoad(key);
	}
	return record(std::move(result));
}

std::shared_ptr<LoadedTable> IcebergRestDatabase::ParseLoadResult(Context &context, const std::string &body,
                                                                  const std::string &name, bool allow_fallback) {
	JsonDocument doc(body, "table load response");
	auto result = std::make_shared<LoadedTable>();
	result->metadata_location = JsonString(doc.Root(), "metadata-location");
	auto metadata = yyjson_obj_get(doc.Root(), "metadata");
	if (!yyjson_is_obj(metadata)) {
		throw IOException("The load response of table '" + name + "' has no metadata");
	}
	result->metadata_json = JsonWrite(metadata);
	result->version = result->metadata_location.empty() ? NewLocalVersion() : result->metadata_location;
	result->table.metadata = ParseTableMetadata(result->metadata_json);
	result->table.table_location = result->table.metadata.location;
	auto config = yyjson_obj_get(doc.Root(), "config");
	if (yyjson_is_obj(config)) {
		CreateVendedSecret(context, options, result->table.table_location, config);
	}
	// as the original (iceberg_table_metadata_cache.cpp), the file wins over the inline metadata; the table location
	// stays the inline one
	if (options.use_metadata_location && !result->metadata_location.empty()) {
		try {
			auto &path = result->metadata_location;
			auto json =
			    EndsWith(path, "gz.metadata.json") ? ReadGzipFile(context, path) : ReadFile(context, path, true);
			auto file_metadata = ParseTableMetadata(json);
			result->response_metadata_json = std::move(result->metadata_json);
			result->metadata_json = std::move(json);
			result->table.metadata = std::move(file_metadata);
			result->table.metadata.location = result->table.table_location;
		} catch (std::exception &ex) {
			if (!allow_fallback) {
				throw;
			}
			context.Log(LogLevel::LOG_INFO,
			            "Could not load table metadata from metadata-location '" + result->metadata_location +
			                "': " + ex.what() + " - falling back to the metadata embedded in the catalog response",
			            "Iceberg");
		}
	}
	// as the original (catalog/rest/iceberg_table_metadata_cache.cpp:70-75), once per converted load response; a reused
	// response logs phase=table_metadata_cache instead (ReuseLoadResult)
	context.Log(LogLevel::LOG_INFO,
	            "Iceberg metadata phase=table_metadata_conversion scope=catalog_initialization "
	            "table_metadata_conversions=1 snapshots_converted=" +
	                std::to_string(result->table.metadata.snapshots.size()),
	            "Iceberg");
	// only S3 locations: anything but a GCS or Azure location
	auto &location = result->table.metadata.location;
	auto gcs = StartsWith(location, "gs://") || location.find("storage.googleapis.com") != std::string::npos;
	auto azure = StartsWith(location, "abfs://") || StartsWith(location, "abfss://") || StartsWith(location, "az://");
	if (!gcs && !azure) {
		auto sse_type = [](yyjson_val *object) -> std::optional<std::string> {
			size_t index, max;
			yyjson_val *key, *value;
			yyjson_obj_foreach(object, index, max, key, value) {
				if (Lower(yyjson_get_str(key)) == "s3.sse.type" && yyjson_is_str(value)) {
					return std::string(yyjson_get_str(value));
				}
			}
			return std::nullopt;
		};
		if (auto table_type = sse_type(config)) {
			result->sse_types.push_back(*table_type);
		} else {
			auto catalog_type = catalog_properties.find("s3.sse.type");
			if (catalog_type != catalog_properties.end()) {
				result->sse_types.push_back(catalog_type->second);
			}
		}
		size_t index, max;
		yyjson_val *credential;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "storage-credentials"), index, max, credential) {
			if (auto credential_type = sse_type(yyjson_obj_get(credential, "config"))) {
				result->sse_types.push_back(*credential_type);
			}
		}
	}
	return result;
}

void IcebergRestDatabase::CacheTable(IcebergRestTransaction &transaction, IcebergRestSchema &schema,
                                     const std::string &name, std::shared_ptr<LoadedTable> table) {
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.tables[std::make_pair(schema.encoded, name)] = std::move(table);
}

//! The levels of a namespace joined with '.'
std::string JoinLevels(const std::vector<std::string> &levels) {
	std::string result;
	for (idx_t i = 0; i < levels.size(); i++) {
		result += (i ? "." : "") + levels[i];
	}
	return result;
}

IcebergRestSchema &IcebergRestDatabase::GetSchemaEntry(const std::vector<std::string> &levels) {
	auto name = JoinLevels(levels);
	std::lock_guard<std::mutex> guard(lock);
	auto &entry = schemas[name];
	if (!entry) {
		entry = std::make_unique<IcebergRestSchema>(*this, levels, name);
	}
	return *entry;
}

IcebergRestSchema &IcebergRestDatabase::GetNestedSchemaEntry(const std::vector<std::string> &levels) {
	if (levels.size() <= 1) {
		return GetSchemaEntry(levels);
	}
	// as the original, the ancestors of a namespace get entries without asking the catalog whether they exist
	auto &parent = GetNestedSchemaEntry(std::vector<std::string>(levels.begin(), levels.end() - 1));
	auto name = JoinLevels(levels);
	std::lock_guard<std::mutex> guard(lock);
	auto &entry = nested_schemas[name];
	if (!entry) {
		entry = std::make_unique<IcebergRestSchema>(parent, levels, name);
	}
	return *entry;
}

void IcebergRestDatabase::RetireSchemaEntries(const std::vector<std::string> &levels) {
	std::lock_guard<std::mutex> guard(lock);
	for (auto *entries : {&schemas, &nested_schemas}) {
		for (auto it = entries->begin(); it != entries->end();) {
			auto &entry_levels = it->second->levels;
			if (entry_levels.size() >= levels.size() &&
			    std::equal(levels.begin(), levels.end(), entry_levels.begin())) {
				retired_schemas.push_back(std::move(it->second));
				it = entries->erase(it);
			} else {
				++it;
			}
		}
	}
}

//! The schema in SQL: one identifier, or the nested path of its levels
std::string SchemaSQL(const IcebergRestSchema &schema) {
	std::string result;
	for (auto &level : schema.levels) {
		result += (result.empty() ? "" : ".") + SQLIdentifier(level);
	}
	return result;
}

//! The levels of the schema a find or create names: in the parent schema with nested schemas
std::vector<std::string> SchemaInputLevels(const IcebergRestDatabase &database, VirtualSchemaEntry *parent,
                                           const std::string &name) {
	if (!parent) {
		return database.SchemaLevels(name);
	}
	auto levels = parent->Cast<IcebergRestSchema>().levels;
	levels.push_back(name);
	return levels;
}

IcebergRestDatabase::SchemaState IcebergRestDatabase::GetSchemaState(const std::string &name) {
	std::lock_guard<std::mutex> guard(lock);
	auto entry = schema_states.find(name);
	return entry == schema_states.end() ? SchemaState::ASSUMED : entry->second;
}

void IcebergRestDatabase::SetSchemaState(const std::string &name, SchemaState state) {
	std::lock_guard<std::mutex> guard(lock);
	if (state == SchemaState::ASSUMED) {
		schema_states.erase(name);
	} else {
		schema_states[name] = state;
	}
}

void IcebergRestDatabase::SetNamedNestedSchema(const std::string &name, const std::vector<std::string> &levels,
                                               bool named) {
	if (levels.size() <= 1) {
		return;
	}
	std::lock_guard<std::mutex> guard(lock);
	if (named) {
		named_nested_schemas[name] = levels;
	} else {
		named_nested_schemas.erase(name);
	}
}

bool IcebergRestDatabase::VerifySchema(Context &context, const std::string &name,
                                       const std::vector<std::string> &levels) {
	auto missing = Request(context, options, Url("namespaces/" + EncodeNamespace(options, levels)), false, true,
	                       HttpMethod::HTTP_GET, std::string(), false, std::string(), true)
	                   .missing;
	SetSchemaState(name, missing ? SchemaState::MISSING : SchemaState::EXISTS);
	return !missing;
}

VirtualSchemaEntry *IcebergRestDatabase::FindSchema(SchemaFindInput &input) {
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto parent = input.GetParent();
	auto levels = SchemaInputLevels(*this, parent, FoldIdentifier(std::string(input.GetName())));
	auto name = JoinLevels(levels);
	// a nested path reaches a nested entry, a single name (also "a.b") a schema of the database itself
	auto entry = [&]() -> VirtualSchemaEntry * {
		if (!parent) {
			return &GetSchemaEntry(levels);
		}
		SetNamedNestedSchema(name, levels, true);
		return &GetNestedSchemaEntry(levels);
	};
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		if (transaction.dropped_schemas.count(name)) {
			return nullptr;
		}
		if (transaction.created_schemas.count(name)) {
			return entry();
		}
		if (!input.IsDDL() && transaction.missing_schemas.count(name)) {
			return nullptr;
		}
	}
	// as the original, CREATE SCHEMA and DROP SCHEMA ask the catalog; other lookups assume the schema exists until
	// a table lookup in it finds that it does not
	if (input.IsDDL()) {
		if (VerifySchema(input.GetContext(), name, levels)) {
			return entry();
		}
		// as the original, a DDL miss is not remembered: the next lookup assumes the schema again, but the listing
		// no longer shows it
		SetSchemaState(name, SchemaState::ASSUMED);
		if (parent) {
			SetNamedNestedSchema(name, levels, false);
		}
		return nullptr;
	}
	if (!unenforced_default_schema.empty() && name == unenforced_default_schema &&
	    GetSchemaState(name) == SchemaState::ASSUMED && !VerifySchema(input.GetContext(), name, levels)) {
		throw CatalogError("default namespace '" + name +
		                   "' does not exist in this Iceberg catalog - create it, or attach with DEFAULT_SCHEMA "
		                   "'<namespace>'");
	}
	// DuckDB looks up a schema named as the database to tell whether "database.x" is ambiguous: only ask the catalog
	if (!parent && levels.size() == 1 && Lower(name) == Lower(database_name) &&
	    GetSchemaState(name) == SchemaState::ASSUMED && !VerifySchema(input.GetContext(), name, levels)) {
		return nullptr;
	}
	if (GetSchemaState(name) == SchemaState::MISSING) {
		return nullptr;
	}
	return entry();
}

void IcebergRestDatabase::ListSchemas(SchemaListInput &input) {
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	std::map<std::string, std::vector<std::string>> created, dropped;
	std::set<std::string> missing;
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		created = transaction.created_schemas;
		dropped = transaction.dropped_schemas;
		missing = transaction.missing_schemas;
	}
	for (auto &levels : ListNamespaces(input.GetContext(), {})) {
		auto &schema = GetNestedSchemaEntry(levels);
		auto &name = schema.key;
		SetSchemaState(name, SchemaState::EXISTS);
		if (!dropped.count(name) && !missing.count(name)) {
			created.erase(name);
			input.Add(schema);
		}
	}
	if (!options.support_nested_namespaces) {
		std::map<std::string, std::vector<std::string>> named;
		{
			std::lock_guard<std::mutex> guard(lock);
			named = named_nested_schemas;
		}
		for (auto &schema : named) {
			if (dropped.count(schema.first) || missing.count(schema.first) || created.count(schema.first) ||
			    GetSchemaState(schema.first) == SchemaState::MISSING) {
				continue;
			}
			input.Add(GetNestedSchemaEntry(schema.second));
		}
	}
	for (auto &schema : created) {
		input.Add(GetNestedSchemaEntry(schema.second));
	}
}

//===--------------------------------------------------------------------===//
// Schemas and tables
//===--------------------------------------------------------------------===//
IcebergRestSchema::IcebergRestSchema(IcebergRestDatabase &database, std::vector<std::string> levels_p,
                                     const std::string &key_p)
    : VirtualSchemaEntry(database, key_p), levels(std::move(levels_p)), key(key_p),
      encoded(EncodeNamespace(database.options, levels)) {
}

IcebergRestSchema::IcebergRestSchema(IcebergRestSchema &parent, std::vector<std::string> levels_p,
                                     const std::string &key_p)
    : VirtualSchemaEntry(parent, levels_p.back()), levels(std::move(levels_p)), key(key_p),
      encoded(EncodeNamespace(parent.GetRestDatabase().options, levels)) {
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
		options.snapshot_timestamp_ms = TimestampMillis(value);
	} else {
		throw NotImplementedException("Unit '" + unit + "' for time travel is not supported");
	}
	return options;
}

VirtualTableEntry &IcebergRestSchema::GetTableEntry(Context &context, IcebergRestTransaction &transaction,
                                                    const std::string &name, const std::shared_ptr<LoadedTable> &loaded,
                                                    const IcebergOptions &options) {
	auto snapshot = loaded->table.GetSnapshot(options);
	// a time travel to the current snapshot still reads with the snapshot's schema, which an ALTER may have changed
	auto latest = options.snapshot_source == SnapshotSource::LATEST;
	// the defaults of a STRUCT column depend on the testing option
	auto null_struct_as_empty = StructNullDefaultAsEmpty(context);
	auto key = name + "\n" + loaded->version + "\n" +
	           std::to_string(snapshot.snapshot ? snapshot.snapshot->snapshot_id : -1) + "\n" +
	           std::to_string(snapshot.schema_id) + (latest ? "\nlatest" : "\npinned") +
	           (null_struct_as_empty ? "\nstruct-defaults" : "");
	auto &counter = context.GetOrCreateState<IcebergStatementCounter>(
	    "iceberg_statement_counter", [](Context &) { return std::make_unique<IcebergStatementCounter>(); });
	idx_t statement = counter.count;
	std::lock_guard<std::mutex> use_guard(transaction.entry_lock);
	std::lock_guard<std::mutex> guard(lock);
	// a statement of the connection after the one that last used an older state of the table no longer uses it
	std::vector<std::string> superseded;
	for (auto &use : transaction.entry_uses) {
		if (use.first.first == this && use.second.name == name && use.second.version != loaded->version &&
		    use.second.counter == &counter && use.second.statement < statement) {
			superseded.push_back(use.first.second);
		}
	}
	for (auto &old_key : superseded) {
		transaction.entry_uses.erase(std::make_pair(this, old_key));
		auto old_entry = entries.find(old_key);
		if (old_entry != entries.end() && old_entry->second.users > 0) {
			old_entry->second.users--;
		}
	}
	auto &cached = entries[key];
	cached.last_use = ++use_clock;
	auto use = transaction.entry_uses.find(std::make_pair(this, key));
	if (use == transaction.entry_uses.end()) {
		cached.users++;
		use = transaction.entry_uses.emplace(std::make_pair(this, key), IcebergRestTransaction::EntryUse()).first;
		use->second.name = name;
		use->second.version = loaded->version;
	}
	use->second.counter = &counter;
	use->second.statement = statement;
	if (!superseded.empty()) {
		DropUnusedEntries(name);
	}
	auto &entry = cached.entry;
	if (!entry) {
		auto &factory = context.GetFactory();
		auto &schema = loaded->table.metadata.GetSchema(snapshot.schema_id);
		VirtualTableInfo info(name);
		for (idx_t i = 0; i < schema.columns.size(); i++) {
			auto &column = schema.columns[i];
			info.AddColumn(column.name, DuckDBType(factory, column));
			if (column.required) {
				info.SetColumnNotNull(i);
			}
			if (column.type == "struct") {
				// a STRUCT value written keeps its own type, see IcebergRestTable::BindInsertCast
				info.SetColumnInsertCast(i);
				if (column.write_default || null_struct_as_empty) {
					info.SetColumnDefault(i, WriteDefaultSql(column, null_struct_as_empty));
				}
			} else if (column.write_default) {
				info.SetColumnDefault(i, "CAST(" + SQLString(*column.write_default) + " AS " +
				                             DuckDBTypeSQLWithoutCrs(column) + ")");
			}
			if (column.doc) {
				info.SetColumnComment(i, *column.doc);
			}
		}
		auto comment = loaded->table.metadata.properties.find("comment");
		if (comment != loaded->table.metadata.properties.end()) {
			info.SetComment(comment->second);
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
			if (HasRowLineage(loaded->table.metadata, schema)) {
				// an UPDATE carries the row ids of the rows it rewrites into the new files
				auto row_id = info.AddVirtualColumn(ROW_ID_COLUMN_NAME, factory.ParseType("BIGINT"));
				info.AddVirtualColumn(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME, factory.ParseType("BIGINT"));
				info.SetRowIdentity({filename, position, row_id});
			} else {
				info.SetRowIdentity({filename, position});
			}
			info.SetUpdateAllColumns();
		} else if (HasRowLineage(loaded->table.metadata, schema)) {
			info.AddVirtualColumn(ROW_ID_COLUMN_NAME, factory.ParseType("BIGINT"));
			info.AddVirtualColumn(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME, factory.ParseType("BIGINT"));
		}
		// Pin a scan at another version to the snapshot the entry was built for. The latest version of a state of
		// the table is that state's, with its current schema.
		IcebergOptions pinned = options;
		if (snapshot.snapshot && options.snapshot_source != SnapshotSource::LATEST) {
			pinned.snapshot_source = SnapshotSource::FROM_ID;
			pinned.snapshot_id = snapshot.snapshot->snapshot_id;
		}
		entry = std::make_unique<IcebergRestTable>(*this, info, name, loaded, pinned, schema.columns);
		context.Log(LogLevel::LOG_DEBUG,
		            "Iceberg catalog entries: " + std::to_string(entries.size()) + " cached in schema '" + key +
		                "' after creating the entry of table '" + name + "'",
		            "Iceberg");
	}
	return *entry;
}

void IcebergRestSchema::ReleaseTableEntry(const std::string &key) {
	std::lock_guard<std::mutex> guard(lock);
	auto entry = entries.find(key);
	if (entry == entries.end()) {
		return;
	}
	if (entry->second.users > 0) {
		entry->second.users--;
	}
	if (!entry->second.entry) {
		// creating the entry failed
		if (entry->second.users == 0) {
			entries.erase(entry);
		}
		return;
	}
	DropUnusedEntries(entry->second.entry->name);
}

void IcebergRestSchema::DropUnusedEntries(const std::string &name) {
	// the table's entry used last stays, so that the next statement reading the same state of the table reuses it
	std::string keep;
	idx_t keep_use = 0;
	for (auto &entry : entries) {
		if (entry.second.entry && entry.second.entry->name == name && entry.second.last_use >= keep_use) {
			keep = entry.first;
			keep_use = entry.second.last_use;
		}
	}
	for (auto entry = entries.begin(); entry != entries.end();) {
		if (entry->second.users == 0 && entry->first != keep && entry->second.entry &&
		    entry->second.entry->name == name) {
			entry = entries.erase(entry);
		} else {
			++entry;
		}
	}
}

VirtualCatalogEntry *IcebergRestSchema::FindTable(TableFindInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto &database = GetRestDatabase();
	auto name = database.FoldIdentifier(std::string(input.GetName()));
	auto loaded = database.LoadTable(context, transaction, *this, name);
	if (!loaded) {
		// as the original (IcebergSchemaEntry::LookupEntry), a name that is no table can be a view
		if (auto view = FindView(context, transaction, name)) {
			return view;
		}
		// as the original, a table that is not found has the catalog asked whether its schema exists
		auto schema_name = key;
		bool created;
		{
			std::lock_guard<std::mutex> guard(transaction.lock);
			created = transaction.created_schemas.count(schema_name) > 0;
		}
		if (!created && database.GetSchemaState(schema_name) == IcebergRestDatabase::SchemaState::ASSUMED) {
			database.VerifySchema(context, schema_name, levels);
		}
		if (!created && database.GetSchemaState(schema_name) == IcebergRestDatabase::SchemaState::MISSING) {
			std::lock_guard<std::mutex> guard(transaction.lock);
			transaction.missing_schemas.insert(schema_name);
		}
		return nullptr;
	}
	return &GetTableEntry(context, transaction, name, loaded, AtClauseOptions(input.GetAtClause()));
}

void IcebergRestSchema::ListTables(TableListInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	if (input.GetKind() == TableListInput::Kind::TABLE) {
		ListTableEntries(input, context, transaction);
	}
	// as the original (IcebergTableSet::ScanViews), the views the catalog lists and those the transaction created
	auto names = ListViewNames(context, transaction);
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		for (auto &created : transaction.created_views) {
			if (created.first.first == encoded) {
				names.insert(created.first.second);
			}
		}
	}
	for (auto &name : names) {
		if (auto view = FindView(context, transaction, name)) {
			input.Add(*view);
		}
	}
}

void IcebergRestSchema::ListTableEntries(TableListInput &input, Context &context, IcebergRestTransaction &transaction) {
	auto &database = GetRestDatabase();
	// the tables of the catalog, as the transaction sees them, and those it created or renamed
	std::set<std::string> names;
	bool created;
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		created = transaction.created_schemas.count(key) > 0;
		for (auto &table : transaction.tables) {
			if (table.first.first == encoded) {
				names.insert(table.first.second);
			}
		}
	}
	if (!created) {
		for (auto &name : database.ListTableNames(context, *this)) {
			names.insert(name);
		}
	}
	for (auto &name : names) {
		std::shared_ptr<LoadedTable> loaded;
		try {
			loaded = database.LoadTable(context, transaction, *this, name);
		} catch (HTTPException &error) {
			// e.g. a table of another format in a Glue catalog
			context.Log(LogLevel::LOG_WARNING,
			            "Could not resolve the columns of Iceberg table '" + key + "." + name + "' while listing: " +
			                (error.GetRawMessage().empty() ? std::string(error.what()) : error.GetRawMessage()));
			continue;
		}
		if (loaded) {
			input.Add(GetTableEntry(context, transaction, name, loaded, IcebergOptions()));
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
	result.partition_schema = result.schema;
	for (auto &spec : metadata.partition_specs) {
		for (auto &field : spec.second.fields) {
			if (result.partition_schema.FindColumn(field.source_id)) {
				continue;
			}
			for (auto schema = metadata.schemas.rbegin(); schema != metadata.schemas.rend(); ++schema) {
				auto column = schema->second.FindColumn(field.source_id);
				if (column) {
					result.partition_schema.columns.push_back(*column);
					break;
				}
			}
		}
	}
	result.spec = metadata.GetPartitionSpec(metadata.default_spec_id);
	result.last_column_id = metadata.last_column_id;
	result.properties = metadata.properties;
	for (auto &order : metadata.sort_orders) {
		if (order.order_id == metadata.default_sort_order_id && !order.source_ids.empty()) {
			result.order_by = SortOrderBy(order, result.schema);
			if (!result.order_by.empty()) {
				result.sort_order_id = order.order_id;
			}
		}
	}
	return result;
}

//! As the original's GetDataPath: on v4 a relative write.data.path is below the table location
std::string DataDirectory(const IcebergTableMetadata &metadata) {
	auto entry = metadata.properties.find("write.data.path");
	if (entry != metadata.properties.end()) {
		return metadata.format_version >= 4 ? ResolveTableRelativeLocation(metadata.location, entry->second)
		                                    : entry->second;
	}
	return JoinPath(metadata.location, "data");
}

//! The directory a write puts the metadata files of a table in, as the original's GetMetadataPath
std::string MetadataDirectory(const IcebergTableMetadata &metadata) {
	auto entry = metadata.properties.find("write.metadata.path");
	if (entry != metadata.properties.end()) {
		return metadata.format_version >= 4 ? ResolveTableRelativeLocation(metadata.location, entry->second)
		                                    : entry->second;
	}
	return JoinPath(metadata.location, "metadata");
}

//! As upstream's RequireWritableVersion: the operations a format version is written by
void RequireWritableVersion(const IcebergTableMetadata &metadata, int32_t max_version = MAX_ICEBERG_FORMAT_VERSION) {
	if (metadata.format_version > max_version) {
		throw NotImplementedException("This operation is not supported for Iceberg format-version " +
		                              std::to_string(metadata.format_version) + " tables");
	}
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

//! The sort order of the sort keys: ones without a direction or null order take the client's defaults
std::string ClientSortOrderJSON(Context &context, const std::vector<std::string> &keys, const IcebergSchema &schema,
                                int32_t order_id) {
	if (keys.empty()) {
		return SortOrderJSON(keys, schema, order_id);
	}
	auto rows =
	    QueryInTransaction(context, "SELECT current_setting('default_order'), current_setting('default_null_order')");
	if (rows.empty() || rows[0].size() < 2 || rows[0][0].IsNull() || rows[0][1].IsNull()) {
		return SortOrderJSON(keys, schema, order_id);
	}
	return SortOrderJSON(keys, schema, order_id, GetText(rows[0][0]), GetText(rows[0][1]));
}

int32_t DefaultFormatVersion(Context &context) {
	auto rows = QueryInTransaction(context, "SELECT current_setting('iceberg_default_format_version')");
	auto version = rows.empty() ? 2 : GetInt(rows[0][0], 2);
	if (version < 2 || version > MAX_ICEBERG_APPEND_VERSION) {
		throw InvalidInputException("iceberg_default_format_version must be 2, 3 or 4, got " + std::to_string(version));
	}
	return static_cast<int32_t>(version);
}

//! Sets the defaults of a column from a DEFAULT expression: the initial default as well for a new column, and only
//! the write default for `ALTER COLUMN ... SET DEFAULT`
void SetColumnDefaults(Context &context, IcebergColumn &column, const std::string &sql, int32_t format_version,
                       bool new_column, bool nested = false) {
	auto binary = column.type == "binary" || StartsWith(column.type, "fixed");
	auto value_sql = "CAST((" + sql + ") AS " + DuckDBTypeSQLWithoutCrs(column) + ")";
	// the text of the value: binary as hex, timestamps with a time zone in UTC
	auto text_sql = value_sql + "::VARCHAR";
	if (binary) {
		text_sql = "hex(" + value_sql + ")";
	} else if (column.type == "timestamptz") {
		text_sql = "make_timestamp(epoch_us(" + value_sql + "))::VARCHAR";
	} else if (column.type == "timestamptz_ns") {
		text_sql = "make_timestamp_ns(epoch_ns(" + value_sql + "))::VARCHAR";
	}
	auto &type = column.type;
	if (type == "variant" || type == "unknown" || StartsWith(type, "geometry") || StartsWith(type, "geography")) {
		// these types take no default but NULL, which needs no cast
		auto rows = QueryInTransaction(context, "SELECT (" + sql + ") IS NULL");
		if (!rows.empty() && !rows[0][0].Get<bool>()) {
			if (nested && type == "variant") {
				// as the original (iceberg_schema_json.cpp:96-98), for the field of a STRUCT default
				throw NotImplementedException("DEFAULT values for VARIANT are not supported yet");
			}
			if (nested && type != "unknown") {
				// as the original (iceberg_schema_json.cpp:188-189), for the field of a STRUCT default
				throw NotImplementedException("DEFAULT values for nested types (like " +
				                              DuckDBType(context.GetFactory(), column).ToText() + ") not implemented");
			}
			throw InvalidInputException("Non-null DEFAULT values are not accepted for columns of type " + type);
		}
		if (new_column) {
			column.initial_default_json.reset();
		}
		column.write_default_json.reset();
		return;
	}
	std::vector<std::vector<Value>> rows;
	try {
		rows = QueryInTransaction(context, "SELECT " + value_sql + " IS NULL, " + text_sql);
	} catch (ConversionException &ex) {
		throw InvalidInputException("Failed to cast value: " + ex.GetRawMessage());
	}
	std::optional<std::string> json;
	if (!rows.empty() && !rows[0][0].Get<bool>()) {
		if (format_version < 3) {
			throw InvalidInputException("non-null DEFAULT values are not supported for <V3 tables");
		}
		auto text = rows[0][1].ToText();
		if (type == "boolean" || type == "int" || type == "long" || type == "float" || type == "double") {
			json = text;
		} else if (type == "struct") {
			json = "{}";
		} else if (type == "list" || type == "map") {
			throw NotImplementedException("DEFAULT values for nested types (like " +
			                              DuckDBType(context.GetFactory(), column).ToText() + ") not implemented");
		} else {
			if (StartsWith(type, "timestamp")) {
				auto space = text.find(' ');
				if (space != std::string::npos) {
					text[space] = 'T';
				}
				if (StartsWith(type, "timestamptz")) {
					text += "+00:00";
				}
			}
			json = JsonQuote(text);
		}
	}
	if (new_column) {
		column.initial_default_json = json;
	}
	column.write_default_json = json;
	if (type == "struct" && (new_column || (!rows.empty() && !rows[0][0].Get<bool>()))) {
		// as the original, the fields of a STRUCT take the fields of a non-NULL default as their own; an ALTER
		// sets their write defaults only
		for (auto &child : column.children) {
			SetColumnDefaults(context, child, "struct_extract(" + value_sql + ", " + SQLString(child.name) + ")",
			                  format_version, new_column, true);
		}
	}
}

//! Throws for a table property Iceberg derives from the state of the table, which `function` cannot change
void VerifyNotReservedProperty(const std::string &key, const std::string &function);

//! What CREATE TABLE ... WITH (...) sets: the format version, the location and
//! the other table properties
struct CreateOptions {
	int32_t format_version = 2;
	std::string location;
	std::map<std::string, std::string> properties;
};

CreateOptions ParseCreateOptions(Context &context, const std::vector<std::pair<std::string, Value>> &options) {
	auto &factory = context.GetFactory();
	CreateOptions result;
	result.format_version = DefaultFormatVersion(context);
	for (auto &option : options) {
		auto name = Lower(option.first);
		if (option.second.IsNull()) {
			throw BinderException("NULL is not supported as a valid option for '" + option.first + "'");
		}
		if (name == "format-version") {
			auto version = option.second.Cast(factory, factory.ParseType("INTEGER")).Get<int32_t>();
			if (version < 1) {
				throw InvalidInputException("The lowest supported iceberg version is 1!");
			}
			if (version > MAX_ICEBERG_APPEND_VERSION) {
				throw InvalidInputException("The highest supported iceberg version is " +
				                            std::to_string(MAX_ICEBERG_APPEND_VERSION) + "!");
			}
			result.format_version = version;
			continue;
		}
		if (name == "location") {
			result.location = option.second.ToText();
			continue;
		}
		VerifyNotReservedProperty(option.first, "CREATE TABLE ... WITH");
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
		input.AddWriteColumn(column.name, WriteColumnSQL(column, cast));
	}
	auto identity_only = IdentityPartitionsOnly(spec, schema);
	for (auto &field : spec.fields) {
		if (identity_only) {
			if (field.transform != "void") {
				auto name = PartitionColumnName(field, schema, true);
				input.SetWriteOption("PARTITION_BY", Value::Create(factory, varchar_t(name)));
			}
			continue;
		}
		auto name = PartitionColumnName(field, schema, false);
		input.AddWriteColumn(name, PartitionDirectoryExpression(field, schema));
		input.SetWriteOption("PARTITION_BY", Value::Create(factory, varchar_t(name)));
	}
	input.SetWriteOption("WRITE_PARTITION_COLUMNS", Value::Create(factory, identity_only));
}

//! The write.target-file-size-bytes of the spec
constexpr int64_t DEFAULT_TARGET_FILE_SIZE_BYTES = 512LL * 1024 * 1024;
//! The write.parquet.row-group-size-bytes of the spec
constexpr int64_t DEFAULT_ROW_GROUP_SIZE_BYTES = 128LL * 1024 * 1024;

//! A byte count, or a number with a unit such as `1MB` or `1 MiB`, as the original reads the size properties
std::optional<int64_t> PropertyBytes(const std::string &text) {
	idx_t pos = 0;
	auto is_space = [&](idx_t i) {
		return i < text.size() && std::isspace(static_cast<unsigned char>(text[i]));
	};
	while (is_space(pos)) {
		pos++;
	}
	auto start = pos;
	while (pos < text.size() && (std::isdigit(static_cast<unsigned char>(text[pos])) || text[pos] == '.' ||
	                             text[pos] == 'e' || text[pos] == 'E' || text[pos] == '-')) {
		pos++;
	}
	double number;
	try {
		size_t used = 0;
		number = std::stod(text.substr(start, pos - start), &used);
		if (used != pos - start || number < 0) {
			return std::nullopt;
		}
	} catch (std::exception &) {
		return std::nullopt;
	}
	while (is_space(pos)) {
		pos++;
	}
	auto unit_start = pos;
	while (pos < text.size() && !is_space(pos)) {
		pos++;
	}
	auto unit = Lower(text.substr(unit_start, pos - unit_start));
	static const std::pair<const char *, double> UNITS[] = {{"", 1},
	                                                        {"byte", 1},
	                                                        {"bytes", 1},
	                                                        {"b", 1},
	                                                        {"kilobyte", 1e3},
	                                                        {"kilobytes", 1e3},
	                                                        {"kb", 1e3},
	                                                        {"k", 1e3},
	                                                        {"megabyte", 1e6},
	                                                        {"megabytes", 1e6},
	                                                        {"mb", 1e6},
	                                                        {"m", 1e6},
	                                                        {"gigabyte", 1e9},
	                                                        {"gigabytes", 1e9},
	                                                        {"gb", 1e9},
	                                                        {"g", 1e9},
	                                                        {"terabyte", 1e12},
	                                                        {"terabytes", 1e12},
	                                                        {"tb", 1e12},
	                                                        {"t", 1e12},
	                                                        {"kib", 1024.0},
	                                                        {"mib", 1048576.0},
	                                                        {"gib", 1073741824.0},
	                                                        {"tib", 1099511627776.0}};
	for (auto &candidate : UNITS) {
		if (unit == candidate.first) {
			auto bytes = number * candidate.second;
			if (bytes >= static_cast<double>(std::numeric_limits<int64_t>::max())) {
				return std::nullopt;
			}
			return static_cast<int64_t>(bytes);
		}
	}
	return std::nullopt;
}

//! The ROW_GROUP_SIZE_BYTES of a write, sized as the original sizes its row groups: write.parquet.row-group-size-bytes
//! or 128MB, at most the target file size. A property that is no size is passed on for the writer to refuse.
Value RowGroupSizeOption(Factory &factory, const std::map<std::string, std::string> &properties) {
	auto result = DEFAULT_ROW_GROUP_SIZE_BYTES;
	auto row_group = properties.find("write.parquet.row-group-size-bytes");
	if (row_group != properties.end()) {
		auto bytes = PropertyBytes(row_group->second);
		if (!bytes) {
			return Value::Create(factory, varchar_t(row_group->second));
		}
		result = *bytes;
	}
	auto target = properties.find("write.target-file-size-bytes");
	auto target_bytes = target == properties.end() ? std::optional<int64_t>(DEFAULT_TARGET_FILE_SIZE_BYTES)
	                                               : PropertyBytes(target->second);
	if (target_bytes && *target_bytes < result) {
		result = *target_bytes;
	}
	return Value::Create(factory, result);
}

//! Only parquet data and delete files are written; the delete format defaults to the data format, and v3 deletes are
//! deletion vectors, always Puffin files
void VerifyFileFormat(const std::map<std::string, std::string> &properties, int32_t format_version, bool deletes) {
	if (deletes && format_version >= 3) {
		return;
	}
	auto property = deletes && properties.count("write.delete.format.default") ? "write.delete.format.default"
	                                                                           : "write.format.default";
	auto entry = properties.find(property);
	if (entry != properties.end() && Lower(entry->second) != "parquet") {
		throw NotImplementedException("Cannot write " + std::string(deletes ? "delete" : "data") + " file with '" +
		                              property + "'='" + entry->second + "': only parquet is supported");
	}
}

//! Declares the write stage of an insert: parquet files with the field ids of
//! the schema in a directory
void PlanWrite(ModifyPlanInput &input, const IcebergSchema &schema, const IcebergPartitionSpec &spec,
               const std::map<std::string, std::string> &properties, const std::string &directory, bool cast) {
	VerifyFileFormat(properties, 0, false);
	auto &factory = input.GetContext().GetFactory();
	auto partitioned = !spec.fields.empty();
	input.WriteFiles("parquet", directory);
	// as the original: one writer for all threads, and no empty file when nothing is inserted
	input.SetWriteOption("PER_THREAD_OUTPUT", Value::Create(factory, false));
	if (!partitioned) {
		input.SetWriteOption("WRITE_EMPTY_FILE", Value::Create(factory, false));
	}
	input.SetWriteOption("FILENAME_PATTERN", Value::Create(factory, varchar_t("{uuidv7}")));
	input.SetWriteOption("OVERWRITE_OR_IGNORE", Value::Create(factory, true));
	input.SetWriteOption("FIELD_IDS", ParquetFieldIdsValue(factory, schema));
	// geometries are written as Parquet's own GEOMETRY type alone, which holds any coordinate system
	input.SetWriteOption("GEOPARQUET_VERSION", Value::Create(factory, varchar_t("NONE")));
	// files roll over at the target size, partitioned or not, by default at the 512MB of the spec
	auto target_size = properties.find("write.target-file-size-bytes");
	if (target_size != properties.end()) {
		auto &size = target_size->second;
		VerifyTargetFileSize(size);
		auto digits = !size.empty() && size.find_first_not_of("0123456789") == std::string::npos;
		input.SetWriteOption("FILE_SIZE_BYTES", digits ? Value::Create(factory, static_cast<int64_t>(std::stoll(size)))
		                                               : Value::Create(factory, varchar_t(size)));
	} else {
		input.SetWriteOption("FILE_SIZE_BYTES", Value::Create(factory, DEFAULT_TARGET_FILE_SIZE_BYTES));
	}
	// files rotate at row group boundaries, so a row group is never larger than the target size
	input.SetWriteOption("ROW_GROUP_SIZE_BYTES", RowGroupSizeOption(factory, properties));
	auto partitioned_paths = properties.find("write.object-storage.partitioned-paths");
	bool hive_paths = true;
	if (partitioned && partitioned_paths != properties.end()) {
		// without partitioned paths the files of every partition are written flat into the data directory
		auto pattern =
		    Value::Create(factory, varchar_t(partitioned_paths->second)).Cast(factory, factory.ParseType("BOOLEAN"));
		hive_paths = !pattern.IsNull() && pattern.Get<bool>();
		input.SetWriteOption("HIVE_FILE_PATTERN", pattern);
	}
	auto partition_path = partitioned && hive_paths ? PartitionPathExpression(spec, schema) : std::nullopt;
	if (partition_path) {
		input.SetWriteOption("PARTITION_PATH", Value::Create(factory, varchar_t(*partition_path)));
	}
	for (auto &option : ParquetPropertyOptions(schema, properties)) {
		if (option.first == "row_group_size_bytes") {
			continue;
		}
		input.SetWriteOption(option.first, Value::Create(factory, varchar_t(option.second)));
	}
	// as the original, the property is cast to BOOLEAN, which refuses values that are not one
	auto shred_properties = properties;
	auto shred = shred_properties.find("write.parquet.shred-variants");
	if (shred != shred_properties.end()) {
		auto shred_value = Value::Create(factory, varchar_t(shred->second)).Cast(factory, factory.ParseType("BOOLEAN"));
		shred->second = !shred_value.IsNull() && shred_value.Get<bool>() ? "true" : "false";
	}
	std::vector<std::pair<std::string, Value>> unshredded;
	if (!UnshreddedVariants(schema, shred_properties).empty()) {
		for (auto &column : schema.columns) {
			if (column.type == "variant") {
				unshredded.emplace_back(column.name, Value::Create(factory, varchar_t("VARIANT")));
			}
		}
		input.SetWriteOption("SHREDDING", Value::CreateStruct(factory, unshredded));
	}
	auto needs_columns = std::any_of(schema.columns.begin(), schema.columns.end(), [](const IcebergColumn &column) {
		return HasFixed(column) || HasDefaultCrsGeography(column);
	});
	if (partitioned) {
		PlanPartitionedWrite(input, schema, spec, cast);
	} else if (cast || needs_columns) {
		for (auto &column : schema.columns) {
			input.AddWriteColumn(column.name, WriteColumnSQL(column, cast));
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
	auto identity_only = IdentityPartitionsOnly(spec, schema);
	for (auto &field : spec.fields) {
		if (field.transform == "void") {
			result.emplace_back(std::nullopt);
			continue;
		}
		auto stats = statistics.find(PartitionSourceStatsKey(field, schema));
		bool all_null = false;
		if (stats != statistics.end()) {
			auto null_count = stats->second.find("null_count");
			all_null = null_count != stats->second.end() && null_count->second == std::to_string(row_count);
		}
		auto value = partition_keys.find(PartitionColumnName(field, schema, identity_only));
		if (field.transform == "void" || all_null || value == partition_keys.end()) {
			result.emplace_back(std::nullopt);
		} else if (PartitionResultIcebergType(field, schema) == "float") {
			// the key is the shortest FLOAT text, which a later promotion would read as another DOUBLE
			char *end = nullptr;
			auto parsed = std::strtof(value->second.c_str(), &end);
			auto exact = !value->second.empty() && end == value->second.c_str() + value->second.size();
			result.emplace_back(exact ? FloatPartitionText(parsed) : value->second);
		} else {
			result.emplace_back(PartitionValueOfDirectory(field, value->second));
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
//! A collection a statement reads under a name, with the names of its columns
struct NamedRows {
	std::string name;
	const ColumnDataCollection *rows;
	const std::vector<std::string> *names;
};

std::vector<CopiedFile> CopyRows(Connection &connection, const std::string &sql,
                                 const std::vector<NamedRows> &collections, const std::string &directory) {
	auto statements = connection.ParseSQL(sql);
	auto statement = statements.Next();
	for (auto &collection : collections) {
		statement.AddCollection(collection.name, *collection.rows, *collection.names);
	}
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
		copied.file.statistics = copied.statistics;
		if (stats.size() > 5) {
			for (auto &key : MapEntries(stats[5])) {
				copied.partition_keys[key.first] = key.second.ToText();
			}
		}
		result.push_back(std::move(copied));
	}
	return result;
}

std::vector<CopiedFile> CopyRows(Connection &connection, const std::string &sql, const ColumnDataCollection *rows,
                                 const std::vector<std::string> &names, const std::string &directory) {
	std::vector<NamedRows> collections;
	if (rows) {
		collections.push_back({"__iceberg_rows", rows, &names});
	}
	return CopyRows(connection, sql, collections, directory);
}

//! Writes the rows of `from` (or of the collection `__iceberg_rows`) to new data files of a table, with its default
//! partition spec, sort order and write properties, `target_file_size` bytes each when set
std::vector<IcebergDataFileWritten>
WriteDataFiles(Connection &connection, const IcebergTableMetadata &metadata, const std::string &directory,
               const std::string &from, const ColumnDataCollection *rows, const std::vector<std::string> &names,
               std::optional<int64_t> target_file_size = std::nullopt, bool row_ids = false,
               const std::vector<NamedRows> &collections = {}, bool sequence_numbers = false) {
	auto write = TableWrite(metadata);
	VerifyFileFormat(write.properties, write.format_version, false);
	auto select = CastToSchema(write.schema);
	auto copy_options = ParquetWriteOptions(write.schema, write.properties) + ", RETURN_STATS";
	// the row lineage of rows that keep it, which the reader then takes from the file
	auto add_lineage_column = [&](const char *source, const char *column, int32_t field_id) {
		select += ", CAST(" + std::string(source) + " AS BIGINT) AS " + column;
		auto field_ids = copy_options.find("FIELD_IDS {");
		if (field_ids == std::string::npos) {
			throw InternalException("The data files of an Iceberg table are written without field ids");
		}
		copy_options.insert(field_ids + 11, SQLString(column) + ": " + std::to_string(field_id) + ", ");
	};
	if (sequence_numbers) {
		add_lineage_column(SEQUENCE_NUMBER_KEEP_COLUMN, LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME,
		                   LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID);
	}
	if (row_ids) {
		add_lineage_column(ROW_ID_IDENTITY_COLUMN, ROW_ID_COLUMN_NAME, ROW_ID_FIELD_ID);
	}
	if (row_ids || sequence_numbers) {
		// the field ids of the table's columns follow: without any, the separator added last is dropped
		if (write.schema.columns.empty()) {
			auto end = copy_options.find(", }");
			if (end != std::string::npos) {
				copy_options.erase(end, 2);
			}
		}
	}
	std::string target;
	if (write.spec.fields.empty() && !target_file_size) {
		target = JoinPath(directory, GenerateUUID() + ".parquet");
	} else {
		target = directory;
		copy_options += ", FILENAME_PATTERN '{uuidv7}', OVERWRITE_OR_IGNORE true";
		if (target_file_size) {
			copy_options += ", FILE_SIZE_BYTES " + std::to_string(*target_file_size);
			// files rotate at row group boundaries: as the original, a row group is at most the target
			auto row_group_bytes = DEFAULT_ROW_GROUP_SIZE_BYTES;
			auto row_group = write.properties.find("write.parquet.row-group-size-bytes");
			if (row_group != write.properties.end() && PropertyBytes(row_group->second)) {
				row_group_bytes = *PropertyBytes(row_group->second);
			}
			copy_options +=
			    ", ROW_GROUP_SIZE_BYTES " + std::to_string(std::min<int64_t>(row_group_bytes, *target_file_size));
		}
	}
	if (!write.spec.fields.empty()) {
		auto identity_only = IdentityPartitionsOnly(write.spec, write.schema);
		std::string partition_by;
		for (auto &field : write.spec.fields) {
			if (identity_only && field.transform == "void") {
				continue;
			}
			if (!identity_only) {
				select += ", " + PartitionDirectoryExpression(field, write.schema) + " AS " +
				          SQLIdentifier(PartitionColumnName(field, write.schema, false));
			}
			auto name = SQLIdentifier(PartitionColumnName(field, write.schema, identity_only));
			partition_by += (partition_by.empty() ? "" : ", ") + name;
		}
		if (!partition_by.empty()) {
			copy_options +=
			    ", PARTITION_BY (" + partition_by + "), WRITE_PARTITION_COLUMNS " + (identity_only ? "true" : "false");
			auto partition_path = PartitionPathExpression(write.spec, write.schema);
			if (partition_path) {
				copy_options += ", PARTITION_PATH " + *partition_path;
			}
		}
	}
	auto order_by = write.order_by.empty() ? std::string() : " ORDER BY " + write.order_by;
	auto sql =
	    "COPY (SELECT " + select + " FROM " + from + order_by + ") TO " + SQLString(target) + " (" + copy_options + ")";
	std::vector<IcebergDataFileWritten> result;
	std::vector<NamedRows> named = collections;
	if (rows) {
		named.push_back({"__iceberg_rows", rows, &names});
	}
	for (auto &copied : CopyRows(connection, sql, named, directory)) {
		copied.file.partition = PartitionValues(write.spec, write.schema, copied.statistics, copied.partition_keys,
		                                        static_cast<idx_t>(copied.file.record_count));
		result.push_back(std::move(copied.file));
	}
	return result;
}

//===--------------------------------------------------------------------===//
// iceberg_store_written_files: the data files each write stages, in temp.main.iceberg_written_files and the
// IcebergDataFileWritten log (execution/operator/iceberg_written_files.cpp)
//===--------------------------------------------------------------------===//
constexpr const char *STORE_WRITTEN_FILES_SETTING = "iceberg_store_written_files";

bool StoreWrittenFiles(Context &context) {
	auto option = context.GetConfig().TryGetOption(STORE_WRITTEN_FILES_SETTING);
	return option && !option->value.IsNull() && option->value.Get<bool>();
}

//! The name a written file reports its table by: catalog, namespace and table, unquoted
std::string WrittenFilesTableName(IcebergRestTable &table) {
	auto &schema = table.GetRestSchema();
	return schema.GetRestDatabase().database_name + "." + schema.key + "." + table.name;
}

//! Creates temp.main.iceberg_written_files, or checks the schema of the one there: rows are added by position
void PrepareWrittenFilesTable(Connection &connection) {
	FetchAll(connection.Execute(
	    "CREATE TEMP TABLE IF NOT EXISTS iceberg_written_files (query_id UBIGINT, \"table\" VARCHAR, file_path "
	    "VARCHAR, record_count BIGINT, file_size_in_bytes BIGINT, operation VARCHAR, written_at TIMESTAMPTZ)"));
	// the user can create or alter the table: the rows are added by position
	static constexpr const char *EXPECTED[][2] = {{"query_id", "UBIGINT"},
	                                              {"table", "VARCHAR"},
	                                              {"file_path", "VARCHAR"},
	                                              {"record_count", "BIGINT"},
	                                              {"file_size_in_bytes", "BIGINT"},
	                                              {"operation", "VARCHAR"},
	                                              {"written_at", "TIMESTAMP WITH TIME ZONE"}};
	auto columns = FetchAll(connection.Execute(
	    "SELECT column_name, data_type, is_generated FROM information_schema.columns WHERE table_catalog = 'temp' "
	    "AND table_schema = 'main' AND table_name = 'iceberg_written_files' ORDER BY ordinal_position"));
	bool compatible = columns.size() == 7;
	for (idx_t i = 0; compatible && i < columns.size(); i++) {
		compatible = columns[i][0].ToText() == EXPECTED[i][0] && columns[i][1].ToText() == EXPECTED[i][1] &&
		             columns[i][2].ToText() == "NEVER";
	}
	if (!compatible) {
		throw InvalidInputException(std::string("temp.main.iceberg_written_files has an incompatible schema. Drop "
		                                        "or rename it before enabling ") +
		                            STORE_WRITTEN_FILES_SETTING + ".");
	}
}

void RecordWrittenFiles(Context &context, IcebergRestTransaction &transaction, const std::string &table_name,
                        const std::string &operation, const std::vector<IcebergDataFileWritten> &files,
                        std::vector<std::string> *recorded_paths = nullptr) {
	if (files.empty()) {
		return;
	}
	// a transaction may stage several statements: its start time would give all of them the same time
	auto written_at =
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
	        .count();
	if (StoreWrittenFiles(context)) {
		std::lock_guard<std::mutex> guard(transaction.record_lock);
		auto connection = context.ConnectInTransaction();
		PrepareWrittenFilesTable(connection);
		auto query_id = context.GetQueryId();
		auto query_id_sql = query_id ? std::to_string(*query_id) : std::string("NULL");
		auto written_at_sql =
		    "('1970-01-01 00:00:00+00'::TIMESTAMPTZ + to_microseconds(" + std::to_string(written_at) + "))";
		std::string values;
		for (auto &file : files) {
			values += (values.empty() ? "(" : ", (") + query_id_sql + ", " + SQLString(table_name) + ", " +
			          SQLString(file.path) + ", " + std::to_string(file.record_count) + ", " +
			          std::to_string(file.file_size) + ", " + SQLString(operation) + ", " + written_at_sql + ")";
			if (recorded_paths) {
				recorded_paths->push_back(file.path);
			}
		}
		FetchAll(connection.Execute("INSERT INTO temp.main.iceberg_written_files VALUES " + values));
	}
	auto &factory = context.GetFactory();
	for (auto &file : files) {
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("table", Value::Create(factory, varchar_t(table_name)));
		fields.emplace_back("file_path", Value::Create(factory, varchar_t(file.path)));
		fields.emplace_back("record_count", Value::Create(factory, file.record_count));
		fields.emplace_back("file_size_in_bytes", Value::Create(factory, file.file_size));
		fields.emplace_back("operation", Value::Create(factory, varchar_t(operation)));
		fields.emplace_back("written_at", Value::Create(factory, timestamp_tz_t {written_at}));
		context.Log(LogLevel::LOG_INFO, Value::CreateStruct(factory, fields).ToText(), "IcebergDataFileWritten");
	}
}

//! Takes back the rows a statement recorded for files a second staging of it replaces. Its log entries stay
void RetractWrittenFiles(Context &context, IcebergRestTransaction &transaction, const std::string &table_name,
                         const std::vector<std::string> &paths) {
	if (paths.empty() || !StoreWrittenFiles(context)) {
		return;
	}
	std::lock_guard<std::mutex> guard(transaction.record_lock);
	auto connection = context.ConnectInTransaction();
	PrepareWrittenFilesTable(connection);
	auto query_id = context.GetQueryId();
	std::string list;
	for (auto &path : paths) {
		list += (list.empty() ? "" : ", ") + SQLString(path);
	}
	FetchAll(connection.Execute("DELETE FROM temp.main.iceberg_written_files WHERE query_id IS NOT DISTINCT FROM " +
	                            (query_id ? std::to_string(*query_id) + "::UBIGINT" : std::string("NULL")) +
	                            " AND \"table\" = " + SQLString(table_name) + " AND file_path IN (" + list + ")"));
}

std::vector<IcebergDataFileWritten> FilesWithRows(const std::vector<IcebergDataFileWritten> &files) {
	std::vector<IcebergDataFileWritten> result;
	for (auto &file : files) {
		if (file.record_count > 0) {
			result.push_back(file);
		}
	}
	return result;
}

class IcebergRestInsert : public VirtualTableModification {
public:
	IcebergRestInsert(IcebergRestTable &table, bool publish_empty, std::string operation)
	    : table(table), publish_empty(publish_empty), operation(std::move(operation)) {
	}

	void Sink(SinkInput &input) override {
		auto &metadata = table.loaded->table.metadata;
		auto &schema = metadata.GetSchema(metadata.current_schema_id);
		auto &spec = metadata.GetPartitionSpec(metadata.default_spec_id);
		auto written_files = input.GetWrittenFiles();
		// a rollback removes the files also when the statement fails before it stages them
		std::vector<std::string> paths;
		for (auto &file : written_files) {
			paths.push_back(table.options.ResolvePath(table.loaded->table.table_location,
			                                          WrittenFilePath(DataDirectory(metadata), file.path)));
		}
		input.GetTransaction().Cast<IcebergRestTransaction>().AddWrittenFiles(
		    TableKey(table.GetRestSchema().encoded, table.name), paths);
		for (auto &file : written_files) {
			for (auto &column : schema.columns) {
				if (!column.required || !column.children.empty()) {
					continue;
				}
				auto stats = file.column_statistics.find(SQLIdentifier(column.name));
				if (stats == file.column_statistics.end()) {
					continue;
				}
				auto null_count = stats->second.find("null_count");
				if (null_count != stats->second.end() && null_count->second != "0") {
					throw Exception(DUCKDB_V2_ERROR_DATABASE_CONSTRAINT,
					                "NOT NULL constraint failed: " + table.name + "." + column.name);
				}
			}
			IcebergDataFileWritten written;
			written.path = WrittenFilePath(DataDirectory(metadata), file.path);
			written.record_count = static_cast<int64_t>(file.row_count);
			written.file_size = static_cast<int64_t>(file.file_size);
			written.column_statistics = ColumnStatisticsSQL(file.column_statistics);
			written.statistics = file.column_statistics;
			written.partition =
			    PartitionValues(spec, schema, file.column_statistics, file.partition_keys, file.row_count);
			input.GetContext().Log(LogLevel::LOG_INFO,
			                       "Iceberg INSERT, wrote data_file '" + written.path +
			                           "', record_count=" + std::to_string(written.record_count) +
			                           ", file_size=" + std::to_string(written.file_size) + " bytes",
			                       "Iceberg");
			files.push_back(std::move(written));
		}
	}

	void Finalize(FinalizeInput &input) override {
		auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
		RecordWrittenFiles(input.GetContext(), transaction, WrittenFilesTableName(table), operation,
		                   FilesWithRows(files));
		table.EndStatementChange(input.GetContext(), transaction, std::nullopt, std::move(files));
		if (!publish_empty) {
			return;
		}
		bool staged;
		{
			std::lock_guard<std::mutex> guard(transaction.lock);
			auto pending = transaction.pending.find(TableKey(table.GetRestSchema().encoded, table.name));
			staged = pending != transaction.pending.end() && pending->second.main_snapshot_id.has_value();
		}
		if (!staged) {
			table.StageChanges(input.GetContext(), transaction, IcebergFileChanges());
		}
	}

protected:
	IcebergRestTable &table;
	//! A CREATE TABLE ... AS that replaces a table adds a snapshot also without rows, as the original does
	bool publish_empty;
	//! INSERT, CTAS or MERGE_INSERT, for iceberg_store_written_files
	std::string operation;
	std::vector<IcebergDataFileWritten> files;
};

//! A DELETE or UPDATE: collects the rows, then writes positional delete files
//! for them, and data files with the new rows of an update
class IcebergRestRowChange : public VirtualTableModification {
public:
	IcebergRestRowChange(IcebergRestTable &table, VirtualTableEntry::ModifyBeginInput &input, bool copy_on_write,
	                     std::string statement)
	    : table(table), update(input.GetKind() == VirtualTableEntry::Modification::UPDATE_ROWS),
	      copy_on_write(copy_on_write), statement(std::move(statement)) {
		// as the original's PlanDelete, which plans every delete and update this way, and logs when the optimizer
		// removed the scan of the table
		if (!input.SourceScansTarget()) {
			input.GetContext().Log(LogLevel::LOG_DEBUG,
			                       "Could not find IcebergDelete source. Iceberg Multi File list is empty", "Iceberg");
		}
		auto &factory = input.GetContext().GetFactory();
		auto column_count = input.GetColumnCount();
		auto identity_count = input.GetIdentityCount();
		if (identity_count < 2 || identity_count > 3 || (update && column_count != table.GetColumnCount())) {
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
		if (identity_count == 3) {
			names.emplace_back(ROW_ID_IDENTITY_COLUMN);
			types.push_back(factory.ParseType("BIGINT"));
		}
		rows.emplace(factory, types);
	}

	void Sink(SinkInput &input) override {
		std::lock_guard<std::mutex> guard(lock);
		rows->Append(input.GetChunk());
	}

	void Finalize(FinalizeInput &input) override {
		auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
		if (!update) {
			// a join can match a row more than once: the statement reports the rows it deletes
			input.SetRowCount(DistinctRowCount(input.GetContext().GetFactory()));
		}
		IcebergRowChangePart part;
		part.update = update;
		part.copy_on_write = copy_on_write;
		part.statement = statement;
		part.names = std::move(names);
		part.rows = std::move(rows);
		table.EndStatementChange(input.GetContext(), transaction, std::move(part), {});
	}

private:
	//! The number of distinct rows of the table the collected rows are, by data file and position
	idx_t DistinctRowCount(Factory &factory) {
		auto file_column =
		    static_cast<idx_t>(std::find(names.begin(), names.end(), std::string(FILENAME_COLUMN)) - names.begin());
		std::set<std::pair<std::string, int64_t>> seen;
		auto shared = rows->CreateSharedScanState();
		auto worker = rows->CreateWorkerScanState();
		DataChunk chunk(factory, types);
		while (rows->Scan(shared, worker, chunk)) {
			auto files = chunk.GetVector(file_column);
			auto positions = chunk.GetVector(file_column + 1);
			for (idx_t row = 0; row < chunk.GetRowCount(); row++) {
				seen.emplace(files.GetValue(row).ToText(), GetInt(positions.GetValue(row), 0));
			}
		}
		return seen.size();
	}

	IcebergRestTable &table;
	bool update;
	bool copy_on_write;
	std::string statement;
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	std::mutex lock;
	std::optional<ColumnDataCollection> rows;
};

IcebergRestSchema &IcebergRestTable::GetRestSchema() {
	return GetSchema().Cast<IcebergRestSchema>();
}

void IcebergRestTable::BindScan(ScanBindInput &input) {
	VerifyEncryption(*loaded, name, false);
	iceberg_v2::BindScan(input, loaded->table, options);
}

//! The PARTITION clause of an INSERT OVERWRITE, resolved against the table it replaces rows of
struct IcebergOverwriteClause {
	//! The static values, by the position of their column in the schema, as values of the column
	std::vector<std::pair<idx_t, Value>> static_values;
};

//! Whether INSERT OVERWRITE replaces the partitions that receive rows (dynamic), or the rows that match its static
//! values (static)
bool DynamicOverwrite(Context &context) {
	auto option = context.GetConfig().TryGetOption("iceberg_partition_overwrite_mode");
	return option && !option->value.IsNull() && Lower(option->value.ToText()) == "dynamic";
}

//! The scale a plain number needs to be represented exactly, ignoring trailing fractional zeros; none when the text
//! is no plain number
std::optional<idx_t> RequiredScale(const std::string &text) {
	idx_t position = 0;
	if (position < text.size() && (text[position] == '+' || text[position] == '-')) {
		position++;
	}
	auto integer_start = position;
	while (position < text.size() && text[position] >= '0' && text[position] <= '9') {
		position++;
	}
	bool has_digits = position > integer_start;
	idx_t scale = 0;
	if (position < text.size() && text[position] == '.') {
		auto fraction_start = ++position;
		while (position < text.size() && text[position] >= '0' && text[position] <= '9') {
			if (text[position] != '0') {
				scale = position + 1 - fraction_start;
			}
			position++;
		}
		has_digits |= position > fraction_start;
	}
	if (!has_digits || position != text.size()) {
		return std::nullopt;
	}
	return scale;
}

bool IsIntegralType(LogicalTypeId id) {
	switch (id) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
		return true;
	default:
		return false;
	}
}

//! A static PARTITION value as a value of its column, as the original: a value that rounding or truncating would
//! change selects another partition, so it is refused
Value CastPartitionValue(Factory &factory, const Value &value, const IcebergColumn &column) {
	auto type = DuckDBType(factory, column);
	auto type_name = DuckDBTypeSQL(column).value_or(std::string(type.GetName()));
	if (type.GetTypeId() == LogicalTypeId::DECIMAL) {
		// as the original names the type: DECIMAL(10,2)
		type_name =
		    "DECIMAL(" + std::to_string(type.GetDecimalWidth()) + "," + std::to_string(type.GetDecimalScale()) + ")";
	}
	auto refuse = [&](const std::string &reason) {
		return BinderException("PARTITION value " + value.ToSQLString() + " cannot be used for column \"" +
		                       column.name + "\" of type " + type_name + ": " + reason);
	};
	auto from_string = value.GetLogicalType().GetTypeId() == LogicalTypeId::VARCHAR;
	std::optional<Value> result;
	try {
		result.emplace(value.Cast(factory, type));
	} catch (Exception &ex) {
		throw refuse(ex.GetRawMessage().empty() ? ex.what() : ex.GetRawMessage());
	}
	if (value.IsNull()) {
		return std::move(*result);
	}
	auto id = type.GetTypeId();
	bool exact;
	if (from_string) {
		auto text = Trim(value.ToText());
		if (!IsIntegralType(id) && id != LogicalTypeId::DECIMAL) {
			// the cast is how the string is read; a date takes no time of day
			if (id == LogicalTypeId::DATE && result->ToText() != text) {
				throw refuse("invalid date field format: \"" + text + "\", expected format is (YYYY-MM-DD)");
			}
			return std::move(*result);
		}
		auto scale = RequiredScale(text);
		if (!scale) {
			throw refuse("a number for this column is written as digits with an optional fraction");
		}
		exact = *scale <= (id == LogicalTypeId::DECIMAL ? type.GetDecimalScale() : 0);
	} else {
		try {
			exact = result->Cast(factory, value.GetLogicalType()).ToSQLString() == value.ToSQLString();
		} catch (Exception &) {
			exact = false;
		}
	}
	if (!exact) {
		throw refuse("the value does not fit the type exactly");
	}
	return std::move(*result);
}

//! The column of an entry of the PARTITION clause, by its position in the schema: identity partition columns only
idx_t ResolveOverwriteColumn(const IcebergTableWrite &write, const std::string &table_name,
                             const std::string &column_name) {
	for (idx_t index = 0; index < write.schema.columns.size(); index++) {
		auto &column = write.schema.columns[index];
		if (Lower(column.name) != Lower(column_name)) {
			continue;
		}
		for (auto &field : write.spec.fields) {
			if (field.transform == "identity" && field.source_id == column.id) {
				return index;
			}
		}
		break;
	}
	// a partition value a transform computes, such as day(ts), cannot be given for the source column
	throw BinderException("PARTITION clause names \"" + column_name +
	                      "\", which is not an identity partition column of table \"" + table_name + "\"");
}

template <class INPUT>
IcebergOverwriteClause ResolveOverwriteClause(INPUT &input, const IcebergTableWrite &write,
                                              const std::string &table_name) {
	auto &factory = input.GetContext().GetFactory();
	IcebergOverwriteClause result;
	for (auto &entry : input.GetOverwriteEntries()) {
		auto index = ResolveOverwriteColumn(write, table_name, entry.name);
		if (entry.value) {
			auto &column = write.schema.columns[index];
			result.static_values.emplace_back(index, CastPartitionValue(factory, *entry.value, column));
		}
	}
	return result;
}

//! Whether the rows of a file may match the static PARTITION values
enum class OverwriteMatch : uint8_t { CANNOT, MIGHT, MUST };

//! The text of a partition field of a file, by the field's position in its spec
const std::optional<std::string> *FilePartitionText(const IcebergDataFile &file, const IcebergPartitionSpec &spec,
                                                    idx_t field_index) {
	if (file.partition.size() == spec.fields.size()) {
		return &file.partition[field_index].second;
	}
	for (auto &value : file.partition) {
		if (value.first == spec.fields[field_index].name) {
			return &value.second;
		}
	}
	return nullptr;
}

//! Collects the files an INSERT OVERWRITE replaces, as the original's ReplacedFileCollector
struct IcebergOverwriteCollector {
	IcebergOverwriteCollector(Context &context, const IcebergResolvedTable &table, const IcebergOptions &options,
	                          const IcebergOverwriteClause &clause, bool dynamic,
	                          const std::vector<IcebergDataFileWritten> &written)
	    : context(context), table(table), metadata(table.metadata), options(options), clause(clause),
	      write(TableWrite(table.metadata)) {
		if (!dynamic) {
			replace_all = clause.static_values.empty();
			return;
		}
		// a void transform is always NULL and cannot tell partitions apart
		for (idx_t i = 0; i < write.spec.fields.size(); i++) {
			if (write.spec.fields[i].transform != "void") {
				key_fields.push_back(i);
			}
		}
		if (key_fields.empty()) {
			// the table is one partition, which the written rows replace
			replace_all = !written.empty();
			return;
		}
		by_partition = true;
		for (auto &file : written) {
			std::vector<std::optional<std::string>> key;
			for (auto i : key_fields) {
				key.push_back(i < file.partition.size() ? file.partition[i] : std::nullopt);
			}
			replaced_partitions.insert(std::move(key));
		}
	}

	Context &context;
	const IcebergResolvedTable &table;
	const IcebergTableMetadata &metadata;
	const IcebergOptions &options;
	const IcebergOverwriteClause &clause;
	IcebergTableWrite write;
	bool replace_all = false;
	//! Dynamic mode: the partitions of the current spec that received rows, by its non-void fields
	bool by_partition = false;
	std::vector<idx_t> key_fields;
	std::set<std::vector<std::optional<std::string>>> replaced_partitions;

	//! Dynamic mode: a file of the current spec in a partition that received rows
	bool InReplacedPartition(const IcebergManifest &manifest, const IcebergDataFile &file) const {
		if (manifest.partition_spec_id != write.spec.spec_id) {
			return false;
		}
		std::vector<std::optional<std::string>> key;
		for (auto i : key_fields) {
			auto text = FilePartitionText(file, write.spec, i);
			key.push_back(text ? *text : std::nullopt);
		}
		return replaced_partitions.count(key) > 0;
	}

	//! Static mode: the identity partition values of a file against the static values. The positions in
	//! `clause.static_values` the file's spec does not partition by are added to `undecided`
	OverwriteMatch MatchPartitionValues(const IcebergManifest &manifest, const IcebergDataFile &file,
	                                    std::vector<idx_t> *undecided) const {
		auto &spec = metadata.GetPartitionSpec(manifest.partition_spec_id);
		bool all_decided = true;
		for (idx_t s = 0; s < clause.static_values.size(); s++) {
			auto &static_value = clause.static_values[s];
			auto &column = write.schema.columns[static_value.first];
			const std::optional<std::string> *text = nullptr;
			for (idx_t i = 0; i < spec.fields.size(); i++) {
				if (spec.fields[i].transform == "identity" && spec.fields[i].source_id == column.id) {
					text = FilePartitionText(file, spec, i);
				}
			}
			if (!text) {
				all_decided = false;
				if (undecided) {
					undecided->push_back(s);
				}
			} else if (*text != PartitionValueText(static_value.second)) {
				return OverwriteMatch::CANNOT;
			}
		}
		return all_decided ? OverwriteMatch::MUST : OverwriteMatch::MIGHT;
	}

	//! Static mode: a data file its partition values do not decide, by the column metrics of the undecided columns
	OverwriteMatch MatchColumnMetrics(Connection &connection, const IcebergDataFile &file,
	                                  const std::vector<idx_t> &undecided) const {
		auto &factory = context.GetFactory();
		auto result = OverwriteMatch::MUST;
		for (auto s : undecided) {
			auto &static_value = clause.static_values[s];
			auto &column = write.schema.columns[static_value.first];
			auto nulls = file.null_value_counts.find(column.id);
			std::optional<int64_t> null_count;
			if (nulls != file.null_value_counts.end()) {
				null_count = nulls->second;
			}
			if (static_value.second.IsNull()) {
				if (null_count && *null_count == 0) {
					return OverwriteMatch::CANNOT;
				}
				if (!null_count || *null_count != file.record_count) {
					result = OverwriteMatch::MIGHT;
				}
				continue;
			}
			if (null_count && *null_count == file.record_count) {
				return OverwriteMatch::CANNOT;
			}
			auto lower = file.lower_bounds.find(column.id);
			auto upper = file.upper_bounds.find(column.id);
			std::optional<std::string> low, high;
			if (lower != file.lower_bounds.end()) {
				low = DecodeIcebergPruningBound(factory, column, lower->second, false);
			}
			if (upper != file.upper_bounds.end()) {
				high = DecodeIcebergPruningBound(factory, column, upper->second, true);
			}
			if (!low && !high) {
				result = OverwriteMatch::MIGHT;
				continue;
			}
			auto type = DuckDBTypeSQLWithoutCrs(column);
			auto value = "CAST(" + static_value.second.ToSQLString() + " AS " + type + ")";
			auto bound = [&](const std::optional<std::string> &text) {
				return text ? "CAST(" + SQLString(*text) + " AS " + type + ")" : std::string("NULL::" + type);
			};
			auto rows = FetchAll(connection.Execute("SELECT coalesce(" + bound(low) + " > " + value + ", false) OR " +
			                                        "coalesce(" + bound(high) + " < " + value + ", false), coalesce(" +
			                                        bound(low) + " = " + value + " AND " + bound(high) + " = " + value +
			                                        ", false)"));
			if (rows.at(0)[0].Get<bool>()) {
				return OverwriteMatch::CANNOT;
			}
			auto single_value = rows.at(0)[1].Get<bool>() && null_count && *null_count == 0;
			if (single_value && (column.type == "float" || column.type == "double")) {
				auto nans = file.nan_value_counts.find(column.id);
				single_value = nans != file.nan_value_counts.end() && nans->second == 0;
			}
			if (!single_value) {
				result = OverwriteMatch::MIGHT;
			}
		}
		return result;
	}

	bool ReplacesDataFile(Connection &connection, const IcebergManifest &manifest, const IcebergDataFile &file) const {
		if (replace_all) {
			return true;
		}
		if (by_partition) {
			return InReplacedPartition(manifest, file);
		}
		std::vector<idx_t> undecided;
		auto match = MatchPartitionValues(manifest, file, &undecided);
		if (match == OverwriteMatch::MIGHT) {
			match = MatchColumnMetrics(connection, file, undecided);
		}
		switch (match) {
		case OverwriteMatch::MUST:
			return true;
		case OverwriteMatch::CANNOT:
			return false;
		default:
			throw InvalidInputException(
			    "Cannot replace the rows that match the PARTITION values: some, but not all, rows of data file \"" +
			    file.file_path +
			    "\" may match. The file was written under a partition spec that does not separate these rows.");
		}
	}

	//! A deletion vector goes with its data file, another delete file when its partition is replaced. With static
	//! values only its partition values count: its column bounds describe the deletes, not the rows they delete
	bool ReplacesDeleteFile(const IcebergManifest &manifest, const IcebergDataFile &file,
	                        const std::set<std::string> &replaced_data_files) const {
		if (Lower(file.file_format) == "puffin" && file.referenced_data_file &&
		    replaced_data_files.count(*file.referenced_data_file)) {
			return true;
		}
		if (replace_all) {
			return true;
		}
		if (by_partition) {
			return InReplacedPartition(manifest, file);
		}
		return MatchPartitionValues(manifest, file, nullptr) == OverwriteMatch::MUST;
	}

	//! Whether a manifest of the snapshot can hold a replaced file, by its file counts and partition summaries
	bool MayHoldReplacedFiles(Connection &connection, const IcebergManifest &manifest) const {
		if (manifest.added_files_count && manifest.existing_files_count && *manifest.added_files_count == 0 &&
		    *manifest.existing_files_count == 0) {
			// only files that an earlier snapshot removed
			return false;
		}
		if (replace_all) {
			return true;
		}
		if (by_partition) {
			return manifest.partition_spec_id == write.spec.spec_id;
		}
		auto &factory = context.GetFactory();
		auto &spec = metadata.GetPartitionSpec(manifest.partition_spec_id);
		for (auto &static_value : clause.static_values) {
			auto &column = write.schema.columns[static_value.first];
			for (idx_t i = 0; i < spec.fields.size() && i < manifest.partitions.size(); i++) {
				if (spec.fields[i].transform != "identity" || spec.fields[i].source_id != column.id) {
					continue;
				}
				auto &summary = manifest.partitions[i];
				if (static_value.second.IsNull()) {
					if (!summary.contains_null) {
						return false;
					}
					continue;
				}
				std::optional<std::string> low, high;
				if (summary.lower_bound) {
					low = DecodeIcebergPruningBound(factory, column, *summary.lower_bound, false);
				}
				if (summary.upper_bound) {
					high = DecodeIcebergPruningBound(factory, column, *summary.upper_bound, true);
				}
				if (!low && !high) {
					continue;
				}
				auto type = DuckDBTypeSQLWithoutCrs(column);
				auto value = "CAST(" + static_value.second.ToSQLString() + " AS " + type + ")";
				auto bound = [&](const std::optional<std::string> &text) {
					return text ? "CAST(" + SQLString(*text) + " AS " + type + ")" : std::string("NULL::" + type);
				};
				auto rows =
				    FetchAll(connection.Execute("SELECT coalesce(" + bound(low) + " > " + value +
				                                ", false) OR coalesce(" + bound(high) + " < " + value + ", false)"));
				if (rows.at(0)[0].Get<bool>()) {
					return false;
				}
			}
		}
		return true;
	}

	//! The files of the current snapshot the overwrite removes, data files first: which delete files go depends on
	//! them
	void Collect(IcebergFileChanges &changes, IcebergManifestListCache &lists) {
		const IcebergSnapshot *current =
		    metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
		if (!current || (!replace_all && !by_partition && clause.static_values.empty())) {
			return;
		}
		if (by_partition && replaced_partitions.empty()) {
			return;
		}
		auto connection = context.ConnectInTransaction();
		// only the manifests that can hold a replaced file are read
		changes.manifests = std::make_shared<std::vector<IcebergManifestWithEntries>>();
		for (auto &manifest : ReadSnapshotManifestList(context, table, *current, options, &lists)) {
			if (MayHoldReplacedFiles(connection, manifest)) {
				changes.manifests->push_back(ReadManifestWithEntries(context, table, std::move(manifest), options));
			}
		}
		std::set<std::string> replaced_data_files;
		for (auto content : {ManifestContent::DATA, ManifestContent::DELETES}) {
			for (auto &manifest : *changes.manifests) {
				if (manifest.manifest.content != content) {
					continue;
				}
				for (auto &entry : manifest.entries) {
					if (entry.status == EntryStatus::DELETED) {
						continue;
					}
					auto &file = entry.data_file;
					if (content == ManifestContent::DATA) {
						if (file.content != FileContent::DATA ||
						    !ReplacesDataFile(connection, manifest.manifest, file)) {
							continue;
						}
						replaced_data_files.insert(file.file_path);
					} else if (!ReplacesDeleteFile(manifest.manifest, file, replaced_data_files)) {
						continue;
					}
					changes.removed_files[manifest.manifest.manifest_path].insert(RemovedFileKey(file));
				}
			}
		}
	}
};

//! The static values of a PARTITION clause, to match a planned overwrite with its execution
std::string OverwriteClauseKey(const IcebergOverwriteClause &clause) {
	std::string key;
	for (auto &static_value : clause.static_values) {
		key += std::to_string(static_value.first) + "=" + static_value.second.ToSQLString() + ";";
	}
	return key;
}

//! An INSERT OVERWRITE: one snapshot adds the written files and removes the ones they replace
class IcebergRestOverwrite : public IcebergRestInsert {
public:
	IcebergRestOverwrite(IcebergRestTable &table, IcebergOverwriteClause clause_p, bool dynamic_p)
	    : IcebergRestInsert(table, false, "INSERT_OVERWRITE"), clause(std::move(clause_p)), dynamic(dynamic_p) {
	}

	//! With static values the files that go are known before the query runs, as the original plans them
	void PlanStatic(Context &context, IcebergRestTransaction &transaction) {
		if (dynamic || clause.static_values.empty()) {
			return;
		}
		TableKey key(table.GetRestSchema().encoded, table.name);
		std::lock_guard<std::mutex> update_guard(transaction.update_lock);
		auto state = transaction.GetState(key, table.loaded);
		planned_snapshot_id = state->table.metadata.current_snapshot_id;
		{
			// the files found when the statement was planned serve while the table is at the same snapshot
			std::lock_guard<std::mutex> guard(transaction.lock);
			auto found = transaction.planned_overwrites.find(key);
			if (found != transaction.planned_overwrites.end()) {
				auto entry = std::move(found->second);
				transaction.planned_overwrites.erase(found);
				if (entry.snapshot_id == planned_snapshot_id && entry.clause == OverwriteClauseKey(clause)) {
					planned = std::move(*entry.changes);
					return;
				}
			}
		}
		planned.emplace();
		IcebergOverwriteCollector(context, state->table, table.options, clause, false, {})
		    .Collect(*planned, transaction.manifest_lists);
	}

	void Finalize(FinalizeInput &input) override {
		auto &context = input.GetContext();
		auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
		auto written = FilesWithRows(files);
		RecordWrittenFiles(context, transaction, WrittenFilesTableName(table), operation, written);
		if (dynamic && written.empty()) {
			// no partition received rows
			return;
		}
		std::lock_guard<std::mutex> update_guard(transaction.update_lock);
		auto state = transaction.GetState(TableKey(table.GetRestSchema().encoded, table.name), table.loaded);
		IcebergFileChanges changes;
		if (planned && planned_snapshot_id == state->table.metadata.current_snapshot_id) {
			changes = std::move(*planned);
		} else {
			IcebergOverwriteCollector(context, state->table, table.options, clause, dynamic, written)
			    .Collect(changes, transaction.manifest_lists);
		}
		if (written.empty() && changes.removed_files.empty()) {
			// no snapshot, but the transaction is not applied again to a newer table either
			transaction.StageUpdates(table.GetRestSchema(), table.name, table.loaded, {}, {});
			return;
		}
		changes.data_files = std::move(written);
		// without written rows the snapshot only removes files, which is a delete
		changes.operation = changes.data_files.empty() ? "delete" : "overwrite";
		// a concurrent commit fails the transaction: the overwrite decided what to replace on the state it read
		changes.partial_rewrite = true;
		changes.replace_partitions = dynamic;
		StageFileChanges(context, transaction, table.GetRestSchema(), table.name, table.loaded, table.options, changes);
	}

private:
	IcebergOverwriteClause clause;
	bool dynamic;
	std::optional<IcebergFileChanges> planned;
	std::optional<int64_t> planned_snapshot_id;
};

void IcebergRestTable::PlanModification(ModifyPlanInput &input) {
	VerifyEncryption(*loaded, name, true);
	auto &metadata = loaded->table.metadata;
	CheckWritable(metadata, name);
	auto write = TableWrite(metadata);
	if (input.IsOverwrite()) {
		RequireWritableVersion(metadata);
		// checked as the original checks it, so that EXPLAIN reports it too
		auto clause = ResolveOverwriteClause(input, write, name);
		if (!clause.static_values.empty() && !DynamicOverwrite(input.GetContext())) {
			// as the original, the files static values replace are found when the statement is planned
			auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
			TableKey key(GetRestSchema().encoded, name);
			std::lock_guard<std::mutex> update_guard(transaction.update_lock);
			auto state = transaction.GetState(key, loaded);
			auto changes = std::make_shared<IcebergFileChanges>();
			IcebergOverwriteCollector(input.GetContext(), state->table, options, clause, false, {})
			    .Collect(*changes, transaction.manifest_lists);
			std::lock_guard<std::mutex> guard(transaction.lock);
			transaction.planned_overwrites[key] = {state->table.metadata.current_snapshot_id,
			                                       OverwriteClauseKey(clause), std::move(changes)};
		}
	}
	PlanWrite(input, write.schema, write.spec, write.properties, DataDirectory(metadata), false);
	if (!write.order_by.empty()) {
		input.SetOrderBy(write.order_by);
	}
}

void IcebergRestTable::PlanRowChanges(RowChangesPlanInput &input) {
	// as the original's PlanDelete, PlanUpdate and PlanMergeInto, so that EXPLAIN refuses the statement too;
	// BeginModification refuses it again for a plan made before the table changed
	auto merge = input.GetStatementType() == StatementType::MERGE_INTO;
	if (!merge && input.IsReturning()) {
		// refused for its RETURNING when it begins
		return;
	}
	auto &metadata = loaded->table.metadata;
	auto delete_rows = input.GetKind() == Modification::DELETE_ROWS;
	// the actions of a MERGE INTO follow write.merge.mode instead of the modes of the statements they are
	auto mode_property = merge ? "write.merge.mode" : delete_rows ? "write.delete.mode" : "write.update.mode";
	auto mode = metadata.properties.find(mode_property);
	if (metadata.format_version < 4 || mode == metadata.properties.end() || Lower(mode->second) != "copy-on-write") {
		return;
	}
	throw NotImplementedException("Copy-on-write " +
	                              std::string(merge         ? "MERGE INTO"
	                                          : delete_rows ? "DELETE"
	                                                        : "UPDATE") +
	                              " is not supported for Iceberg format-version " +
	                              std::to_string(metadata.format_version));
}

std::unique_ptr<VirtualTableModification> IcebergRestTable::BeginModification(ModifyBeginInput &input) {
	// also a CREATE TABLE ... AS, whose table config the create response brought
	VerifyEncryption(*loaded, name, true);
	if (input.IsReturning()) {
		// as the original, whose operators return no rows
		if (input.GetStatementType() == StatementType::MERGE_INTO) {
			throw BinderException("RETURNING clause not yet supported for MERGE INTO an Iceberg table");
		}
		switch (input.GetKind()) {
		case Modification::DELETE_ROWS:
			throw BinderException("RETURNING clause not yet supported for deletion from Iceberg table");
		case Modification::UPDATE_ROWS:
			if (loaded->table.metadata.format_version == 4) {
				throw NotImplementedException("UPDATE RETURNING is not supported for Iceberg format-version 4");
			}
			throw BinderException("RETURNING clause not yet supported for updates of a Iceberg table");
		default:
			throw BinderException("RETURNING clause not yet supported for insertion into Iceberg table");
		}
	}
	{
		// as the original, a statement that changes the rows is refused before it reads any
		auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto pending = transaction.pending.find(TableKey(GetRestSchema().encoded, name));
		if (pending != transaction.pending.end() && pending->second.rolls_back) {
			throw InvalidInputException("Cannot change table \"" + name +
			                            "\" after rolling it back in the same transaction");
		}
		if (pending != transaction.pending.end() && pending->second.rewrites) {
			throw InvalidInputException("Cannot change table \"" + name +
			                            "\" after rewriting its data files in the same transaction");
		}
	}
	if (input.GetStatementType() == StatementType::MERGE_INTO) {
		// a MERGE chose its actions against the snapshot it read, so even an insert-only one is not re-applied to a
		// newer snapshot
		auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.merged_tables.insert(TableKey(GetRestSchema().encoded, name));
	}
	if (input.GetKind() != Modification::INSERT_ROWS) {
		auto &metadata = loaded->table.metadata;
		CheckWritable(metadata, name);
		// The actions of a MERGE INTO follow write.merge.mode instead of the modes of the statements they are.
		auto merge = input.GetStatementType() == StatementType::MERGE_INTO;
		RequireWritableVersion(metadata, merge                                          ? MAX_ICEBERG_MERGE_VERSION
		                                 : input.GetKind() == Modification::DELETE_ROWS ? MAX_ICEBERG_DELETE_VERSION
		                                                                                : MAX_ICEBERG_UPDATE_VERSION);
		auto mode_property = merge                                          ? "write.merge.mode"
		                     : input.GetKind() == Modification::DELETE_ROWS ? "write.delete.mode"
		                                                                    : "write.update.mode";
		std::string statement = merge ? "MERGE" : input.GetKind() == Modification::DELETE_ROWS ? "DELETE" : "UPDATE";
		auto mode = metadata.properties.find(mode_property);
		auto mode_value = mode == metadata.properties.end() ? std::string() : Lower(mode->second);
		// copy-on-write rewrites the files the changed rows are in, merge-on-read writes delete files
		auto copy_on_write = mode_value == "copy-on-write";
		if (!copy_on_write) {
			// DELETE, UPDATE and MERGE write their delete files first
			VerifyFileFormat(metadata.properties, metadata.format_version, true);
		}
		if (copy_on_write && metadata.format_version >= 4) {
			throw NotImplementedException("Copy-on-write " + std::string(merge ? "MERGE INTO" : statement) +
			                              " is not supported for Iceberg format-version " +
			                              std::to_string(metadata.format_version));
		}
		if (!copy_on_write && !mode_value.empty() && mode->second != "merge-on-read") {
			throw NotImplementedException(std::string("Table property '") + mode_property + "' is set to '" +
			                              mode->second + "' for table " + name +
			                              ", and only merge-on-read is supported for deletes, updates and "
			                              "merges. Set "
			                              "it with ALTER TABLE " +
			                              name + " SET ('" + mode_property + "' = 'merge-on-read')");
		}
		auto result = std::make_unique<IcebergRestRowChange>(*this, input, copy_on_write, statement);
		BeginStatementChange(input.GetContext(), input.GetTransaction().Cast<IcebergRestTransaction>());
		return std::move(result);
	}
	if (!input.WritesFiles()) {
		throw InternalException("An insert into the Iceberg table '" + name + "' was planned without a write stage");
	}
	auto &metadata = loaded->table.metadata;
	CheckWritable(metadata, name);
	RequireWritableVersion(metadata, MAX_ICEBERG_APPEND_VERSION);
	// a CREATE TABLE ... AS learns the location and the field ids once the
	// catalog created the table
	auto &factory = input.GetContext().GetFactory();
	input.SetWritePath(DataDirectory(metadata));
	// the write creates the data directory, but its parents may not exist yet
	CreateMissingParents(input.GetContext().GetFileSystem(), DataDirectory(metadata));
	input.SetWriteOption("field_ids", ParquetFieldIdsValue(factory, metadata.GetSchema(metadata.current_schema_id)));
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	if (input.IsOverwrite()) {
		auto clause = ResolveOverwriteClause(input, TableWrite(metadata), name);
		auto result =
		    std::make_unique<IcebergRestOverwrite>(*this, std::move(clause), DynamicOverwrite(input.GetContext()));
		result->PlanStatic(input.GetContext(), transaction);
		return std::move(result);
	}
	BeginStatementChange(input.GetContext(), transaction);
	bool publish_empty = false;
	if (input.GetStatementType() == StatementType::CREATE) {
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto pending = transaction.pending.find(TableKey(GetRestSchema().encoded, name));
		publish_empty = pending != transaction.pending.end() && pending->second.replaces;
	}
	auto operation = input.GetStatementType() == StatementType::MERGE_INTO ? "MERGE_INSERT"
	                 : input.GetStatementType() == StatementType::CREATE   ? "CTAS"
	                                                                       : "INSERT";
	return std::make_unique<IcebergRestInsert>(*this, publish_empty, operation);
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

void IcebergRestTable::StageUpdates(IcebergRestTransaction &transaction, const std::vector<std::string> &requirements,
                                    const std::vector<std::string> &updates) {
	transaction.StageUpdates(GetRestSchema(), name, loaded, requirements, updates);
}

//! `first` + `count` row ids, as upstream's IcebergRowIdAllocator checks them
int64_t AddRowIds(int64_t first, int64_t count) {
	if (first < 0 || count < 0 || first > std::numeric_limits<int64_t>::max() - count) {
		throw InvalidConfigurationException("Iceberg row ID allocation exceeds the nonnegative BIGINT range");
	}
	return first + count;
}

//! Adds the staged snapshot to the table in `metadata`: writes its manifest list on the current snapshot of the table,
//! and returns the requirement on that snapshot and the updates that add the new one. Reads `previous_rows`, the rows
//! of the manifest list of the current snapshot, instead when given, and sets `written_rows` to the rows it writes.
std::pair<std::string, std::vector<std::string>>
SnapshotUpdates(Context &context, Connection &connection, const std::string &name, const IcebergResolvedTable &table,
                StagedSnapshot &staged, const IcebergNamedRows *previous_rows = nullptr,
                std::shared_ptr<const IcebergNamedRows> *written_rows = nullptr) {
	auto &metadata = table.metadata;
	auto write = TableWrite(metadata);
	auto v4 = write.format_version >= 4;
	const IcebergSnapshot *current =
	    metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	if (current && current->manifest_list.empty() && !(v4 && current->root_manifest)) {
		throw NotImplementedException("Changing the Iceberg table '" + name +
		                              "', whose snapshot has no manifest list, is not supported");
	}
	if (current && current->root_manifest && current->root_key_id) {
		throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
	}
	auto sequence_number = metadata.last_sequence_number + 1;
	auto first_row_id = metadata.next_row_id.value_or(0);
	if (v4 && first_row_id < 0) {
		throw InvalidConfigurationException("Iceberg next-row-id cannot be negative");
	}
	auto next_row_id = first_row_id;
	// V4: the manifests of a pre-V4 parent, which the first root refers to, get their row ids first, as upstream's
	// IcebergRowIdAllocator assigns them, then the new files
	std::vector<IcebergManifest> legacy_manifests;
	if (v4) {
		if (!staged.manifests.empty()) {
			throw NotImplementedException("Unsupported snapshot operation for Iceberg V4");
		}
		if (current && !current->root_manifest) {
			legacy_manifests =
			    ReadSnapshotManifestList(context, table, *current, IcebergOptions(), nullptr, &connection);
			for (auto &manifest : legacy_manifests) {
				if (manifest.content != ManifestContent::DATA) {
					continue;
				}
				if (!manifest.added_rows_count || !manifest.existing_rows_count) {
					throw InvalidConfigurationException("Manifest row counts are required to assign row IDs");
				}
				auto count = AddRowIds(*manifest.added_rows_count, *manifest.existing_rows_count);
				auto first = manifest.first_row_id.value_or(next_row_id);
				next_row_id = std::max(next_row_id, AddRowIds(first, count));
				manifest.first_row_id = first;
			}
		}
		for (auto &file : staged.v4_files) {
			file.first_row_id = next_row_id;
			next_row_id = AddRowIds(next_row_id, file.record_count);
		}
	}
	// after an upgrade to v3, the data manifests carried over get their row ids first, then the new ones
	std::optional<std::map<std::string, int64_t>> previous_row_ids;
	if (write.format_version >= 3 && !v4 && current) {
		// every data manifest gets its range, also those this snapshot rewrote, whose files keep their row ids
		previous_row_ids = PreviousManifestRowIds(connection, current->manifest_list, {}, next_row_id, previous_rows);
		if (previous_row_ids) {
			for (auto &entry : *previous_row_ids) {
				staged.row_id_manifests.insert(entry.first);
			}
		}
	}
	for (auto &manifest : staged.manifests) {
		manifest.sequence_number = sequence_number;
		if (manifest.rewritten) {
			continue;
		}
		manifest.min_sequence_number = sequence_number;
		if (manifest.content == 0 && write.format_version >= 3) {
			manifest.first_row_id = next_row_id;
			next_row_id = AddRowIds(next_row_id, AddRowIds(manifest.added_rows, manifest.existing_rows));
		}
	}

	IcebergNewSnapshot snapshot;
	snapshot.snapshot_id = staged.snapshot_id;
	if (current) {
		snapshot.parent_snapshot_id = current->snapshot_id;
	}
	snapshot.sequence_number = sequence_number;
	snapshot.timestamp_ms =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
	        .count();
	if (v4 && current && snapshot.timestamp_ms <= current->timestamp_ms) {
		// as upstream, a V4 snapshot is newer than its parent
		if (current->timestamp_ms == std::numeric_limits<int64_t>::max()) {
			throw InvalidConfigurationException("Iceberg parent snapshot timestamp cannot be advanced");
		}
		snapshot.timestamp_ms = current->timestamp_ms + 1;
	}
	if (!staged.operation.empty()) {
		snapshot.operation = staged.operation;
	} else if (staged.removed_data_files > 0 && staged.data_files > 0 && staged.delete_files == 0) {
		snapshot.operation = "replace";
	} else if (staged.delete_files == 0 && staged.removed_data_files == 0) {
		snapshot.operation = "append";
	} else {
		snapshot.operation = staged.data_files == 0 ? "delete" : "overwrite";
	}
	snapshot.schema_id = metadata.current_schema_id;
	snapshot.first_row_id = first_row_id;
	snapshot.added_rows = next_row_id - first_row_id;
	if (!v4) {
		snapshot.manifest_list = JoinPath(MetadataDirectory(metadata), "snap-" + std::to_string(staged.snapshot_id) +
		                                                                   "-1-" + GenerateUUID() + ".avro");
	}
	auto total = [&](const char *key, int64_t added) {
		return std::to_string(SummaryValue(current, key) + added);
	};
	if (staged.data_files > 0) {
		snapshot.summary = {{"added-data-files", std::to_string(staged.data_files)},
		                    {"added-records", std::to_string(staged.added_rows)},
		                    {"added-files-size", std::to_string(staged.added_size)}};
	}
	if (staged.delete_files > 0) {
		snapshot.summary.emplace_back("added-delete-files", std::to_string(staged.delete_files));
		auto position_files = staged.delete_files - staged.added_dvs;
		snapshot.summary.emplace_back("added-position-delete-files", std::to_string(position_files));
		snapshot.summary.emplace_back("added-dvs", std::to_string(staged.added_dvs));
		snapshot.summary.emplace_back("added-position-deletes", std::to_string(staged.deleted_positions));
		if (staged.data_files == 0) {
			snapshot.summary.emplace_back("added-files-size", std::to_string(staged.delete_size));
		}
	}
	// as the original, a snapshot that writes a data manifest counts its deleted data files, also when none
	auto writes_data_manifest = v4 && !staged.v4_files.empty();
	for (auto &manifest : staged.manifests) {
		writes_data_manifest = writes_data_manifest || manifest.content == 0;
	}
	if (staged.removed_data_files > 0 || writes_data_manifest) {
		snapshot.summary.emplace_back("deleted-data-files", std::to_string(staged.removed_data_files));
		snapshot.summary.emplace_back("deleted-records", std::to_string(staged.removed_rows));
	}
	// as the original, a snapshot that adds delete files counts the ones it removes, also when none
	if (staged.removed_delete_files > 0 || staged.delete_files > 0) {
		snapshot.summary.emplace_back("removed-delete-files", std::to_string(staged.removed_delete_files));
		auto position_files = staged.removed_delete_files - staged.removed_dvs;
		snapshot.summary.emplace_back("removed-position-delete-files", std::to_string(position_files));
		snapshot.summary.emplace_back("removed-dvs", std::to_string(staged.removed_dvs));
		snapshot.summary.emplace_back("removed-position-deletes", std::to_string(staged.removed_positions));
	}
	if (staged.removed_data_files > 0 || staged.removed_delete_files > 0) {
		snapshot.summary.emplace_back("removed-files-size",
		                              std::to_string(staged.removed_data_size + staged.removed_delete_size));
	}
	if (staged.replace_partitions) {
		snapshot.summary.emplace_back("replace-partitions", "true");
	}
	snapshot.summary.emplace_back("changed-partition-count", std::to_string(staged.changed_partitions));
	auto total_delta = [&](const char *key, int64_t added, int64_t removed) {
		return std::to_string(std::max<int64_t>(SummaryValue(current, key) + added - removed, 0));
	};
	snapshot.summary.emplace_back("total-data-files",
	                              total_delta("total-data-files", staged.data_files, staged.removed_data_files));
	snapshot.summary.emplace_back("total-records",
	                              total_delta("total-records", staged.added_rows, staged.removed_rows));
	snapshot.summary.emplace_back("total-files-size",
	                              total_delta("total-files-size", staged.added_size + staged.delete_size,
	                                          staged.removed_data_size + staged.removed_delete_size));
	snapshot.summary.emplace_back("total-delete-files",
	                              total_delta("total-delete-files", staged.delete_files, staged.removed_delete_files));
	snapshot.summary.emplace_back(
	    "total-position-deletes",
	    total_delta("total-position-deletes", staged.deleted_positions, staged.removed_positions));
	snapshot.summary.emplace_back("total-equality-deletes", total("total-equality-deletes", 0));
	if (v4) {
		IcebergV4RootInput root;
		root.metadata = &metadata;
		root.write = &write;
		root.metadata_directory = MetadataDirectory(metadata);
		root.snapshot_id = staged.snapshot_id;
		root.sequence_number = sequence_number;
		root.schema_id = metadata.current_schema_id;
		root.first_row_id = first_row_id;
		if (current) {
			if (current->root_manifest) {
				root.parent_root = ResolveTableRelativeLocation(table.RelativeBase(), *current->root_manifest);
			}
			root.parent_timestamp_ms = current->timestamp_ms;
		}
		root.legacy_manifests = std::move(legacy_manifests);
		root.files = staged.v4_files;
		root.table = &table;
		root.relative_base = table.RelativeBase();
		root.delta = staged.v4_delta;
		// on a newer parent, every manifest is checked for the files
		if (!current || !current->root_manifest || current->snapshot_id != staged.v4_base_snapshot_id) {
			root.delta.updated_leaves.reset();
		}
		auto setting = context.GetConfig().TryGetOption(ROOT_MANIFEST_MAX_INLINED_DATA_FILES);
		if (setting && !setting->value.IsNull()) {
			root.max_inlined_data_files = setting->value.Get<uint64_t>();
		}
		staged.v4_written.clear();
		auto written = WriteV4RootManifest(context, connection, root, staged.v4_written);
		snapshot.root_manifest = RelativizeLocation(metadata.location, written.path);
		snapshot.root_size_in_bytes = written.size;
		staged.manifest_list = written.path;
	} else {
		auto rows = WriteManifestList(connection, write, staged.manifests, snapshot.manifest_list,
		                              current ? current->manifest_list : "", staged.replaced_manifests,
		                              previous_row_ids, previous_rows, written_rows != nullptr);
		if (written_rows) {
			*written_rows = std::move(rows);
		}
		staged.manifest_list = snapshot.manifest_list;
	}

	auto current_id = current ? std::to_string(current->snapshot_id) : std::string("null");
	return {"{\"type\": \"assert-ref-snapshot-id\", \"ref\": \"main\", "
	        "\"snapshot-id\": " +
	            current_id + "}",
	        {"{\"action\": \"add-snapshot\", \"snapshot\": " + SnapshotJSON(snapshot, write.format_version) + "}",
	         "{\"action\": \"set-snapshot-ref\", \"ref-name\": \"main\", "
	         "\"type\": \"branch\", \"snapshot-id\": " +
	             std::to_string(staged.snapshot_id) + "}"}};
}

void IcebergRestTable::StageChanges(Context &context, IcebergRestTransaction &transaction,
                                    const IcebergFileChanges &changes) {
	std::lock_guard<std::mutex> update_guard(transaction.update_lock);
	StageFileChanges(context, transaction, GetRestSchema(), name, loaded, options, changes);
}

//===--------------------------------------------------------------------===//
// Manifest merging: a commit packs the small manifests of the snapshot before into fewer, as Apache Iceberg's
// ManifestMergeManager does
//===--------------------------------------------------------------------===//
struct ManifestMergeConfig {
	bool enabled = true;
	idx_t min_count_to_merge = 100;
	int64_t target_size_bytes = 8 * 1024 * 1024;
};

ManifestMergeConfig ReadManifestMergeConfig(Context &context, const std::map<std::string, std::string> &properties) {
	ManifestMergeConfig config;
	auto property = [&](const char *name) {
		auto entry = properties.find(name);
		return entry == properties.end() ? std::string() : entry->second;
	};
	auto warn = [&](const std::string &value, const char *name, const std::string &expected,
	                const std::string &fallback) {
		context.Log(LogLevel::LOG_WARNING,
		            "Invalid value '" + value + "' for Iceberg table property '" + name + "'; expected " + expected +
		                ", using default value '" + fallback + "'.",
		            "Iceberg");
	};
	auto enabled = Lower(property("commit.manifest-merge.enabled"));
	if (enabled == "true" || enabled == "false") {
		config.enabled = enabled == "true";
	} else if (!enabled.empty()) {
		warn(property("commit.manifest-merge.enabled"), "commit.manifest-merge.enabled", "true or false", "true");
	}
	auto positive = [&](const char *name, int64_t fallback) {
		auto value = property(name);
		if (value.empty()) {
			return fallback;
		}
		try {
			auto parsed = std::stoll(value);
			if (parsed > 0) {
				return static_cast<int64_t>(parsed);
			}
		} catch (std::exception &) {
		}
		warn(value, name, "a positive integer", std::to_string(fallback));
		return fallback;
	};
	config.min_count_to_merge = static_cast<idx_t>(
	    positive("commit.manifest.min-count-to-merge", static_cast<int64_t>(config.min_count_to_merge)));
	config.target_size_bytes = positive("commit.manifest.target-size-bytes", config.target_size_bytes);
	return config;
}

//! First-fit packing with one open bin over the manifests from the newest, as Iceberg's ListPacker.packEnd: the bin
//! that is not full holds the newest manifests. Returns the bins in list order, of indexes in list order.
std::vector<std::vector<idx_t>> PackManifests(const std::vector<int64_t> &weights, int64_t target_weight) {
	std::vector<std::vector<idx_t>> packed;
	std::vector<idx_t> open;
	int64_t open_weight = 0;
	for (idx_t i = weights.size(); i-- > 0;) {
		if (!open.empty() && open_weight + weights[i] > target_weight) {
			packed.push_back(std::move(open));
			open.clear();
			open_weight = 0;
		}
		open.push_back(i);
		open_weight += weights[i];
	}
	if (!open.empty()) {
		packed.push_back(std::move(open));
	}
	std::reverse(packed.begin(), packed.end());
	for (auto &bin : packed) {
		std::reverse(bin.begin(), bin.end());
	}
	return packed;
}

//! The row ids a commit to a v3 table gives the data manifests of the current snapshot after an upgrade, in list order,
//! as the original assigns them before it rewrites any; nullopt when the manifest list has its own
std::optional<std::map<std::string, int64_t>> UpgradeRowIds(Connection &connection,
                                                            const IcebergTableMetadata &metadata,
                                                            const IcebergTableWrite &write,
                                                            const IcebergNamedRows *previous_rows) {
	auto current = metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	if (write.format_version < 3 || !current || current->manifest_list.empty()) {
		return std::nullopt;
	}
	auto next_row_id = metadata.next_row_id.value_or(0);
	return PreviousManifestRowIds(connection, current->manifest_list, {}, next_row_id, previous_rows);
}

//! The row id of a data manifest in this commit: its own, or the one the commit gives it after an upgrade
std::optional<int64_t> CommitRowId(const IcebergManifest &manifest,
                                   const std::optional<std::map<std::string, int64_t>> &upgrade_row_ids) {
	if (manifest.content != ManifestContent::DATA) {
		return std::nullopt;
	}
	if (manifest.first_row_id || !upgrade_row_ids) {
		return manifest.first_row_id;
	}
	auto found = upgrade_row_ids->find(manifest.manifest_path);
	return found == upgrade_row_ids->end() ? std::nullopt : std::optional<int64_t>(found->second);
}

//! The manifest list entry of a manifest a snapshot staged
IcebergManifest ManifestOfWritten(const IcebergWrittenManifest &written) {
	IcebergManifest manifest;
	manifest.manifest_path = written.path;
	manifest.manifest_length = written.length;
	manifest.partition_spec_id = written.partition_spec_id;
	manifest.content = written.content == 1 ? ManifestContent::DELETES : ManifestContent::DATA;
	manifest.sequence_number = written.sequence_number;
	manifest.min_sequence_number = written.min_sequence_number;
	manifest.added_snapshot_id = written.snapshot_id;
	manifest.added_files_count = written.added_files;
	manifest.existing_files_count = written.existing_files;
	manifest.deleted_files_count = written.deleted_files;
	manifest.added_rows_count = written.added_rows;
	manifest.existing_rows_count = written.existing_rows;
	manifest.partitions = written.partitions;
	manifest.first_row_id = written.first_row_id;
	return manifest;
}

//! Merges the manifests of the snapshot before that the commit leaves as they are, by content, schema and spec, in
//! bins of at least commit.manifest.min-count-to-merge manifests
void MergeBaseManifests(Context &context, Connection &connection, const IcebergResolvedTable &table,
                        const IcebergTableWrite &write, const IcebergOptions &options, StagedSnapshot &staged,
                        const std::optional<std::map<std::string, int64_t>> &upgrade_row_ids,
                        IcebergManifestListCache &lists) {
	auto &metadata = table.metadata;
	auto current = metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	if (!current || current->manifest_list.empty() || !current->sequence_number) {
		return;
	}
	auto config = ReadManifestMergeConfig(context, metadata.properties);
	if (!config.enabled) {
		return;
	}
	auto list = ReadSnapshotManifestList(context, table, *current, options, &lists);
	// as the original, the manifests this snapshot rewrote to delete files are merged in place of the ones they
	// replace, with the tombstones of this snapshot
	std::map<std::string, idx_t> rewrites;
	for (idx_t j = 0; j < staged.manifests.size(); j++) {
		auto &written = staged.manifests[j];
		if (written.rewritten && !written.replaces.empty()) {
			rewrites[written.replaces] = j;
		}
	}
	std::map<idx_t, idx_t> substituted;
	std::vector<idx_t> candidates;
	for (idx_t i = 0; i < list.size(); i++) {
		auto &manifest = list[i];
		if (staged.replaced_manifests.count(manifest.manifest_path)) {
			auto rewrite = rewrites.find(manifest.manifest_path);
			if (rewrite == rewrites.end()) {
				continue;
			}
			substituted[i] = rewrite->second;
			manifest = ManifestOfWritten(staged.manifests[rewrite->second]);
			candidates.push_back(i);
			continue;
		}
		// a manifest of tombstones alone is dropped from the list rather than merged
		if (manifest.added_files_count && manifest.existing_files_count && *manifest.added_files_count == 0 &&
		    *manifest.existing_files_count == 0) {
			continue;
		}
		// a data manifest carried over by an upgrade to v3 is merged with the row ids this commit gives it
		if (write.format_version >= 3 && !CommitRowId(manifest, upgrade_row_ids) &&
		    manifest.content == ManifestContent::DATA) {
			return;
		}
		candidates.push_back(i);
	}
	// a bin of one manifest is never merged
	auto min_count = std::max<idx_t>(config.min_count_to_merge, 2);
	if (candidates.size() < min_count) {
		return;
	}
	// bins never span specs: unless one spec has enough manifests, nothing merges, and no manifest is read
	std::map<int32_t, idx_t> per_spec;
	bool can_merge = false;
	for (auto i : candidates) {
		can_merge = can_merge || ++per_spec[list[i].partition_spec_id] >= min_count;
	}
	if (!can_merge) {
		return;
	}
	// the manifests by content, schema and spec, in list order
	std::map<std::tuple<int32_t, int32_t, int32_t>, std::vector<idx_t>> groups;
	for (auto i : candidates) {
		auto &manifest = list[i];
		auto path = options.ResolvePath(table.table_location, manifest.manifest_path);
		auto rows = FetchAll(connection.Execute("SELECT value::VARCHAR FROM avro_metadata(" + SQLString(path) +
		                                        ") WHERE key = 'schema-id'"));
		int32_t schema_id = -1;
		if (!rows.empty() && !rows[0][0].IsNull()) {
			try {
				schema_id = static_cast<int32_t>(std::stoi(rows[0][0].ToText()));
			} catch (std::exception &) {
			}
		}
		if (!metadata.schemas.count(schema_id)) {
			schema_id = -1;
		}
		auto content = manifest.content == ManifestContent::DELETES ? 1 : 0;
		groups[std::make_tuple(content, schema_id, manifest.partition_spec_id)].push_back(i);
	}
	std::map<std::string, const IcebergManifestWithEntries *> entries;
	std::vector<IcebergManifestWithEntries> loaded;
	std::set<idx_t> consumed;
	for (auto &group : groups) {
		std::vector<int64_t> weights;
		for (auto i : group.second) {
			weights.push_back(list[i].manifest_length);
		}
		for (auto &bin : PackManifests(weights, config.target_size_bytes)) {
			if (bin.size() < 2 || bin.size() < config.min_count_to_merge) {
				continue;
			}
			if (loaded.empty()) {
				loaded = ReadSnapshotManifests(context, table, *current, options);
				for (auto &entry : substituted) {
					loaded.push_back(ReadManifestWithEntries(context, table, list[entry.first], options));
				}
				for (auto &manifest : loaded) {
					entries[manifest.manifest.manifest_path] = &manifest;
				}
			}
			auto bin_write = write;
			auto schema_id = std::get<1>(group.first);
			bin_write.spec = metadata.GetPartitionSpec(std::get<2>(group.first));
			if (schema_id >= 0) {
				// the manifests keep the schema they were written with, which their partition values have the types of
				bin_write.schema = metadata.GetSchema(schema_id);
				bin_write.partition_schema = IcebergSchema();
			}
			std::vector<const IcebergManifestWithEntries *> sources;
			std::vector<std::string> paths;
			std::vector<std::optional<int64_t>> row_ids;
			for (auto local : bin) {
				auto &listed = list[group.second[local]];
				auto &path = listed.manifest_path;
				auto source = entries.find(path);
				if (source == entries.end()) {
					throw InternalException("The manifest " + path + " to merge was not read");
				}
				sources.push_back(source->second);
				paths.push_back(options.ResolvePath(table.table_location, path));
				auto rewrite = substituted.find(group.second[local]);
				if (rewrite != substituted.end()) {
					row_ids.push_back(staged.manifests[rewrite->second].first_row_id);
					consumed.insert(rewrite->second);
				} else {
					row_ids.push_back(CommitRowId(listed, upgrade_row_ids));
				}
			}
			auto merged = MergeManifests(context, connection, bin_write, sources, paths, staged.snapshot_id, row_ids);
			for (auto source : sources) {
				staged.replaced_manifests.insert(source->manifest.manifest_path);
			}
			if (merged) {
				auto first = substituted.find(group.second[bin[0]]);
				if (first != substituted.end()) {
					merged->replaces = staged.manifests[first->second].replaces;
				}
				staged.manifests.push_back(std::move(*merged));
			}
		}
	}
	// the rewritten manifests merged are not listed
	auto fs = context.GetFileSystem();
	for (auto j = consumed.rbegin(); j != consumed.rend(); ++j) {
		try {
			fs.Remove(staged.manifests[*j].path);
		} catch (std::exception &) {
		}
		staged.manifests.erase(staged.manifests.begin() + static_cast<std::ptrdiff_t>(*j));
	}
}

void StageFileChanges(Context &context, IcebergRestTransaction &transaction, IcebergRestSchema &schema,
                      const std::string &name, const std::shared_ptr<LoadedTable> &loaded,
                      const IcebergOptions &options, const IcebergFileChanges &changes) {
	// a statement may change the table more than once, e.g. a MERGE: each snapshot follows the one before
	auto state = transaction.GetState(TableKey(schema.encoded, name), loaded);
	auto &metadata = state->table.metadata;
	auto write = TableWrite(metadata);
	auto &files = changes.data_files;
	std::vector<std::string> written;
	for (auto &file : files) {
		written.push_back(options.ResolvePath(state->table.table_location, file.path));
	}
	for (auto &spec_files : changes.delete_files) {
		for (auto &file : spec_files.second) {
			written.push_back(options.ResolvePath(state->table.table_location, file.path));
		}
	}
	transaction.AddWrittenFiles(TableKey(schema.encoded, name), written);
	StagedSnapshot staged;
	staged.snapshot_id = GenerateSnapshotId();
	staged.operation = changes.operation;
	staged.partial_rewrite = changes.partial_rewrite;
	staged.replace_partitions = changes.replace_partitions;
	staged.format_version = write.format_version;
	std::set<std::pair<int32_t, std::vector<std::optional<std::string>>>> partitions;
	for (auto &file : files) {
		// the added rows of a data manifest take row ids from V3 on
		staged.added_rows = write.format_version >= 3 ? AddRowIds(staged.added_rows, file.record_count)
		                                              : staged.added_rows + file.record_count;
		staged.added_size += file.file_size;
		partitions.emplace(write.spec.spec_id, file.partition);
	}
	staged.data_files = static_cast<int64_t>(files.size());
	for (auto &spec_files : changes.delete_files) {
		for (auto &file : spec_files.second) {
			staged.delete_files++;
			staged.deleted_positions += file.record_count;
			// a deletion vector counts the size of its blob
			staged.delete_size += file.content_size_in_bytes.value_or(file.file_size);
			staged.added_dvs += Lower(file.file_format) == "puffin" ? 1 : 0;
			partitions.emplace(spec_files.first, file.partition);
		}
	}
	auto connection = context.ConnectInTransaction();
	if (write.format_version >= 4) {
		// as upstream's snapshot writer, the root manifest lists the new files: no manifest is written for them
		if (!changes.removed_files.empty()) {
			throw NotImplementedException("Unsupported snapshot operation for Iceberg V4");
		}
		// the new deletion vectors are colocated with their data files, and replace the delete files they supersede
		auto &delta = staged.v4_delta;
		for (auto &spec_files : changes.delete_files) {
			for (auto &file : spec_files.second) {
				if (Lower(file.file_format) != "puffin" || !file.referenced_data_file || !file.content_offset ||
				    !file.content_size_in_bytes) {
					throw InternalException("V4 row deletes require a deletion vector");
				}
				IcebergV4DeletionVector dv;
				dv.location = RelativizeLocation(metadata.location, file.path);
				dv.offset = *file.content_offset;
				dv.size_in_bytes = *file.content_size_in_bytes;
				dv.cardinality = file.record_count;
				if (!delta.deletion_vectors.emplace(DeletePathKey(*file.referenced_data_file), dv).second) {
					throw InternalException("Multiple new deletion vectors for '" + *file.referenced_data_file + "'");
				}
			}
		}
		for (auto &file : changes.v4_superseded) {
			delta.superseded.emplace(DeletePathKey(file.file_path), file.content_offset);
			staged.removed_delete_files++;
			staged.removed_positions += file.record_count;
			auto is_dv = Lower(file.file_format) == "puffin";
			staged.removed_dvs += is_dv ? 1 : 0;
			staged.removed_delete_size +=
			    is_dv ? file.content_size_in_bytes.value_or(file.file_size_in_bytes) : file.file_size_in_bytes;
		}
		delta.delete_operation = files.empty() && !changes.delete_files.empty();
		// the manifests the scan found the files in, valid while the snapshot follows the one it read
		auto current = metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
		if (!changes.delete_files.empty() && current && current->root_manifest) {
			delta.updated_leaves = changes.v4_updated_leaves;
			staged.v4_base_snapshot_id = current->snapshot_id;
		}
		auto partitioned = !write.spec.IsUnpartitioned();
		for (auto &file : files) {
			IcebergV4DataFile added;
			added.path = file.path;
			added.file_format = file.file_format;
			added.file_size = file.file_size;
			added.record_count = file.record_count;
			if (partitioned) {
				if (file.partition.size() != write.spec.fields.size()) {
					throw InternalException("The data file " + file.path + " has no value for every partition field");
				}
				added.spec_id = write.spec.spec_id;
				for (idx_t i = 0; i < write.spec.fields.size(); i++) {
					added.partition.emplace_back(write.spec.fields[i].field_id, file.partition[i]);
				}
			}
			added.sort_order_id = write.sort_order_id;
			staged.v4_files.push_back(std::move(added));
		}
		staged.changed_partitions = static_cast<int64_t>(partitions.size());
		std::pair<std::string, std::vector<std::string>> updates;
		try {
			updates = SnapshotUpdates(context, connection, name, state->table, staged);
		} catch (...) {
			transaction.AddWrittenFiles(TableKey(schema.encoded, name), staged.v4_written);
			throw;
		}
		transaction.AddWrittenFiles(TableKey(schema.encoded, name), staged.v4_written);
		transaction.StageUpdates(schema, name, loaded, {updates.first}, updates.second, &staged);
		return;
	}
	auto sequence_number = metadata.last_sequence_number + 1;
	// the manifest list of the snapshot this one follows is read once, and the one written is kept for the next
	auto current = metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	std::shared_ptr<const IcebergNamedRows> base_list;
	if (current && !current->manifest_list.empty()) {
		base_list = ReadManifestListRows(context, state->table, *current, options, &transaction.manifest_lists);
	}
	auto upgrade_row_ids = UpgradeRowIds(connection, metadata, write, base_list.get());
	// the manifests listing removed files are written again, with those files DELETED
	for (auto &removed : changes.removed_files) {
		const IcebergManifestWithEntries *source = nullptr;
		for (auto &manifest : *changes.manifests) {
			if (manifest.manifest.manifest_path == removed.first) {
				source = &manifest;
			}
		}
		if (!source) {
			throw InternalException("Files of the Iceberg table '" + name + "' were removed from an unknown manifest");
		}
		auto rewrite = write;
		rewrite.spec = metadata.GetPartitionSpec(source->manifest.partition_spec_id);
		for (auto &entry : source->entries) {
			auto &file = entry.data_file;
			if (entry.status == EntryStatus::DELETED || !removed.second.count(RemovedFileKey(file))) {
				continue;
			}
			std::vector<std::optional<std::string>> partition;
			for (auto &value : file.partition) {
				partition.push_back(value.second);
			}
			partitions.emplace(source->manifest.partition_spec_id, partition);
			if (file.content == FileContent::DATA) {
				staged.removed_data_files++;
				staged.removed_rows += file.record_count;
				staged.removed_data_size += file.file_size_in_bytes;
			} else {
				staged.removed_delete_files++;
				staged.removed_positions += file.record_count;
				auto is_dv = Lower(file.file_format) == "puffin";
				staged.removed_dvs += is_dv ? 1 : 0;
				staged.removed_delete_size +=
				    is_dv ? file.content_size_in_bytes.value_or(file.file_size_in_bytes) : file.file_size_in_bytes;
			}
		}
		auto path = options.ResolvePath(state->table.table_location, source->manifest.manifest_path);
		staged.manifests.push_back(RewriteManifest(context, connection, rewrite, *source, path, removed.second,
		                                           staged.snapshot_id, CommitRowId(source->manifest, upgrade_row_ids)));
		staged.replaced_manifests.insert(source->manifest.manifest_path);
	}
	staged.changed_partitions = static_cast<int64_t>(partitions.size());
	// as the original, a commit merges the manifests the table had before the transaction, in its first snapshot
	bool first_snapshot;
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto pending = transaction.pending.find(TableKey(schema.encoded, name));
		first_snapshot = pending == transaction.pending.end() || pending->second.appends.empty();
	}
	if (first_snapshot) {
		MergeBaseManifests(context, connection, state->table, write, options, staged, upgrade_row_ids,
		                   transaction.manifest_lists);
	}
	if (!files.empty()) {
		auto manifest = WriteDataManifest(context, connection, write, staged.snapshot_id, sequence_number,
		                                  DataFilesRelation(context, write, files), nullptr, "", false,
		                                  changes.data_sequence_number);
		manifest.added_files = static_cast<int32_t>(files.size());
		manifest.added_rows = staged.added_rows;
		staged.manifests.push_back(std::move(manifest));
	}
	for (auto &spec_files : changes.delete_files) {
		auto delete_write = write;
		delete_write.spec = metadata.GetPartitionSpec(spec_files.first);
		auto manifest =
		    WriteDataManifest(context, connection, delete_write, staged.snapshot_id, sequence_number,
		                      DataFilesRelation(context, delete_write, spec_files.second), nullptr, "", true);
		manifest.added_files = static_cast<int32_t>(spec_files.second.size());
		for (auto &file : spec_files.second) {
			manifest.added_rows += file.record_count;
		}
		staged.manifests.push_back(std::move(manifest));
	}
	std::shared_ptr<const IcebergNamedRows> written_list;
	auto updates = SnapshotUpdates(context, connection, name, state->table, staged, base_list.get(), &written_list);
	transaction.manifest_lists.Replace(current ? current->manifest_list : "", staged.manifest_list,
	                                   std::move(written_list));
	transaction.StageUpdates(schema, name, loaded, {updates.first}, updates.second, &staged);
}

void IcebergRestTable::BeginStatementChange(Context &context, IcebergRestTransaction &transaction) {
	auto &counter = context.GetOrCreateState<IcebergStatementCounter>(
	    "iceberg_statement_counter", [](Context &) { return std::make_unique<IcebergStatementCounter>(); });
	idx_t statement = counter.count.load();
	std::lock_guard<std::mutex> guard(transaction.lock);
	auto &changes = transaction.statement_changes[TableKey(GetRestSchema().encoded, name)];
	if (changes.statement != statement || !changes.table) {
		// what an earlier statement left, e.g. after an error, is not part of this one
		changes = IcebergStatementChanges();
		changes.statement = statement;
		changes.table = this;
	}
	changes.open++;
}

void IcebergRestTable::EndStatementChange(Context &context, IcebergRestTransaction &transaction,
                                          std::optional<IcebergRowChangePart> part,
                                          std::vector<IcebergDataFileWritten> inserted) {
	TableKey key(GetRestSchema().encoded, name);
	IcebergStatementChanges *changes;
	std::vector<std::string> retracted;
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		changes = &transaction.statement_changes[key];
		bool added = false;
		if (part && part->rows && part->rows->GetRowCount() > 0) {
			changes->parts.push_back(std::move(*part));
			added = true;
		}
		for (auto &file : inserted) {
			// an insert action of a MERGE INTO that got no rows adds no file
			if (file.record_count > 0) {
				changes->inserted.push_back(std::move(file));
				added = true;
			}
		}
		if (changes->open > 1) {
			changes->open--;
			return;
		}
		changes->open = 0;
		// stage what the actions gathered, once more when an action that began late added to it
		bool has_changes = !changes->parts.empty() || !changes->inserted.empty();
		if (!has_changes || (changes->staged && !added)) {
			return;
		}
		if (changes->staged) {
			// an action of the statement that began after the others ended: the statement's snapshot is staged again
			// with all of its changes, in place of the one staged before
			if (changes->before_visible) {
				transaction.tables[key] = changes->before_visible;
			} else {
				transaction.tables.erase(key);
			}
			if (changes->before_pending) {
				transaction.pending[key] = *changes->before_pending;
			} else {
				transaction.pending.erase(key);
			}
			transaction.change = static_cast<IcebergRestTransaction::Change>(changes->before_change);
			// the files the first staging wrote are replaced: their rows go, their log entries stay
			retracted = std::move(changes->recorded_paths);
			changes->recorded_paths.clear();
		} else {
			auto visible = transaction.tables.find(key);
			changes->before_visible = visible == transaction.tables.end() ? nullptr : visible->second;
			auto pending = transaction.pending.find(key);
			if (pending != transaction.pending.end()) {
				changes->before_pending = pending->second;
			}
			changes->before_change = static_cast<uint8_t>(transaction.change);
			changes->staged = true;
		}
	}
	// the actions of a statement run one after the other, so nothing else changes them while they are staged
	auto &table = changes->table ? *changes->table : *this;
	// an error here fails the statement, as an error recording the files does
	RetractWrittenFiles(context, transaction, WrittenFilesTableName(table), retracted);
	if (!changes->parts.empty()) {
		table.StageRowChanges(context, transaction, changes->parts, changes->inserted, &changes->recorded_paths);
	} else {
		IcebergFileChanges file_changes;
		file_changes.data_files = changes->inserted;
		table.StageChanges(context, transaction, file_changes);
	}
}

void IcebergRestTable::StageRowChanges(Context &context, IcebergRestTransaction &transaction,
                                       const std::vector<IcebergRowChangePart> &parts,
                                       std::vector<IcebergDataFileWritten> inserted,
                                       std::vector<std::string> *recorded_paths) {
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
		const IcebergManifest *manifest;
		const IcebergManifestEntry *entry;
	};
	auto manifests_ptr = std::make_shared<std::vector<IcebergManifestWithEntries>>(
	    ReadSnapshotManifests(context, loaded->table, *current, options));
	auto &manifests = *manifests_ptr;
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
			data_files.push_back({manifest.manifest.partition_spec_id, &entry.data_file, &manifest.manifest, &entry});
		}
	}
	if (data_files.empty()) {
		throw InternalException("Rows of the Iceberg table '" + name + "' were changed in a snapshot without files");
	}
	auto connection = context.ConnectInTransaction();
	auto directory = DataDirectory(metadata);
	auto fs = context.GetFileSystem();
	if (!fs.Exists(directory)) {
		CreateMissingParents(fs, directory);
		fs.CreateDirectory(directory);
	}
	IcebergFileChanges changes;
	auto copy_on_write = !parts.empty() && parts.front().copy_on_write;
	if (copy_on_write) {
		// the files the rows are in are written again without them, read through the table, which applies the
		// deletes the files have
		auto &statement = parts.front().statement;
		std::vector<NamedRows> collections;
		std::string changed_sql;
		idx_t changed_rows = 0;
		for (idx_t i = 0; i < parts.size(); i++) {
			collections.push_back({"__iceberg_rows_" + std::to_string(i), &*parts[i].rows, &parts[i].names});
			changed_sql += std::string(i == 0 ? "" : " UNION ALL ") + "SELECT " + FILENAME_COLUMN + ", " +
			               POSITION_COLUMN + " FROM " + collections.back().name;
			changed_rows += parts[i].rows->GetRowCount();
		}
		auto run = [&](const std::string &sql) {
			auto statements = connection.ParseSQL(sql);
			auto query = statements.Next();
			for (auto &collection : collections) {
				query.AddCollection(collection.name, *collection.rows, *collection.names);
			}
			return FetchAll(connection.Execute(query));
		};
		if (statement != "DELETE" && !run("SELECT " + std::string(FILENAME_COLUMN) + ", " + POSITION_COLUMN +
		                                  " FROM (" + changed_sql + ") GROUP BY ALL HAVING count(*) > 1 LIMIT 1")
		                                  .empty()) {
			throw NotImplementedException("The same row was updated multiple times - this is not (yet) supported in "
			                              "Iceberg. Eliminate duplicate matches prior to running the " +
			                              statement);
		}
		changes.manifests = manifests_ptr;
		idx_t matched = 0;
		std::string touched_paths;
		for (auto &row : run("SELECT m.file_index, count(*) FROM (" + changed_sql + ") r JOIN (VALUES " + paths +
		                     ") m(scan_path, file_path, file_index) ON r." + FILENAME_COLUMN +
		                     " = m.scan_path GROUP BY 1 ORDER BY 1")) {
			auto &data = data_files.at(static_cast<idx_t>(GetInt(row[0])));
			matched += static_cast<idx_t>(GetInt(row[1]));
			touched_paths += (touched_paths.empty() ? "" : ", ") +
			                 SQLString(options.ResolvePath(loaded->table.table_location, data.file->file_path));
			changes.removed_files[data.manifest->manifest_path].insert(RemovedFileKey(*data.file));
			// SPEC: a removed data file takes its deletion vector along, and its file-scoped position delete files;
			// partition-scoped ones may hold deletes of other files and stay
			for (auto &applied : PositionalDeletesOf(metadata, manifests, *data.manifest, *data.entry)) {
				auto &delete_file = applied.entry->data_file;
				auto referenced = SingleReferencedDataFile(delete_file);
				if (Lower(delete_file.file_format) == "puffin" || (referenced && *referenced == data.file->file_path)) {
					changes.removed_files[applied.manifest->manifest_path].insert(RemovedFileKey(delete_file));
				}
			}
		}
		if (matched != changed_rows) {
			throw InternalException("The Iceberg table '" + name +
			                        "' had rows changed in files its snapshot does not list");
		}
		// on v3 the kept rows keep their row lineage. A row added earlier in the transaction has none yet: written as
		// NULL it would take the lineage of the new file, so it is refused
		auto lineage = HasRowLineage(metadata, metadata.GetSchema(metadata.current_schema_id));
		std::string lineage_select;
		if (lineage) {
			bool pending_snapshot = false;
			{
				std::lock_guard<std::mutex> guard(transaction.lock);
				auto pending = transaction.pending.find(TableKey(GetRestSchema().encoded, name));
				// a snapshot staged before the upgrade to v3 assigns no lineage: its rows have none to keep
				if (pending != transaction.pending.end()) {
					pending_snapshot = pending->second.main_snapshot_id && pending->second.appends.empty();
					for (auto &append : pending->second.appends) {
						pending_snapshot = pending_snapshot || append.format_version >= 3;
					}
				}
			}
			auto keep = [&](const char *column) {
				auto value = "t." + std::string(column);
				if (!pending_snapshot) {
					return value;
				}
				return "CASE WHEN t." + std::string(ROW_ID_COLUMN_NAME) + " IS NULL OR t." +
				       LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME + " IS NULL THEN error(" +
				       SQLString("Copy-on-write " + statement +
				                 " cannot preserve uncommitted row lineage. Commit the earlier changes to this table "
				                 "before running the " +
				                 statement + ".") +
				       ")::BIGINT ELSE " + value + " END";
			};
			lineage_select = ", " + keep(ROW_ID_COLUMN_NAME) + " AS " + ROW_ID_IDENTITY_COLUMN + ", " +
			                 keep(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME) + " AS " + SEQUENCE_NUMBER_KEEP_COLUMN;
		}
		auto &database = GetRestSchema().GetRestDatabase();
		auto table_name =
		    SQLIdentifier(database.database_name) + "." + SchemaSQL(GetRestSchema()) + "." + SQLIdentifier(name);
		auto from = "(SELECT t.*" + lineage_select + " FROM " + table_name + " t WHERE t.filename IN (" +
		            touched_paths + ") AND NOT EXISTS (SELECT 1 FROM (" + changed_sql + ") r WHERE r." +
		            FILENAME_COLUMN + " = t.filename AND r." + POSITION_COLUMN + " = t.file_row_number))";
		// the new values of the rows an UPDATE changes go into the same files as the rows kept, as a rewrite of the
		// files; a MERGE writes them to files of their own, as the original
		std::string updated;
		for (idx_t i = 0; i < parts.size(); i++) {
			if (!parts[i].update || statement != "UPDATE") {
				continue;
			}
			std::string columns;
			for (auto &column : parts[i].names) {
				if (column == FILENAME_COLUMN || column == POSITION_COLUMN ||
				    (column == ROW_ID_IDENTITY_COLUMN && !lineage)) {
					continue;
				}
				columns += (columns.empty() ? "" : ", ") + SQLIdentifier(column);
			}
			updated += " UNION ALL BY NAME SELECT " + columns + " FROM " + collections[i].name;
		}
		if (!updated.empty()) {
			from = "(SELECT * FROM " + from + updated + ")";
		}
		std::vector<IcebergDataFileWritten> rewritten;
		for (auto &file : WriteDataFiles(connection, metadata, directory, from, nullptr, {}, std::nullopt, lineage,
		                                 collections, lineage)) {
			if (file.record_count > 0) {
				rewritten.push_back(file);
				changes.data_files.push_back(std::move(file));
			}
		}
		RecordWrittenFiles(context, transaction, WrittenFilesTableName(*this),
		                   updated.empty() ? "COPY_ON_WRITE_DELETE" : "UPDATE", rewritten, recorded_paths);
	} else if (metadata.format_version >= 3) {
		// one deletion vector for each data file rows are deleted from, with the positions deleted before: it
		// replaces the deletion vector the file had
		auto positions_sql =
		    "SELECT m.file_index, r." + std::string(POSITION_COLUMN) + " FROM __iceberg_rows r JOIN (VALUES " + paths +
		    ") m(scan_path, file_path, file_index) ON r." + FILENAME_COLUMN + " = m.scan_path ORDER BY 1, 2";
		std::map<idx_t, std::vector<int64_t>> new_positions;
		idx_t changed_rows = 0;
		idx_t matched = 0;
		for (auto &part : parts) {
			auto statements = connection.ParseSQL(positions_sql);
			auto statement = statements.Next();
			statement.AddCollection("__iceberg_rows", *part.rows, part.names);
			std::map<idx_t, std::vector<int64_t>> part_positions;
			for (auto &row : FetchAll(connection.Execute(statement))) {
				part_positions[static_cast<idx_t>(GetInt(row[0]))].push_back(GetInt(row[1]));
				matched++;
			}
			for (auto &entry : part_positions) {
				auto &positions = entry.second;
				// a join can match a deleted row more than once; an updated row must match once
				if (!part.update) {
					positions.erase(std::unique(positions.begin(), positions.end()), positions.end());
				}
				auto &all = new_positions[entry.first];
				all.insert(all.end(), positions.begin(), positions.end());
			}
			changed_rows += part.rows->GetRowCount();
		}
		for (auto &entry : new_positions) {
			std::sort(entry.second.begin(), entry.second.end());
		}
		if (matched != changed_rows) {
			throw InternalException("The Iceberg table '" + name +
			                        "' had rows changed in files its snapshot does not list");
		}
		changes.manifests = manifests_ptr;
		std::vector<PuffinDeletionVector> vectors;
		std::vector<DataFileEntry *> vector_files;
		for (auto &entry : new_positions) {
			auto &data = data_files.at(entry.first);
			auto &positions = entry.second;
			if (std::adjacent_find(positions.begin(), positions.end()) != positions.end()) {
				throw NotImplementedException(
				    "The same row was updated multiple times - this is not (yet) supported in "
				    "Iceberg. Eliminate duplicate matches prior to running the UPDATE");
			}
			std::vector<const IcebergDataFile *> previous;
			auto v4 = metadata.format_version >= 4;
			if (v4) {
				// as upstream, the root records which manifest lists the file: only that one is rewritten
				auto &reference = data.manifest->root_reference;
				if (!reference || reference->kind != IcebergRootReference::Kind::DIRECT) {
					changes.v4_updated_leaves.insert(DeletePathKey(data.manifest->manifest_path));
				}
				// a colocated vector is replaced in the entry of its data file
				if (data.entry->deletion_vector) {
					previous.push_back(data.entry->deletion_vector.get());
					changes.v4_superseded.push_back(*data.entry->deletion_vector);
				}
			}
			for (auto &applied : PositionalDeletesOf(metadata, manifests, *data.manifest, *data.entry)) {
				auto &delete_file = applied.entry->data_file;
				previous.push_back(&delete_file);
				// the new vector supersedes the old one and the position delete files of this data file alone;
				// a partition-scoped one may hold deletes of other files and stays live
				auto referenced = SingleReferencedDataFile(delete_file);
				if (Lower(delete_file.file_format) == "puffin" || (referenced && *referenced == data.file->file_path)) {
					if (v4) {
						changes.v4_superseded.push_back(delete_file);
						changes.v4_updated_leaves.insert(DeletePathKey(applied.manifest->manifest_path));
					} else {
						changes.removed_files[applied.manifest->manifest_path].insert(RemovedFileKey(delete_file));
					}
				}
			}
			if (!previous.empty()) {
				auto sql = DeletedPositionsSQL(options, loaded->table.table_location, *data.file, previous);
				for (auto &row : FetchAll(connection.Execute(sql))) {
					positions.push_back(GetInt(row[0]));
				}
				std::sort(positions.begin(), positions.end());
				positions.erase(std::unique(positions.begin(), positions.end()), positions.end());
			}
			PuffinDeletionVector vector;
			vector.positions = std::move(positions);
			vector.referenced_data_file = data.file->file_path;
			vectors.push_back(std::move(vector));
			vector_files.push_back(&data);
		}
		if (!vectors.empty()) {
			// one Puffin file holds the vectors of the statement, next to the first data file, as the original
			// places it; each vector keeps the partition of its data file
			auto &first = *vector_files.front()->file;
			auto scan_path = options.ResolvePath(loaded->table.table_location, first.file_path);
			auto file_name = GenerateUUID() + "-deletes.puffin";
			auto scan_slash = scan_path.rfind('/');
			auto stored_slash = first.file_path.rfind('/');
			if (scan_slash == std::string::npos || stored_slash == std::string::npos) {
				throw InvalidConfigurationException("Cannot create valid file path for delete file");
			}
			auto puffin = EncodeDeletionVectorsPuffin(vectors);
			{
				auto handle = fs.OpenFile(scan_path.substr(0, scan_slash + 1) + file_name,
				                          {FileFlags::WRITE, FileFlags::FILE_CREATE_NEW});
				handle.Write(puffin.data(), puffin.size());
				handle.Close();
			}
			for (idx_t i = 0; i < vectors.size(); i++) {
				auto &data = *vector_files[i];
				IcebergDataFileWritten file;
				file.path = first.file_path.substr(0, stored_slash + 1) + file_name;
				file.record_count = static_cast<int64_t>(vectors[i].positions.size());
				file.file_size = static_cast<int64_t>(puffin.size());
				file.column_statistics = "NULL::MAP(VARCHAR, MAP(VARCHAR, VARCHAR))";
				file.referenced_data_file = data.file->file_path;
				file.file_format = "puffin";
				file.content_offset = vectors[i].offset;
				file.content_size_in_bytes = vectors[i].length;
				auto &spec = metadata.GetPartitionSpec(data.spec_id);
				for (auto &field : spec.fields) {
					std::optional<std::string> value;
					for (auto &partition : data.file->partition) {
						if (partition.first == field.name) {
							value = partition.second;
						}
					}
					file.partition.push_back(value);
				}
				changes.delete_files[spec.spec_id].push_back(std::move(file));
			}
		}
	} else {
		// a positional delete file for each data file rows are deleted from, in its partition; its codec defaults
		// to the one of the data files
		std::string codec;
		for (auto property : {"write.delete.parquet.compression-codec", "write.parquet.compression-codec"}) {
			auto entry = metadata.properties.find(property);
			if (codec.empty() && entry != metadata.properties.end() && !entry->second.empty()) {
				codec = ", COMPRESSION " + SQLString(entry->second);
			}
		}
		auto deletes_sql = "COPY (SELECT m.file_path AS file_path, r." + std::string(POSITION_COLUMN) +
		                   " AS pos, m.file_index AS __iceberg_file FROM __iceberg_rows r JOIN "
		                   "(VALUES " +
		                   paths + ") m(scan_path, file_path, file_index) ON r." + FILENAME_COLUMN +
		                   " = m.scan_path ORDER BY file_path, pos) TO " + SQLString(directory) +
		                   " (FORMAT parquet, FIELD_IDS {file_path: 2147483546, pos: 2147483545}, "
		                   "PARTITION_BY (__iceberg_file), WRITE_PARTITION_COLUMNS false, "
		                   "FILENAME_PATTERN '{uuidv7}-deletes', OVERWRITE_OR_IGNORE true, "
		                   "RETURN_STATS" +
		                   codec + ")";
		// a row changed twice would get two delete entries: refuse it, as the original's delete operator does
		if (!parts.empty()) {
			std::string positions_sql;
			for (idx_t i = 0; i < parts.size(); i++) {
				positions_sql += std::string(i == 0 ? "" : " UNION ALL ") + "SELECT " + FILENAME_COLUMN + ", " +
				                 POSITION_COLUMN + " FROM __iceberg_rows_" + std::to_string(i);
			}
			auto statements =
			    connection.ParseSQL("SELECT " + std::string(FILENAME_COLUMN) + ", " + POSITION_COLUMN + " FROM (" +
			                        positions_sql + ") GROUP BY ALL HAVING count(*) > 1 LIMIT 1");
			auto statement = statements.Next();
			for (idx_t i = 0; i < parts.size(); i++) {
				statement.AddCollection("__iceberg_rows_" + std::to_string(i), *parts[i].rows, parts[i].names);
			}
			if (!FetchAll(connection.Execute(statement)).empty()) {
				throw NotImplementedException(
				    "The same row was updated multiple times - this is not (yet) supported in "
				    "Iceberg. Eliminate duplicate matches prior to running the UPDATE");
			}
		}
		int64_t deleted = 0;
		idx_t changed_rows = 0;
		std::vector<CopiedFile> copied_files;
		for (auto &part : parts) {
			for (auto &copied : CopyRows(connection, deletes_sql, &*part.rows, part.names, directory)) {
				copied_files.push_back(std::move(copied));
			}
			changed_rows += part.rows->GetRowCount();
		}
		for (auto &copied : copied_files) {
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
		if (deleted != static_cast<int64_t>(changed_rows)) {
			throw InternalException("The Iceberg table '" + name +
			                        "' had rows changed in files its snapshot does not list");
		}
	}
	for (auto &part : parts) {
		if (!part.update || (copy_on_write && part.statement == "UPDATE")) {
			continue;
		}
		// the new rows keep their row ids (v3 row lineage); their sequence number becomes that of the snapshot
		auto row_ids = std::find(part.names.begin(), part.names.end(), ROW_ID_IDENTITY_COLUMN) != part.names.end();
		auto written = WriteDataFiles(connection, metadata, directory, "__iceberg_rows", &*part.rows, part.names,
		                              std::nullopt, row_ids);
		RecordWrittenFiles(context, transaction, WrittenFilesTableName(*this),
		                   part.statement == "MERGE" ? "MERGE_UPDATE" : "UPDATE", FilesWithRows(written),
		                   recorded_paths);
		for (auto &file : written) {
			changes.data_files.push_back(std::move(file));
		}
	}
	for (auto &file : inserted) {
		changes.data_files.push_back(std::move(file));
	}
	if (copy_on_write) {
		changes.operation = changes.data_files.empty() ? "delete" : "overwrite";
		changes.partial_rewrite = !changes.data_files.empty();
	}
	// as the original, an UPDATE is not retried: it chose its rows on the state it read
	for (auto &part : parts) {
		changes.partial_rewrite = changes.partial_rewrite || part.statement == "UPDATE";
	}
	StageChanges(context, transaction, changes);
}

std::vector<std::string> IcebergRestDatabase::SchemaLevels(const std::string &name) const {
	// as the original, a dot always separates levels: SUPPORT_NESTED_NAMESPACES only changes listings
	return Split(name, '.');
}

std::string IcebergRestDatabase::QualifiedName(const std::vector<std::string> &levels, const std::string &name) const {
	auto result = database_name;
	for (auto &level : levels) {
		result += "." + level;
	}
	return result + "." + name;
}

// The transaction creates and drops schemas when it commits
VirtualSchemaEntry &IcebergRestDatabase::CreateSchema(SchemaCreateInput &input) {
	if (input.IsReplace()) {
		throw NotImplementedException(
		    "CREATE OR REPLACE not supported in DuckDB-Iceberg. Please use separate Drop and Create Statements");
	}
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto parent = input.GetParent();
	auto levels = SchemaInputLevels(*this, parent, FoldIdentifier(std::string(input.GetName())));
	auto name = JoinLevels(levels);
	{
		// each namespace change is a request of its own, which the commit could not apply atomically with another
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.CheckNamespaceChange();
		transaction.missing_schemas.erase(name);
		transaction.created_schemas[name] = levels;
		if (input.GetOnConflict() == CreateOnConflict::KEEP) {
			transaction.keep_existing_schemas.insert(name);
		} else {
			transaction.keep_existing_schemas.erase(name);
		}
	}
	SetSchemaState(name, SchemaState::ASSUMED);
	// the engine checks that the schema is created in the parent it passed
	return parent ? GetNestedSchemaEntry(levels) : GetSchemaEntry(levels);
}

void IcebergRestDatabase::DropSchema(VirtualSchemaEntry &schema, SchemaDropInput &input) {
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto &rest_schema = schema.Cast<IcebergRestSchema>();
	auto &name = rest_schema.key;
	// Glue deletes the tables of a namespace with it, so it takes CASCADE, and only Glue does
	if (input.IsCascade() && !glue) {
		throw NotImplementedException(
		    "DROP SCHEMA <schema_name> CASCADE is not supported for Iceberg schemas currently");
	}
	if (!input.IsCascade() && glue) {
		throw NotImplementedException("DROP SCHEMA without CASCADE is not supported for AWS Glue: deleting a namespace "
		                              "also deletes its tables. Use DROP SCHEMA <schema_name> CASCADE");
	}
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		if (transaction.dropped_schemas.count(name)) {
			return;
		}
		transaction.CheckNamespaceChange();
		transaction.dropped_schemas[name] = rest_schema.levels;
	}
	SetSchemaState(name, SchemaState::ASSUMED);
}

//===--------------------------------------------------------------------===//
// Transactions
//===--------------------------------------------------------------------===//
Exception TransactionError(const std::string &message) {
	return Exception(DUCKDB_V2_ERROR_DATABASE_TRANSACTION, message);
}

idx_t IcebergRestTransaction::CatalogRequestCount() const {
	idx_t tables = change != Change::NONE || !pending.empty() || !created_tables.empty() ? 1 : 0;
	return tables + created_schemas.size() + dropped_schemas.size() + schema_properties.size() + created_views.size() +
	       deleted_views.size();
}

//! As the original (IcebergRestBackend::ValidateCommit), for any change added to a transaction with a view change
constexpr const char *VIEW_CHANGE_ERROR = "Iceberg REST Catalog cannot commit view changes atomically with other "
                                          "catalog changes. Run each view create or drop in a separate transaction";

void IcebergRestTransaction::CheckViewChange() const {
	if (CatalogRequestCount() > 0) {
		throw TransactionError(VIEW_CHANGE_ERROR);
	}
}

void IcebergRestTransaction::CheckNamespaceChange() const {
	if (!created_views.empty() || !deleted_views.empty()) {
		throw TransactionError(VIEW_CHANGE_ERROR);
	}
	if (CatalogRequestCount() > 0) {
		throw TransactionError("Iceberg REST Catalog cannot commit this transaction atomically because the namespace "
		                       "operation requires a separate REST request");
	}
}

void IcebergRestTransaction::CheckChange(const TableKey &key, bool drop_or_rename, bool create) {
	if (!created_views.empty() || !deleted_views.empty()) {
		throw TransactionError(VIEW_CHANGE_ERROR);
	}
	if (!created_schemas.empty() || !dropped_schemas.empty() || !schema_properties.empty()) {
		throw TransactionError("Iceberg REST Catalog cannot commit this transaction atomically because the namespace "
		                       "operation requires a separate REST request");
	}
	if (drop_or_rename ? change != Change::NONE : change == Change::DROP || change == Change::RENAME) {
		throw TransactionError("Iceberg REST Catalog cannot commit this "
		                       "transaction atomically because it mixes "
		                       "table updates with rename/drop requests");
	}
	if (drop_or_rename || pending.count(key) || pending.empty()) {
		return;
	}
	auto creates = create;
	for (auto &table : pending) {
		creates = creates || table.second.assert_create;
	}
	if (!database.multi_table_commit || creates) {
		throw TransactionError("Iceberg REST Catalog cannot commit this "
		                       "transaction atomically because it would "
		                       "require multiple table commit requests without "
		                       "atomic multi-table commit support");
	}
}

std::string SchemaRequirement(const IcebergTableMetadata &metadata) {
	return "{\"type\": \"assert-current-schema-id\", \"current-schema-id\": " +
	       std::to_string(metadata.current_schema_id) + "}";
}

//! A remove-snapshots table update
std::string RemoveSnapshotsUpdate(const std::set<int64_t> &ids) {
	std::string list;
	for (auto id : ids) {
		list += (list.empty() ? "" : ", ") + std::to_string(id);
	}
	return "{\"action\": \"remove-snapshots\", \"snapshot-ids\": [" + list + "]}";
}

//! Adds the snapshot ids of a remove-snapshots update to the one a transaction staged already, as one RemoveSnapshots
//! update with sorted unique ids (table_update.cpp RemoveSnapshots::AddSnapshots); false when there is none yet
bool MergeRemoveSnapshots(std::vector<std::string> &updates, yyjson_val *update) {
	for (auto &staged : updates) {
		JsonDocument doc(staged, "table update");
		if (JsonString(doc.Root(), "action") != "remove-snapshots") {
			continue;
		}
		std::set<int64_t> ids;
		for (auto source : {yyjson_obj_get(doc.Root(), "snapshot-ids"), yyjson_obj_get(update, "snapshot-ids")}) {
			size_t index, max;
			yyjson_val *id;
			yyjson_arr_foreach(source, index, max, id) {
				ids.insert(yyjson_get_sint(id));
			}
		}
		staged = RemoveSnapshotsUpdate(ids);
		return true;
	}
	return false;
}

void IcebergRestTransaction::StageUpdates(IcebergRestSchema &schema, const std::string &name,
                                          const std::shared_ptr<LoadedTable> &loaded,
                                          const std::vector<std::string> &requirements,
                                          const std::vector<std::string> &updates, const StagedSnapshot *append) {
	TableKey key(schema.encoded, name);
	std::lock_guard<std::mutex> guard(lock);
	CheckChange(key, false);
	// one snapshot-graph operation model per transaction (iceberg_transaction_data.cpp VerifyNoSnapshotExpiration)
	auto expiring = pending.find(key);
	if (expiring != pending.end() && expiring->second.expires) {
		auto refuse = [](const char *operation) {
			return TransactionError(std::string(operation) +
			                        " cannot be combined with snapshot expiration in the same transaction");
		};
		if (append) {
			throw refuse("Data changes");
		}
		for (auto &update : updates) {
			JsonDocument doc(update, "table update");
			auto action = JsonString(doc.Root(), "action");
			if (action == "set-properties" || action == "remove-properties") {
				throw refuse("Table property changes");
			}
			if (action == "set-snapshot-ref" && JsonString(doc.Root(), "ref-name") == "main") {
				throw refuse("Snapshot rollback");
			}
		}
	}
	auto &visible = tables[key];
	auto current = visible ? visible : loaded;
	auto &table = pending[key];
	if (append && table.rolls_back) {
		throw InvalidInputException("Cannot change table \"" + name +
		                            "\" after rolling it back in the same transaction");
	}
	if (append && table.rewrites) {
		throw InvalidInputException("Cannot change table \"" + name +
		                            "\" after rewriting its data files in the same transaction");
	}
	change = Change::UPDATE;
	if (table.name.empty()) {
		table.levels = schema.levels;
		table.name = name;
		table.base = current;
		table.requirements.push_back(
		    "{\"type\": \"assert-table-uuid\", \"uuid\": " + JsonQuote(current->table.metadata.table_uuid) + "}");
		table.requirement_types.insert("assert-table-uuid");
	}
	// the files of an append are written with the schema the transaction started from
	if (append && table.append_only && table.requirement_types.insert("assert-current-schema-id").second) {
		table.requirements.push_back(SchemaRequirement(current->table.metadata));
	}
	if (append) {
		table.appends.push_back(*append);
	} else {
		table.append_only = false;
	}
	// the requirements are those of the state the transaction started from: a value asserted on the state an earlier
	// change of the transaction made is the value it had then
	for (auto &requirement : requirements) {
		JsonDocument doc(requirement, "table requirement");
		auto type = JsonString(doc.Root(), "type");
		if (!table.requirement_types.insert(type).second) {
			continue;
		}
		if (!table.base) {
			table.requirements.push_back(requirement);
			continue;
		}
		auto &base = table.base->table.metadata;
		auto assert_value = [&](const char *field, int64_t value) {
			return "{\"type\": \"" + type + "\", \"" + field + "\": " + std::to_string(value) + "}";
		};
		if (type == "assert-default-spec-id") {
			table.requirements.push_back(assert_value("default-spec-id", base.default_spec_id));
		} else if (type == "assert-default-sort-order-id") {
			table.requirements.push_back(assert_value("default-sort-order-id", base.default_sort_order_id));
		} else if (type == "assert-current-schema-id") {
			table.requirements.push_back(assert_value("current-schema-id", base.current_schema_id));
		} else if (type == "assert-last-assigned-field-id") {
			table.requirements.push_back(assert_value("last-assigned-field-id", base.last_column_id));
		} else if (type == "assert-last-assigned-partition-id") {
			table.requirements.push_back(assert_value("last-assigned-partition-id", base.last_partition_id));
		} else {
			table.requirements.push_back(requirement);
		}
	}
	for (auto &update : updates) {
		JsonDocument doc(update, "table update");
		auto action = JsonString(doc.Root(), "action");
		if (action == "set-snapshot-ref") {
			table.main_snapshot_id = JsonInt(doc.Root(), "snapshot-id", -1);
		} else if (action == "remove-snapshots" && MergeRemoveSnapshots(table.updates, doc.Root())) {
			continue;
		} else {
			table.updates.push_back(update);
		}
	}
	auto local = std::make_shared<LoadedTable>(*current);
	local->metadata_json = ApplyTableUpdates(current->metadata_json, updates);
	local->version = NewLocalVersion();
	local->table.changed_in_transaction = true;
	local->table.metadata = ParseTableMetadata(local->metadata_json);
	local->table.table_location = local->table.metadata.location;
	if (append) {
		local->table.pending_snapshot_ids.insert(append->snapshot_id);
		local->table.pending_row_id_manifests.insert(append->row_id_manifests.begin(), append->row_id_manifests.end());
	}
	visible = std::move(local);
}

//! What a committed expiration may delete: the files only the expired snapshots reach
//! (maintenance/expire_snapshots_cleanup.cpp PlanExpiredSnapshotFiles)
struct ExpiredSnapshotFiles {
	std::vector<std::string> data_files;
	std::vector<std::string> manifests;
	std::vector<std::string> manifest_lists;
	std::vector<std::string> statistics_files;
};

//! The manifests a snapshot lists
std::vector<std::string> SnapshotManifestPaths(Connection &connection, const IcebergSnapshot &snapshot) {
	if (snapshot.manifest_list.empty()) {
		return snapshot.manifests;
	}
	std::vector<std::string> result;
	for (auto &row : FetchAll(
	         connection.Execute("SELECT manifest_path FROM read_avro(" + SQLString(snapshot.manifest_list) + ")"))) {
		result.push_back(row[0].ToText());
	}
	return result;
}

//! The paths of the live (ADDED and EXISTING) entries of a manifest: DELETED ones are tombstones
void ReadLiveFilePaths(Connection &connection, const std::string &manifest, std::set<std::string> &paths) {
	for (auto &row : FetchAll(connection.Execute("SELECT data_file.file_path FROM read_avro(" + SQLString(manifest) +
	                                             ") WHERE status <> 2"))) {
		paths.insert(row[0].ToText());
	}
}

//! The statistics and partition statistics files of a table's metadata, by snapshot
std::vector<std::pair<int64_t, std::string>> StatisticsFiles(const std::string &metadata_json) {
	std::vector<std::pair<int64_t, std::string>> result;
	JsonDocument doc(metadata_json, "table metadata");
	for (auto key : {"statistics", "partition-statistics"}) {
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), key), index, max, entry) {
			result.emplace_back(JsonInt(entry, "snapshot-id", -1), JsonString(entry, "statistics-path"));
		}
	}
	return result;
}

ExpiredSnapshotFiles PlanExpiredSnapshotFiles(Connection &connection, const std::string &before_json,
                                              const std::vector<IcebergSnapshot> &expired_snapshots,
                                              const IcebergTableMetadata &after, const std::string &after_json) {
	ExpiredSnapshotFiles result;
	std::set<int64_t> expired_ids;
	std::set<std::string> manifest_lists;
	std::vector<std::string> candidates;
	for (auto &snapshot : expired_snapshots) {
		if (after.FindSnapshot(snapshot.snapshot_id)) {
			// the catalog kept it: nothing of it may go
			continue;
		}
		expired_ids.insert(snapshot.snapshot_id);
		if (!snapshot.manifest_list.empty()) {
			manifest_lists.insert(snapshot.manifest_list);
		}
		for (auto &path : SnapshotManifestPaths(connection, snapshot)) {
			candidates.push_back(path);
		}
	}
	if (expired_ids.empty()) {
		return result;
	}
	// everything a retained snapshot still lists stays, whichever snapshot added it
	std::set<std::string> current_manifests;
	for (auto &snapshot : after.snapshots) {
		for (auto &path : SnapshotManifestPaths(connection, snapshot)) {
			current_manifests.insert(path);
		}
	}
	std::set<std::string> manifests_to_delete;
	std::set<std::string> data_files;
	for (auto &path : candidates) {
		if (current_manifests.count(path) || !manifests_to_delete.insert(path).second) {
			continue;
		}
		ReadLiveFilePaths(connection, path, data_files);
	}
	if (!data_files.empty()) {
		std::set<std::string> live;
		for (auto &path : current_manifests) {
			ReadLiveFilePaths(connection, path, live);
		}
		for (auto &path : live) {
			data_files.erase(path);
		}
	}
	std::set<std::string> retained_statistics;
	for (auto &entry : StatisticsFiles(after_json)) {
		retained_statistics.insert(entry.second);
	}
	std::set<std::string> statistics;
	for (auto &entry : StatisticsFiles(before_json)) {
		if (expired_ids.count(entry.first) && !retained_statistics.count(entry.second)) {
			statistics.insert(entry.second);
		}
	}
	result.data_files.assign(data_files.begin(), data_files.end());
	result.manifests.assign(manifests_to_delete.begin(), manifests_to_delete.end());
	result.manifest_lists.assign(manifest_lists.begin(), manifest_lists.end());
	result.statistics_files.assign(statistics.begin(), statistics.end());
	return result;
}

//! Deletes files, logging the outcome as one batch (iceberg_transaction.cpp RemoveFilesBestEffort)
void RemoveFilesBestEffort(Context &context, const std::vector<std::string> &paths, const std::string &description) {
	if (paths.empty()) {
		return;
	}
	auto fs = context.GetFileSystem();
	std::string error;
	for (auto &path : paths) {
		try {
			fs.Remove(path);
		} catch (std::exception &ex) {
			error = ex.what();
		}
	}
	if (error.empty()) {
		context.Log(LogLevel::LOG_INFO,
		            "Iceberg Transaction Cleanup, deleted " + std::to_string(paths.size()) + " " + description + "(s)",
		            "Iceberg");
	} else {
		context.Log(LogLevel::LOG_INFO,
		            "Iceberg Transaction Cleanup, failed to delete one or more of " + std::to_string(paths.size()) +
		                " " + description + "(s): " + error,
		            "Iceberg");
	}
}

void IcebergRestTransaction::Commit(Context &context) {
	{
		std::lock_guard<std::mutex> guard(written_lock);
		commit_attempted = true;
	}
	// the expirations whose files the commit deletes, as the transaction staged them
	struct CommittedExpiration {
		std::string encoded;
		std::string name;
		std::string before_json;
		std::string before_uuid;
		std::vector<IcebergSnapshot> expired;
	};
	std::vector<CommittedExpiration> expirations;
	{
		std::lock_guard<std::mutex> guard(lock);
		for (auto &entry : pending) {
			auto &table = entry.second;
			if (table.expires && table.clean_expired_files && !table.expired_snapshots.empty() && table.base) {
				expirations.push_back({entry.first.first, table.name, table.base->metadata_json,
				                       table.base->table.metadata.table_uuid, table.expired_snapshots});
			}
		}
	}
	try {
		database.CommitTransaction(context, *this);
	} catch (Exception &error) {
		// a load during the commit may have stored the state before it
		database.ForgetChangedLoads(*this);
		ReleaseTableEntries();
		if (commit_outcome_known) {
			// as the original (IcebergTransaction::CleanupFiles), a rejected commit leaves no file referenced
			CleanupWrittenFiles(context, true);
			DropCreatedTables(context);
		}
		auto message = error.GetRawMessage().empty() ? std::string(error.what()) : error.GetRawMessage();
		throw Exception(error.GetCode(), "Failed to commit Iceberg transaction: " + message);
	}
	database.ForgetChangedLoads(*this);
	ReleaseTableEntries();
	// the catalog committed: a cleanup that fails, or is interrupted, only logs (iceberg_transaction.cpp:197-243)
	for (auto &expiration : expirations) {
		if (!database.remove_files_on_delete) {
			context.Log(LogLevel::LOG_INFO,
			            "Iceberg Snapshot Expiration, kept the files of " + std::to_string(expiration.expired.size()) +
			                " expired snapshot(s) of table \"" + expiration.name + "\": remove_files_on_delete is off",
			            "Iceberg");
			continue;
		}
		try {
			auto response =
			    Request(context, database.options,
			            database.Url("namespaces/" + expiration.encoded + "/tables/" + UrlEncode(expiration.name)),
			            true, false);
			auto after = database.ParseLoadResult(context, response.body, expiration.name, false);
			if (after->table.metadata.table_uuid != expiration.before_uuid) {
				throw InvalidConfigurationException("The table UUID changed after snapshot expiration");
			}
			// a reload that lacks a snapshot the commit retained cannot show what is still reachable
			std::set<int64_t> expired_ids;
			for (auto &snapshot : expiration.expired) {
				expired_ids.insert(snapshot.snapshot_id);
			}
			for (auto &snapshot : ParseTableMetadata(expiration.before_json).snapshots) {
				if (!expired_ids.count(snapshot.snapshot_id) &&
				    !after->table.metadata.FindSnapshot(snapshot.snapshot_id)) {
					throw InvalidConfigurationException("the reloaded metadata lacks retained snapshot " +
					                                    std::to_string(snapshot.snapshot_id));
				}
			}
			auto connection = context.Connect();
			auto files = PlanExpiredSnapshotFiles(connection, expiration.before_json, expiration.expired,
			                                      after->table.metadata, after->metadata_json);
			RemoveFilesBestEffort(context, files.data_files, "expired data file");
			RemoveFilesBestEffort(context, files.manifests, "expired manifest");
			RemoveFilesBestEffort(context, files.manifest_lists, "expired manifest list");
			RemoveFilesBestEffort(context, files.statistics_files, "expired statistics file");
		} catch (std::exception &ex) {
			context.Log(
			    LogLevel::LOG_INFO,
			    "Iceberg Snapshot Expiration, could not determine the files of the expired snapshots of table \"" +
			        expiration.name + "\", nothing deleted: " + ex.what(),
			    "Iceberg");
		}
	}
}

void IcebergRestTransaction::CleanupWrittenFiles(Context &context, bool rejected) {
	std::map<TableKey, std::vector<std::string>> files;
	{
		std::lock_guard<std::mutex> guard(written_lock);
		if ((commit_attempted && !rejected) || !database.remove_files_on_delete) {
			return;
		}
		files = std::move(written_files);
		written_files.clear();
	}
	auto fs = context.GetFileSystem();
	for (auto &table : files) {
		auto &paths = table.second;
		if (paths.empty()) {
			continue;
		}
		std::string error;
		for (auto &path : paths) {
			try {
				fs.Remove(path);
			} catch (std::exception &ex) {
				error = ex.what();
			}
		}
		if (error.empty()) {
			context.Log(LogLevel::LOG_INFO,
			            "Iceberg Transaction Cleanup, deleted " + std::to_string(paths.size()) + " data_file(s)",
			            "Iceberg");
		} else {
			context.Log(LogLevel::LOG_INFO,
			            "Iceberg Transaction Cleanup, failed to delete one or more of " + std::to_string(paths.size()) +
			                " data_file(s): " + error,
			            "Iceberg");
		}
	}
}

void IcebergRestTransaction::DropCreatedTables(Context &context) {
	auto tables = std::move(created_tables);
	created_tables.clear();
	auto &options = database.options;
	for (auto &table : tables) {
		database.ForgetLoad(TableKey(EncodeNamespace(options, table.levels), table.name));
		auto table_name = database.QualifiedName(table.levels, table.name);
		auto url =
		    database.Url("namespaces/" + EncodeNamespace(options, table.levels) + "/tables/" + UrlEncode(table.name));
		try {
			// other transactions have seen the table since it was created: it is dropped only while the catalog
			// still holds the version the create returned
			auto response = Request(context, options, url, true, true);
			if (response.missing) {
				context.Log(LogLevel::LOG_INFO,
				            "Iceberg Transaction Cleanup, did not drop table '" + table_name +
				                "': loading it returned NotFound_404",
				            "Iceberg");
				continue;
			}
			auto current = database.ParseLoadResult(context, response.body, table.name);
			if (table.metadata_location.empty() || current->metadata_location != table.metadata_location ||
			    current->table.metadata.table_uuid != table.table_uuid) {
				context.Log(LogLevel::LOG_INFO,
				            "Iceberg Transaction Cleanup, did not drop table '" + table_name +
				                "': the catalog does not report the version this transaction created",
				            "Iceberg");
				continue;
			}
			Request(context, options,
			        url + (options.purge_requested ? "?purgeRequested=true" : "?purgeRequested=false"), false, false,
			        HttpMethod::HTTP_DELETE);
			context.Log(LogLevel::LOG_INFO, "Iceberg Transaction Cleanup, dropped table '" + table_name + "'",
			            "Iceberg");
		} catch (std::exception &ex) {
			context.Log(LogLevel::LOG_INFO,
			            "Iceberg Transaction Cleanup, failed to drop table '" + table_name + "': " + ex.what(),
			            "Iceberg");
		}
	}
}

void IcebergRestTransaction::ReleaseTableEntries() {
	std::lock_guard<std::mutex> guard(entry_lock);
	for (auto &use : entry_uses) {
		use.first.first->ReleaseTableEntry(use.first.second);
	}
	entry_uses.clear();
}

//! The commit.retry.* properties of a table
struct RetryConfig {
	int64_t num_retries = 4;
	int64_t min_wait_ms = 100;
	int64_t max_wait_ms = 60 * 1000;
	int64_t total_wait_ms = 30 * 60 * 1000;

	//! The config of tables committed at once: the one that retries the most
	RetryConfig MostLenient(const RetryConfig &other) const {
		RetryConfig result;
		result.num_retries = std::max(num_retries, other.num_retries);
		result.min_wait_ms = std::min(min_wait_ms, other.min_wait_ms);
		result.max_wait_ms = std::max(max_wait_ms, other.max_wait_ms);
		result.total_wait_ms = std::max(total_wait_ms, other.total_wait_ms);
		result.min_wait_ms = std::min(result.min_wait_ms, result.max_wait_ms);
		return result;
	}
};

//! A non-negative integer table property, or `fallback` when it is not set or not valid
int64_t RetryProperty(const IcebergTableMetadata &metadata, const char *key, int64_t fallback, bool allow_zero) {
	auto entry = metadata.properties.find(key);
	if (entry == metadata.properties.end() || entry->second.empty()) {
		return fallback;
	}
	try {
		auto value = std::stoll(entry->second);
		return value < 0 || (value == 0 && !allow_zero) ? fallback : value;
	} catch (std::exception &) {
		return fallback;
	}
}

RetryConfig TableRetryConfig(const IcebergTableMetadata &metadata) {
	RetryConfig result;
	result.num_retries = RetryProperty(metadata, "commit.retry.num-retries", result.num_retries, true);
	result.min_wait_ms = RetryProperty(metadata, "commit.retry.min-wait-ms", result.min_wait_ms, false);
	result.max_wait_ms = RetryProperty(metadata, "commit.retry.max-wait-ms", result.max_wait_ms, false);
	result.total_wait_ms = RetryProperty(metadata, "commit.retry.total-timeout-ms", result.total_wait_ms, false);
	result.min_wait_ms = std::min(result.min_wait_ms, result.max_wait_ms);
	return result;
}

//! Throws unless deletes staged on `base` may be added to `now` as they are: the table asks for snapshot
//! isolation, and only appends were committed since
void VerifyDeletesReapply(const std::string &name, const IcebergTableMetadata &base, const IcebergTableMetadata &now) {
	auto scanned = base.current_snapshot_id;
	auto tip = now.current_snapshot_id;
	if (!scanned || !tip || *scanned == *tip) {
		return;
	}
	auto reapply = false;
	auto isolation = base.properties.find("write.delete.isolation-level");
	auto base_snapshot = now.FindSnapshot(*scanned);
	auto tip_snapshot = now.FindSnapshot(*tip);
	if (isolation != base.properties.end() && Lower(isolation->second) == "snapshot" && base_snapshot && tip_snapshot &&
	    base_snapshot->sequence_number && tip_snapshot->sequence_number) {
		reapply = true;
		for (auto &snapshot : now.snapshots) {
			auto sequence = snapshot.sequence_number.value_or(0);
			if (sequence > *base_snapshot->sequence_number && sequence <= *tip_snapshot->sequence_number &&
			    snapshot.operation != "append") {
				reapply = false;
			}
		}
		// a replacement can add a newer append without a parent: the tip must descend from the scanned snapshot
		std::set<int64_t> visited;
		auto ancestor = tip_snapshot;
		while (reapply && ancestor->snapshot_id != *scanned) {
			if (!ancestor->parent_snapshot_id || !visited.insert(ancestor->snapshot_id).second) {
				reapply = false;
				break;
			}
			ancestor = now.FindSnapshot(*ancestor->parent_snapshot_id);
			reapply = ancestor != nullptr;
		}
	}
	if (!reapply) {
		throw TransactionError("DELETE on \"" + name + "\" conflicts with a concurrent commit (scanned snapshot " +
		                       std::to_string(*scanned) + ", now at " + std::to_string(*tip) +
		                       "); re-run the DELETE. Set 'write.delete.isolation-level'='snapshot' "
		                       "to allow "
		                       "re-applying deletes over concurrent appends.");
	}
}

void IcebergRestDatabase::RestageAppends(Context &context, Connection &connection, IcebergRestTransaction &transaction,
                                         const TableKey &key, PendingTable &table) {
	auto incompatible = [&]() {
		return TransactionError("Table " + QualifiedName(table.levels, table.name) +
		                        " changed incompatibly while retrying commit");
	};
	auto response =
	    Request(context, options, Url("namespaces/" + key.first + "/tables/" + UrlEncode(table.name)), true, true);
	if (response.missing) {
		throw incompatible();
	}
	auto fresh = ParseLoadResult(context, response.body, table.name);
	auto &base = table.base->table.metadata;
	auto &now = fresh->table.metadata;
	if (base.table_uuid != now.table_uuid || base.current_schema_id != now.current_schema_id ||
	    base.default_spec_id != now.default_spec_id || base.default_sort_order_id != now.default_sort_order_id) {
		throw incompatible();
	}
	auto deletes = false;
	for (auto &append : table.appends) {
		// a copy-on-write DELETE that removes whole files deletes rows too
		deletes = deletes || append.delete_files > 0 || (append.removed_data_files > 0 && append.operation == "delete");
	}
	if (deletes) {
		VerifyDeletesReapply(table.name, base, now);
	}
	auto fs = context.GetFileSystem();
	// the manifests the snapshots rewrote list the files of the earlier ones with the sequence numbers and row ids
	// they had: the commits since move those
	IcebergIdentityShift shift;
	shift.pending_sequence_number = base.last_sequence_number;
	shift.sequence_delta = now.last_sequence_number - base.last_sequence_number;
	shift.pending_row_id = base.next_row_id.value_or(0);
	if (shift.pending_row_id < 0 || now.next_row_id.value_or(0) < 0) {
		throw InvalidConfigurationException("Iceberg next-row-id cannot be negative");
	}
	shift.row_id_delta = now.next_row_id.value_or(0) - shift.pending_row_id;
	if (shift.sequence_delta != 0 || shift.row_id_delta != 0) {
		std::map<std::string, std::string> moved;
		for (auto &append : table.appends) {
			for (auto &written : append.manifests) {
				if (!written.rewritten) {
					continue;
				}
				IcebergManifest manifest;
				manifest.manifest_path = written.path;
				manifest.manifest_length = written.length;
				manifest.partition_spec_id = written.partition_spec_id;
				manifest.content = written.content == 1 ? ManifestContent::DELETES : ManifestContent::DATA;
				manifest.sequence_number = written.sequence_number;
				manifest.min_sequence_number = written.min_sequence_number;
				manifest.added_snapshot_id = written.snapshot_id;
				manifest.first_row_id = written.first_row_id;
				auto entries = ReadManifestWithEntries(context, fresh->table, manifest, IcebergOptions(), &connection);
				auto write = TableWrite(now);
				write.spec = now.GetPartitionSpec(written.partition_spec_id);
				auto shifted =
				    ShiftManifestIdentities(context, connection, write, entries, written.path, written, shift);
				try {
					fs.Remove(written.path);
				} catch (std::exception &) {
				}
				moved[written.path] = shifted.path;
				written = std::move(shifted);
			}
			auto rename = [&](std::set<std::string> &paths) {
				std::set<std::string> result;
				for (auto &path : paths) {
					auto entry = moved.find(path);
					result.insert(entry == moved.end() ? path : entry->second);
				}
				paths = std::move(result);
			};
			rename(append.replaced_manifests);
			rename(append.row_id_manifests);
			for (auto &written : append.manifests) {
				auto entry = moved.find(written.replaces);
				if (entry != moved.end()) {
					written.replaces = entry->second;
				}
			}
		}
	}
	auto state = fresh;
	std::string requirement;
	table.updates.clear();
	for (auto &append : table.appends) {
		auto rejected_list = append.manifest_list;
		auto rejected_v4 = std::move(append.v4_written);
		append.v4_written.clear();
		std::pair<std::string, std::vector<std::string>> staged;
		try {
			staged = SnapshotUpdates(context, connection, table.name, state->table, append);
		} catch (...) {
			transaction.AddWrittenFiles(key, append.v4_written);
			throw;
		}
		// the root manifest and leaves of the rejected attempt are not referenced
		transaction.ReplaceWrittenFiles(key, rejected_v4, append.v4_written);
		if (!rejected_v4.empty()) {
			for (auto &path : rejected_v4) {
				try {
					fs.Remove(path);
				} catch (std::exception &) {
				}
			}
		} else {
			try {
				fs.Remove(rejected_list);
			} catch (std::exception &) {
			}
		}
		if (requirement.empty()) {
			requirement = staged.first;
		}
		auto next = std::make_shared<LoadedTable>(*state);
		next->metadata_json = ApplyTableUpdates(state->metadata_json, staged.second);
		next->version = NewLocalVersion();
		next->table.changed_in_transaction = true;
		next->table.metadata = ParseTableMetadata(next->metadata_json);
		next->table.table_location = next->table.metadata.location;
		state = std::move(next);
		table.updates.push_back(staged.second[0]);
		table.main_snapshot_id = append.snapshot_id;
	}
	table.requirements = {"{\"type\": \"assert-table-uuid\", \"uuid\": " + JsonQuote(now.table_uuid) + "}", requirement,
	                      SchemaRequirement(now)};
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.tables[key] = std::move(state);
}

//! Adds the requirements the updates of a table need, as Iceberg's UpdateRequirements derives them: they are only
//! valid on top of the state of the table the transaction started from
void AddUpdateRequirements(PendingTable &table) {
	if (table.assert_create || !table.base) {
		return;
	}
	auto &base = table.base->table.metadata;
	auto add = [&](const char *type, const char *field, int64_t value) {
		if (table.requirement_types.insert(type).second) {
			table.requirements.push_back("{\"type\": \"" + std::string(type) + "\", \"" + field +
			                             "\": " + std::to_string(value) + "}");
		}
	};
	for (auto &update : table.updates) {
		JsonDocument doc(update, "table update");
		auto action = JsonString(doc.Root(), "action");
		if (action == "set-current-schema") {
			add("assert-current-schema-id", "current-schema-id", base.current_schema_id);
		} else if (action == "add-schema") {
			add("assert-last-assigned-field-id", "last-assigned-field-id", base.last_column_id);
		} else if (action == "add-spec") {
			add("assert-last-assigned-partition-id", "last-assigned-partition-id", base.last_partition_id);
		} else if (action == "set-default-spec") {
			add("assert-default-spec-id", "default-spec-id", base.default_spec_id);
		} else if (action == "set-default-sort-order") {
			add("assert-default-sort-order-id", "default-sort-order-id", base.default_sort_order_id);
		}
	}
}

//! The CreateViewRequest of a view a transaction created, as the original's (iceberg_rest_commit.cpp)
std::string CreateViewRequest(const std::string &name, const IcebergRestTransaction::CreatedView &view) {
	auto now_ms =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
	        .count();
	return "{\"name\": " + JsonQuote(name) + ", \"schema\": " + view.schema_json +
	       ", \"view-version\": {\"version-id\": 1, \"timestamp-ms\": " + std::to_string(now_ms) +
	       ", \"schema-id\": 0, \"summary\": {\"engine-name\": \"DuckDB\"}, \"default-namespace\": " +
	       NamespaceJSON(view.levels) + ", \"representations\": [{\"type\": \"sql\", \"sql\": " + JsonQuote(view.sql) +
	       ", \"dialect\": \"duckdb\"}]}, \"properties\": {}}";
}

void IcebergRestDatabase::ForgetChangedLoads(IcebergRestTransaction &transaction) {
	if (transaction.change == IcebergRestTransaction::Change::NONE) {
		return;
	}
	for (auto &entry : transaction.tables) {
		ForgetLoad(entry.first);
	}
	for (auto &entry : transaction.pending) {
		ForgetLoad(entry.first);
	}
	ForgetLoad(transaction.changed_table);
	if (transaction.change == IcebergRestTransaction::Change::RENAME) {
		ForgetLoad(TableKey(transaction.changed_table.first, transaction.new_name));
	}
}

void IcebergRestDatabase::CommitTransaction(Context &context, IcebergRestTransaction &transaction) {
	ForgetChangedLoads(transaction);
	// a parent namespace is created before its children, and dropped after them
	auto by_depth = [](const std::map<std::string, std::vector<std::string>> &schemas) {
		std::vector<std::pair<std::string, std::vector<std::string>>> result(schemas.begin(), schemas.end());
		std::stable_sort(result.begin(), result.end(),
		                 [](const std::pair<std::string, std::vector<std::string>> &lhs,
		                    const std::pair<std::string, std::vector<std::string>> &rhs) {
			                 return lhs.second.size() < rhs.second.size();
		                 });
		return result;
	};
	for (auto &schema : by_depth(transaction.created_schemas)) {
		auto body = "{\"namespace\": " + NamespaceJSON(schema.second) + ", \"properties\": {}}";
		try {
			auto response =
			    Request(context, options, Url("namespaces"), false, false, HttpMethod::HTTP_POST, body, true);
			// another client created the namespace since: IF NOT EXISTS keeps it; some catalogs answer other
			// conflicts with a 409 too, so the namespace has to exist
			if (response.conflict) {
				if (!VerifySchema(context, schema.first, schema.second)) {
					throw IOException(response.body);
				}
				if (!transaction.keep_existing_schemas.count(schema.first)) {
					throw CatalogError("Schema with name \"" + schema.first + "\" already exists");
				}
			}
		} catch (HTTPException &error) {
			// some catalogs only create a nested namespace inside an existing parent
			if (error.GetStatusCode() == 404 && schema.second.size() > 1) {
				std::vector<std::string> parent(schema.second.begin(), schema.second.end() - 1);
				auto parent_name = JoinLevels(parent);
				if (!VerifySchema(context, parent_name, parent)) {
					throw CatalogError("Cannot create schema \"" + schema.first + "\": parent schema \"" + parent_name +
					                   "\" does not exist");
				}
			}
			throw;
		}
		SetSchemaState(schema.first, SchemaState::EXISTS);
		SetNamedNestedSchema(schema.first, schema.second, true);
	}
	for (auto &schema : transaction.schema_properties) {
		std::string updates, removals;
		for (auto &property : schema.second.second) {
			if (property.second) {
				updates +=
				    (updates.empty() ? "" : ", ") + JsonQuote(property.first) + ": " + JsonQuote(*property.second);
			} else {
				removals += (removals.empty() ? "" : ", ") + JsonQuote(property.first);
			}
		}
		Request(context, options, Url("namespaces/" + EncodeNamespace(options, schema.second.first) + "/properties"),
		        false, false, HttpMethod::HTTP_POST,
		        "{\"removals\": [" + removals + "], \"updates\": {" + updates + "}}");
	}
	switch (transaction.change) {
	case IcebergRestTransaction::Change::UPDATE: {
		RetryConfig retry;
		auto retryable = true;
		int64_t waited_ms = 0;
		int64_t previous_wait_ms = 0;
		std::mt19937_64 random(std::random_device {}());
		for (idx_t attempt = 0;; attempt++) {
			std::vector<std::pair<const PendingTable *, std::string>> changes;
			auto creates = false;
			for (auto &entry : transaction.pending) {
				auto &table = entry.second;
				auto updates = table.updates;
				if (table.main_snapshot_id) {
					updates.push_back("{\"action\": \"set-snapshot-ref\", \"ref-name\": "
					                  "\"main\", \"type\": "
					                  "\"branch\", \"snapshot-id\": " +
					                  std::to_string(*table.main_snapshot_id) + "}");
				}
				if (updates.empty() && !table.assert_create) {
					continue;
				}
				// Nessie ignores the removal of main: without a new snapshot the old rows would stay, under the new
				// schema
				if (nessie && table.replaces && table.replaced_snapshot_id && !table.main_snapshot_id) {
					throw NotImplementedException(
					    "Nessie cannot commit CREATE OR REPLACE TABLE without a new snapshot because it does not "
					    "support removing the current snapshot. Use CREATE OR REPLACE TABLE AS SELECT (with WHERE "
					    "false for an empty replacement) or insert into the replacement in the same transaction.");
				}
				creates = creates || table.assert_create;
				if (attempt == 0) {
					AddUpdateRequirements(entry.second);
					retryable = retryable && !table.assert_create && table.append_only && !table.appends.empty() &&
					            !transaction.merged_tables.count(entry.first);
					// a copy-on-write rewrite of part of a file wrote its kept rows for the state it read
					for (auto &append : table.appends) {
						retryable = retryable && !append.partial_rewrite;
					}
					auto config = TableRetryConfig(transaction.GetState(entry.first, table.base)->table.metadata);
					retry = changes.empty() ? config : retry.MostLenient(config);
				}
				auto requirements = table.assert_create ? std::vector<std::string> {"{\"type\": \"assert-create\"}"}
				                                        : table.requirements;
				std::string requirement_list, update_list;
				for (auto &requirement : requirements) {
					requirement_list += (requirement_list.empty() ? "" : ", ") + requirement;
				}
				for (auto &update : updates) {
					update_list += (update_list.empty() ? "" : ", ") + update;
				}
				changes.emplace_back(&table, "{\"identifier\": {\"namespace\": " + NamespaceJSON(table.levels) +
				                                 ", \"name\": " + JsonQuote(table.name) + "}, \"requirements\": [" +
				                                 requirement_list + "], \"updates\": [" + update_list + "]}");
			}
			if (changes.empty()) {
				break;
			}
			RestResponse response;
			transaction.commit_outcome_known = false;
			// as the original (IcebergRestCommit::CommitOutcomeUnknown), only a 4xx status rejects the commit
			auto send_commit = [&](const std::string &url, const std::string &body) {
				try {
					return Request(context, options, url, false, false, HttpMethod::HTTP_POST, body, true,
					               std::string(), true);
				} catch (HTTPException &error) {
					auto status = error.GetStatusCode();
					transaction.commit_outcome_known = status && *status >= 400 && *status < 500;
					throw;
				}
			};
			if (multi_table_commit && !creates) {
				std::string list;
				for (auto &change : changes) {
					list += (list.empty() ? "" : ", ") + change.second;
				}
				response = send_commit(Url("transactions/commit"), "{\"table-changes\": [" + list + "]}");
			} else if (changes.size() == 1) {
				auto &table = *changes[0].first;
				response = send_commit(
				    Url("namespaces/" + EncodeNamespace(options, table.levels) + "/tables/" + UrlEncode(table.name)),
				    changes[0].second);
			} else {
				transaction.commit_outcome_known = true;
				throw TransactionError("Iceberg REST Catalog cannot commit this "
				                       "transaction atomically because it "
				                       "would require multiple table commit requests "
				                       "without atomic multi-table "
				                       "commit support");
			}
			transaction.commit_outcome_known = true;
			if (!response.conflict) {
				break;
			}
			if (!retryable || attempt >= static_cast<idx_t>(retry.num_retries)) {
				throw TransactionError(response.body);
			}
			// decorrelated jitter: between the minimum and three times the previous wait
			auto low = retry.min_wait_ms;
			auto high = std::min(
			    retry.max_wait_ms,
			    std::max(low, previous_wait_ms > retry.max_wait_ms / 3 ? retry.max_wait_ms : previous_wait_ms * 3));
			auto wait_ms = low + static_cast<int64_t>(random() % static_cast<uint64_t>(high - low + 1));
			if (waited_ms + wait_ms > retry.total_wait_ms) {
				throw TransactionError(response.body);
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));
			waited_ms += wait_ms;
			previous_wait_ms = wait_ms;
			// the snapshots are staged again on the table as the catalog has it now
			transaction.manifest_lists.Clear();
			auto connection = context.Connect();
			for (auto &entry : transaction.pending) {
				if (!entry.second.appends.empty()) {
					RestageAppends(context, connection, transaction, entry.first, entry.second);
				}
			}
		}
		break;
	}
	case IcebergRestTransaction::Change::DROP: {
		auto url = Url("namespaces/" + transaction.changed_table.first + "/tables/" +
		               UrlEncode(transaction.changed_table.second));
		url += options.purge_requested ? "?purgeRequested=true" : "?purgeRequested=false";
		Request(context, options, url, false, false, HttpMethod::HTTP_DELETE);
		break;
	}
	case IcebergRestTransaction::Change::RENAME: {
		auto identifier = [&](const std::string &name) {
			return "{\"namespace\": " + NamespaceJSON(transaction.changed_levels) + ", \"name\": " + JsonQuote(name) +
			       "}";
		};
		auto body = "{\"source\": " + identifier(transaction.changed_table.second) +
		            ", \"destination\": " + identifier(transaction.new_name) + "}";
		Request(context, options, Url("tables/rename"), false, false, HttpMethod::HTTP_POST, body);
		break;
	}
	case IcebergRestTransaction::Change::NONE:
		break;
	}
	// as the original (IcebergRestCommit::Run), the views are dropped, then created, after the tables
	for (auto &view : transaction.deleted_views) {
		Request(context, options, Url("namespaces/" + view.first + "/views/" + UrlEncode(view.second)), false, false,
		        HttpMethod::HTTP_DELETE);
	}
	for (auto &view : transaction.created_views) {
		Request(context, options, Url("namespaces/" + view.first.first + "/views"), false, false, HttpMethod::HTTP_POST,
		        CreateViewRequest(view.first.second, view.second));
	}
	auto dropped = by_depth(transaction.dropped_schemas);
	for (auto schema = dropped.rbegin(); schema != dropped.rend(); ++schema) {
		Request(context, options, Url("namespaces/" + EncodeNamespace(options, schema->second)), false, false,
		        HttpMethod::HTTP_DELETE);
		SetSchemaState(schema->first, SchemaState::ASSUMED);
		SetNamedNestedSchema(schema->first, schema->second, false);
		RetireSchemaEntries(schema->second);
	}
}

//! The member of an array of objects whose `key` is `id`
yyjson_val *FindById(yyjson_val *array, const char *key, int64_t id) {
	size_t index, max;
	yyjson_val *entry;
	yyjson_arr_foreach(array, index, max, entry) {
		if (JsonInt(entry, key, -1) == id) {
			return entry;
		}
	}
	throw IOException(std::string("The staged table metadata has no entry with ") + key + " " + std::to_string(id));
}

//! The updates that create a staged table: its schema, spec, sort order, location and properties as staged
std::vector<std::string> CreateTableUpdates(const std::string &metadata_json) {
	JsonDocument doc(metadata_json, "staged table metadata");
	auto root = doc.Root();
	auto schema = FindById(yyjson_obj_get(root, "schemas"), "schema-id", JsonInt(root, "current-schema-id", 0));
	auto spec = FindById(yyjson_obj_get(root, "partition-specs"), "spec-id", JsonInt(root, "default-spec-id", 0));
	auto order = FindById(yyjson_obj_get(root, "sort-orders"), "order-id", JsonInt(root, "default-sort-order-id", 0));
	std::string properties;
	size_t index, max;
	yyjson_val *key, *value;
	yyjson_obj_foreach(yyjson_obj_get(root, "properties"), index, max, key, value) {
		if (std::string(yyjson_get_str(key)) != "format-version") {
			properties += (properties.empty() ? "" : ", ") + JsonWrite(key) + ": " + JsonWrite(value);
		}
	}
	return {"{\"action\": \"assign-uuid\", \"uuid\": " + JsonQuote(JsonString(root, "table-uuid")) + "}",
	        "{\"action\": \"upgrade-format-version\", \"format-version\": " +
	            std::to_string(JsonInt(root, "format-version", 2)) + "}",
	        "{\"action\": \"add-schema\", \"schema\": " + JsonWrite(schema) +
	            ", \"last-column-id\": " + std::to_string(JsonInt(root, "last-column-id", 0)) + "}",
	        "{\"action\": \"set-current-schema\", \"schema-id\": -1}",
	        "{\"action\": \"add-spec\", \"spec\": " + JsonWrite(spec) + "}",
	        "{\"action\": \"set-default-spec\", \"spec-id\": -1}",
	        "{\"action\": \"add-sort-order\", \"sort-order\": " + JsonWrite(order) + "}",
	        "{\"action\": \"set-default-sort-order\", \"sort-order-id\": -1}",
	        "{\"action\": \"set-location\", \"location\": " + JsonQuote(JsonString(root, "location")) + "}",
	        "{\"action\": \"set-properties\", \"updates\": {" + properties + "}}"};
}

//! Whether a type is, or nests, a VARCHAR with a collation
static bool HasCollation(const LogicalType &type) {
	switch (type.GetTypeId()) {
	case LogicalTypeId::VARCHAR:
		return type.GetParamCount() > 0;
	case LogicalTypeId::LIST:
		return HasCollation(type.GetListChildType());
	case LogicalTypeId::ARRAY:
		return HasCollation(type.GetArrayChildType());
	case LogicalTypeId::MAP:
		return HasCollation(type.GetMapKeyType()) || HasCollation(type.GetMapValueType());
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
			if (HasCollation(type.GetStructChildType(i))) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

std::vector<std::string> SchemaChangeUpdates(const IcebergTableMetadata &metadata, IcebergSchema schema,
                                             int32_t last_column_id);
int32_t AssignReplacementFieldIds(IcebergSchema &schema, const IcebergTableMetadata &metadata);
std::vector<std::string> PartitionSpecUpdates(const IcebergTableMetadata &metadata,
                                              const std::vector<std::string> &keys, const IcebergSchema &schema);
std::vector<std::string> SortOrderUpdates(Context &context, const IcebergTableMetadata &metadata,
                                          const std::vector<std::string> &keys, const IcebergSchema &schema);

//! The options of a CREATE OR REPLACE TABLE of a table that exists: its format version can only be upgraded, its
//! location cannot change, and its properties are set on top of those it has
struct ReplaceOptions {
	int32_t format_version = 2;
	std::map<std::string, std::string> properties;
};

ReplaceOptions ParseReplaceOptions(Context &context, const IcebergTableMetadata &metadata, const std::string &name,
                                   const std::vector<std::pair<std::string, Value>> &options) {
	auto &factory = context.GetFactory();
	ReplaceOptions result;
	result.format_version = metadata.format_version;
	for (auto &option : options) {
		if (option.second.IsNull()) {
			throw BinderException("NULL is not supported as a valid option for '" + option.first + "'");
		}
	}
	for (auto &option : options) {
		if (Lower(option.first) != "format-version") {
			continue;
		}
		auto version = option.second.Cast(factory, factory.ParseType("INTEGER")).Get<int32_t>();
		if (version < 1) {
			throw InvalidInputException("The lowest supported iceberg version is 1!");
		}
		if (version > MAX_ICEBERG_FORMAT_VERSION) {
			throw InvalidInputException("The highest supported iceberg version is " +
			                            std::to_string(MAX_ICEBERG_FORMAT_VERSION) + "!");
		}
		if (version < metadata.format_version) {
			throw InvalidInputException("Cannot replace table '" + name + "' with format-version " +
			                            std::to_string(version) + ": the table uses format-version " +
			                            std::to_string(metadata.format_version) + ", which cannot be downgraded");
		}
		result.format_version = version;
	}
	auto trim = [](std::string location) {
		while (!location.empty() && location.back() == '/') {
			location.pop_back();
		}
		return location;
	};
	for (auto &option : options) {
		if (Lower(option.first) == "location" && trim(option.second.ToText()) != trim(metadata.location)) {
			throw NotImplementedException("CREATE OR REPLACE TABLE cannot change the location of table '" + name + "'");
		}
	}
	for (auto &option : options) {
		auto lower = Lower(option.first);
		if (lower == "format-version" || lower == "location") {
			continue;
		}
		VerifyNotReservedProperty(option.first, "CREATE OR REPLACE TABLE ... WITH");
		result.properties[option.first] = option.second.ToText();
	}
	return result;
}

//! The table a CREATE TABLE ... AS creates in place of one that exists, as a CREATE OR REPLACE does: the format
//! version and properties of the table it replaces, and the ids of its fields
IcebergSchema ReplacementWriteSchema(Context &context, const IcebergTableMetadata &metadata, const std::string &name,
                                     ModifyPlanInput &input, const std::vector<std::string> &names,
                                     const std::vector<LogicalType> &types,
                                     std::map<std::string, std::string> &properties) {
	auto options = ParseReplaceOptions(context, metadata, name, input.GetOptions());
	properties = metadata.properties;
	for (auto &property : options.properties) {
		properties[property.first] = property.second;
	}
	int32_t last_column_id = 0;
	auto schema = BuildIcebergSchema(names, types, options.format_version, last_column_id);
	AssignReplacementFieldIds(schema, metadata);
	return schema;
}

VirtualTableEntry &IcebergRestSchema::CreateTable(TableCreateInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	// a CREATE TABLE AS creates the table while other operators of the statement may change tables of the transaction
	std::lock_guard<std::mutex> update_guard(transaction.update_lock);
	auto name = GetRestDatabase().FoldIdentifier(std::string(input.GetName()));
	if (input.GetConstraintCount() > 0) {
		throw NotImplementedException("Only NOT NULL constraints are supported for Iceberg tables");
	}
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		if (input.GetColumnGenerated(i)) {
			throw NotImplementedException("Generated columns are not supported for Iceberg tables");
		}
		if (input.GetColumnCompression(i)) {
			throw NotImplementedException("Column compression is not supported for Iceberg tables");
		}
		if (HasCollation(input.GetColumnType(i))) {
			throw NotImplementedException("Column collations are not supported for Iceberg tables");
		}
		names.emplace_back(input.GetColumnName(i));
		types.push_back(input.GetColumnType(i));
	}
	{
		auto schema_name = key;
		bool created;
		{
			std::lock_guard<std::mutex> guard(transaction.lock);
			created = transaction.created_schemas.count(schema_name) > 0;
		}
		if (!created && GetRestDatabase().GetSchemaState(schema_name) == IcebergRestDatabase::SchemaState::MISSING) {
			throw InvalidInputException("Schema with name \"" + schema_name + "\" does not exist");
		}
	}
	auto &database = GetRestDatabase();
	TableKey key(encoded, name);
	if (input.IsReplace()) {
		std::shared_ptr<LoadedTable> replaced;
		{
			std::lock_guard<std::mutex> guard(transaction.lock);
			auto renamed = transaction.change == IcebergRestTransaction::Change::RENAME &&
			               key == TableKey(transaction.changed_table.first, transaction.new_name);
			if (transaction.removed.count(key) || renamed) {
				throw NotImplementedException("Cannot replace Iceberg table '" + name +
				                              "' that was dropped or renamed in the same transaction");
			}
			// the drop of the table this replaces came first, unless there is none and the table is created
			auto entry = transaction.replacing.find(key);
			if (entry != transaction.replacing.end()) {
				replaced = entry->second;
				transaction.replacing.erase(entry);
			}
		}
		if (replaced) {
			return ReplaceTable(input, transaction, replaced, names, types);
		}
	}
	auto options = ParseCreateOptions(context, input.GetOptions());
	int32_t last_column_id = 0;
	auto iceberg_schema = BuildIcebergSchema(names, types, options.format_version, last_column_id);
	for (idx_t i = 0; i < iceberg_schema.columns.size(); i++) {
		auto &column = iceberg_schema.columns[i];
		column.required = input.IsColumnNotNull(i);
		if (auto default_sql = input.GetColumnDefault(i)) {
			SetColumnDefaults(context, column, std::string(*default_sql), options.format_version, true);
		}
	}
	auto spec = BuildPartitionSpec(input.GetKeys(TableClause::PARTITIONED_BY), iceberg_schema, 0, 1000);
	auto sort_keys = input.GetKeys(TableClause::SORTED_BY);
	auto properties = "\"format-version\": \"" + std::to_string(options.format_version) + "\"";
	for (auto &property : options.properties) {
		properties += ", " + JsonQuote(property.first) + ": " + JsonQuote(property.second);
	}
	auto body = "{\"name\": " + JsonQuote(name) + ", \"schema\": " + SchemaToJSON(iceberg_schema) +
	            ", \"partition-spec\": " + PartitionSpecJSON(spec) + ", \"write-order\": " +
	            ClientSortOrderJSON(context, sort_keys, iceberg_schema, sort_keys.empty() ? 0 : 1) +
	            ", \"properties\": {" + properties + "}" +
	            (options.location.empty() ? std::string() : ", \"location\": " + JsonQuote(options.location)) + "}";
	auto stage = database.options.stage_create_tables;
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		if (transaction.removed.count(key)) {
			throw NotImplementedException("Cannot create table deleted within a transaction: " +
			                              database.QualifiedName(levels, name));
		}
		transaction.CheckChange(key, false, stage);
	}
	body.insert(body.size() - 1, std::string(", \"stage-create\": ") + (stage ? "true" : "false"));
	auto response = Request(context, database.options, database.Url("namespaces/" + encoded + "/tables"), true, false,
	                        HttpMethod::HTTP_POST, body);
	auto loaded = database.ParseLoadResult(context, response.body, name);
	if (!stage) {
		// as the original (OnTableCreated), the table the catalog holds already is cached for other transactions
		database.StoreCreatedLoad(key, response.body, *loaded);
		// the catalog holds the table already: a transaction that doesn't commit drops it again
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.created_tables.push_back(
		    {levels, name, loaded->metadata_location, loaded->table.metadata.table_uuid});
		// as the original (iceberg_table_set.cpp), the commit sends the create updates, with the requirements of the
		// state the catalog created
		if (!database.options.skip_create_table_metadata_updates) {
			auto &table = transaction.pending[key];
			transaction.change = IcebergRestTransaction::Change::UPDATE;
			table.levels = levels;
			table.name = name;
			table.base = loaded;
			table.append_only = false;
			table.requirements.push_back(
			    "{\"type\": \"assert-table-uuid\", \"uuid\": " + JsonQuote(loaded->table.metadata.table_uuid) + "}");
			table.requirement_types.insert("assert-table-uuid");
			table.updates = CreateTableUpdates(loaded->metadata_json);
		}
	}
	if (stage) {
		// the transaction creates the staged table when it commits, with the metadata the catalog staged
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto &table = transaction.pending[key];
		transaction.change = IcebergRestTransaction::Change::UPDATE;
		table.levels = levels;
		table.name = name;
		table.assert_create = true;
		table.updates = CreateTableUpdates(loaded->metadata_json);
	}
	database.CacheTable(transaction, *this, name, loaded);
	return GetTableEntry(context, transaction, name, loaded, IcebergOptions());
}

VirtualTableEntry &IcebergRestSchema::ReplaceTable(TableCreateInput &input, IcebergRestTransaction &transaction,
                                                   const std::shared_ptr<LoadedTable> &replaced,
                                                   const std::vector<std::string> &names,
                                                   const std::vector<LogicalType> &types) {
	auto &context = input.GetContext();
	auto &database = GetRestDatabase();
	auto name = database.FoldIdentifier(std::string(input.GetName()));
	auto &metadata = replaced->table.metadata;
	TableKey key(encoded, name);
	{
		// the updates staged before would be committed with the replacement, or replay the rows it replaces
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto pending = transaction.pending.find(key);
		if (pending != transaction.pending.end() &&
		    (pending->second.assert_create || !pending->second.updates.empty() || pending->second.main_snapshot_id ||
		     !pending->second.appends.empty())) {
			throw NotImplementedException("Cannot replace Iceberg table '" + name +
			                              "' that has pending updates in the same transaction. Commit or rollback the "
			                              "transaction before replacing the table.");
		}
	}
	auto options = ParseReplaceOptions(context, metadata, name, input.GetOptions());
	// the new definition is laid out as for a table of the format version it ends up with
	auto layout = metadata;
	layout.format_version = options.format_version;
	int32_t last_column_id = 0;
	auto schema = BuildIcebergSchema(names, types, options.format_version, last_column_id);
	for (idx_t i = 0; i < schema.columns.size(); i++) {
		auto &column = schema.columns[i];
		column.required = input.IsColumnNotNull(i);
		if (auto default_sql = input.GetColumnDefault(i)) {
			SetColumnDefaults(context, column, std::string(*default_sql), options.format_version, true);
		}
	}
	last_column_id = AssignReplacementFieldIds(schema, metadata);
	std::vector<std::string> updates;
	if (options.format_version > metadata.format_version) {
		updates.push_back("{\"action\": \"upgrade-format-version\", \"format-version\": " +
		                  std::to_string(options.format_version) + "}");
	}
	for (auto &update : SchemaChangeUpdates(layout, schema, last_column_id)) {
		updates.push_back(std::move(update));
	}
	// the partitioning and sort order are those of the statement, not carried over from the table
	auto adds_spec = false;
	for (auto &update : PartitionSpecUpdates(layout, input.GetKeys(TableClause::PARTITIONED_BY), schema)) {
		adds_spec = adds_spec || StartsWith(update, "{\"action\": \"add-spec\"");
		updates.push_back(std::move(update));
	}
	for (auto &update : SortOrderUpdates(context, layout, input.GetKeys(TableClause::SORTED_BY), schema)) {
		updates.push_back(std::move(update));
	}
	if (!options.properties.empty()) {
		std::string properties;
		for (auto &property : options.properties) {
			properties +=
			    (properties.empty() ? "" : ", ") + JsonQuote(property.first) + ": " + JsonQuote(property.second);
		}
		updates.push_back("{\"action\": \"set-properties\", \"updates\": {" + properties + "}}");
	}
	// the rows of the table are gone: only a snapshot the transaction adds sets main again
	updates.push_back("{\"action\": \"remove-snapshot-ref\", \"ref-name\": \"main\"}");
	auto requirement = [](const char *type, const char *field, int64_t value) {
		return "{\"type\": \"" + std::string(type) + "\", \"" + field + "\": " + std::to_string(value) + "}";
	};
	// the files of the replacement are laid out for the table as it is now
	std::vector<std::string> requirements {
	    "{\"type\": \"assert-ref-snapshot-id\", \"ref\": \"main\", \"snapshot-id\": " +
	        (metadata.current_snapshot_id ? std::to_string(*metadata.current_snapshot_id) : std::string("null")) + "}",
	    requirement("assert-current-schema-id", "current-schema-id", metadata.current_schema_id),
	    requirement("assert-last-assigned-field-id", "last-assigned-field-id", metadata.last_column_id),
	    requirement("assert-default-spec-id", "default-spec-id", metadata.default_spec_id),
	    requirement("assert-default-sort-order-id", "default-sort-order-id", metadata.default_sort_order_id)};
	if (adds_spec) {
		requirements.push_back(
		    requirement("assert-last-assigned-partition-id", "last-assigned-partition-id", metadata.last_partition_id));
	}
	transaction.StageUpdates(*this, name, replaced, requirements, updates);
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto &pending = transaction.pending[key];
		pending.replaces = true;
		pending.replaced_snapshot_id = metadata.current_snapshot_id;
	}
	auto visible = database.LoadTable(context, transaction, *this, name);
	return GetTableEntry(context, transaction, name, visible ? visible : replaced, IcebergOptions());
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
	// the plan cannot tell an OR REPLACE: a table of the name that exists is the one the statement replaces, or the
	// statement fails or does nothing once it runs
	auto table_name = GetRestDatabase().FoldIdentifier(std::string(input.GetTableName()));
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto existing = GetRestDatabase().LoadTable(context, transaction, *this, table_name);
	if (existing) {
		// a replacement keeps the format version of the table, not the default for new tables
		bool explicit_version = false;
		for (auto &option : input.GetOptions()) {
			explicit_version = explicit_version || Lower(option.first) == "format-version";
		}
		if (!explicit_version) {
			options.format_version = existing->table.metadata.format_version;
		}
	}
	auto schema = BuildIcebergSchema(names, types, options.format_version, last_column_id);
	auto properties = options.properties;
	if (existing) {
		schema = ReplacementWriteSchema(context, existing->table.metadata, table_name, input, names, types, properties);
	}
	auto spec = BuildPartitionSpec(input.GetKeys(TableClause::PARTITIONED_BY), schema, 0, 1000);
	// the table has no location yet: the begin of the modification sets the path
	// once the catalog created it
	PlanWrite(input, schema, spec, properties, "iceberg-table-location-of-create-table-as", true);
	std::vector<std::string> sort_keys;
	for (auto &key : input.GetKeys(TableClause::SORTED_BY)) {
		sort_keys.emplace_back(key);
	}
	if (!sort_keys.empty()) {
		JsonDocument doc(ClientSortOrderJSON(context, sort_keys, schema, 1), "sort order");
		IcebergSortOrder order;
		size_t index, max;
		yyjson_val *field;
		yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "fields"), index, max, field) {
			order.source_ids.push_back(static_cast<int32_t>(JsonInt(field, "source-id", -1)));
			order.transforms.push_back(JsonString(field, "transform"));
			order.directions.push_back(JsonString(field, "direction"));
			order.null_orders.push_back(JsonString(field, "null-order"));
		}
		auto order_by = SortOrderBy(order, schema);
		if (!order_by.empty()) {
			input.SetOrderBy(order_by);
		}
	}
}

void IcebergRestSchema::DropTable(VirtualTableEntry &table, TableDropInput &input) {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto &rest_table = table.Cast<IcebergRestTable>();
	auto &database = GetRestDatabase();
	TableKey key(encoded, rest_table.name);
	if (input.IsReplace()) {
		// the create that follows replaces the table in place, keeping its UUID, location and history
		auto loaded = database.LoadTable(context, transaction, *this, rest_table.name);
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.replacing[key] = loaded ? loaded : rest_table.loaded;
		return;
	}
	if (input.IsCascade()) {
		throw NotImplementedException("DROP TABLE <table_name> CASCADE is not supported for Iceberg tables currently");
	}
	if (auto state = transaction.GetState(key, rest_table.loaded)) {
		RequireWritableVersion(state->table.metadata);
	}
	// the transaction drops the table when it commits
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.CheckChange(key, true);
	transaction.change = IcebergRestTransaction::Change::DROP;
	transaction.changed_table = key;
	transaction.changed_levels = levels;
	transaction.tables[key] = nullptr;
	transaction.removed.insert(key);
}

//===--------------------------------------------------------------------===//
// Views: loaded from the catalog's view endpoints, created and dropped when the
// transaction commits, as the original's (IcebergTableSet, IcebergSchemaEntry)
//===--------------------------------------------------------------------===//
//! The names of a query's columns made unique as DuckDB makes those of a result (QueryResult::DeduplicateColumns):
//! a repeated name gets "_<n>"
void DeduplicateNames(std::vector<std::string> &names) {
	std::map<std::string, idx_t> counts;
	for (auto &name : names) {
		auto found = counts.find(Lower(name));
		if (found == counts.end()) {
			counts[Lower(name)]++;
			continue;
		}
		auto base = name;
		auto renamed = base + "_" + std::to_string(found->second);
		while (counts.count(Lower(renamed))) {
			counts[Lower(base)]++;
			renamed = base + "_" + std::to_string(counts[Lower(base)]);
		}
		name = renamed;
		counts[Lower(renamed)]++;
	}
}

std::set<std::string> IcebergRestSchema::ListViewNames(Context &context, IcebergRestTransaction &transaction) {
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto listed = transaction.listed_views.find(encoded);
		if (listed != transaction.listed_views.end()) {
			return listed->second;
		}
		// the catalog has no schema the transaction creates yet
		if (transaction.created_schemas.count(key)) {
			return std::set<std::string>();
		}
	}
	auto &database = GetRestDatabase();
	std::set<std::string> names;
	if (database.list_views) {
		try {
			std::string page_token;
			do {
				auto url = database.Url("namespaces/" + encoded + "/views");
				if (!page_token.empty()) {
					url += "?pageToken=" + UrlEncode(page_token);
				}
				JsonDocument doc(Request(context, database.options, url).body, "view list");
				size_t index, max;
				yyjson_val *entry;
				yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "identifiers"), index, max, entry) {
					names.insert(JsonString(entry, "name"));
				}
				page_token = JsonString(doc.Root(), "next-page-token");
			} while (!page_token.empty());
		} catch (HTTPException &error) {
			// as the original, a refused view listing lists no views
			if (error.GetStatusCode() != 403) {
				throw;
			}
			names.clear();
			context.Log(LogLevel::LOG_WARNING,
			            "Iceberg catalog refused a listing: " +
			                (error.GetRawMessage().empty() ? std::string(error.what()) : error.GetRawMessage()));
		}
	}
	std::lock_guard<std::mutex> guard(transaction.lock);
	return transaction.listed_views.emplace(encoded, std::move(names)).first->second;
}

VirtualViewEntry *IcebergRestSchema::FindView(Context &context, IcebergRestTransaction &transaction,
                                              const std::string &name) {
	TableKey view_key(encoded, name);
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		if (transaction.deleted_views.count(view_key)) {
			return nullptr;
		}
		auto cached = transaction.views.find(view_key);
		if (cached != transaction.views.end()) {
			return cached->second;
		}
	}
	auto &database = GetRestDatabase();
	if (!database.load_views) {
		return nullptr;
	}
	// as a table lookup, a name that reads like a file path is a view only when the listing has it
	if (name.find_first_of("/\\") != std::string::npos && database.list_views &&
	    !ListViewNames(context, transaction).count(name)) {
		return nullptr;
	}
	auto response = Request(context, database.options,
	                        database.Url("namespaces/" + encoded + "/views/" + UrlEncode(name)), false, true);
	if (response.missing) {
		return nullptr;
	}
	// as the original (IcebergTableSet::ApplyViewLoadResult): the duckdb SQL of the current version, with the names of
	// its schema as the column names
	JsonDocument doc(response.body, "view load");
	auto metadata = yyjson_obj_get(doc.Root(), "metadata");
	auto current_version_id = JsonInt(metadata, "current-version-id", -1);
	yyjson_val *version = nullptr;
	size_t index, max;
	yyjson_val *entry;
	yyjson_arr_foreach(yyjson_obj_get(metadata, "versions"), index, max, entry) {
		if (JsonInt(entry, "version-id", -1) == current_version_id) {
			version = entry;
			break;
		}
	}
	std::string sql;
	std::vector<std::string> aliases;
	if (version) {
		yyjson_arr_foreach(yyjson_obj_get(version, "representations"), index, max, entry) {
			if (JsonString(entry, "type") == "sql" && JsonString(entry, "dialect") == "duckdb") {
				sql = JsonString(entry, "sql");
				break;
			}
		}
		auto schema_id = JsonInt(version, "schema-id", -1);
		yyjson_arr_foreach(yyjson_obj_get(metadata, "schemas"), index, max, entry) {
			if (JsonInt(entry, "schema-id", -1) != schema_id) {
				continue;
			}
			size_t field_index, field_max;
			yyjson_val *field;
			yyjson_arr_foreach(yyjson_obj_get(entry, "fields"), field_index, field_max, field) {
				aliases.push_back(JsonString(field, "name"));
			}
			break;
		}
	}
	std::string unsupported;
	if (sql.empty()) {
		unsupported = "no SQL representation with dialect 'duckdb'";
	} else {
		auto default_catalog = yyjson_obj_get(version, "default-catalog");
		std::vector<std::string> default_namespace;
		yyjson_arr_foreach(yyjson_obj_get(version, "default-namespace"), index, max, entry) {
			if (yyjson_is_str(entry)) {
				default_namespace.emplace_back(yyjson_get_str(entry), yyjson_get_len(entry));
			}
		}
		if (yyjson_is_str(default_catalog) && Lower(yyjson_get_str(default_catalog)) != Lower(database.database_name)) {
			unsupported = "a different default catalog is not supported";
		} else if (default_namespace != levels) {
			unsupported = "a different default namespace is not supported";
		}
	}
	std::unique_ptr<VirtualViewEntry> view;
	if (unsupported.empty()) {
		VirtualViewInfo info(name, sql);
		for (auto &alias : aliases) {
			info.AddColumnAlias(alias);
		}
		try {
			view = std::make_unique<VirtualViewEntry>(*this, info);
		} catch (std::exception &error) {
			std::string message = error.what();
			if (message.find("must be a single SELECT statement") != std::string::npos) {
				unsupported = "its SQL representation must contain a single SELECT statement";
			} else {
				unsupported = "its SQL dialect cannot be parsed by DuckDB";
				context.Log(LogLevel::LOG_WARNING, "View '" + name + "' SQL could not be parsed by DuckDB: " + message,
				            "Iceberg");
			}
		}
	}
	if (!unsupported.empty()) {
		// as the original's UnsupportedIcebergViewEntry, the view fails once it is queried
		VirtualViewInfo info(name, "SELECT error(" +
		                               SQLString("Cannot query Iceberg view " + name + ": " + unsupported) + ")");
		view = std::make_unique<VirtualViewEntry>(*this, info);
	}
	std::lock_guard<std::mutex> guard(transaction.lock);
	auto &slot = transaction.views[view_key];
	if (!slot) {
		slot = view.get();
		transaction.view_entries.push_back(std::move(view));
	}
	return slot;
}

VirtualViewEntry &IcebergRestSchema::CreateView(ViewCreateInput &input) {
	// as the original (IcebergSchemaEntry::CreateView)
	if (input.IsReplace()) {
		throw NotImplementedException("CREATE OR REPLACE not supported for Iceberg views. Run DROP VIEW and CREATE "
		                              "VIEW in separate transactions");
	}
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto &database = GetRestDatabase();
	// the view is only sent at commit, so a catalog without the endpoint is refused now
	if (!database.create_views) {
		throw NotImplementedException("This Iceberg REST catalog server does not support creating views");
	}
	// a view created without binding its query has no output schema
	if (input.GetColumnCount() == 0) {
		throw NotImplementedException("DEFER_BINDING is not supported for Iceberg views: an output schema is required");
	}
	auto name = database.FoldIdentifier(std::string(input.GetName()));
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.CheckViewChange();
	}
	std::string sql(input.GetQuery());
	// the columns the CREATE VIEW bound its query to, aliases applied
	std::vector<std::string> column_names;
	std::vector<LogicalType> types;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		column_names.emplace_back(input.GetColumnName(i));
		types.push_back(input.GetColumnType(i));
	}
	std::vector<std::string> aliases;
	for (idx_t i = 0; i < input.GetColumnAliasCount(); i++) {
		aliases.emplace_back(input.GetColumnAlias(i));
	}
	// Iceberg schemas need unique field names, as a bound view has
	DeduplicateNames(column_names);
	int32_t last_column_id = 0;
	auto schema = BuildIcebergSchema(column_names, types, 2, last_column_id);
	VirtualViewInfo info(name, sql);
	for (auto &alias : aliases) {
		info.AddColumnAlias(alias);
	}
	auto view = std::make_unique<VirtualViewEntry>(*this, info);
	auto &result = *view;
	std::lock_guard<std::mutex> guard(transaction.lock);
	transaction.CheckViewChange();
	TableKey view_key(encoded, name);
	transaction.created_views[view_key] = IcebergRestTransaction::CreatedView {levels, sql, SchemaToJSON(schema)};
	transaction.views[view_key] = view.get();
	transaction.view_entries.push_back(std::move(view));
	return result;
}

void IcebergRestSchema::DropView(VirtualViewEntry &view, ViewDropInput &input) {
	// as the original (IcebergSchemaEntry::DropEntry)
	if (input.IsCascade()) {
		throw NotImplementedException("DROP VIEW <view_name> CASCADE is not supported for Iceberg views currently");
	}
	if (input.IsReplace()) {
		throw NotImplementedException("CREATE OR REPLACE not supported for Iceberg views. Run DROP VIEW and CREATE "
		                              "VIEW in separate transactions");
	}
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	std::lock_guard<std::mutex> guard(transaction.lock);
	std::optional<TableKey> view_key;
	for (auto &cached : transaction.views) {
		if (cached.second == &view) {
			view_key = cached.first;
		}
	}
	if (!view_key) {
		throw InternalException("DROP VIEW of a view the transaction did not find");
	}
	// a view the transaction created is only forgotten
	if (transaction.created_views.erase(*view_key)) {
		transaction.views.erase(*view_key);
		return;
	}
	transaction.CheckViewChange();
	transaction.views.erase(*view_key);
	transaction.deleted_views.insert(*view_key);
}

void IcebergRestSchema::AlterView(VirtualViewEntry &, TableAlterInput &) {
	throw NotImplementedException("ALTER VIEW is not supported in Iceberg catalogs");
}

//===--------------------------------------------------------------------===//
// ALTER TABLE: a new schema, partition spec or sort order, or a rename
//===--------------------------------------------------------------------===//
//! A Catalog Error
Exception CatalogError(const std::string &message) {
	return Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, message);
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

//! The column or field at a path of a schema, or null when there is none
IcebergColumn *TryFindField(IcebergSchema &schema, const std::vector<std::string> &path) {
	auto *fields = &schema.columns;
	IcebergColumn *result = nullptr;
	for (auto &name : path) {
		result = nullptr;
		for (auto &field : *fields) {
			if (Lower(field.name) == Lower(name)) {
				result = &field;
			}
		}
		if (!result) {
			return nullptr;
		}
		fields = &result->children;
	}
	return result;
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

//! Throws unless a primitive may be promoted to a type, as the Iceberg spec allows
//! The updates that make `schema` the current schema: an earlier schema with the same fields becomes current again
//! under its id, as Iceberg's schema update does, otherwise the schema is added with the next id
std::vector<std::string> SchemaChangeUpdates(const IcebergTableMetadata &metadata, IcebergSchema schema,
                                             int32_t last_column_id) {
	int32_t schema_id = 0;
	for (auto &existing : metadata.schemas) {
		schema.schema_id = existing.first;
		if (SchemaToJSON(schema) == SchemaToJSON(existing.second)) {
			return {"{\"action\": \"set-current-schema\", \"schema-id\": " + std::to_string(existing.first) + "}"};
		}
		schema_id = std::max(schema_id, existing.first + 1);
	}
	schema.schema_id = schema_id;
	return {"{\"action\": \"add-schema\", \"schema\": " + SchemaToJSON(schema) +
	            ", \"last-column-id\": " + std::to_string(last_column_id) + "}",
	        "{\"action\": \"set-current-schema\", \"schema-id\": -1}"};
}

//! The fields of a schema by dotted full name, in the order Iceberg indexes them
void IndexFullNames(const std::vector<IcebergColumn> &fields, const std::string &parent,
                    std::vector<std::pair<std::string, int32_t>> &result) {
	for (auto &field : fields) {
		auto name = parent.empty() ? field.name : parent + "." + field.name;
		result.emplace_back(name, field.id);
		IndexFullNames(field.children, name, result);
	}
}

//! Gives the fields ids: the one of the field of the same full name in `ids`, or a new one. Siblings get theirs
//! before the fields nested in them, as Iceberg assigns them.
void AssignFieldIds(std::vector<IcebergColumn> &fields, const std::string &parent, std::map<std::string, int32_t> &ids,
                    int32_t &last_id) {
	for (auto &field : fields) {
		auto name = parent.empty() ? field.name : parent + "." + field.name;
		auto existing = ids.find(name);
		if (existing != ids.end()) {
			field.id = existing->second;
		} else {
			field.id = ++last_id;
			ids.emplace(name, last_id);
		}
	}
	for (auto &field : fields) {
		AssignFieldIds(field.children, parent.empty() ? field.name : parent + "." + field.name, ids, last_id);
	}
}

//! The schema of a replacement keeps the ids of the fields of the current schema with the same full name, so that
//! the history of the table still reads; returns the last column id
int32_t AssignReplacementFieldIds(IcebergSchema &schema, const IcebergTableMetadata &metadata) {
	std::map<std::string, int32_t> ids;
	std::vector<std::pair<std::string, int32_t>> names;
	IndexFullNames(metadata.GetSchema(metadata.current_schema_id).columns, std::string(), names);
	for (auto &name : names) {
		if (!ids.emplace(name.first, name.second).second) {
			throw InvalidConfigurationException("Invalid schema: multiple fields for name " + name.first);
		}
	}
	names.clear();
	IndexFullNames(schema.columns, std::string(), names);
	std::set<std::string> replacement_names;
	for (auto &name : names) {
		if (!replacement_names.insert(name.first).second) {
			throw InvalidConfigurationException("Invalid schema: multiple fields for name " + name.first);
		}
	}
	auto last_id = metadata.last_column_id;
	AssignFieldIds(schema.columns, std::string(), ids, last_id);
	return last_id;
}

//! Table properties that configure one column. The key ends with the full name of the column, the names on the path
//! to it joined with '.' (e.g. 's.sf', 'l.element', 'm.key'), which the writer looks the setting up by.
constexpr const char *PER_COLUMN_PROPERTY_PREFIXES[] = {
    "write.metadata.metrics.column.",         "write.parquet.bloom-filter-enabled.column.",
    "write.parquet.bloom-filter-fpp.column.", "write.parquet.bloom-filter-ndv.column.",
    "write.parquet.stats-enabled.column.",    "write.parquet.dict-encoding-enabled.column."};

//! Per-column properties name their column, so they follow it: when a field, or the struct, list or map it is in, is
//! renamed, its keys move to the new full name, and when it is dropped, its keys are removed
void PerColumnPropertyUpdates(const IcebergTableMetadata &metadata, const IcebergSchema &old_schema,
                              const IcebergSchema &new_schema, std::vector<std::string> &removals,
                              std::map<std::string, std::string> &updates) {
	std::vector<std::pair<std::string, int32_t>> names;
	IndexFullNames(old_schema.columns, std::string(), names);
	// case-insensitive, as the lookup on write
	std::map<std::string, std::pair<std::string, int32_t>> old_fields;
	for (auto &name : names) {
		old_fields.emplace(Lower(name.first), name);
	}
	names.clear();
	IndexFullNames(new_schema.columns, std::string(), names);
	std::map<int32_t, std::string> new_names;
	for (auto &name : names) {
		new_names.emplace(name.second, name.first);
	}
	for (auto &property : metadata.properties) {
		auto &key = property.first;
		for (auto prefix : PER_COLUMN_PROPERTY_PREFIXES) {
			auto length = std::string(prefix).size();
			if (key.size() <= length || Lower(key.substr(0, length)) != prefix) {
				continue;
			}
			auto old_field = old_fields.find(Lower(key.substr(length)));
			if (old_field == old_fields.end()) {
				break;
			}
			auto new_name = new_names.find(old_field->second.second);
			if (new_name == new_names.end()) {
				removals.push_back(key);
			} else if (new_name->second != old_field->second.first) {
				removals.push_back(key);
				updates[key.substr(0, length) + new_name->second] = property.second;
			}
			break;
		}
	}
}

//===--------------------------------------------------------------------===//
// The name mapping of a table follows its schema as Iceberg Java keeps it: a renamed field keeps its old name and
// gets the new one, and an added field gets an entry
//===--------------------------------------------------------------------===//
constexpr const char *NAME_MAPPING_PROPERTY = "schema.name-mapping.default";
constexpr int32_t NAME_MAPPING_ROOT_ID = -1;

//! The fields added to the schema, by the id of the field they are in (`NAME_MAPPING_ROOT_ID` for the table)
using AddedFields = std::vector<std::pair<int32_t, const IcebergColumn *>>;

bool IsValidNameMapping(yyjson_val *entries) {
	if (!yyjson_is_arr(entries)) {
		return false;
	}
	size_t index, max;
	yyjson_val *entry;
	yyjson_arr_foreach(entries, index, max, entry) {
		if (!yyjson_is_obj(entry)) {
			return false;
		}
		auto field_id = yyjson_obj_get(entry, "field-id");
		if (field_id && !yyjson_is_null(field_id)) {
			if (!yyjson_is_int(field_id)) {
				return false;
			}
			if (yyjson_is_sint(field_id)) {
				auto id = yyjson_get_sint(field_id);
				if (id < std::numeric_limits<int32_t>::min() || id > std::numeric_limits<int32_t>::max()) {
					return false;
				}
			} else if (yyjson_get_uint(field_id) > static_cast<uint64_t>(std::numeric_limits<int32_t>::max())) {
				return false;
			}
		}
		auto names = yyjson_obj_get(entry, "names");
		if (!yyjson_is_arr(names)) {
			return false;
		}
		size_t name_index, name_max;
		yyjson_val *name;
		yyjson_arr_foreach(names, name_index, name_max, name) {
			if (!yyjson_is_str(name)) {
				return false;
			}
		}
		auto fields = yyjson_obj_get(entry, "fields");
		if (fields && !yyjson_is_null(fields) && !IsValidNameMapping(fields)) {
			return false;
		}
	}
	return true;
}

std::optional<int32_t> NameMappingFieldId(yyjson_val *entry) {
	auto field_id = yyjson_obj_get(entry, "field-id");
	if (!field_id || yyjson_is_null(field_id)) {
		return std::nullopt;
	}
	return static_cast<int32_t>(yyjson_is_sint(field_id) ? yyjson_get_sint(field_id)
	                                                     : static_cast<int64_t>(yyjson_get_uint(field_id)));
}

//! The entry of a new field: its id and name, and the entries of the fields in it
yyjson_mut_val *NameMappingEntry(yyjson_mut_doc *doc, const IcebergColumn &column) {
	auto entry = yyjson_mut_obj(doc);
	MutPut(doc, entry, "field-id", yyjson_mut_sint(doc, column.id));
	auto names = yyjson_mut_arr(doc);
	yyjson_mut_arr_append(names, yyjson_mut_strcpy(doc, column.name.c_str()));
	MutPut(doc, entry, "names", names);
	if (!column.children.empty()) {
		auto fields = yyjson_mut_arr(doc);
		for (auto &child : column.children) {
			yyjson_mut_arr_append(fields, NameMappingEntry(doc, child));
		}
		MutPut(doc, entry, "fields", fields);
	}
	return entry;
}

std::vector<const IcebergColumn *> AddedUnder(const AddedFields &added, std::optional<int32_t> parent_id) {
	std::vector<const IcebergColumn *> result;
	for (auto &field : added) {
		if (parent_id && field.first == *parent_id) {
			result.push_back(field.second);
		}
	}
	return result;
}

//! The entries of one struct, list or map, or of the table, after the changes
yyjson_mut_val *UpdateNameMappingEntries(yyjson_mut_doc *doc, yyjson_val *entries, std::optional<int32_t> parent_id,
                                         const std::map<int32_t, std::string> &renamed, const AddedFields &added) {
	// a name that now belongs to one of these fields leaves the entries of the others
	std::map<std::string, int32_t> assigned;
	size_t index, max;
	yyjson_val *entry;
	yyjson_arr_foreach(entries, index, max, entry) {
		auto field_id = NameMappingFieldId(entry);
		auto rename = field_id ? renamed.find(*field_id) : renamed.end();
		if (rename != renamed.end()) {
			assigned.emplace(rename->second, *field_id);
		}
	}
	auto added_here = AddedUnder(added, parent_id);
	for (auto column : added_here) {
		assigned.emplace(column->name, column->id);
	}
	auto result = yyjson_mut_arr(doc);
	yyjson_arr_foreach(entries, index, max, entry) {
		auto field_id = NameMappingFieldId(entry);
		auto rename = field_id ? renamed.find(*field_id) : renamed.end();
		auto new_entry = yyjson_mut_obj(doc);
		if (field_id) {
			MutPut(doc, new_entry, "field-id", yyjson_mut_sint(doc, *field_id));
		}
		auto new_names = yyjson_mut_arr(doc);
		bool has_new_name = false;
		size_t name_index, name_max;
		yyjson_val *name;
		yyjson_arr_foreach(yyjson_obj_get(entry, "names"), name_index, name_max, name) {
			std::string text(yyjson_get_str(name), yyjson_get_len(name));
			auto assignment = assigned.find(text);
			if (assignment != assigned.end() && (!field_id || assignment->second != *field_id)) {
				continue;
			}
			has_new_name = has_new_name || (rename != renamed.end() && text == rename->second);
			yyjson_mut_arr_append(new_names, yyjson_mut_strncpy(doc, text.data(), text.size()));
		}
		if (rename != renamed.end() && !has_new_name) {
			yyjson_mut_arr_append(new_names, yyjson_mut_strcpy(doc, rename->second.c_str()));
		}
		MutPut(doc, new_entry, "names", new_names);
		auto fields = yyjson_obj_get(entry, "fields");
		if (fields && !yyjson_is_null(fields)) {
			MutPut(doc, new_entry, "fields", UpdateNameMappingEntries(doc, fields, field_id, renamed, added));
		} else {
			auto added_below = AddedUnder(added, field_id);
			if (!added_below.empty()) {
				auto new_fields = yyjson_mut_arr(doc);
				for (auto column : added_below) {
					yyjson_mut_arr_append(new_fields, NameMappingEntry(doc, *column));
				}
				MutPut(doc, new_entry, "fields", new_fields);
			}
		}
		yyjson_mut_arr_append(result, new_entry);
	}
	for (auto column : added_here) {
		yyjson_mut_arr_append(result, NameMappingEntry(doc, *column));
	}
	return result;
}

//! The name mapping after the changes, or nullopt when it is not a valid name mapping
std::optional<std::string> UpdateNameMapping(const std::string &mapping, const std::map<int32_t, std::string> &renamed,
                                             const AddedFields &added) {
	yyjson_read_err error;
	auto source =
	    yyjson_read_opts(const_cast<char *>(mapping.data()), mapping.size(), YYJSON_READ_NOFLAG, nullptr, &error);
	if (!source) {
		return std::nullopt;
	}
	std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> source_holder(source, yyjson_doc_free);
	auto root = yyjson_doc_get_root(source);
	if (!IsValidNameMapping(root)) {
		return std::nullopt;
	}
	std::unique_ptr<yyjson_mut_doc, void (*)(yyjson_mut_doc *)> holder(yyjson_mut_doc_new(nullptr),
	                                                                   yyjson_mut_doc_free);
	auto doc = holder.get();
	yyjson_mut_doc_set_root(doc, UpdateNameMappingEntries(doc, root, NAME_MAPPING_ROOT_ID, renamed, added));
	size_t length = 0;
	auto text = yyjson_mut_write(doc, YYJSON_WRITE_NOFLAG, &length);
	if (!text) {
		throw IOException("Could not write JSON");
	}
	std::string result(text, length);
	free(text);
	return result;
}

//! The renamed fields by id, and the fields added, also the children a type promotion of UNKNOWN introduces. A new
//! field is added once, at its root, with the entries of the fields in it.
void CollectNameMappingChanges(const IcebergSchema &old_schema, const IcebergColumn &column, int32_t parent_id,
                               std::map<int32_t, std::string> &renamed, AddedFields &added) {
	auto old_column = old_schema.FindColumn(column.id);
	if (!old_column) {
		added.emplace_back(parent_id, &column);
		return;
	}
	if (column.name != old_column->name) {
		renamed.emplace(column.id, column.name);
	}
	for (auto &child : column.children) {
		CollectNameMappingChanges(old_schema, child, column.id, renamed, added);
	}
}

//! The property updates a schema change makes: the per-column properties and the name mapping follow the fields
std::vector<std::string> SchemaPropertyUpdates(Context &context, const IcebergTableMetadata &metadata,
                                               const IcebergSchema &new_schema, const std::string &table_name) {
	auto &old_schema = metadata.GetSchema(metadata.current_schema_id);
	std::vector<std::string> removals;
	std::map<std::string, std::string> updates;
	PerColumnPropertyUpdates(metadata, old_schema, new_schema, removals, updates);
	auto mapping = metadata.properties.find(NAME_MAPPING_PROPERTY);
	if (mapping != metadata.properties.end()) {
		std::map<int32_t, std::string> renamed;
		AddedFields added;
		for (auto &column : new_schema.columns) {
			CollectNameMappingChanges(old_schema, column, NAME_MAPPING_ROOT_ID, renamed, added);
		}
		if (!renamed.empty() || !added.empty()) {
			auto updated = UpdateNameMapping(mapping->second, renamed, added);
			if (!updated) {
				// as Iceberg Java, the schema change goes through and the mapping is left as it is
				context.Log(
				    LogLevel::LOG_WARNING,
				    std::string("Table property '") + NAME_MAPPING_PROPERTY + "' of '" + table_name +
				        "' is not a valid name mapping, it is not updated for the schema change: " + mapping->second,
				    "Iceberg");
			} else if (*updated != mapping->second) {
				updates[NAME_MAPPING_PROPERTY] = *updated;
			}
		}
	}
	std::vector<std::string> result;
	if (!removals.empty()) {
		std::string list;
		for (auto &key : removals) {
			list += (list.empty() ? "" : ", ") + JsonQuote(key);
		}
		result.push_back("{\"action\": \"remove-properties\", \"removals\": [" + list + "]}");
	}
	if (!updates.empty()) {
		std::string list;
		for (auto &update : updates) {
			list += (list.empty() ? "" : ", ") + JsonQuote(update.first) + ": " + JsonQuote(update.second);
		}
		result.push_back("{\"action\": \"set-properties\", \"updates\": {" + list + "}}");
	}
	return result;
}

bool SamePartitionField(const IcebergPartitionField &left, const IcebergPartitionField &right) {
	return left.source_id == right.source_id && left.transform == right.transform;
}

//! A V1 spec keeps the fields of the one before at their positions: readers of V1 tell fields by position, so a
//! field no longer partitioned by becomes a void field
void PreserveV1PartitionFields(IcebergPartitionSpec &spec, const IcebergPartitionSpec &previous,
                               const IcebergSchema &schema, int32_t next_field_id) {
	auto requested = std::move(spec.fields);
	spec.fields.clear();
	// a void field cannot share its name with a column of the schema
	std::set<std::string> names;
	std::vector<std::pair<std::string, int32_t>> full_names;
	IndexFullNames(schema.columns, std::string(), full_names);
	for (auto &name : full_names) {
		names.insert(Lower(name.first));
	}
	for (auto &field : requested) {
		names.insert(Lower(field.name));
	}
	for (auto &field : previous.fields) {
		auto match = std::find_if(requested.begin(), requested.end(), [&](const IcebergPartitionField &candidate) {
			return SamePartitionField(field, candidate);
		});
		if (match != requested.end()) {
			match->field_id = field.field_id;
			spec.fields.push_back(std::move(*match));
			requested.erase(match);
			continue;
		}
		auto retired = field;
		retired.transform = "void";
		while (!names.insert(Lower(retired.name)).second) {
			retired.name += "_" + std::to_string(field.field_id);
		}
		spec.fields.push_back(std::move(retired));
	}
	// an older default spec can be shorter than the ids the table assigned
	if (!requested.empty() && next_field_id != 1000 + static_cast<int32_t>(spec.fields.size())) {
		throw InvalidInputException("Cannot extend this Iceberg V1 partition spec with sequential field IDs without "
		                            "reusing a previously assigned ID. Upgrade to format-version 2 or higher.");
	}
	for (auto &field : requested) {
		field.field_id = next_field_id++;
		spec.fields.push_back(std::move(field));
	}
}

//! The updates that make the spec of `keys` over `schema` the default, as Iceberg's spec update does: a V2 field of
//! an earlier spec with the same source and transform keeps its id and name, and a spec equal to an earlier one
//! becomes the default again, under its id
std::vector<std::string> PartitionSpecUpdates(const IcebergTableMetadata &metadata,
                                              const std::vector<std::string> &keys, const IcebergSchema &schema) {
	int32_t spec_id = 0;
	for (auto &entry : metadata.partition_specs) {
		spec_id = std::max(spec_id, entry.first + 1);
	}
	auto first_field_id = metadata.last_partition_id + 1;
	auto spec = BuildPartitionSpecFields(keys, schema, spec_id, first_field_id);
	auto default_spec = metadata.partition_specs.find(metadata.default_spec_id);
	if (metadata.format_version >= 2) {
		auto next_field_id = first_field_id;
		for (auto &field : spec.fields) {
			std::optional<IcebergPartitionField> earlier;
			for (auto &entry : metadata.partition_specs) {
				for (auto &candidate : entry.second.fields) {
					if (SamePartitionField(candidate, field) && (!earlier || candidate.field_id < earlier->field_id)) {
						earlier = candidate;
					}
				}
			}
			// a field of the default spec is kept, also when older writers assigned the same one several ids
			if (default_spec != metadata.partition_specs.end()) {
				for (auto &candidate : default_spec->second.fields) {
					if (SamePartitionField(candidate, field)) {
						earlier = candidate;
						break;
					}
				}
			}
			if (earlier) {
				field.field_id = earlier->field_id;
				field.name = earlier->name;
			} else {
				field.field_id = next_field_id++;
			}
		}
	}
	FinalizePartitionFieldNames(spec, schema, first_field_id);
	if (metadata.format_version < 2 && default_spec != metadata.partition_specs.end()) {
		PreserveV1PartitionFields(spec, default_spec->second, schema, first_field_id);
	}
	for (auto &entry : metadata.partition_specs) {
		auto &fields = entry.second.fields;
		auto same = fields.size() == spec.fields.size();
		for (idx_t i = 0; same && i < fields.size(); i++) {
			same = SamePartitionField(fields[i], spec.fields[i]) && fields[i].field_id == spec.fields[i].field_id &&
			       fields[i].name == spec.fields[i].name;
		}
		if (same) {
			return {"{\"action\": \"set-default-spec\", \"spec-id\": " + std::to_string(entry.first) + "}"};
		}
	}
	return {"{\"action\": \"add-spec\", \"spec\": " + PartitionSpecJSON(spec) + "}",
	        "{\"action\": \"set-default-spec\", \"spec-id\": -1}"};
}

//! The updates that make the sort order of `keys` over `schema` the default: the unsorted order has id 0, and an
//! order equal to an earlier one becomes the default again, under its id
std::vector<std::string> SortOrderUpdates(Context &context, const IcebergTableMetadata &metadata,
                                          const std::vector<std::string> &keys, const IcebergSchema &schema) {
	const int32_t first_order_id = keys.empty() ? 0 : 1;
	auto order_id = first_order_id;
	auto order_json = ClientSortOrderJSON(context, keys, schema, order_id);
	JsonDocument doc(order_json, "sort order");
	IcebergSortOrder order;
	size_t index, max;
	yyjson_val *field;
	yyjson_arr_foreach(yyjson_obj_get(doc.Root(), "fields"), index, max, field) {
		order.source_ids.push_back(static_cast<int32_t>(JsonInt(field, "source-id", -1)));
		order.transforms.push_back(JsonString(field, "transform"));
		order.directions.push_back(JsonString(field, "direction"));
		order.null_orders.push_back(JsonString(field, "null-order"));
	}
	for (auto &existing : metadata.sort_orders) {
		if (existing.source_ids == order.source_ids && existing.transforms == order.transforms &&
		    existing.directions == order.directions && existing.null_orders == order.null_orders) {
			return {"{\"action\": \"set-default-sort-order\", \"sort-order-id\": " + std::to_string(existing.order_id) +
			        "}"};
		}
		if (!keys.empty()) {
			order_id = std::max(order_id, existing.order_id + 1);
		}
	}
	if (order_id != first_order_id) {
		order_json = ClientSortOrderJSON(context, keys, schema, order_id);
	}
	return {"{\"action\": \"add-sort-order\", \"sort-order\": " + order_json + "}",
	        "{\"action\": \"set-default-sort-order\", \"sort-order-id\": -1}"};
}

void VerifyPromotion(Factory &factory, const IcebergTableMetadata &metadata, const IcebergColumn &column,
                     const IcebergColumn &target, const std::string &requested_type) {
	std::string extra_info;
	auto source = column.type;
	auto allowed = false;
	if (source == "unknown") {
		allowed = true;
	} else if (source == "int") {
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
			extra_info = "(DECIMAL evolution has to preserve the original scale, for "
			             "reference: DECIMAL(width, scale))";
		} else if (precision(target.type) < precision(source)) {
			extra_info = "(DECIMAL evolution can only increase the width, not lower "
			             "it, for reference: DECIMAL(width, scale))";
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
				extra_info = " (there is a sort order that refers to the column "
				             "(sort_order_id: " +
				             std::to_string(order.order_id) + "))";
			}
		}
	}
	if (!allowed) {
		// the type as DuckDB writes it, e.g. DECIMAL(7,2)
		auto source_type = DuckDBType(factory, column).ToText();
		throw CatalogError("Column '" + column.name + "' of type '" + source_type + "' can't be altered to type '" +
		                   requested_type + "'" + extra_info);
	}
}

//! `ALTER TABLE ... SET (...)` upgrades the format version and sets properties, `RESET (...)` removes properties
void AlterTableOptions(VirtualSchemaEntry::TableAlterInput &input, IcebergRestTransaction &transaction,
                       IcebergRestTable &rest_table, const IcebergTableMetadata &metadata) {
	auto &factory = input.GetContext().GetFactory();
	std::vector<std::string> updates;
	if (input.GetKind() == VirtualSchemaEntry::Alteration::RESET_OPTIONS) {
		std::string removals;
		for (auto &name : input.GetOptionNames()) {
			removals += (removals.empty() ? "" : ", ") + JsonQuote(name);
		}
		if (!removals.empty()) {
			updates.push_back("{\"action\": \"remove-properties\", \"removals\": [" + removals + "]}");
		}
		rest_table.StageUpdates(transaction, {}, updates);
		return;
	}
	std::optional<int64_t> format_version;
	std::string properties;
	for (auto &option : input.GetOptions()) {
		auto &key = option.first;
		auto &value = option.second;
		if (value.IsNull()) {
			throw BinderException("NULL is not supported as a valid option for '" + key + "'");
		}
		if (Lower(key) == "format-version") {
			std::optional<Value> version;
			try {
				version = value.Cast(factory, factory.ParseType("INTEGER"));
			} catch (std::exception &) {
			}
			if (!version) {
				throw InvalidInputException("Can't cast 'format-version' property (" + value.ToText() + ") to INTEGER");
			}
			format_version = version->Get<int32_t>();
			continue;
		}
		VerifyNotReservedProperty(key, "ALTER TABLE ... SET");
		if (Lower(key) == "encryption.key-id") {
			throw NotImplementedException("Iceberg table encryption is not supported "
			                              "(encryption.key-id is set)");
		}
		properties += (properties.empty() ? "" : ", ") + JsonQuote(key) + ": " + JsonQuote(value.ToText());
	}
	if (format_version) {
		if (*format_version < metadata.format_version) {
			throw InvalidInputException("Cannot downgrade format-version from " +
			                            std::to_string(metadata.format_version) + " to " +
			                            std::to_string(*format_version));
		}
		if (*format_version > MAX_ICEBERG_APPEND_VERSION) {
			throw InvalidInputException("Cannot upgrade format-version to " + std::to_string(*format_version) +
			                            ", the highest supported version is " +
			                            std::to_string(MAX_ICEBERG_APPEND_VERSION));
		}
		if (*format_version > metadata.format_version) {
			updates.push_back("{\"action\": \"upgrade-format-version\", \"format-version\": " +
			                  std::to_string(*format_version) + "}");
		}
	}
	if (!properties.empty()) {
		updates.push_back("{\"action\": \"set-properties\", \"updates\": {" + properties + "}}");
	}
	if (!updates.empty()) {
		rest_table.StageUpdates(transaction, {}, updates);
	}
}

//! The fields on the way to the field with this id, outermost first: empty if the schema has no such field
bool FieldPath(const std::vector<IcebergColumn> &fields, int32_t field_id, std::vector<const IcebergColumn *> &path) {
	for (auto &field : fields) {
		path.push_back(&field);
		if (field.id == field_id || FieldPath(field.children, field_id, path)) {
			return true;
		}
		path.pop_back();
	}
	return false;
}

std::vector<const IcebergColumn *> FieldPath(const IcebergSchema &schema, int32_t field_id) {
	std::vector<const IcebergColumn *> path;
	FieldPath(schema.columns, field_id, path);
	return path;
}

std::string FullFieldName(const IcebergSchema &schema, int32_t field_id) {
	std::string name;
	for (auto *field : FieldPath(schema, field_id)) {
		name += (name.empty() ? "" : ".") + field->name;
	}
	return name;
}

//! Refuses an ALTER whose schema drops a field the current partition spec, the current sort order or the identifier
//! fields name, or makes an identifier field optional. Fields are looked up by id, which covers a field that is
//! dropped or made optional through the struct that holds it.
void VerifyReferencedFieldsKept(const IcebergTableMetadata &metadata, const IcebergSchema &old_schema,
                                const IcebergSchema &new_schema) {
	// 'changed' is the column the statement names, 'field' the field in it the table relies on
	auto refuse = [&](const std::string &action, const IcebergColumn &changed, const IcebergColumn &field,
	                  const std::string &reason) {
		auto changed_name = FullFieldName(old_schema, changed.id);
		if (changed.id == field.id) {
			throw CatalogError("Can't " + action + " column '" + changed_name + "' as it is " + reason);
		}
		throw CatalogError("Can't " + action + " column '" + changed_name + "' as it holds '" +
		                   FullFieldName(old_schema, field.id) + "', which is " + reason);
	};
	// the column the statement drops is the outermost field on the path that is gone
	auto verify_not_dropped = [&](const std::vector<const IcebergColumn *> &path, const std::string &reason) {
		for (auto *column : path) {
			if (!new_schema.FindColumn(column->id)) {
				refuse("drop", *column, *path.back(), reason);
			}
		}
	};
	for (auto &partition_field : metadata.GetPartitionSpec(metadata.default_spec_id).fields) {
		// V1 partition evolution leaves a void field behind when a partition key is removed
		if (partition_field.transform == "void") {
			continue;
		}
		verify_not_dropped(FieldPath(old_schema, partition_field.source_id),
		                   "referenced by the current partition spec's field: '" + partition_field.name +
		                       "' (field id: " + std::to_string(partition_field.field_id) + ")");
	}
	for (auto &order : metadata.sort_orders) {
		if (order.order_id != metadata.default_sort_order_id) {
			continue;
		}
		for (idx_t i = 0; i < order.source_ids.size(); i++) {
			verify_not_dropped(FieldPath(old_schema, order.source_ids[i]),
			                   "referenced by sort order " + std::to_string(order.order_id) +
			                       " (transform: " + order.transforms[i] + ", direction: " + order.directions[i] +
			                       ", null_order: " + order.null_orders[i] + ")");
		}
	}
	for (auto identifier_field_id : old_schema.identifier_field_ids) {
		auto path = FieldPath(old_schema, identifier_field_id);
		verify_not_dropped(path, "an identifier field");
		// an identifier field is required, and so is every struct that holds it
		for (auto *column : path) {
			auto *new_column = new_schema.FindColumn(column->id);
			if (column->required && new_column && !new_column->required) {
				refuse("drop NOT NULL on", *column, *path.back(), "an identifier field");
			}
		}
	}
}

//! Iceberg doesn't allow changing a map's key, so a column path through one is refused
void ThrowIfMapKey(const IcebergSchema &schema, const std::vector<std::string> &path) {
	const IcebergColumn *column = nullptr;
	const auto *fields = &schema.columns;
	for (idx_t i = 0; i < path.size(); i++) {
		if (column && column->type == "variant") {
			return;
		}
		if (column && column->type == "map" && Lower(path[i]) == "key") {
			throw CatalogError("Cannot alter '" + DottedPath(path) + "': map keys can't be changed");
		}
		const IcebergColumn *next = nullptr;
		for (auto &field : *fields) {
			if (Lower(field.name) == Lower(path[i])) {
				next = &field;
			}
		}
		if (!next) {
			return;
		}
		column = next;
		fields = &next->children;
	}
}

//! Refuses a path into the fields of a variant column, which the schema doesn't have
void ThrowIfVariantChild(const IcebergSchema &schema, const std::vector<std::string> &path) {
	const auto *fields = &schema.columns;
	for (idx_t i = 0; i + 1 < path.size(); i++) {
		const IcebergColumn *next = nullptr;
		for (auto &field : *fields) {
			if (Lower(field.name) == Lower(path[i])) {
				next = &field;
			}
		}
		if (!next) {
			return;
		}
		if (next->type == "variant") {
			std::vector<std::string> prefix(path.begin(), path.begin() + static_cast<std::ptrdiff_t>(i + 1));
			throw InvalidInputException("Column path " + DottedPath(path) + " points to child of variant column " +
			                            DottedPath(prefix));
		}
		fields = &next->children;
	}
}

//! The dotted column references of a partition or sort key, e.g. `bucket(4, m.key)` references `m.key`
std::vector<std::vector<std::string>> KeyColumnPaths(const std::string &sql) {
	std::vector<std::vector<std::string>> result;
	std::vector<std::string> current;
	bool after_dot = false;
	idx_t i = 0;
	auto finish = [&]() {
		if (!current.empty()) {
			result.push_back(std::move(current));
			current.clear();
		}
	};
	while (i < sql.size()) {
		auto c = sql[i];
		if (c == '"') {
			std::string name;
			for (i++; i < sql.size(); i++) {
				if (sql[i] == '"' && i + 1 < sql.size() && sql[i + 1] == '"') {
					name += '"';
					i++;
				} else if (sql[i] == '"') {
					break;
				} else {
					name += sql[i];
				}
			}
			i++;
			if (!after_dot) {
				finish();
			}
			current.push_back(name);
			after_dot = false;
		} else if (std::isalnum(static_cast<unsigned char>(c)) || c == '_') {
			auto start = i;
			while (i < sql.size() && (std::isalnum(static_cast<unsigned char>(sql[i])) || sql[i] == '_')) {
				i++;
			}
			if (!after_dot) {
				finish();
			}
			current.push_back(sql.substr(start, i - start));
			after_dot = false;
		} else if (c == '.' && !current.empty()) {
			after_dot = true;
			i++;
		} else {
			if (!std::isspace(static_cast<unsigned char>(c))) {
				finish();
			}
			after_dot = false;
			i++;
		}
	}
	finish();
	return result;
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
	RequireWritableVersion(metadata);
	auto &rest_table =
	    GetTableEntry(context, transaction, table_name, loaded, IcebergOptions()).Cast<IcebergRestTable>();
	auto kind = input.GetKind();
	// only some alterations have a new name and a column
	std::string new_name;
	if (kind == Alteration::RENAME_TABLE || kind == Alteration::RENAME_COLUMN || kind == Alteration::RENAME_FIELD ||
	    kind == Alteration::ADD_COLUMN || kind == Alteration::ADD_FIELD) {
		new_name = std::string(input.GetNewName());
		if (kind == Alteration::RENAME_TABLE) {
			new_name = GetRestDatabase().FoldIdentifier(new_name);
		}
	}
	if (kind == Alteration::SET_OPTIONS || kind == Alteration::RESET_OPTIONS) {
		AlterTableOptions(input, transaction, rest_table, metadata);
		return;
	}
	std::vector<std::string> path;
	if (kind != Alteration::RENAME_TABLE && kind != Alteration::ADD_COLUMN && kind != Alteration::SET_PARTITIONED_BY &&
	    kind != Alteration::SET_SORTED_BY) {
		for (auto &name : input.GetColumnPath()) {
			path.emplace_back(name);
		}
	}
	if (kind == Alteration::RENAME_TABLE) {
		// the transaction renames the table when it commits
		if (database.LoadTable(context, transaction, *this, new_name)) {
			throw CatalogError("Table with name \"" + new_name + "\" already exists!");
		}
		TableKey key(encoded, table_name);
		std::lock_guard<std::mutex> guard(transaction.lock);
		transaction.CheckChange(key, true);
		transaction.change = IcebergRestTransaction::Change::RENAME;
		transaction.changed_table = key;
		transaction.changed_levels = levels;
		transaction.new_name = new_name;
		transaction.tables[key] = nullptr;
		transaction.tables[TableKey(encoded, new_name)] = loaded;
		transaction.removed.insert(key);
		return;
	}
	auto requirement = [](const char *type, const char *key, int64_t value) {
		return "{\"type\": \"" + std::string(type) + "\", \"" + key + "\": " + std::to_string(value) + "}";
	};
	std::vector<std::string> key_sql;
	if (kind == Alteration::SET_PARTITIONED_BY || kind == Alteration::SET_SORTED_BY) {
		for (auto &key : input.GetKeys()) {
			key_sql.emplace_back(key);
		}
	}
	auto schema = metadata.GetSchema(metadata.current_schema_id);
	ThrowIfMapKey(schema, path);
	for (auto &key : key_sql) {
		for (auto &column_path : KeyColumnPaths(key)) {
			ThrowIfMapKey(schema, column_path);
		}
	}
	if (kind == Alteration::SET_PARTITIONED_BY) {
		if (metadata.format_version < 2) {
			throw NotImplementedException("Partition evolution on Iceberg V" + std::to_string(metadata.format_version) +
			                              " tables");
		}
		std::vector<std::string> requirements {
		    requirement("assert-current-schema-id", "current-schema-id", metadata.current_schema_id)};
		rest_table.StageUpdates(transaction, requirements, PartitionSpecUpdates(metadata, key_sql, schema));
		return;
	}
	if (kind == Alteration::SET_SORTED_BY) {
		auto requirements = requirement("assert-current-schema-id", "current-schema-id", metadata.current_schema_id);
		rest_table.StageUpdates(transaction, {requirements}, SortOrderUpdates(context, metadata, key_sql, schema));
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
		auto type = input.GetColumnType();
		// the catalog validates alterations itself, with the original's messages
		if (kind == Alteration::ADD_COLUMN) {
			if (TryFindField(schema, {new_name})) {
				if (input.GetIfExists()) {
					return;
				}
				throw CatalogError("Column with name \"" + new_name + "\" already exists!");
			}
		} else {
			auto field_path = path;
			field_path.push_back(new_name);
			auto *parent = TryFindField(schema, path);
			if (!parent) {
				throw CatalogError("The parent column ('" + DottedPath(path) + "') does not exist on the table '" +
				                   table_name + "', ADD COLUMN failed to add a new field");
			}
			if (TryFindField(schema, field_path)) {
				if (input.GetIfExists()) {
					return;
				}
				throw CatalogError("The column ('" + DottedPath(field_path) + "') already exists on the table '" +
				                   table_name + "', ADD COLUMN failed to add a new field");
			}
			if (parent->type != "struct") {
				throw CatalogError("Can't add field '" + new_name + "' to column '" + DottedPath(path) +
				                   "', because the parent is not a struct (type: " +
				                   DuckDBType(context.GetFactory(), *parent).ToText() + ")");
			}
		}
		auto column = MakeIcebergColumn(new_name, type, metadata.format_version, last_column_id);
		if (has_default()) {
			SetColumnDefaults(context, column, std::string(*input.GetColumnDefault()), metadata.format_version, true);
		}
		if (kind == Alteration::ADD_COLUMN) {
			schema.columns.push_back(std::move(column));
		} else {
			FindField(schema, path, table_name).children.push_back(std::move(column));
		}
		break;
	}
	case Alteration::DROP_COLUMN:
	case Alteration::DROP_FIELD: {
		if (kind == Alteration::DROP_COLUMN) {
			if (!TryFindField(schema, path)) {
				if (input.GetIfExists()) {
					return;
				}
				throw CatalogError("Attempted to drop column '" + DottedPath(path) + "' from table '" + table_name +
				                   "', but no column by this name exists in the current schema (id: " +
				                   std::to_string(metadata.current_schema_id) + ")");
			}
		} else {
			auto parent_path = path;
			parent_path.pop_back();
			auto *parent = TryFindField(schema, parent_path);
			if (!parent || !TryFindField(schema, path)) {
				if (input.GetIfExists()) {
					return;
				}
				throw CatalogError("The column ('" + DottedPath(path) + "') doesnt exist on the table '" + table_name +
				                   "', DROP COLUMN failed to remove the field");
			}
			if (parent->type != "struct") {
				throw CatalogError("Cannot drop field \"" + path.back() + "\" from column \"" + path.front() +
				                   "\" - it's not a struct");
			}
			if (parent->children.size() == 1) {
				throw CatalogError("Can't drop field '" + DottedPath(path) +
				                   "' because it's the last field of the STRUCT!");
			}
		}
		RemoveField(schema, path, table_name);
		if (schema.columns.empty()) {
			throw CatalogError("Cannot drop column: table '" + table_name + "' only has one column remaining!");
		}
		break;
	}
	case Alteration::RENAME_COLUMN:
	case Alteration::RENAME_FIELD: {
		if (kind == Alteration::RENAME_COLUMN) {
			if (!TryFindField(schema, path)) {
				throw BinderException("Column with name '" + DottedPath(path) + "' does not exist on the table '" +
				                      table_name + "', RENAME COLUMN failed");
			}
			if (TryFindField(schema, {new_name})) {
				throw BinderException("Column with name '" + new_name + "' already exists on the table '" + table_name +
				                      "', RENAME COLUMN failed");
			}
		} else {
			if (!TryFindField(schema, path)) {
				throw CatalogError("The column ('" + DottedPath(path) + "') doesn't exist on the table '" + table_name +
				                   "', RENAME COLUMN failed");
			}
			auto parent_path = path;
			parent_path.pop_back();
			if (TryFindField(schema, parent_path)->type != "struct") {
				throw CatalogError("Cannot rename field \"" + path.back() + "\" from column \"" + path.front() +
				                   "\" - can only rename fields inside a struct");
			}
			auto new_path = parent_path;
			new_path.push_back(new_name);
			if (TryFindField(schema, new_path)) {
				throw CatalogError("The column ('" + DottedPath(new_path) + "') already exists on the table '" +
				                   table_name + "', RENAME COLUMN failed to rename the field");
			}
		}
		FindField(schema, path, table_name).name = new_name;
		break;
	}
	case Alteration::SET_COLUMN_TYPE: {
		if (input.GetUsingExpression()) {
			throw NotImplementedException("ALTER TYPE with a USING expression is not "
			                              "supported for Iceberg tables");
		}
		auto &column = FindField(schema, path, table_name);
		int32_t unused_id = 0;
		// a promotion the format version does not allow is reported as such, before the type is checked against it
		auto target = MakeIcebergColumn(column.name, input.GetColumnType(),
		                                std::max<int32_t>(metadata.format_version, 3), unused_id);
		VerifyPromotion(context.GetFactory(), metadata, column, target, input.GetColumnType().ToText());
		if (metadata.format_version < 3) {
			target = MakeIcebergColumn(column.name, input.GetColumnType(), metadata.format_version, unused_id);
		}
		if (column.children.empty() && !target.children.empty()) {
			// as the original, the field keeps its id and the nested fields it gains get new ones
			auto next_id = last_column_id - 1;
			target = MakeIcebergColumn(column.name, input.GetColumnType(), metadata.format_version, next_id);
			last_column_id = std::max(last_column_id, next_id);
			column.children = std::move(target.children);
		}
		column.type = target.type;
		column.write_default.reset();
		column.write_default_json.reset();
		break;
	}
	case Alteration::SET_COLUMN_NOT_NULL:
		throw InvalidInputException("Cannot change nullable column to non-nullable");
	case Alteration::DROP_COLUMN_NOT_NULL:
		if (!TryFindField(schema, path)) {
			throw BinderException("Binder Error: Table \"" + table_name + "\" does not have a column with name \"" +
			                      path.back() + "\"");
		}
		FindField(schema, path, table_name).required = false;
		break;
	case Alteration::SET_COLUMN_DEFAULT: {
		if (!TryFindField(schema, path)) {
			throw BinderException("Binder Error: Table \"" + table_name + "\" does not have a column with name \"" +
			                      path.back() + "\"");
		}
		auto &column = FindField(schema, path, table_name);
		if (has_default()) {
			SetColumnDefaults(context, column, std::string(*input.GetColumnDefault()), metadata.format_version, false);
		} else {
			column.write_default.reset();
			column.write_default_json.reset();
		}
		break;
	}
	default:
		throw NotImplementedException("This ALTER TABLE is not supported for Iceberg tables");
	}
	VerifyReferencedFieldsKept(metadata, metadata.GetSchema(metadata.current_schema_id), schema);
	auto updates = SchemaChangeUpdates(metadata, schema, last_column_id);
	for (auto &update : SchemaPropertyUpdates(context, metadata, schema, table_name)) {
		updates.push_back(std::move(update));
	}
	std::vector<std::string> requirements {
	    requirement("assert-current-schema-id", "current-schema-id", metadata.current_schema_id)};
	if (kind == Alteration::DROP_COLUMN || kind == Alteration::DROP_FIELD) {
		// a dropped field must still be unused by the default partition spec and sort order at commit
		requirements.push_back(requirement("assert-default-spec-id", "default-spec-id", metadata.default_spec_id));
		requirements.push_back(
		    requirement("assert-default-sort-order-id", "default-sort-order-id", metadata.default_sort_order_id));
	}
	rest_table.StageUpdates(transaction, requirements, updates);
}

void IcebergRestSchema::SetComment(VirtualCatalogEntry &entry, CommentInput &input) {
	if (dynamic_cast<VirtualViewEntry *>(&entry)) {
		// as the original, which alters a view through ALTER VIEW
		throw NotImplementedException("ALTER VIEW is not supported in Iceberg catalogs");
	}
	auto column_name = input.GetColumnName();
	auto *table_entry = dynamic_cast<IcebergRestTable *>(&entry);
	if (!column_name || !table_entry) {
		throw NotImplementedException("Setting comments is not supported in this database");
	}
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<IcebergRestTransaction>();
	auto table_name = table_entry->name;
	auto loaded = GetRestDatabase().LoadTable(context, transaction, *this, table_name);
	if (!loaded) {
		throw CatalogError("Table with name " + table_name + " does not exist!");
	}
	auto &metadata = loaded->table.metadata;
	auto &rest_table =
	    GetTableEntry(context, transaction, table_name, loaded, IcebergOptions()).Cast<IcebergRestTable>();
	auto schema = metadata.GetSchema(metadata.current_schema_id);
	IcebergColumn *column = nullptr;
	for (auto &candidate : schema.columns) {
		if (candidate.name == *column_name) {
			column = &candidate;
		}
	}
	if (!column) {
		throw CatalogError("Column with name '" + std::string(*column_name) + "' does not exist on the table '" +
		                   table_name + "', COMMENT ON COLUMN failed");
	}
	auto comment = input.GetComment();
	if (comment) {
		column->doc = std::string(*comment);
	} else {
		column->doc.reset();
	}
	rest_table.StageUpdates(transaction,
	                        {"{\"type\": \"assert-current-schema-id\", \"current-schema-id\": " +
	                         std::to_string(metadata.current_schema_id) + "}"},
	                        SchemaChangeUpdates(metadata, schema, metadata.last_column_id));
}

} // namespace

void VerifyTargetFileSize(const std::string &size) {
	auto start = size.find_first_not_of(" \t");
	if (start == std::string::npos || !std::isdigit(static_cast<unsigned char>(size[start]))) {
		throw InvalidConfigurationException("Invalid format for 'write.target-file-size-bytes' (" + size +
		                                    "), error: Memory must have a number (e.g. 1GB)");
	}
}

std::vector<std::string> ParseQualifiedName(const std::string &name) {
	std::vector<std::string> result;
	std::string current;
	bool quoted = false;
	for (idx_t i = 0; i < name.size(); i++) {
		auto c = name[i];
		if (c == '"') {
			if (quoted && i + 1 < name.size() && name[i + 1] == '"') {
				current += '"';
				i++;
			} else {
				quoted = !quoted;
			}
		} else if (c == '.' && !quoted) {
			result.push_back(std::move(current));
			current.clear();
		} else {
			current += c;
		}
	}
	result.push_back(std::move(current));
	return result;
}

namespace {

//===--------------------------------------------------------------------===//
// Functions on the tables and schemas of an attached catalog
//===--------------------------------------------------------------------===//
//! A table or schema of an attached catalog, as the transaction of a context sees it
struct CatalogObject {
	IcebergRestDatabase *database = nullptr;
	IcebergRestTransaction *transaction = nullptr;
	IcebergRestSchema *schema = nullptr;
	std::string name;
	//! Null when the catalog has no such table
	std::shared_ptr<LoadedTable> loaded;
};

//! The schema levels of the components of a name between the database and `end`
std::vector<std::string> NameLevels(const IcebergRestDatabase &database, const std::vector<std::string> &parts,
                                    idx_t end) {
	std::vector<std::string> levels(parts.begin() + 1, parts.begin() + static_cast<std::ptrdiff_t>(end));
	if (levels.size() == 1) {
		return database.SchemaLevels(levels[0]);
	}
	// as a nested schema path, the components are the levels: SUPPORT_NESTED_NAMESPACES only changes listings
	return levels;
}

//! The name with the current database, and for a table the current schema, in front of the components it leaves out
std::vector<std::string> QualifyName(Context &context, std::vector<std::string> parts, bool table) {
	idx_t missing = (table ? 3 : 2) - std::min<idx_t>(parts.size(), table ? 3 : 2);
	if (parts.empty() || missing == 0) {
		return parts;
	}
	// a path names files, not a table
	for (auto &part : parts) {
		if (part.find('/') != std::string::npos || part.find('\\') != std::string::npos) {
			return parts;
		}
	}
	auto rows = QueryInTransaction(context, "SELECT current_database(), current_schema()");
	if (rows.empty() || rows[0].size() < 2 || rows[0][0].IsNull() || rows[0][1].IsNull()) {
		return parts;
	}
	std::vector<std::string> prefix {rows[0][0].ToText(), rows[0][1].ToText()};
	parts.insert(parts.begin(), prefix.begin(), prefix.begin() + static_cast<std::ptrdiff_t>(missing));
	return parts;
}

//! The table `database.schema.table` of an attached Iceberg catalog, or of a schema `database.schema`; nullopt when
//! the name has too few components or names no attached Iceberg catalog. Without `load`, a table is only named; with
//! `fold`, the names below the database are folded to the catalog's identifier case
std::optional<CatalogObject> FindCatalogObject(Context &context, const std::string &name, bool table, bool load = true,
                                               bool fold = false) {
	auto parsed = ParseQualifiedName(name);
	// as the original, a shorter name that looks like a path, or is an existing file or directory, stays a table
	// location: a path is not looked up in the file system
	if (table && parsed.size() < 3 &&
	    (name.find("://") != std::string::npos || name.find_first_of("/\\") != std::string::npos ||
	     context.GetFileSystem().Exists(name))) {
		return std::nullopt;
	}
	auto parts = QualifyName(context, std::move(parsed), table);
	if (parts.size() < (table ? 3 : 2)) {
		return std::nullopt;
	}
	for (auto &part : parts) {
		if (part.empty()) {
			return std::nullopt;
		}
	}
	auto database = VirtualCatalog::FindDatabase(context, "iceberg", parts[0]);
	if (!database) {
		return std::nullopt;
	}
	CatalogObject result;
	result.database = &database->Cast<IcebergRestDatabase>();
	if (fold) {
		for (idx_t i = 1; i < parts.size(); i++) {
			parts[i] = result.database->FoldIdentifier(parts[i]);
		}
	}
	result.transaction = &database->GetTransaction(context, false).Cast<IcebergRestTransaction>();
	result.schema = &result.database->GetSchemaEntry(NameLevels(*result.database, parts, parts.size() - table));
	if (table) {
		result.name = parts.back();
		if (load) {
			result.loaded = result.database->LoadTable(context, *result.transaction, *result.schema, result.name);
		}
	}
	return result;
}

//! The table a function argument names, which has to exist
CatalogObject RequireCatalogTable(Context &context, const std::string &name, const std::string &function) {
	if (name.empty()) {
		throw InvalidInputException("Table name is empty");
	}
	auto name_parts = ParseQualifiedName(name);
	for (auto &part : name_parts) {
		if (part.empty() && name_parts.size() <= 3) {
			throw InvalidInputException("Table name " + name + " has an empty component");
		}
	}
	auto result = FindCatalogObject(context, name, true);
	if (!result) {
		// as the original, a URL is not looked up as a file: the table lookup fails
		if (name.find("://") != std::string::npos) {
			throw CatalogError("Table with name " + name + " does not exist!");
		}
		auto parts = ParseQualifiedName(name);
		if (parts.size() == 1 && context.GetFileSystem().Exists(name)) {
			throw InvalidInputException("Cannot call " + function + "() on a file/directory");
		}
		auto qualified = QualifyName(context, parts, true);
		if (qualified.size() > 3) {
			throw InvalidInputException("Too many identifiers in table name " + name);
		}
		if (qualified.size() == 3) {
			auto databases = QueryInTransaction(
			    context, "SELECT count(*) FROM duckdb_databases() WHERE lower(database_name) = lower(" +
			                 SQLString(qualified[0]) + ")");
			if (databases.empty() || GetInt(databases[0][0], 0) == 0) {
				throw BinderException("Catalog \"" + qualified[0] + "\" does not exist!");
			}
			auto rows = QueryInTransaction(
			    context, "SELECT count(*) FROM duckdb_tables() WHERE database_name = " + SQLString(qualified[0]) +
			                 " AND schema_name = " + SQLString(qualified[1]) +
			                 " AND table_name = " + SQLString(qualified[2]));
			if (rows.empty() || GetInt(rows[0][0], 0) == 0) {
				throw CatalogError("Table with name " + name + " does not exist!");
			}
		}
		throw InvalidInputException("Cannot call " + function + " on non-iceberg table");
	}
	if (!result->loaded) {
		throw CatalogError("Table with name " + result->name + " does not exist!");
	}
	return std::move(*result);
}

//! The `database.schema.table` name of a table, which names the same table whatever the search path is later
std::string CanonicalTableName(const CatalogObject &object) {
	return SQLIdentifier(object.database->database_name) + "." + SchemaSQL(*object.schema) + "." +
	       SQLIdentifier(object.name);
}

//! A table name for a function: 'table', 'schema.table' or 'catalog.schema.table', resolved through the search path
//! as a query resolves it
void CheckTableName(Context &context, const std::string &name) {
	auto parts = ParseQualifiedName(name);
	// file names have dots too: a longer name is a nested schema path only when it starts with an Iceberg catalog
	auto nested = parts.size() > 3 && name.find_first_of("/\\") == std::string::npos &&
	              VirtualCatalog::FindDatabase(context, "iceberg", parts[0]);
	if (parts.size() > 3 && !nested) {
		throw InvalidInputException("Too many identifiers in table name " + name);
	}
	for (auto &part : parts) {
		if (part.empty()) {
			throw InvalidInputException("Table name " + name + " has an empty component");
		}
	}
}

std::string ArgumentText(FunctionBindInput &input, idx_t index) {
	auto value = input.GetConstantArgument(index);
	if (value.IsNull()) {
		throw InvalidInputException("The Iceberg table name cannot be NULL");
	}
	return value.ToText();
}

std::string MapLiteral(yyjson_val *object) {
	if (!yyjson_is_obj(object)) {
		return "NULL::MAP(VARCHAR, VARCHAR)";
	}
	std::string entries;
	size_t index, max;
	yyjson_val *key, *value;
	yyjson_obj_foreach(object, index, max, key, value) {
		auto text = yyjson_is_str(value) ? std::string(yyjson_get_str(value), yyjson_get_len(value)) : JsonWrite(value);
		entries += (entries.empty() ? "" : ", ") + SQLString(yyjson_get_str(key)) + ": " + SQLString(text);
	}
	return "MAP {" + entries + "}::MAP(VARCHAR, VARCHAR)";
}

//! The name DuckDB gives an HTTP status code (EnumUtil::ToString of HTTPStatusCode), e.g. Forbidden_403
std::string HttpStatusName(int status) {
	static constexpr const char *NAMES[] = {"Continue_100",
	                                        "SwitchingProtocol_101",
	                                        "Processing_102",
	                                        "EarlyHints_103",
	                                        "OK_200",
	                                        "Created_201",
	                                        "Accepted_202",
	                                        "NonAuthoritativeInformation_203",
	                                        "NoContent_204",
	                                        "ResetContent_205",
	                                        "PartialContent_206",
	                                        "MultiStatus_207",
	                                        "AlreadyReported_208",
	                                        "IMUsed_226",
	                                        "MultipleChoices_300",
	                                        "MovedPermanently_301",
	                                        "Found_302",
	                                        "SeeOther_303",
	                                        "NotModified_304",
	                                        "UseProxy_305",
	                                        "unused_306",
	                                        "TemporaryRedirect_307",
	                                        "PermanentRedirect_308",
	                                        "BadRequest_400",
	                                        "Unauthorized_401",
	                                        "PaymentRequired_402",
	                                        "Forbidden_403",
	                                        "NotFound_404",
	                                        "MethodNotAllowed_405",
	                                        "NotAcceptable_406",
	                                        "ProxyAuthenticationRequired_407",
	                                        "RequestTimeout_408",
	                                        "Conflict_409",
	                                        "Gone_410",
	                                        "LengthRequired_411",
	                                        "PreconditionFailed_412",
	                                        "PayloadTooLarge_413",
	                                        "UriTooLong_414",
	                                        "UnsupportedMediaType_415",
	                                        "RangeNotSatisfiable_416",
	                                        "ExpectationFailed_417",
	                                        "ImATeapot_418",
	                                        "MisdirectedRequest_421",
	                                        "UnprocessableContent_422",
	                                        "Locked_423",
	                                        "FailedDependency_424",
	                                        "TooEarly_425",
	                                        "UpgradeRequired_426",
	                                        "PreconditionRequired_428",
	                                        "TooManyRequests_429",
	                                        "RequestHeaderFieldsTooLarge_431",
	                                        "UnavailableForLegalReasons_451",
	                                        "InternalServerError_500",
	                                        "NotImplemented_501",
	                                        "BadGateway_502",
	                                        "ServiceUnavailable_503",
	                                        "GatewayTimeout_504",
	                                        "HttpVersionNotSupported_505",
	                                        "VariantAlsoNegotiates_506",
	                                        "InsufficientStorage_507",
	                                        "LoopDetected_508",
	                                        "NotExtended_510",
	                                        "NetworkAuthenticationRequired_511"};
	auto suffix = "_" + std::to_string(status);
	for (auto name : NAMES) {
		if (EndsWith(name, suffix)) {
			return name;
		}
	}
	return std::to_string(status);
}

void LoadTableResponseBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto name = ArgumentText(input, 0);
	CheckTableName(context, name);
	auto table = RequireCatalogTable(context, name, "iceberg_load_table_response");
	auto &database = *table.database;
	auto url = database.Url("namespaces/" + table.schema->encoded + "/tables/" + UrlEncode(table.name));
	RestResponse response;
	try {
		response = Request(context, database.options, url, true);
	} catch (HTTPException &error) {
		// as the original (function/catalog/iceberg_load_table_response.cpp:57-60)
		auto status = error.GetStatusCode();
		if (!status) {
			throw;
		}
		throw IOException("GET request to '" + url + "' failed with status " + HttpStatusName(*status) + ": " +
		                  error.GetResponseBody());
	}
	JsonDocument doc(response.body, "table load response");
	auto root = doc.Root();
	auto location = yyjson_obj_get(root, "metadata-location");
	auto metadata = yyjson_obj_get(root, "metadata");
	std::string credentials;
	size_t index, max;
	yyjson_val *credential;
	yyjson_arr_foreach(yyjson_obj_get(root, "storage-credentials"), index, max, credential) {
		credentials += (credentials.empty() ? "" : ", ") + std::string("{'prefix': ") +
		               SQLString(JsonString(credential, "prefix")) +
		               ", 'config': " + MapLiteral(yyjson_obj_get(credential, "config")) + "}";
	}
	input.ReplaceWithQuery(
	    "SELECT " + (yyjson_is_str(location) ? SQLString(yyjson_get_str(location)) : std::string("NULL")) +
	    "::VARCHAR AS metadata_location, " +
	    (metadata ? "CAST(" + SQLString(JsonWrite(metadata)) + "::JSON AS VARIANT)" : std::string("NULL::VARIANT")) +
	    " AS metadata, " + MapLiteral(yyjson_obj_get(root, "config")) + " AS config, " +
	    (yyjson_is_arr(yyjson_obj_get(root, "storage-credentials"))
	         ? "[" + credentials + "]::STRUCT(prefix VARCHAR, config MAP(VARCHAR, VARCHAR))[]"
	         : std::string("NULL::STRUCT(prefix VARCHAR, config MAP(VARCHAR, "
	                       "VARCHAR))[]")) +
	    " AS storage_credentials, " + SQLString(url) + " AS request_url");
}

//! iceberg_view_metadata(view): the LoadView response of a view of an Iceberg REST catalog, as the original
//! (function/metadata/iceberg_view_metadata.cpp)
void ViewMetadataBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto name = ArgumentText(input, 0);
	CheckTableName(context, name);
	auto object = FindCatalogObject(context, name, true, false);
	if (!object) {
		// as the original's catalog lookup: a view of another catalog, a table, or nothing
		auto qualified = QualifyName(context, ParseQualifiedName(name), true);
		if (qualified.size() == 3) {
			auto where =
			    " WHERE database_name = " + SQLString(qualified[0]) + " AND schema_name = " + SQLString(qualified[1]);
			auto views = QueryInTransaction(context, "SELECT count(*) FROM duckdb_views()" + where +
			                                             " AND view_name = " + SQLString(qualified[2]));
			if (!views.empty() && GetInt(views[0][0], 0) > 0) {
				throw InvalidInputException("View '" + name + "' is not in an Iceberg REST catalog");
			}
			auto tables = QueryInTransaction(context, "SELECT count(*) FROM duckdb_tables()" + where +
			                                              " AND table_name = " + SQLString(qualified[2]));
			if (!tables.empty() && GetInt(tables[0][0], 0) > 0) {
				throw InvalidInputException("'" + name + "' is not a view");
			}
		}
		throw CatalogError("View with name " + name + " does not exist!");
	}
	auto &database = *object->database;
	auto &schema = *object->schema;
	if (!schema.FindView(context, *object->transaction, object->name)) {
		if (database.LoadTable(context, *object->transaction, schema, object->name)) {
			throw InvalidInputException("'" + name + "' is not a view");
		}
		throw CatalogError("View with name " + object->name + " does not exist!");
	}
	auto url = database.Url("namespaces/" + schema.encoded + "/views/" + UrlEncode(object->name));
	RestResponse response;
	try {
		response = Request(context, database.options, url);
	} catch (HTTPException &error) {
		auto status = error.GetStatusCode();
		if (!status) {
			throw;
		}
		throw IOException("GET request to '" + url + "' failed with status " + HttpStatusName(*status) + ": " +
		                  error.GetResponseBody());
	}
	JsonDocument doc(response.body, "view load response");
	auto root = doc.Root();
	auto location = yyjson_obj_get(root, "metadata-location");
	auto metadata = yyjson_obj_get(root, "metadata");
	input.ReplaceWithQuery(
	    "SELECT " + (yyjson_is_str(location) ? SQLString(yyjson_get_str(location)) : std::string("NULL")) +
	    "::VARCHAR AS metadata_location, " +
	    (metadata ? "CAST(" + SQLString(JsonWrite(metadata)) + "::JSON AS VARIANT)" : std::string("NULL::VARIANT")) +
	    " AS metadata, " + MapLiteral(yyjson_obj_get(root, "config")) + " AS config, " + SQLString(url) +
	    " AS request_url");
}

//! The rows of a key/value listing
std::string PropertiesQuery(const std::map<std::string, std::string> &properties) {
	if (properties.empty()) {
		return "SELECT NULL::VARCHAR AS key, NULL::VARCHAR AS value WHERE false";
	}
	std::string values;
	for (auto &property : properties) {
		values += (values.empty() ? "(" : ", (") + SQLString(property.first) + ", " + SQLString(property.second) + ")";
	}
	return "SELECT k::VARCHAR AS key, v::VARCHAR AS value FROM (VALUES " + values + ") t(k, v)";
}

void TablePropertiesBindReplace(TableFunction::BindReplaceInput &input) {
	auto table = RequireCatalogTable(input.GetContext(), ArgumentText(input, 0), "iceberg_table_properties");
	input.ReplaceWithQuery(PropertiesQuery(table.loaded->table.metadata.properties));
}

//! Properties Iceberg derives from the state of a table
void VerifyNotReservedProperty(const std::string &key, const std::string &function) {
	static constexpr const char *RESERVED[] = {"format-version",           "uuid",
	                                           "snapshot-count",           "current-snapshot-id",
	                                           "current-snapshot-summary", "current-snapshot-timestamp-ms",
	                                           "current-schema",           "default-partition-spec",
	                                           "default-sort-order"};
	for (auto reserved : RESERVED) {
		if (Lower(key) != reserved) {
			continue;
		}
		if (Lower(key) == "format-version") {
			throw InvalidInputException("Cannot change 'format-version' with " + function +
			                            ", use ALTER TABLE ... SET ('format-version' = ...) to upgrade the "
			                            "table");
		}
		throw InvalidInputException("'" + key + "' is a reserved Iceberg table property and can't be changed with " +
		                            function);
	}
}

std::map<std::string, std::string> SchemaProperties(Context &context, const CatalogObject &object);

//! A call that sets or removes properties of a table or schema in the transaction
struct PropertyChange {
	std::string name;
	bool table = true;
	std::vector<std::pair<std::string, std::string>> updates;
	std::vector<std::string> removals;
};

struct PropertyChangeState {
	bool done = false;
	int64_t count = 0;
};

//! The pairs of a MAP(VARCHAR, VARCHAR) or STRUCT argument
std::vector<std::pair<std::string, std::string>> PropertyArgument(FunctionBindInput &input, idx_t index) {
	auto &factory = input.GetContext().GetFactory();
	auto value = input.GetConstantArgument(index).Cast(factory, factory.ParseType("MAP(VARCHAR, VARCHAR)"));
	std::vector<std::pair<std::string, std::string>> result;
	for (auto &entry : MapEntries(value)) {
		result.emplace_back(entry.first, entry.second.ToText());
	}
	return result;
}

std::vector<std::string> ListArgument(FunctionBindInput &input, idx_t index) {
	auto value = input.GetConstantArgument(index);
	std::vector<std::string> result;
	for (idx_t i = 0; i < value.GetChildCount(); i++) {
		result.push_back(value.GetChild(i).ToText());
	}
	return result;
}

void PropertyChangeBind(TableFunction::BindInput &input, bool table, bool set) {
	auto &context = input.GetContext();
	auto function = std::string(set ? "set_" : "remove_") + "iceberg_" + (table ? "table" : "schema") + "_properties";
	PropertyChange change;
	change.name = ArgumentText(input, 0);
	change.table = table;
	CatalogObject object;
	if (table) {
		object = RequireCatalogTable(context, change.name, function);
	} else {
		auto found = FindCatalogObject(context, change.name, false);
		if (!found) {
			throw InvalidInputException("Cannot call " + function + " on a schema of a non-iceberg catalog");
		}
		object = std::move(*found);
	}
	input.RegisterDatabaseAccess(object.database->database_name, DatabaseAccess::ALTER_CATALOG);
	if (set) {
		change.updates = PropertyArgument(input, 1);
	} else {
		change.removals = ListArgument(input, 1);
	}
	if (table) {
		for (auto &update : change.updates) {
			VerifyNotReservedProperty(update.first, function + "()");
			if (Lower(update.first) == "encryption.key-id") {
				throw NotImplementedException("Iceberg table encryption is not "
				                              "supported (encryption.key-id is set)");
			}
		}
		for (auto &removal : change.removals) {
			VerifyNotReservedProperty(removal, function + "()");
		}
	}
	input.AddResultColumn("Success", context.GetFactory().ParseType("BIGINT"));
	input.SetBindData<PropertyChange>(std::move(change));
}

//! Stages the change in the transaction when the call runs
void PropertyChangeInit(TableFunction::InitGlobalInput &input) {
	auto &context = input.GetContext();
	auto &change = input.GetBindData<PropertyChange>();
	auto object = FindCatalogObject(context, change.name, change.table);
	if (!object || (change.table && !object->loaded)) {
		throw CatalogError("Table with name " + change.name + " does not exist!");
	}
	auto &transaction = *object->transaction;
	PropertyChangeState state;
	if (change.table) {
		// several functions of one statement may change the table: the count is read with the change
		std::lock_guard<std::mutex> update_guard(transaction.update_lock);
		RequireWritableVersion(
		    transaction.GetState(TableKey(object->schema->encoded, object->name), object->loaded)->table.metadata);
		std::vector<std::string> updates;
		if (!change.updates.empty()) {
			std::string entries;
			for (auto &update : change.updates) {
				entries += (entries.empty() ? "" : ", ") + JsonQuote(update.first) + ": " + JsonQuote(update.second);
			}
			updates.push_back("{\"action\": \"set-properties\", \"updates\": {" + entries + "}}");
		}
		if (!change.removals.empty()) {
			std::string entries;
			for (auto &removal : change.removals) {
				entries += (entries.empty() ? "" : ", ") + JsonQuote(removal);
			}
			updates.push_back("{\"action\": \"remove-properties\", \"removals\": [" + entries + "]}");
		}
		transaction.StageUpdates(*object->schema, object->name, object->loaded, {}, updates);
		auto remaining = transaction.GetState(TableKey(object->schema->encoded, object->name), object->loaded);
		state.count = change.updates.empty() ? static_cast<int64_t>(remaining->table.metadata.properties.size())
		                                     : static_cast<int64_t>(change.updates.size());
	} else {
		std::lock_guard<std::mutex> guard(transaction.lock);
		// the property changes of one namespace share a request
		if (!transaction.schema_properties.count(object->schema->key)) {
			transaction.CheckNamespaceChange();
		}
		auto &pending = transaction.schema_properties[object->schema->key];
		pending.first = object->schema->levels;
		for (auto &update : change.updates) {
			pending.second[update.first] = update.second;
		}
		for (auto &removal : change.removals) {
			pending.second[removal] = std::nullopt;
		}
	}
	if (!change.table) {
		state.count = static_cast<int64_t>(SchemaProperties(context, *object).size());
	}
	input.SetGlobalState<PropertyChangeState>(state);
}

void PropertyChangeExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<PropertyChangeState>();
	auto chunk = input.GetOutputChunk();
	auto output = chunk.GetVector(0);
	if (state.done) {
		output.SetSize(0);
		return;
	}
	state.done = true;
	output.SetSize(1);
	output.SetValue(0, Value::Create(input.GetContext().GetFactory(), state.count));
}

//! A call of iceberg_rollback_to_snapshot
struct RollbackToSnapshot {
	std::string name;
	int64_t snapshot_id = 0;
};

struct RollbackToSnapshotState {
	bool done = false;
	int64_t previous_snapshot_id = 0;
	int64_t snapshot_id = 0;
};

void RollbackToSnapshotBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	RollbackToSnapshot rollback;
	rollback.name = ArgumentText(input, 0);
	auto snapshot = input.GetConstantArgument(1);
	if (snapshot.IsNull()) {
		throw InvalidInputException("iceberg_rollback_to_snapshot: snapshot_id cannot be NULL");
	}
	rollback.snapshot_id = snapshot.Cast(factory, factory.ParseType("BIGINT")).Get<int64_t>();
	auto parts = ParseQualifiedName(rollback.name);
	if (parts.size() == 1 && context.GetFileSystem().Exists(rollback.name)) {
		throw InvalidInputException("Cannot call iceberg_rollback_to_snapshot() on a file/directory");
	}
	CheckTableName(context, rollback.name);
	auto object = RequireCatalogTable(context, rollback.name, "iceberg_rollback_to_snapshot");
	// the function runs later, when the search path may name another table
	rollback.name = CanonicalTableName(object);
	input.RegisterDatabaseAccess(object.database->database_name, DatabaseAccess::ALTER_CATALOG);
	input.AddResultColumn("previous_snapshot_id", factory.ParseType("BIGINT"));
	input.AddResultColumn("current_snapshot_id", factory.ParseType("BIGINT"));
	input.SetBindData<RollbackToSnapshot>(std::move(rollback));
}

//! Stages moving the main branch back to an ancestor of its current snapshot
void RollbackToSnapshotInit(TableFunction::InitGlobalInput &input) {
	auto &context = input.GetContext();
	auto &rollback = input.GetBindData<RollbackToSnapshot>();
	auto object = FindCatalogObject(context, rollback.name, true);
	if (!object || !object->loaded) {
		throw CatalogError("Table with name " + rollback.name + " does not exist!");
	}
	// the state is read and the rollback staged without another function of the statement changing the table between
	std::lock_guard<std::mutex> update_guard(object->transaction->update_lock);
	auto key = TableKey(object->schema->encoded, object->name);
	auto current = object->transaction->GetState(key, object->loaded);
	auto &metadata = current->table.metadata;
	RequireWritableVersion(metadata);
	if (!metadata.FindSnapshot(rollback.snapshot_id)) {
		throw InvalidInputException("Cannot roll back to unknown snapshot id: " + std::to_string(rollback.snapshot_id));
	}
	if (!metadata.current_snapshot_id) {
		throw InvalidInputException("Cannot roll back table with no current snapshot");
	}
	auto ancestor = metadata.FindSnapshot(*metadata.current_snapshot_id);
	while (ancestor && ancestor->snapshot_id != rollback.snapshot_id) {
		ancestor = ancestor->parent_snapshot_id ? metadata.FindSnapshot(*ancestor->parent_snapshot_id) : nullptr;
	}
	if (!ancestor) {
		throw InvalidInputException("Cannot roll back to snapshot, not an ancestor of the current state: " +
		                            std::to_string(rollback.snapshot_id));
	}
	{
		// the commit points main at the last snapshot the transaction adds, which would undo the rollback
		std::lock_guard<std::mutex> guard(object->transaction->lock);
		auto pending = object->transaction->pending.find(key);
		if (pending != object->transaction->pending.end() &&
		    (!pending->second.appends.empty() || pending->second.rolls_back)) {
			throw InvalidInputException("Cannot roll back table \"" + object->name +
			                            "\": it was already changed in this transaction");
		}
	}
	RollbackToSnapshotState state;
	state.previous_snapshot_id = *metadata.current_snapshot_id;
	state.snapshot_id = rollback.snapshot_id;
	object->transaction->StageUpdates(*object->schema, object->name, object->loaded,
	                                  {"{\"type\": \"assert-ref-snapshot-id\", \"ref\": \"main\", "
	                                   "\"snapshot-id\": " +
	                                   std::to_string(state.previous_snapshot_id) + "}"},
	                                  {"{\"action\": \"set-snapshot-ref\", \"ref-name\": \"main\", \"type\": "
	                                   "\"branch\", \"snapshot-id\": " +
	                                   std::to_string(state.snapshot_id) + "}"});
	{
		std::lock_guard<std::mutex> guard(object->transaction->lock);
		object->transaction->pending[key].rolls_back = true;
	}
	input.SetGlobalState<RollbackToSnapshotState>(state);
}

void RollbackToSnapshotExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<RollbackToSnapshotState>();
	auto chunk = input.GetOutputChunk();
	if (state.done) {
		chunk.GetVector(0).SetSize(0);
		chunk.GetVector(1).SetSize(0);
		return;
	}
	state.done = true;
	auto &factory = input.GetContext().GetFactory();
	for (idx_t i = 0; i < 2; i++) {
		auto output = chunk.GetVector(i);
		output.SetSize(1);
		output.SetValue(0, Value::Create(factory, i == 0 ? state.previous_snapshot_id : state.snapshot_id));
	}
}

//===--------------------------------------------------------------------===//
// iceberg_expire_snapshots: removes snapshots by age, count or id, in the transaction; the commit deletes the files
// only they reach (function/maintenance/iceberg_expire_snapshots.cpp, maintenance/expire_snapshots_*.cpp)
//===--------------------------------------------------------------------===//
constexpr const char *EXPIRE_SNAPSHOTS_NAME = "iceberg_expire_snapshots";

struct ExpireSnapshots {
	std::string name;
	std::optional<int64_t> older_than_micros;
	std::optional<int64_t> retain_last;
	std::vector<int64_t> snapshot_ids;
	bool clean_expired_files = true;
};

struct ExpireSnapshotsState {
	bool done = false;
	int64_t deleted = 0;
	int64_t retained = 0;
};

std::string ExpireError(const std::string &message) {
	return std::string(EXPIRE_SNAPSHOTS_NAME) + ": " + message;
}

bool IsFiniteTimestamp(int64_t micros) {
	return micros != std::numeric_limits<int64_t>::max() && micros != -std::numeric_limits<int64_t>::max();
}

//! The database a maintenance function's table name starts with, which has to be an Iceberg catalog
//! (maintenance_table_loader.cpp GetMaintenanceIcebergCatalog)
std::string RequireIcebergDatabase(Context &context, const std::string &database, const std::string &function) {
	auto rows = QueryInTransaction(context, "SELECT database_name, type FROM duckdb_databases() WHERE "
	                                        "lower(database_name) = lower(" +
	                                            SQLString(database) +
	                                            ") ORDER BY database_name = " + SQLString(database) + " DESC");
	if (rows.empty()) {
		throw BinderException("Catalog \"" + database + "\" does not exist!");
	}
	auto type = rows[0][1].IsNull() ? std::string() : rows[0][1].ToText();
	if (type != "iceberg") {
		throw InvalidInputException(function + ": catalog '" + database + "' is not an Iceberg catalog (type='" + type +
		                            "')");
	}
	return rows[0][0].ToText();
}

void ExpireSnapshotsBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	ExpireSnapshots expire;
	auto identifier_value = input.GetConstantArgument(0);
	if (identifier_value.IsNull()) {
		throw InvalidInputException(ExpireError("table identifier cannot be NULL"));
	}
	auto identifier = identifier_value.ToText();
	auto empty_component = [&]() {
		return InvalidInputException(ExpireError("table identifier '" + identifier + "' has an empty component"));
	};
	if (identifier.empty() || identifier.front() == '.' || identifier.back() == '.') {
		throw empty_component();
	}
	auto parts = ParseQualifiedName(identifier);
	// a longer name is a nested schema path when it starts with an attached catalog
	bool attached = false;
	if (parts.size() > 3) {
		auto rows = QueryInTransaction(context, "SELECT count(*) FROM duckdb_databases() WHERE lower(database_name) = "
		                                        "lower(" +
		                                            SQLString(parts[0]) + ")");
		attached = !rows.empty() && GetInt(rows[0][0], 0) > 0;
	}
	if (parts.size() < 3 || (parts.size() > 3 && !attached)) {
		throw InvalidInputException(
		    ExpireError("table identifier must be 'catalog.schema.table', got '" + identifier + "'"));
	}
	for (auto &part : parts) {
		if (part.empty()) {
			throw empty_component();
		}
	}
	expire.name = identifier;
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		auto option = Lower(input.GetArgName(i));
		if (option.empty()) {
			continue;
		}
		auto value = input.GetConstantArgument(i);
		if (value.IsNull()) {
			if (option == "older_than" || option == "retain_last") {
				continue;
			}
			throw InvalidInputException(ExpireError("'" + option + "' cannot be NULL"));
		}
		if (option == "older_than") {
			auto micros = value.Cast(factory, factory.ParseType("TIMESTAMP")).Get<timestamp_t>().micros;
			if (!IsFiniteTimestamp(micros)) {
				throw InvalidInputException(ExpireError("'older_than' must be a finite timestamp"));
			}
			expire.older_than_micros = micros;
		} else if (option == "retain_last") {
			auto retain_last = value.Cast(factory, factory.ParseType("BIGINT")).Get<int64_t>();
			if (retain_last < 1) {
				throw InvalidInputException(
				    ExpireError("'retain_last' must be >= 1, got " + std::to_string(retain_last)));
			}
			expire.retain_last = retain_last;
		} else if (option == "snapshot_ids") {
			auto type = value.GetLogicalType();
			if (type.GetTypeId() != LogicalTypeId::LIST) {
				throw InvalidInputException(
				    ExpireError("'snapshot_ids' must be a list of integers, got " + type.ToText()));
			}
			for (idx_t c = 0; c < value.GetChildCount(); c++) {
				auto child = value.GetChild(c);
				if (child.IsNull()) {
					throw InvalidInputException(ExpireError("'snapshot_ids' entries cannot be NULL"));
				}
				auto child_type = child.GetLogicalType();
				if (!IsIntegralType(child_type.GetTypeId())) {
					throw InvalidInputException(
					    ExpireError("'snapshot_ids' entries must be integers, got " + child_type.ToText()));
				}
				expire.snapshot_ids.push_back(child.Cast(factory, factory.ParseType("BIGINT")).Get<int64_t>());
			}
		} else if (option == "clean_expired_files") {
			expire.clean_expired_files = value.Get<bool>();
		}
	}
	auto database = RequireIcebergDatabase(context, parts[0], EXPIRE_SNAPSHOTS_NAME);
	input.RegisterDatabaseAccess(database, DatabaseAccess::ALTER_CATALOG);
	input.AddResultColumn("deleted_snapshots", factory.ParseType("BIGINT"));
	input.AddResultColumn("retained_snapshots", factory.ParseType("BIGINT"));
	input.SetBindData<ExpireSnapshots>(std::move(expire));
}

//! A bounded integer table property (expire_snapshots_planner.cpp GetBoundedIntegerTableProperty)
int64_t BoundedIntegerProperty(const IcebergTableMetadata &metadata, const std::string &name, int64_t default_value,
                               int64_t minimum_value, int64_t maximum_value) {
	auto entry = metadata.properties.find(name);
	if (entry == metadata.properties.end()) {
		return default_value;
	}
	auto &value = entry->second;
	auto invalid = [&](const std::string &expected) {
		return InvalidInputException("Invalid value '" + value + "' for table property '" + name + "': expected " +
		                             expected);
	};
	if (value.empty() || std::isspace(static_cast<unsigned char>(value.front()))) {
		throw invalid("an integer");
	}
	errno = 0;
	char *end = nullptr;
	auto result = std::strtoll(value.c_str(), &end, 10);
	if (errno == ERANGE || end != value.c_str() + value.size()) {
		throw invalid("an integer");
	}
	if (result < minimum_value) {
		throw invalid("a value >= " + std::to_string(minimum_value));
	}
	if (result > maximum_value) {
		throw invalid("a value <= " + std::to_string(maximum_value));
	}
	return result;
}

int64_t SubtractAge(int64_t now_ms, int64_t age_ms) {
	constexpr int64_t NINFINITY = -std::numeric_limits<int64_t>::max();
	if (now_ms < NINFINITY + age_ms) {
		return NINFINITY;
	}
	return now_ms - age_ms;
}

//! Snapshot timestamps have millisecond precision: round up, so `snapshot_time < older_than` stays strict
int64_t CeilMicrosToMillis(int64_t micros) {
	return micros / 1000 + (micros % 1000 > 0 ? 1 : 0);
}

struct RetentionPolicy {
	int64_t cutoff_ms = 0;
	int64_t min_snapshots_to_keep = 1;
};

//! The snapshots to remove, sorted (expire_snapshots_planner.cpp PlanSnapshotExpiration)
std::vector<int64_t> PlanSnapshotExpiration(const IcebergTableMetadata &metadata, bool has_refs,
                                            const ExpireSnapshots &input, int64_t now_ms) {
	const IcebergRef *main_ref = nullptr;
	std::optional<std::string> unsupported;
	for (auto &ref : metadata.refs) {
		if (ref.name == "main") {
			main_ref = &ref;
		} else if (!unsupported || ref.name < *unsupported) {
			unsupported = ref.name;
		}
	}
	if (unsupported) {
		throw NotImplementedException("iceberg_expire_snapshots currently supports only the main branch; found "
		                              "unsupported snapshot reference \"" +
		                              *unsupported + "\"");
	}
	if (metadata.current_snapshot_id && !metadata.FindSnapshot(*metadata.current_snapshot_id)) {
		throw InvalidConfigurationException("current-snapshot-id points to unknown snapshot " +
		                                    std::to_string(*metadata.current_snapshot_id));
	}
	if (!main_ref) {
		if (has_refs && metadata.current_snapshot_id) {
			throw InvalidConfigurationException("Snapshot refs must contain 'main' when current-snapshot-id is set");
		}
	} else {
		if (main_ref->type != "branch") {
			throw InvalidConfigurationException("Snapshot ref 'main' must be a branch");
		}
		if (!metadata.current_snapshot_id) {
			throw InvalidConfigurationException("Snapshot ref 'main' requires current-snapshot-id");
		}
		if (main_ref->snapshot_id != *metadata.current_snapshot_id) {
			throw InvalidConfigurationException("Snapshot ref 'main' does not match current-snapshot-id");
		}
		if (main_ref->max_snapshot_age_ms && *main_ref->max_snapshot_age_ms < 1) {
			throw InvalidConfigurationException(
			    "Invalid max-snapshot-age-ms for snapshot ref 'main': expected a positive integer");
		}
		if (main_ref->min_snapshots_to_keep && *main_ref->min_snapshots_to_keep < 1) {
			throw InvalidConfigurationException(
			    "Invalid min-snapshots-to-keep for snapshot ref 'main': expected a positive integer");
		}
	}

	RetentionPolicy global;
	if (input.older_than_micros) {
		global.cutoff_ms = CeilMicrosToMillis(*input.older_than_micros);
	} else {
		auto max_age = BoundedIntegerProperty(metadata, "history.expire.max-snapshot-age-ms", 5LL * 24 * 60 * 60 * 1000,
		                                      0, std::numeric_limits<int64_t>::max());
		global.cutoff_ms = SubtractAge(now_ms, max_age);
	}
	if (input.retain_last) {
		global.min_snapshots_to_keep = *input.retain_last;
	} else {
		global.min_snapshots_to_keep = BoundedIntegerProperty(metadata, "history.expire.min-snapshots-to-keep", 1, 1,
		                                                      std::numeric_limits<int32_t>::max());
	}
	auto main_policy = global;
	if (main_ref) {
		if (main_ref->min_snapshots_to_keep) {
			main_policy.min_snapshots_to_keep = *main_ref->min_snapshots_to_keep;
		}
		if (main_ref->max_snapshot_age_ms) {
			main_policy.cutoff_ms = SubtractAge(now_ms, *main_ref->max_snapshot_age_ms);
		}
	}

	std::set<int64_t> to_expire;
	// the global age policy, as if the snapshots were unreferenced; the main ancestry below overrides it
	for (auto &snapshot : metadata.snapshots) {
		if (snapshot.timestamp_ms < global.cutoff_ms) {
			to_expire.insert(snapshot.snapshot_id);
		}
	}
	if (metadata.current_snapshot_id) {
		int64_t depth = 0;
		bool prefix_open = true;
		std::set<int64_t> seen;
		auto snapshot_id = *metadata.current_snapshot_id;
		while (auto snapshot = metadata.FindSnapshot(snapshot_id)) {
			if (!seen.insert(snapshot_id).second) {
				throw InvalidConfigurationException("Cycle detected in snapshot ancestry at snapshot " +
				                                    std::to_string(snapshot_id));
			}
			bool retain = prefix_open && (depth < main_policy.min_snapshots_to_keep ||
			                              snapshot->timestamp_ms >= main_policy.cutoff_ms);
			if (retain) {
				to_expire.erase(snapshot_id);
			} else {
				// a newer timestamp further back does not reopen the prefix
				prefix_open = false;
				to_expire.insert(snapshot_id);
			}
			depth++;
			if (!snapshot->parent_snapshot_id) {
				break;
			}
			snapshot_id = *snapshot->parent_snapshot_id;
		}
	}
	// explicit ids override age and count retention, but never the current snapshot
	for (auto snapshot_id : input.snapshot_ids) {
		if (!metadata.FindSnapshot(snapshot_id)) {
			throw InvalidInputException(ExpireError("snapshot " + std::to_string(snapshot_id) + " does not exist"));
		}
		if (metadata.current_snapshot_id && snapshot_id == *metadata.current_snapshot_id) {
			throw InvalidInputException(ExpireError("cannot expire snapshot " + std::to_string(snapshot_id) +
			                                        " because it is still referenced"));
		}
		to_expire.insert(snapshot_id);
	}
	return std::vector<int64_t>(to_expire.begin(), to_expire.end());
}

//! Throws when the transaction changed the table in a way the expiration planner does not see
//! (iceberg_transaction_data.cpp VerifySnapshotExpirationAllowed)
void VerifySnapshotExpirationAllowed(const PendingTable &table) {
	if (!table.appends.empty()) {
		throw TransactionError("Snapshot expiration cannot follow data changes in the same transaction");
	}
	if (table.rolls_back || table.main_snapshot_id) {
		throw TransactionError("Snapshot expiration cannot be combined with snapshot rollback in the same transaction");
	}
	for (auto &update : table.updates) {
		JsonDocument doc(update, "table update");
		auto action = JsonString(doc.Root(), "action");
		if (action == "set-properties" || action == "remove-properties") {
			throw TransactionError("Snapshot expiration cannot follow table property changes in the same transaction");
		}
	}
}

void ValidateGCEnabled(const IcebergTableMetadata &metadata) {
	auto entry = metadata.properties.find("gc.enabled");
	if (entry == metadata.properties.end() || Lower(entry->second) == "true") {
		return;
	}
	if (Lower(entry->second) == "false") {
		throw InvalidInputException(ExpireError("cannot run when table property 'gc.enabled' is false"));
	}
	throw InvalidInputException(ExpireError("invalid value '" + entry->second +
	                                        "' for table property 'gc.enabled': expected 'true' or 'false'"));
}

void ExpireSnapshotsInit(TableFunction::InitGlobalInput &input) {
	auto &context = input.GetContext();
	auto &expire = input.GetBindData<ExpireSnapshots>();
	auto object = FindCatalogObject(context, expire.name, true, false);
	if (!object) {
		throw CatalogError("Table with name " + expire.name + " does not exist!");
	}
	auto &transaction = *object->transaction;
	// as the original (LoadTransactionVisibleTable), the first access of an expiration bypasses MAX_TABLE_STALENESS
	object->loaded = object->database->LoadTable(context, transaction, *object->schema, object->name, true);
	// planning and staging see the same state, which no other function of the statement changes in between
	std::lock_guard<std::mutex> update_guard(transaction.update_lock);
	auto key = TableKey(object->schema->encoded, object->name);
	auto &counter = context.GetOrCreateState<IcebergStatementCounter>(
	    "iceberg_statement_counter", [](Context &) { return std::make_unique<IcebergStatementCounter>(); });
	auto statement = counter.count.load();
	std::optional<PendingTable> pending;
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		if (transaction.removed.count(key)) {
			throw TransactionError("Iceberg table '" + object->name + "' was dropped or renamed in this transaction");
		}
		auto staged = transaction.pending.find(key);
		if (staged != transaction.pending.end()) {
			pending = staged->second;
		}
		if (!transaction.expiration_initialized.count(key)) {
			auto first = transaction.first_load_statement.find(key);
			if (first != transaction.first_load_statement.end() && first->second < statement) {
				if (pending) {
					VerifySnapshotExpirationAllowed(*pending);
				}
				throw TransactionError(ExpireError("table '" + CanonicalTableName(*object) +
				                                   "' was already accessed in this transaction; run expiration in a "
				                                   "new transaction"));
			}
			transaction.expiration_initialized.insert(key);
		}
	}
	if (!object->loaded) {
		throw CatalogError("Table with name " + object->name + " does not exist!");
	}
	auto current = transaction.GetState(key, object->loaded);
	auto &metadata = current->table.metadata;
	if (metadata.format_version > 3) {
		throw NotImplementedException("This operation is not supported for Iceberg format-version " +
		                              std::to_string(metadata.format_version) + " tables");
	}
	if (pending) {
		VerifySnapshotExpirationAllowed(*pending);
	}
	bool has_refs = false;
	{
		JsonDocument doc(current->metadata_json, "table metadata");
		has_refs = yyjson_is_obj(yyjson_obj_get(doc.Root(), "refs"));
	}
	auto now_ms =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
	        .count();
	auto to_expire = PlanSnapshotExpiration(metadata, has_refs, expire, now_ms);
	ValidateGCEnabled(metadata);
	ExpireSnapshotsState state;
	state.deleted = static_cast<int64_t>(to_expire.size());
	state.retained = static_cast<int64_t>(metadata.snapshots.size()) - state.deleted;
	if (!to_expire.empty()) {
		if (pending && pending->expires && pending->clean_expired_files != expire.clean_expired_files) {
			throw InvalidInputException(ExpireError("'clean_expired_files' must match the earlier call in this "
			                                        "transaction"));
		}
		std::vector<IcebergSnapshot> expired;
		for (auto id : to_expire) {
			expired.push_back(*metadata.FindSnapshot(id));
		}
		auto requirement = std::string("{\"type\": \"assert-ref-snapshot-id\", \"ref\": \"main\", \"snapshot-id\": ") +
		                   (metadata.current_snapshot_id ? std::to_string(*metadata.current_snapshot_id) : "null") +
		                   "}";
		transaction.StageUpdates(*object->schema, object->name, object->loaded, {requirement},
		                         {RemoveSnapshotsUpdate(std::set<int64_t>(to_expire.begin(), to_expire.end()))});
		std::lock_guard<std::mutex> guard(transaction.lock);
		auto &table = transaction.pending[key];
		table.expires = true;
		table.clean_expired_files = expire.clean_expired_files;
		table.expired_snapshots.insert(table.expired_snapshots.end(), expired.begin(), expired.end());
	}
	input.SetGlobalState<ExpireSnapshotsState>(state);
}

void ExpireSnapshotsExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<ExpireSnapshotsState>();
	auto chunk = input.GetOutputChunk();
	if (state.done) {
		chunk.GetVector(0).SetSize(0);
		chunk.GetVector(1).SetSize(0);
		return;
	}
	state.done = true;
	auto &factory = input.GetContext().GetFactory();
	for (idx_t i = 0; i < 2; i++) {
		auto output = chunk.GetVector(i);
		output.SetSize(1);
		output.SetValue(0, Value::Create(factory, i == 0 ? state.deleted : state.retained));
	}
}

//===--------------------------------------------------------------------===//
// iceberg_remove_orphan_files: lists the files under a table location that no metadata of the table references, and
// deletes the old ones (function/maintenance/iceberg_remove_orphan_files.cpp, maintenance/orphan_scanner.cpp,
// maintenance/remove_orphan_files_operator.cpp).
//===--------------------------------------------------------------------===//
constexpr const char *REMOVE_ORPHAN_FILES_NAME = "iceberg_remove_orphan_files";
constexpr int64_t ORPHAN_DEFAULT_RETENTION_MICROS = 3LL * 24 * 60 * 60 * 1000000;

struct RemoveOrphanFiles {
	std::string name;
	std::string database;
	std::optional<int64_t> older_than_micros;
	std::string location;
	bool dry_run = false;
};

struct RemoveOrphanFilesResult {
	std::vector<std::string> file_locations;
	std::vector<std::string> failed_file_locations;
	int64_t scanned_files = 0;
	int64_t referenced_files = 0;
	std::string error_code = "SUCCESS";
};

struct RemoveOrphanFilesState {
	bool done = false;
	bool dry_run = false;
	RemoveOrphanFilesResult result;
};

std::string OrphanError(const std::string &message) {
	return std::string(REMOVE_ORPHAN_FILES_NAME) + ": " + message;
}

bool HasUriScheme(const std::string &path) {
	auto colon = path.find("://");
	if (colon == std::string::npos || colon == 0 || !std::isalpha(static_cast<unsigned char>(path[0]))) {
		return false;
	}
	for (idx_t i = 1; i < colon; i++) {
		auto c = static_cast<unsigned char>(path[i]);
		if (!std::isalnum(c) && c != '+' && c != '-' && c != '.') {
			return false;
		}
	}
	return true;
}

bool IsLocalOrphanPath(const std::string &path) {
	return !HasUriScheme(path);
}

idx_t OrphanPathStart(const std::string &path) {
	if (IsLocalOrphanPath(path)) {
		return 0;
	}
	return std::min(path.find('/', path.find("://") + 3), path.size());
}

bool HasParentDirectoryReference(const std::string &path) {
	auto start = OrphanPathStart(path);
	for (auto pos = path.find("..", start); pos != std::string::npos; pos = path.find("..", pos + 2)) {
		if ((pos == start || path[pos - 1] == '/') && (pos + 2 == path.size() || path[pos + 2] == '/')) {
			return true;
		}
	}
	return false;
}

std::string NormalizeLocalOrphanPath(const std::string &path) {
	bool absolute = !path.empty() && path[0] == '/';
	std::string result;
	idx_t start = 0;
	while (start <= path.size()) {
		auto end = path.find('/', start);
		if (end == std::string::npos) {
			end = path.size();
		}
		auto part = path.substr(start, end - start);
		if (!part.empty() && part != ".") {
			result += (result.empty() ? "" : "/") + part;
		}
		start = end + 1;
	}
	return (absolute ? "/" : "") + result;
}

std::string NormalizeOrphanPath(const std::string &path) {
	return IsLocalOrphanPath(path) ? NormalizeLocalOrphanPath(path) : path;
}

//! A path without segments below its root, a bucket root included (upstream Path::GetPathSegments)
bool IsStorageRoot(const std::string &path) {
	auto normalized = NormalizeOrphanPath(path);
	auto scheme = normalized.find("://");
	if (scheme != std::string::npos) {
		auto authority_end = normalized.find('/', scheme + 3);
		normalized = authority_end == std::string::npos ? std::string() : normalized.substr(authority_end);
	} else if (normalized.size() >= 2 && std::isalpha(static_cast<unsigned char>(normalized[0])) &&
	           normalized[1] == ':') {
		normalized = normalized.substr(2);
	}
	return normalized.find_first_not_of("/\\") == std::string::npos;
}

bool HasNormalizedPathPrefix(const std::string &path, const std::string &prefix) {
	if (path == prefix) {
		return true;
	}
	return !prefix.empty() && StartsWith(path, prefix) && (prefix.back() == '/' || path[prefix.size()] == '/');
}

std::string DirectoryPrefix(const std::string &path) {
	return EndsWith(path, "/") ? path : path + "/";
}

bool HasOrphanPathPrefix(const std::string &path, const std::string &prefix) {
	if (!IsLocalOrphanPath(prefix)) {
		return StartsWith(DirectoryPrefix(path), DirectoryPrefix(prefix));
	}
	return HasNormalizedPathPrefix(NormalizeOrphanPath(path), NormalizeOrphanPath(prefix));
}

std::string JoinOrphanPath(const std::string &directory, const std::string &child) {
	return DirectoryPrefix(directory) + child;
}

void RequireAbsoluteOrphanPath(const std::string &path, const std::string &kind) {
	if (IsLocalOrphanPath(path) && (path.empty() || path[0] != '/')) {
		throw InvalidConfigurationException("iceberg_remove_orphan_files requires an absolute " + kind +
		                                    " path: " + path);
	}
}

bool IsSymbolicLink(const std::string &path) {
#ifdef _WIN32
	(void)path;
	return false;
#else
	struct stat status;
	if (lstat(path.c_str(), &status) != 0) {
		auto error = errno;
		if (error != ENOENT && error != ENOTDIR) {
			throw IOException(OrphanError("could not inspect path " + path + ": " + std::strerror(error)));
		}
		return false;
	}
	return S_ISLNK(status.st_mode);
#endif
}

//! A local path, or a component of it, must not be a symbolic link: a link could alias a referenced file
void ValidateOrphanPath(const std::string &path) {
	if (HasParentDirectoryReference(path)) {
		throw InvalidConfigurationException(OrphanError("paths containing '..' are not supported: " + path));
	}
	if (!IsLocalOrphanPath(path)) {
		return;
	}
	for (idx_t end = 0; end <= path.size(); end++) {
		if (end != path.size() && path[end] != '/') {
			continue;
		}
		if (end && IsSymbolicLink(path.substr(0, end))) {
			throw InvalidConfigurationException(
			    OrphanError("symbolic links in maintenance paths are not supported: " + path));
		}
	}
}

//! The device and inode of a local file, which identify it whatever path names it
std::optional<std::pair<uint64_t, uint64_t>> LocalFileIdentity(const std::string &path) {
#ifdef _WIN32
	(void)path;
	return std::nullopt;
#else
	struct stat status;
	if (stat(path.c_str(), &status) != 0) {
		return std::nullopt;
	}
	return std::make_pair(static_cast<uint64_t>(status.st_dev), static_cast<uint64_t>(status.st_ino));
#endif
}

const char *CanonicalS3Scheme(const std::string &scheme) {
	if (scheme == "s3" || scheme == "s3a" || scheme == "s3n") {
		return "s3";
	}
	if (scheme == "gcs" || scheme == "gs") {
		return "gs";
	}
	return scheme == "r2" ? "r2" : nullptr;
}

//! The key a path is compared by: normalized for a local path, with a canonical scheme for an object store
//! As the original (orphan_scanner.cpp ValidateS3UriSuffix), Iceberg FileIO implementations can treat these as URI
//! syntax
void ValidateS3UriSuffix(const std::string &path) {
	if (path.find_first_of("?#") != std::string::npos) {
		throw InvalidConfigurationException("iceberg_remove_orphan_files cannot verify S3 paths containing '?' or '#'");
	}
}

//! As the original (orphan_scanner.cpp ValidateS3PathComponents): Hadoop Path collapses components that other clients
//! may read literally
void ValidateS3PathComponents(const std::string &path, bool require_file_key = false) {
	auto start = OrphanPathStart(path);
	if (path.find("//", start) != std::string::npos || path.find("/./", start) != std::string::npos ||
	    (path.size() - start >= 2 && EndsWith(path, "/.")) ||
	    (require_file_key && (start == path.size() || path.back() == '/'))) {
		throw InvalidConfigurationException(
		    "iceberg_remove_orphan_files cannot verify S3 object keys with empty or '.' path components: " + path);
	}
}

std::string S3Bucket(const std::string &path) {
	auto start = path.find("://") + 3;
	return path.substr(start, OrphanPathStart(path) - start);
}

//! The secret DuckDB's S3 file system would use for a path, in its type precedence (orphan_scanner.cpp
//! LookupStorageSecret)
//! `committed`: look up in that connection instead, which sees only committed secrets
std::optional<Secret> LookupStorageSecret(Context &context, const std::string &path,
                                          const Connection *committed = nullptr) {
	auto lookup = [&](const char *type) {
		return committed ? committed->LookupSecret(path, type) : context.LookupSecret(path, type);
	};
	for (auto type : {"s3", "r2", "gcs", "aws"}) {
		if (auto secret = lookup(type)) {
			return secret;
		}
	}
	auto merge = context.GetConfig().TryGetOption("merge_http_secret_into_s3_request");
	if (!merge || merge->value.IsNull() || merge->value.Get<bool>()) {
		return lookup("http");
	}
	return std::nullopt;
}

//! Whether two lookups chose the same secret: compared by identity, as secret values are redacted
bool SameSecretIdentity(const std::optional<Secret> &left, const std::optional<Secret> &right) {
	if (!left || !right) {
		return !left && !right;
	}
	return left->GetName() == right->GetName() && left->GetType() == right->GetType() &&
	       left->GetProvider() == right->GetProvider() && left->GetStorage() == right->GetStorage() &&
	       left->GetPersistType() == right->GetPersistType() && left->GetScopes() == right->GetScopes();
}

bool SameSecretValue(const std::optional<Value> &a, const std::optional<Value> &b) {
	if (!a || !b) {
		return !a && !b;
	}
	if (a->IsNull() || b->IsNull()) {
		return a->IsNull() && b->IsNull();
	}
	return a->GetLogicalType().GetTypeId() == b->GetLogicalType().GetTypeId() && a->ToText() == b->ToText();
}

//! Whether two secrets send requests to the same store with the same credentials (SameStorageSecretRoute)
bool SameStorageSecretRoute(const std::optional<Secret> &left, const std::optional<Secret> &right) {
	if (!left || !right) {
		return !left && !right;
	}
	if (left->GetType() != right->GetType() || left->GetProvider() != right->GetProvider()) {
		return false;
	}
	if (left->GetStorage() != right->GetStorage() || left->GetName() != right->GetName()) {
		if (left->GetProvider() != "config" || left->GetValue("refresh_info") || right->GetValue("refresh_info")) {
			return false;
		}
	}
	auto keys = left->GetKeys();
	auto right_keys = right->GetKeys();
	std::sort(keys.begin(), keys.end());
	std::sort(right_keys.begin(), right_keys.end());
	if (keys != right_keys) {
		return false;
	}
	for (auto &key : keys) {
		if (!SameSecretValue(left->GetValue(key), right->GetValue(key))) {
			return false;
		}
	}
	return true;
}

//! The S3 route of a scan: references in the scan bucket outside the scan prefix must resolve to the same secret
//! (orphan_scanner.cpp OrphanPathNormalizer::ValidateS3Routes / ValidateReferenceRoute)
struct OrphanS3Routes {
	explicit OrphanS3Routes(Context &context) : context(context) {
	}

	void ValidateScanRoot(const std::string &scan_root) {
		if (IsLocalOrphanPath(scan_root)) {
			return;
		}
		scan_scheme = CanonicalS3Scheme(Lower(scan_root.substr(0, scan_root.find("://"))));
		if (!scan_scheme) {
			return;
		}
		scan_bucket = S3Bucket(scan_root);
		ValidateS3UriSuffix(scan_root);
		ValidateS3PathComponents(scan_root);
		if (scan_root.find_first_of("*[\\") != std::string::npos) {
			throw InvalidConfigurationException(
			    "iceberg_remove_orphan_files requires an S3 scan prefix without glob characters");
		}
		scan_prefix = EndsWith(scan_root, "/") ? scan_root : scan_root + "/";
		// as the original's private connection: the transaction must not change which secret a path uses
		committed.emplace(context.Connect());
		scan_secret = ResolveStorageSecret(scan_prefix + "**");
		if (scan_secret) {
			auto scopes = scan_secret->GetScopes();
			bool covers = scopes.empty();
			for (auto &scope : scopes) {
				covers = covers || StartsWith(scan_prefix, scope);
			}
			if (!covers) {
				throw InvalidConfigurationException(
				    "iceberg_remove_orphan_files requires the S3 listing secret to cover the scan prefix");
			}
		}
		RequireSameRoute(scan_prefix);
		// within the listing prefix, the selected secret can change only at a narrower scope
		std::set<std::string> scopes;
		auto add_scope = [&](const std::string &scope) {
			if (scope.size() > scan_prefix.size() && StartsWith(scope, scan_prefix)) {
				scopes.insert(scope);
			}
		};
		for (auto &secret : context.ListSecrets()) {
			auto type = Lower(secret.GetType());
			if (type != "s3" && type != "r2" && type != "gcs" && type != "aws" && type != "http") {
				continue;
			}
			for (auto &scope : secret.GetScopes()) {
				add_scope(scope);
			}
		}
		// a secret the transaction dropped still selects the route outside it
		for (auto &row : FetchAll(committed->Execute("SELECT unnest(scope) FROM duckdb_secrets() WHERE lower(type) IN "
		                                             "('s3', 'r2', 'gcs', 'aws', 'http')"))) {
			add_scope(GetText(row[0]));
		}
		for (auto &scope : scopes) {
			RequireSameRoute(scope);
		}
		auto type = scan_secret ? Lower(scan_secret->GetType()) : std::string();
		if (type == "s3" || type == "r2" || type == "gcs" || type == "aws") {
			auto policy = scan_secret->GetValue("enable_global_s3_configuration");
			auto global = context.GetConfig().TryGetOption("enable_global_s3_configuration");
			auto use_global = global && !global->value.IsNull()
			                      ? std::optional<Value>(std::move(global->value))
			                      : std::optional<Value>(Value::Create(context.GetFactory(), true));
			if (policy && !SameSecretValue(policy, use_global)) {
				throw InvalidConfigurationException(
				    "iceberg_remove_orphan_files cannot mix S3 global configuration policies");
			}
		}
	}

	void ValidateReference(const std::string &path, const char *scheme) const {
		ValidateS3PathComponents(path, true);
		if (!scan_scheme || std::strcmp(scheme, scan_scheme) != 0 || StartsWith(path, scan_prefix)) {
			return;
		}
		// a bucket and an access point alias can address the same objects through the same secret
		if (Lower(S3Bucket(path)) != Lower(scan_bucket)) {
			throw InvalidConfigurationException(
			    "iceberg_remove_orphan_files requires S3 references to use the scan bucket: " + path);
		}
		RequireSameRoute(path);
	}

private:
	//! (OrphanPathNormalizer::ResolveStorageSecret)
	std::optional<Secret> ResolveStorageSecret(const std::string &path) const {
		auto selected = LookupStorageSecret(context, path);
		// the original hands its private connection the vended credentials too, so they always match
		auto vended =
		    selected && selected->GetProvider() == "iceberg" && StartsWith(selected->GetName(), "__internal_iceberg_");
		if (committed && !vended && !SameSecretIdentity(selected, LookupStorageSecret(context, path, &*committed))) {
			throw TransactionError("Storage credentials changed before orphan cleanup");
		}
		return selected;
	}

	void RequireSameRoute(const std::string &path) const {
		if (!SameStorageSecretRoute(scan_secret, ResolveStorageSecret(path))) {
			throw InvalidConfigurationException(
			    "iceberg_remove_orphan_files cannot scan across different S3 storage routes");
		}
	}

	Context &context;
	const char *scan_scheme = nullptr;
	std::string scan_prefix;
	std::string scan_bucket;
	std::optional<Secret> scan_secret;
	std::optional<Connection> committed;
};

//! `validate_file_reference`: the path is a file the metadata references, so it must name one object unambiguously
std::string OrphanReferenceKey(const std::string &path, bool validate_file_reference = false,
                               const OrphanS3Routes *routes = nullptr) {
	if (IsLocalOrphanPath(path)) {
		return NormalizeLocalOrphanPath(path);
	}
	auto scheme_end = path.find("://");
	auto scheme = Lower(path.substr(0, scheme_end));
	auto canonical = CanonicalS3Scheme(scheme);
	if (!canonical) {
		throw InvalidInputException("iceberg_remove_orphan_files cannot verify a remote path with scheme '" + scheme +
		                            "'");
	}
	if (validate_file_reference) {
		ValidateS3UriSuffix(path);
		if (routes) {
			routes->ValidateReference(path, canonical);
		}
	}
	return canonical + path.substr(scheme_end);
}

//! The files the metadata of a table references
struct OrphanFileReferences {
	explicit OrphanFileReferences(const std::string &scan_key)
	    : scan_scheme_prefix(IsLocalOrphanPath(scan_key) ? std::string()
	                                                     : scan_key.substr(0, scan_key.find("://") + 3)) {
	}

	bool Add(const std::string &path, const std::string &key, bool count) {
		bool comparable = scan_scheme_prefix.empty() ? IsLocalOrphanPath(key) : StartsWith(key, scan_scheme_prefix);
		if (!comparable) {
			throw InvalidInputException("iceberg_remove_orphan_files cannot compare reference '" + path +
			                            "' with the scan location");
		}
		return (count ? files : lookup_only).insert(key).second;
	}
	bool Contains(const std::string &key) const {
		if (files.count(key) || lookup_only.count(key)) {
			return true;
		}
		// iceberg_scan accepts custom version hint names under the metadata directory
		if (!EndsWith(key, ".text") && !EndsWith(key, ".txt")) {
			return false;
		}
		for (auto &directory : metadata_directories) {
			if (HasNormalizedPathPrefix(key, directory)) {
				return true;
			}
		}
		return false;
	}

	std::string scan_scheme_prefix;
	std::set<std::string> files;
	std::set<std::string> lookup_only;
	std::set<std::string> metadata_directories;
	std::set<std::pair<uint64_t, uint64_t>> local_ids;
};

std::string ExpandStoredOrphanPath(const FileSystem &fs, const std::string &path, const std::string &kind) {
	if (StartsWith(path, "file:/") && path.find_first_of("?#%") != std::string::npos) {
		throw InvalidConfigurationException(
		    "iceberg_remove_orphan_files cannot verify a file URI with a query, fragment or percent sign");
	}
	// a path the writer persisted must not depend on the home directory of the cleanup session
	auto expanded = StartsWith(path, "~") ? path : fs.Expand(path);
	RequireAbsoluteOrphanPath(expanded, kind);
	return expanded;
}

bool OrphanGCEnabled(const IcebergTableMetadata &metadata) {
	auto entry = metadata.properties.find("gc.enabled");
	if (entry == metadata.properties.end() || Lower(entry->second) == "true") {
		return true;
	}
	if (Lower(entry->second) == "false") {
		return false;
	}
	throw InvalidConfigurationException(OrphanError("invalid value '" + entry->second +
	                                                "' for table property 'gc.enabled': expected 'true' or 'false'"));
}

std::optional<int64_t> LastUpdatedMs(const std::string &metadata_json) {
	JsonDocument doc(metadata_json, "table metadata");
	auto value = yyjson_obj_get(doc.Root(), "last-updated-ms");
	return yyjson_is_int(value) ? std::optional<int64_t>(yyjson_get_sint(value)) : std::nullopt;
}

class ReferencedFileCollector {
public:
	ReferencedFileCollector(Context &context, const std::string &table_location, OrphanFileReferences &references)
	    : context(context), fs(context.GetFileSystem()), table_location(table_location), references(references) {
	}

	void AddReference(const std::string &path, const std::string &kind, bool count = true) {
		auto expanded = ExpandStoredOrphanPath(fs, path, kind);
		if (!references.Add(expanded, OrphanReferenceKey(expanded, true, routes), count)) {
			return;
		}
		ValidateOrphanPath(expanded);
		if (IsLocalOrphanPath(expanded)) {
			if (auto identity = LocalFileIdentity(expanded)) {
				references.local_ids.insert(*identity);
			}
		}
	}

	void ProtectMetadataDirectory(const std::string &directory) {
		AddReference(JoinOrphanPath(directory, "version-hint.text"), "version hint", false);
		references.metadata_directories.insert(OrphanReferenceKey(directory));
	}

	//! The files a metadata document names itself
	void CollectMetadataFiles(const std::string &metadata_json) {
		JsonDocument doc(metadata_json, "table metadata");
		auto root = doc.Root();
		auto properties = yyjson_obj_get(root, "properties");
		auto directory = JsonString(properties, "write.metadata.path");
		if (!directory.empty()) {
			ProtectMetadataDirectory(ExpandStoredOrphanPath(fs, directory, "metadata directory"));
		}
		size_t index, max;
		yyjson_val *entry;
		yyjson_arr_foreach(yyjson_obj_get(root, "snapshots"), index, max, entry) {
			auto list = JsonString(entry, "manifest-list");
			if (!list.empty()) {
				AddReference(list, "manifest list");
			} else {
				size_t m_index, m_max;
				yyjson_val *manifest;
				yyjson_arr_foreach(yyjson_obj_get(entry, "manifests"), m_index, m_max, manifest) {
					if (yyjson_is_str(manifest)) {
						AddReference(yyjson_get_str(manifest), "manifest");
					}
				}
			}
		}
		yyjson_arr_foreach(yyjson_obj_get(root, "metadata-log"), index, max, entry) {
			AddReference(JsonString(entry, "metadata-file"), "metadata log");
		}
		yyjson_arr_foreach(yyjson_obj_get(root, "statistics"), index, max, entry) {
			AddReference(JsonString(entry, "statistics-path"), "statistics");
		}
		yyjson_arr_foreach(yyjson_obj_get(root, "partition-statistics"), index, max, entry) {
			AddReference(JsonString(entry, "statistics-path"), "partition statistics");
		}
	}

	//! The manifests and data and delete files of the snapshots
	void CollectSnapshots(const IcebergTableMetadata &metadata) {
		auto connection = context.ConnectInTransaction();
		std::set<std::string> manifest_lists;
		std::set<std::string> manifests;
		for (auto &snapshot : metadata.snapshots) {
			if (!snapshot.manifest_list.empty()) {
				if (!manifest_lists.insert(snapshot.manifest_list).second) {
					continue;
				}
			} else if (snapshot.manifests.empty()) {
				if (metadata.format_version == 1) {
					// an explicit empty v1 inline list contributes no files
					continue;
				}
				throw InvalidConfigurationException("Snapshot must contain either 'manifest-list' or 'manifests'");
			}
			for (auto &path : SnapshotManifestPaths(connection, snapshot)) {
				if (!manifests.insert(path).second) {
					continue;
				}
				AddReference(path, "manifest");
				// as the original (manifest_file::ReadPaths), a DELETED entry does not keep its file
				for (auto &row : FetchAll(connection.Execute("SELECT data_file.file_path FROM read_avro(" +
				                                             SQLString(path) + ") WHERE status IS DISTINCT FROM 2"))) {
					AddReference(row[0].ToText(), "data or delete file");
				}
			}
		}
	}

	//! Adds a metadata file and what it references; an error code when cleanup has to stop
	std::optional<std::string> CollectFromMetadataFile(const std::string &path, const IcebergTableMetadata &catalog,
	                                                   bool scan_manifests) {
		bool added = references.Add(path, OrphanReferenceKey(path, true, routes), true);
		ValidateOrphanPath(path);
		bool local = IsLocalOrphanPath(path);
		if (local && !fs.Stat(path)) {
			return std::string("MISSING_METADATA_LOCATION");
		}
		auto json = EndsWith(path, ".metadata.json.gz") ? ReadGzipFile(context, path) : ReadFile(context, path);
		auto metadata = ParseTableMetadata(json);
		auto last_updated = LastUpdatedMs(json);
		// each load response must agree with its own metadata file
		if (metadata.table_uuid != catalog.table_uuid || metadata.location != catalog.location ||
		    last_updated != catalog_last_updated || metadata.current_snapshot_id != catalog.current_snapshot_id) {
			throw TransactionError(OrphanError("metadata file and catalog describe different table versions"));
		}
		ValidateOrphanScanMetadata(metadata);
		ValidateRetainedSnapshots(metadata, catalog);
		if (!OrphanGCEnabled(metadata)) {
			return std::string("GC_DISABLED");
		}
		if (added && local) {
			ValidateOrphanPath(path);
			if (auto identity = LocalFileIdentity(path)) {
				references.local_ids.insert(*identity);
			}
		}
		CollectMetadataFiles(json);
		if (scan_manifests) {
			ProtectMetadataDirectory(JoinOrphanPath(table_location, "metadata"));
			CollectSnapshots(metadata);
		}
		return std::nullopt;
	}

	static void ValidateOrphanScanMetadata(const IcebergTableMetadata &metadata) {
		if (metadata.format_version > 3) {
			throw NotImplementedException("This operation is not supported for Iceberg format-version " +
			                              std::to_string(metadata.format_version) + " tables");
		}
		std::set<int64_t> ids;
		for (auto &snapshot : metadata.snapshots) {
			if (!ids.insert(snapshot.snapshot_id).second) {
				throw InvalidConfigurationException("Duplicate snapshot ID in Iceberg table metadata");
			}
		}
	}

	//! Every snapshot the catalog advertises must be in the metadata file, with the same manifests
	static void ValidateRetainedSnapshots(const IcebergTableMetadata &file, const IcebergTableMetadata &catalog) {
		for (auto &snapshot : catalog.snapshots) {
			auto retained = file.FindSnapshot(snapshot.snapshot_id);
			if (!retained || retained->manifest_list != snapshot.manifest_list ||
			    retained->manifests != snapshot.manifests) {
				throw TransactionError(OrphanError("catalog and metadata file disagree on retained snapshot " +
				                                   std::to_string(snapshot.snapshot_id)));
			}
		}
		for (auto source : {&file, &catalog}) {
			for (auto &ref : source->refs) {
				if (!file.FindSnapshot(ref.snapshot_id)) {
					throw InvalidConfigurationException(OrphanError("snapshot reference '" + ref.name +
					                                                "' points to unknown snapshot " +
					                                                std::to_string(ref.snapshot_id)));
				}
			}
		}
	}

	std::optional<int64_t> catalog_last_updated;
	//! The S3 routes references must keep to, set when the scan location is remote
	const OrphanS3Routes *routes = nullptr;

private:
	Context &context;
	FileSystem fs;
	const std::string &table_location;
	OrphanFileReferences &references;
};

struct OrphanCandidate {
	idx_t observations = 0;
	std::optional<std::pair<uint64_t, uint64_t>> local_identity;
};

//! Lists the files under the scan root that no reference names and that are older than the cutoff
struct OrphanScanner {
	OrphanScanner(Context &context, const OrphanFileReferences &references, int64_t older_than, bool for_deletion)
	    : context(context), fs(context.GetFileSystem()), references(references), older_than(older_than),
	      for_deletion(for_deletion) {
	}

	void Scan(const std::string &root) {
		if (IsLocalOrphanPath(root)) {
			ScanDirectoryTree(root);
		} else {
			ScanPrefix(root);
		}
		std::sort(candidates.begin(), candidates.end());
		candidates.erase(std::unique(candidates.begin(), candidates.end()), candidates.end());
	}

	void ScanDirectoryTree(const std::string &root) {
		std::vector<std::string> pending {root};
		std::set<std::string> visited;
		while (!pending.empty()) {
			auto directory = std::move(pending.back());
			pending.pop_back();
			auto directory_key = NormalizeOrphanPath(directory);
			if (!visited.insert(directory_key).second) {
				continue;
			}
			// a queued directory may have changed since its parent was listed
			ValidateOrphanPath(directory);
			std::optional<FileListing> listing;
			try {
				listing.emplace(fs.List(directory));
			} catch (std::exception &) {
				if (directory != root || fs.Stat(root)) {
					throw IOException(OrphanError("could not list directory: " + directory));
				}
				continue;
			}
			for (idx_t i = 0; i < listing->GetEntryCount(); i++) {
				auto name = listing->GetEntryPath(i);
				if (name.empty()) {
					continue;
				}
				auto path = StartsWith(name, "/") ? fs.Expand(name) : JoinOrphanPath(directory, name);
				auto key = NormalizeOrphanPath(path);
				if (!HasNormalizedPathPrefix(key, directory_key)) {
					throw InvalidConfigurationException(
					    OrphanError("listed path is outside its scan directory: " + path));
				}
				ValidateOrphanPath(path);
				auto metadata = fs.Stat(path);
				if (!metadata) {
					continue;
				}
				if (metadata->GetType() == FileType::DIRECTORY) {
					pending.push_back(std::move(path));
				} else if (metadata->GetType() == FileType::REGULAR) {
					scanned++;
					auto last_modified = metadata->GetLastModified();
					ScanFile(path, key, last_modified ? std::optional<int64_t>(last_modified->micros) : std::nullopt,
					         LocalFileIdentity(path), true);
				}
			}
		}
	}

	void ScanPrefix(const std::string &root) {
		auto prefix = DirectoryPrefix(root);
		auto key_prefix = OrphanReferenceKey(prefix);
		for (auto &path : fs.Glob(prefix + "**")) {
			if (!StartsWith(path, prefix)) {
				throw InvalidConfigurationException(
				    OrphanError("invalid listing result for S3 prefix " + prefix + ": " + path));
			}
			scanned++;
			if (path.find_first_of("?#") != std::string::npos || HasParentDirectoryReference(path)) {
				continue;
			}
			auto metadata = fs.Stat(path);
			auto last_modified = metadata ? metadata->GetLastModified() : std::nullopt;
			if (!last_modified || last_modified->micros <= 0) {
				continue;
			}
			ScanFile(path, key_prefix + path.substr(prefix.size()), last_modified->micros, std::nullopt, true);
		}
	}

	void ScanFile(const std::string &path, const std::string &key, std::optional<int64_t> last_modified,
	              std::optional<std::pair<uint64_t, uint64_t>> identity, bool observed) {
		if (references.Contains(key)) {
			return;
		}
		if (identity && references.local_ids.count(*identity)) {
			return;
		}
		auto modified = last_modified.value_or(0);
		if (!IsFiniteTimestamp(modified) || modified >= older_than) {
			return;
		}
		if (for_deletion) {
			auto &candidate = delete_candidates[path];
			if (observed) {
				candidate.observations++;
			}
			candidate.local_identity = identity;
		} else {
			candidates.push_back(path);
		}
	}

	Context &context;
	FileSystem fs;
	const OrphanFileReferences &references;
	int64_t older_than;
	bool for_deletion;
	int64_t scanned = 0;
	std::vector<std::string> candidates;
	std::map<std::string, OrphanCandidate> delete_candidates;
};

//! A fresh load of a table from the catalog, outside the transaction's view; as the original, the catalog's error
//! response for a missing table is the error
std::shared_ptr<LoadedTable> LoadCommittedTable(Context &context, const CatalogObject &object) {
	auto &database = *object.database;
	auto response =
	    Request(context, database.options,
	            database.Url("namespaces/" + object.schema->encoded + "/tables/" + UrlEncode(object.name)), true, true);
	if (response.missing) {
		if (!response.missing_error.empty()) {
			throw HTTPException(response.missing_error);
		}
		throw CatalogError("Table with name " + object.name + " does not exist!");
	}
	return database.ParseLoadResult(context, response.body, object.name);
}

void RemoveOrphanFilesBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto identifier_value = input.GetConstantArgument(0);
	if (identifier_value.IsNull()) {
		throw InvalidInputException(OrphanError("table identifier cannot be NULL"));
	}
	auto identifier = identifier_value.ToText();
	if (!identifier.empty() && identifier.back() == '.') {
		throw InvalidInputException("Table name " + identifier + " has an empty component");
	}
	CheckTableName(context, identifier);
	RemoveOrphanFiles orphan;
	orphan.name = identifier;
	auto parts = ParseQualifiedName(identifier);
	if (parts.size() < 3) {
		// the plan reloads the table by name when it runs: keep the name it resolves to now
		// as DuckDB's search path, a temporary table comes before the tables of the default catalog
		if (parts.size() == 1) {
			auto temp = QueryInTransaction(context, "SELECT count(*) FROM duckdb_tables() WHERE database_name = "
			                                        "'temp' AND table_name = " +
			                                            SQLString(parts.back()));
			if (!temp.empty() && GetInt(temp[0][0], 0) > 0) {
				throw InvalidInputException(OrphanError("'" + identifier + "' is not an Iceberg table"));
			}
		}
		auto object = FindCatalogObject(context, identifier, true);
		if (!object) {
			auto rows = QueryInTransaction(context, "SELECT count(*) FROM duckdb_tables() WHERE table_name = " +
			                                            SQLString(parts.back()));
			if (!rows.empty() && GetInt(rows[0][0], 0) > 0) {
				throw InvalidInputException(OrphanError("'" + identifier + "' is not an Iceberg table"));
			}
			throw CatalogError("Table with name " + identifier + " does not exist!");
		}
		orphan.name = CanonicalTableName(*object);
		parts = ParseQualifiedName(orphan.name);
	}
	orphan.database = parts[0];
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		auto option = Lower(input.GetArgName(i));
		if (option.empty()) {
			continue;
		}
		auto value = input.GetConstantArgument(i);
		if (value.IsNull()) {
			throw InvalidInputException(OrphanError("'" + option + "' cannot be NULL"));
		}
		if (option == "older_than") {
			auto micros = value.Cast(factory, factory.ParseType("TIMESTAMP")).Get<timestamp_t>().micros;
			if (!IsFiniteTimestamp(micros)) {
				throw InvalidInputException(OrphanError("'older_than' must be a finite timestamp"));
			}
			orphan.older_than_micros = micros;
		} else if (option == "location") {
			orphan.location = value.ToText();
			if (orphan.location.empty()) {
				throw InvalidInputException(OrphanError("'location' cannot be empty"));
			}
		} else if (option == "dry_run") {
			orphan.dry_run = value.Get<bool>();
		}
	}
	if (!orphan.dry_run) {
		orphan.database = RequireIcebergDatabase(context, orphan.database, REMOVE_ORPHAN_FILES_NAME);
		input.RegisterDatabaseAccess(orphan.database, DatabaseAccess::MODIFY_DATA);
	}
	auto varchar_list = factory.ParseType("VARCHAR[]");
	auto bigint = factory.ParseType("BIGINT");
	input.AddResultColumn("orphan_file_locations", varchar_list);
	input.AddResultColumn("deleted_file_count", bigint);
	input.AddResultColumn("scanned_files", bigint);
	input.AddResultColumn("referenced_files", bigint);
	input.AddResultColumn("error_code", factory.ParseType("VARCHAR"));
	input.AddResultColumn("failed_file_locations", varchar_list);
	input.AddResultColumn("failed_file_count", bigint);
	input.SetBindData<RemoveOrphanFiles>(std::move(orphan));
}

RemoveOrphanFilesResult ExecuteRemoveOrphanFiles(Context &context, const RemoveOrphanFiles &input) {
	if (!input.dry_run && !context.IsAutoCommit()) {
		throw TransactionError(OrphanError("physical file deletion requires autocommit"));
	}
	auto now_micros =
	    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
	        .count();
	auto default_cutoff = now_micros - ORPHAN_DEFAULT_RETENTION_MICROS;
	auto older_than = input.older_than_micros.value_or(default_cutoff);
	RemoveOrphanFilesResult result;
	if (!input.dry_run && older_than > default_cutoff) {
		result.error_code = "RETENTION_TOO_SHORT";
		return result;
	}
	RequireIcebergDatabase(context, input.database, REMOVE_ORPHAN_FILES_NAME);
	// as the original, the name resolves without a request, folded to the catalog's identifier case, and the cleanup
	// loads the table once
	auto object = FindCatalogObject(context, input.name, true, false, true);
	if (!object) {
		throw CatalogError("Table with name " + input.name + " does not exist!");
	}
	auto &transaction = *object->transaction;
	// cleanup is serialized with the other maintenance functions of the statement
	std::lock_guard<std::mutex> update_guard(transaction.update_lock);
	auto key = TableKey(object->schema->encoded, object->name);
	std::shared_ptr<LoadedTable> expected;
	{
		std::lock_guard<std::mutex> guard(transaction.lock);
		if (transaction.pending.count(key) || transaction.removed.count(key)) {
			throw TransactionError(std::string(REMOVE_ORPHAN_FILES_NAME) +
			                       " requires an unmodified catalog table; use a new transaction for '" + object->name +
			                       "'");
		}
		// a table the transaction loaded before keeps its identity
		auto entry = transaction.tables.find(key);
		if (entry != transaction.tables.end()) {
			expected = entry->second;
		}
	}
	auto load_table = [&](const LoadedTable *expect) {
		auto loaded = LoadCommittedTable(context, *object);
		auto &metadata = loaded->table.metadata;
		if (expect && (metadata.table_uuid.empty() || metadata.table_uuid != expect->table.metadata.table_uuid ||
		               metadata.location != expect->table.metadata.location)) {
			throw TransactionError(OrphanError("table identity or location changed during orphan scanning"));
		}
		return loaded;
	};
	auto response = load_table(expected.get());
	auto &catalog_metadata = response->table.metadata;
	ReferencedFileCollector::ValidateOrphanScanMetadata(catalog_metadata);
	if (!OrphanGCEnabled(catalog_metadata)) {
		result.error_code = "GC_DISABLED";
		return result;
	}
	if (response->metadata_location.empty()) {
		result.error_code = "MISSING_METADATA_LOCATION";
		return result;
	}
	auto fs = context.GetFileSystem();
	if (catalog_metadata.location.empty()) {
		result.error_code = "PREFIX_MISMATCH";
		return result;
	}
	auto table_location = ExpandStoredOrphanPath(fs, catalog_metadata.location, "table location");
	auto scan_root = input.location.empty() ? table_location : fs.Expand(input.location);
	if (HasParentDirectoryReference(scan_root) || !HasOrphanPathPrefix(scan_root, table_location)) {
		result.error_code = "PREFIX_MISMATCH";
		return result;
	}
	RequireAbsoluteOrphanPath(scan_root, "scan location");
	if (!input.dry_run && IsStorageRoot(scan_root)) {
		throw InvalidConfigurationException(
		    OrphanError("physical deletion requires a directory below the storage root"));
	}
	if (!input.dry_run && !IsLocalOrphanPath(scan_root) && !StartsWith(scan_root, "s3://")) {
		throw NotImplementedException(OrphanError("physical deletion is only supported for local paths and s3://"));
	}
	if (!IsLocalOrphanPath(scan_root) && !CanonicalS3Scheme(Lower(scan_root.substr(0, scan_root.find("://"))))) {
		throw InvalidInputException(OrphanError("unsupported remote scan location " + scan_root));
	}
	OrphanS3Routes routes(context);
	routes.ValidateScanRoot(scan_root);
	auto metadata_location = ExpandStoredOrphanPath(fs, response->metadata_location, "metadata-location");
	OrphanFileReferences references(OrphanReferenceKey(scan_root));
	ReferencedFileCollector collector(context, table_location, references);
	collector.routes = &routes;
	collector.catalog_last_updated = LastUpdatedMs(response->metadata_json);
	if (auto error = collector.CollectFromMetadataFile(metadata_location, catalog_metadata, true)) {
		result.error_code = *error;
		return result;
	}
	// as the original, the files the catalog response names are protected too (GetSpecMetadata)
	collector.CollectMetadataFiles(ResponseMetadataJson(*response));
	OrphanScanner scanner(context, references, older_than, !input.dry_run);
	scanner.Scan(scan_root);
	result.scanned_files = scanner.scanned;
	result.referenced_files = static_cast<int64_t>(references.files.size());
	if (scanner.delete_candidates.empty()) {
		result.file_locations = std::move(scanner.candidates);
		return result;
	}
	// appends publish new files within the retention period: protect what the head of the table names now
	auto refreshed = load_table(response.get());
	if (refreshed->metadata_location.empty()) {
		result.error_code = "MISSING_METADATA_LOCATION";
		return result;
	}
	ReferencedFileCollector::ValidateOrphanScanMetadata(refreshed->table.metadata);
	if (!OrphanGCEnabled(refreshed->table.metadata)) {
		result.error_code = "GC_DISABLED";
		return result;
	}
	if (refreshed->metadata_location != response->metadata_location) {
		collector.catalog_last_updated = LastUpdatedMs(refreshed->metadata_json);
		auto path = ExpandStoredOrphanPath(fs, refreshed->metadata_location, "metadata-location");
		if (auto error = collector.CollectFromMetadataFile(path, refreshed->table.metadata, false)) {
			result.error_code = *error;
			return result;
		}
	}
	collector.CollectMetadataFiles(ResponseMetadataJson(*refreshed));
	for (auto &entry : scanner.delete_candidates) {
		auto &path = entry.first;
		auto &file = entry.second;
		if (references.Contains(OrphanReferenceKey(path)) ||
		    (file.local_identity && references.local_ids.count(*file.local_identity))) {
			continue;
		}
		bool deleted = false;
		if (file.observations == 1) {
			try {
				if (IsLocalOrphanPath(path)) {
					ValidateOrphanPath(path);
				}
				fs.Remove(path);
				deleted = true;
			} catch (Exception &ex) {
				auto code = ex.GetCode();
				if (code / 1000 != DUCKDB_V2_ERROR_IO_GENERAL / 1000 &&
				    code != DUCKDB_V2_ERROR_CONFIGURATION_PERMISSION) {
					throw;
				}
			}
		}
		if (deleted) {
			result.file_locations.push_back(path);
		} else {
			result.failed_file_locations.push_back(path);
			result.error_code = "FILE_DELETE_FAILED";
		}
	}
	return result;
}

void RemoveOrphanFilesInit(TableFunction::InitGlobalInput &input) {
	auto &orphan = input.GetBindData<RemoveOrphanFiles>();
	RemoveOrphanFilesState state;
	state.dry_run = orphan.dry_run;
	state.result = ExecuteRemoveOrphanFiles(input.GetContext(), orphan);
	input.SetGlobalState<RemoveOrphanFilesState>(std::move(state));
}

Value VarcharList(Factory &factory, const std::vector<std::string> &paths) {
	if (paths.empty()) {
		return Value::CreateList(factory, factory.ParseType("VARCHAR"));
	}
	std::vector<Value> values;
	for (auto &path : paths) {
		values.push_back(Value::Create(factory, varchar_t(path)));
	}
	return Value::CreateList(factory, values);
}

void RemoveOrphanFilesExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<RemoveOrphanFilesState>();
	auto chunk = input.GetOutputChunk();
	if (state.done) {
		for (idx_t i = 0; i < 7; i++) {
			chunk.GetVector(i).SetSize(0);
		}
		return;
	}
	state.done = true;
	auto &factory = input.GetContext().GetFactory();
	auto &result = state.result;
	std::vector<Value> values;
	values.push_back(VarcharList(factory, result.file_locations));
	values.push_back(Value::Create(factory, static_cast<int64_t>(state.dry_run ? 0 : result.file_locations.size())));
	values.push_back(Value::Create(factory, result.scanned_files));
	values.push_back(Value::Create(factory, result.referenced_files));
	values.push_back(Value::Create(factory, varchar_t(result.error_code)));
	values.push_back(VarcharList(factory, result.failed_file_locations));
	values.push_back(Value::Create(factory, static_cast<int64_t>(result.failed_file_locations.size())));
	for (idx_t i = 0; i < values.size(); i++) {
		auto output = chunk.GetVector(i);
		output.SetSize(1);
		output.SetValue(0, values[i]);
	}
}

void RemoveOrphanFilesToString(TableFunction::ToStringInput &input) {
	auto &orphan = input.GetBindData<RemoveOrphanFiles>();
	input.Set("Table", orphan.name);
	input.Set("Dry Run", orphan.dry_run ? "true" : "false");
}

//===--------------------------------------------------------------------===//
// iceberg_move_column: moves a column, or a field of a struct, first or before or after a sibling, in a new schema
//===--------------------------------------------------------------------===//
enum class ColumnMove : uint8_t { FIRST, BEFORE, AFTER };

struct MoveColumn {
	std::string name;
	std::vector<std::string> column_path;
	ColumnMove move = ColumnMove::FIRST;
	std::vector<std::string> reference_path;
};

struct MoveColumnState {
	bool done = false;
	int32_t previous_schema_id = 0;
	int32_t current_schema_id = 0;
};

//! A column path as ALTER TABLE takes it: 'c', 's.f', 'l.element.f', with double quotes around a name with a dot
std::vector<std::string> MoveColumnPath(const Value &value, const std::string &argument) {
	if (value.IsNull()) {
		throw InvalidInputException("iceberg_move_column: " + argument + " cannot be NULL");
	}
	auto text = value.ToText();
	auto error = [&]() {
		return InvalidInputException("iceberg_move_column: " + argument + " '" + text + "' is not a column name");
	};
	std::vector<std::string> result;
	std::string current;
	bool quoted = false;
	for (idx_t i = 0; i < text.size(); i++) {
		auto c = text[i];
		if (c == '"') {
			if (quoted && i + 1 < text.size() && text[i + 1] == '"') {
				current += '"';
				i++;
			} else {
				quoted = !quoted;
			}
		} else if (c == '.' && !quoted) {
			if (current.empty()) {
				throw error();
			}
			result.push_back(std::move(current));
			current.clear();
		} else {
			current += c;
		}
	}
	if (quoted || current.empty()) {
		throw error();
	}
	result.push_back(std::move(current));
	return result;
}

void MoveColumnBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	MoveColumn bind;
	if (input.GetConstantArgument(0).IsNull()) {
		throw InvalidInputException("iceberg_move_column: table_name cannot be NULL");
	}
	bind.name = input.GetConstantArgument(0).ToText();
	bind.column_path = MoveColumnPath(input.GetConstantArgument(1), "column_name");
	idx_t moves = 0;
	for (std::string option : {"first", "after", "before"}) {
		auto index = input.FindArg(option);
		if (!index) {
			continue;
		}
		auto value = input.GetConstantArgument(*index);
		moves++;
		if (option == "first") {
			if (value.IsNull()) {
				throw InvalidInputException("iceberg_move_column: 'first' cannot be NULL");
			}
			if (!value.Get<bool>()) {
				throw InvalidInputException("iceberg_move_column: 'first' cannot be false");
			}
			bind.move = ColumnMove::FIRST;
		} else if (option == "before" || option == "after") {
			bind.move = option == "before" ? ColumnMove::BEFORE : ColumnMove::AFTER;
			bind.reference_path = MoveColumnPath(value, "'" + option + "'");
		}
	}
	if (moves != 1) {
		throw InvalidInputException("iceberg_move_column: exactly one of 'first', 'after' and 'before' must be given");
	}
	auto object = RequireCatalogTable(context, bind.name, "iceberg_move_column");
	input.RegisterDatabaseAccess(object.database->database_name, DatabaseAccess::ALTER_CATALOG);
	input.AddResultColumn("previous_schema_id", factory.ParseType("INTEGER"));
	input.AddResultColumn("current_schema_id", factory.ParseType("INTEGER"));
	input.SetBindData<MoveColumn>(std::move(bind));
}

//! The position of the field of an id among its siblings
std::optional<idx_t> FieldIndex(const std::vector<IcebergColumn> &fields, int32_t id) {
	for (idx_t i = 0; i < fields.size(); i++) {
		if (fields[i].id == id) {
			return i;
		}
	}
	return std::nullopt;
}

//! Stages a schema with the column moved, unless it stands there already
void MoveColumnInit(TableFunction::InitGlobalInput &input) {
	auto &context = input.GetContext();
	auto &bind = input.GetBindData<MoveColumn>();
	auto object = FindCatalogObject(context, bind.name, true);
	if (!object || !object->loaded) {
		throw CatalogError("Table with name " + bind.name + " does not exist!");
	}
	auto &transaction = *object->transaction;
	// several calls in one statement run on different threads: each one reads the schema the one before staged
	std::lock_guard<std::mutex> update_guard(transaction.update_lock);
	auto key = TableKey(object->schema->encoded, object->name);
	auto current = transaction.GetState(key, object->loaded);
	auto &metadata = current->table.metadata;
	auto schema = metadata.GetSchema(metadata.current_schema_id);
	MoveColumnState state;
	state.previous_schema_id = metadata.current_schema_id;
	state.current_schema_id = metadata.current_schema_id;
	ThrowIfMapKey(schema, bind.column_path);
	ThrowIfVariantChild(schema, bind.column_path);
	if (bind.move != ColumnMove::FIRST) {
		ThrowIfVariantChild(schema, bind.reference_path);
	}
	auto path_name = DottedPath(bind.column_path);
	auto column = TryFindField(schema, bind.column_path);
	if (!column) {
		throw InvalidInputException("Cannot move missing column: " + path_name);
	}
	auto column_id = column->id;
	std::optional<int32_t> reference_id;
	if (bind.move != ColumnMove::FIRST) {
		auto direction = bind.move == ColumnMove::BEFORE ? "before" : "after";
		auto reference = TryFindField(schema, bind.reference_path);
		if (!reference) {
			throw InvalidInputException("Cannot move " + path_name + " " + direction +
			                            " missing column: " + DottedPath(bind.reference_path));
		}
		if (reference->id == column_id) {
			throw InvalidInputException("Cannot move " + path_name + " " + direction + " itself");
		}
		reference_id = reference->id;
	}
	// the siblings of the column: the fields of the struct it is in, or the columns of the table
	auto *siblings = &schema.columns;
	if (bind.column_path.size() > 1) {
		auto parent =
		    TryFindField(schema, std::vector<std::string>(bind.column_path.begin(), bind.column_path.end() - 1));
		if (parent->type != "struct") {
			throw InvalidInputException("Cannot move " + path_name + ": its parent is not a struct (type: " +
			                            DuckDBType(context.GetFactory(), *parent).ToText() + ")");
		}
		siblings = &parent->children;
	}
	auto from = *FieldIndex(*siblings, column_id);
	idx_t to = 0;
	if (reference_id) {
		auto reference_index = FieldIndex(*siblings, *reference_id);
		if (!reference_index) {
			throw InvalidInputException("Cannot move " + path_name + " to a different struct");
		}
		// where the reference stands once the column is taken out
		auto position = *reference_index > from ? *reference_index - 1 : *reference_index;
		to = bind.move == ColumnMove::BEFORE ? position : position + 1;
	}
	auto field = std::move((*siblings)[from]);
	siblings->erase(siblings->begin() + static_cast<std::ptrdiff_t>(from));
	siblings->insert(siblings->begin() + static_cast<std::ptrdiff_t>(to), std::move(field));
	if (SchemaToJSON(schema) != SchemaToJSON(metadata.GetSchema(metadata.current_schema_id))) {
		// a move back to an earlier order only sets the current schema: the commit asserts the schema it replaces,
		// which a schema change another writer committed meanwhile would otherwise be undone by
		auto updates = SchemaChangeUpdates(metadata, schema, metadata.last_column_id);
		for (auto &update : SchemaPropertyUpdates(context, metadata, schema, object->name)) {
			updates.push_back(std::move(update));
		}
		transaction.StageUpdates(*object->schema, object->name, object->loaded,
		                         {"{\"type\": \"assert-current-schema-id\", \"current-schema-id\": " +
		                          std::to_string(metadata.current_schema_id) + "}"},
		                         updates);
		state.current_schema_id = transaction.GetState(key, object->loaded)->table.metadata.current_schema_id;
	}
	input.SetGlobalState<MoveColumnState>(state);
}

void MoveColumnExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<MoveColumnState>();
	auto chunk = input.GetOutputChunk();
	if (state.done) {
		chunk.GetVector(0).SetSize(0);
		chunk.GetVector(1).SetSize(0);
		return;
	}
	state.done = true;
	auto &factory = input.GetContext().GetFactory();
	for (idx_t i = 0; i < 2; i++) {
		auto output = chunk.GetVector(i);
		output.SetSize(1);
		output.SetValue(0, Value::Create(factory, i == 0 ? state.previous_schema_id : state.current_schema_id));
	}
}

//===--------------------------------------------------------------------===//
// iceberg_rewrite_data_files: compacts small and large data files into files of the target size, in a `replace`
// snapshot. The candidates are picked as Spark's SizeBasedFileRewriter picks them.
//===--------------------------------------------------------------------===//
constexpr int64_t MIN_TARGET_FILE_SIZE_BYTES = 100;

//! A byte count, or a formatted size such as `16MB` or `1 GiB`
int64_t ParseByteSize(const std::string &text, const std::string &what) {
	auto error = [&](const std::string &reason) {
		return InvalidInputException("iceberg_rewrite_data_files: invalid '" + what + "': " + reason);
	};
	idx_t pos = 0;
	while (pos < text.size() && std::isspace(static_cast<unsigned char>(text[pos]))) {
		pos++;
	}
	auto start = pos;
	while (pos < text.size() && (std::isdigit(static_cast<unsigned char>(text[pos])) || text[pos] == '.')) {
		pos++;
	}
	if (pos == start) {
		throw error("Unable to parse '" + text + "' as a number of bytes");
	}
	double number;
	try {
		number = std::stod(text.substr(start, pos - start));
	} catch (std::exception &) {
		throw error("Unable to parse '" + text + "' as a number of bytes");
	}
	auto unit = Lower(text.substr(pos));
	unit.erase(
	    std::remove_if(unit.begin(), unit.end(), [](char c) { return std::isspace(static_cast<unsigned char>(c)); }),
	    unit.end());
	static const std::pair<const char *, double> UNITS[] = {
	    {"", 1},     {"b", 1},     {"byte", 1},     {"bytes", 1},       {"kb", 1e3},           {"mb", 1e6},
	    {"gb", 1e9}, {"tb", 1e12}, {"kib", 1024.0}, {"mib", 1048576.0}, {"gib", 1073741824.0}, {"tib", 1099511627776.0},
	    {"k", 1e3},  {"m", 1e6},   {"g", 1e9},      {"t", 1e12}};
	for (auto &candidate : UNITS) {
		if (unit == candidate.first) {
			auto bytes = number * candidate.second;
			if (bytes > static_cast<double>(std::numeric_limits<int64_t>::max())) {
				throw InvalidInputException("iceberg_rewrite_data_files: '" + what + "' is too large");
			}
			return static_cast<int64_t>(bytes);
		}
	}
	throw error("Unknown unit for '" + text + "'");
}

int64_t ByteSizeArgument(const Value &value, const std::string &what) {
	if (value.IsNull()) {
		throw InvalidInputException("iceberg_rewrite_data_files: '" + what + "' cannot be NULL");
	}
	int64_t bytes;
	if (value.GetLogicalType().GetTypeId() == LogicalTypeId::VARCHAR) {
		bytes = ParseByteSize(value.ToText(), what);
	} else {
		bytes = GetInt(value);
	}
	// a minimum may be 0, a target or maximum must be positive
	if (what == "min_file_size_bytes" ? bytes < 0 : bytes <= 0) {
		throw InvalidInputException("iceberg_rewrite_data_files: '" + what + "' must be " +
		                            (what == "min_file_size_bytes" ? ">= 0" : "> 0") + " bytes, got " +
		                            std::to_string(bytes));
	}
	return bytes;
}

struct RewriteDataFiles {
	std::string name;
	std::optional<int64_t> target_file_size_bytes;
	std::optional<int64_t> min_file_size_bytes;
	std::optional<int64_t> max_file_size_bytes;
	int64_t min_input_files = 5;
	std::optional<int64_t> max_files_to_rewrite;
	//! A file with at least this many applicable delete files is rewritten whatever its size; Iceberg Java's
	//! default, Integer.MAX_VALUE, leaves it off
	int64_t delete_file_threshold = std::numeric_limits<int32_t>::max();
	//! A file whose file-scoped deletes remove at least this share of its rows is rewritten whatever its size
	double delete_ratio_threshold = 0.3;
	bool rewrite_all = false;
	std::optional<int32_t> output_spec_id;
};

struct RewriteDataFilesState {
	bool done = false;
	int64_t rewritten_data_files = 0;
	int64_t added_data_files = 0;
	int64_t rewritten_bytes = 0;
	int64_t removed_delete_files = 0;
};

//! A count bound as BIGINT would round a fractional argument, so the value is checked for a whole number first
int64_t WholeNumberArgument(const Value &value, const std::string &what) {
	auto text = value.ToText();
	auto refuse = [&]() {
		return InvalidInputException("iceberg_rewrite_data_files: '" + what + "' must be a whole number, got " + text);
	};
	// a string is not a number, even when it reads as one
	if (value.GetLogicalType().GetTypeId() == LogicalTypeId::VARCHAR) {
		throw refuse();
	}
	if (text.find_first_of("eEnN") != std::string::npos) {
		// a DOUBLE in scientific notation, inf or nan
		char *end = nullptr;
		auto number = std::strtod(text.c_str(), &end);
		if (text.empty() || end != text.c_str() + text.size() || !std::isfinite(number) ||
		    std::floor(number) != number) {
			throw refuse();
		}
		return static_cast<int64_t>(number);
	}
	// the decimal text, so that a fraction beyond DOUBLE precision is still seen
	auto dot = text.find('.');
	if (dot != std::string::npos && text.find_first_not_of('0', dot + 1) != std::string::npos) {
		throw refuse();
	}
	auto whole = text.substr(0, dot);
	char *end = nullptr;
	errno = 0;
	auto number = std::strtoll(whole.c_str(), &end, 10);
	if (whole.empty() || whole == "-" || end != whole.c_str() + whole.size() || errno == ERANGE) {
		throw refuse();
	}
	return number;
}

//! The rewrite plans from the committed files, so it follows only a format-version upgrade of the transaction. When
//! it stages, a rewrite of the same statement that staged first is a change after a rewrite.
void ThrowIfRewriteFollowsChanges(const CatalogObject &object, bool staging) {
	auto key = TableKey(object.schema->encoded, object.name);
	std::lock_guard<std::mutex> guard(object.transaction->lock);
	auto pending = object.transaction->pending.find(key);
	if (pending == object.transaction->pending.end()) {
		return;
	}
	auto &table = pending->second;
	if (staging && table.rewrites) {
		throw InvalidInputException("Cannot change table \"" + object.name +
		                            "\" after rewriting its data files in the same transaction");
	}
	bool changed = table.assert_create || table.main_snapshot_id || !table.appends.empty() || table.replaces ||
	               table.rolls_back || table.rewrites;
	for (auto &update : table.updates) {
		JsonDocument update_doc(update, "table update");
		changed = changed || JsonString(update_doc.Root(), "action") != "upgrade-format-version";
	}
	if (changed) {
		throw NotImplementedException("iceberg_rewrite_data_files: table '" + object.name +
		                              "' has uncommitted changes in this transaction; commit them first");
	}
}

void RewriteDataFilesBind(TableFunction::BindInput &input) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	RewriteDataFiles rewrite;
	rewrite.name = ArgumentText(input, 0);
	CheckTableName(context, rewrite.name);
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		auto option = Lower(input.GetArgName(i));
		if (option.empty()) {
			continue;
		}
		auto value = input.GetConstantArgument(i);
		if (option == "target_file_size_bytes" || option == "min_file_size_bytes" || option == "max_file_size_bytes") {
			auto bytes = ByteSizeArgument(value, option);
			(option == "target_file_size_bytes" ? rewrite.target_file_size_bytes
			 : option == "min_file_size_bytes"  ? rewrite.min_file_size_bytes
			                                    : rewrite.max_file_size_bytes) = bytes;
		} else if (option == "min_input_files") {
			auto count = GetInt(value, 0);
			if (count < 1) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'min_input_files' must be >= 1, got " +
				                            std::to_string(count));
			}
			rewrite.min_input_files = count;
		} else if (option == "max_files_to_rewrite") {
			if (value.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'max_files_to_rewrite' cannot be NULL");
			}
			auto count = GetInt(value);
			if (count < 1) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'max_files_to_rewrite' must be >= 1, got " +
				                            std::to_string(count));
			}
			rewrite.max_files_to_rewrite = count;
		} else if (option == "delete_file_threshold") {
			if (value.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'delete_file_threshold' cannot be NULL");
			}
			auto threshold = WholeNumberArgument(value, option);
			if (threshold < 0) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'delete_file_threshold' must be >= 0, got " +
				                            std::to_string(threshold));
			}
			rewrite.delete_file_threshold = threshold;
		} else if (option == "delete_ratio_threshold") {
			if (value.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'delete_ratio_threshold' cannot be NULL");
			}
			auto ratio = value.Get<double>();
			// also refuses NaN
			if (!(ratio > 0 && ratio <= 1)) {
				throw InvalidInputException(
				    "iceberg_rewrite_data_files: 'delete_ratio_threshold' must be > 0 and <= 1, got " + value.ToText());
			}
			rewrite.delete_ratio_threshold = ratio;
		} else if (option == "rewrite_all") {
			rewrite.rewrite_all = !value.IsNull() && value.Get<bool>();
		} else if (option == "output_spec_id") {
			if (value.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'output_spec_id' cannot be NULL");
			}
			rewrite.output_spec_id = static_cast<int32_t>(GetInt(value));
		}
	}
	if (rewrite.min_file_size_bytes && rewrite.max_file_size_bytes &&
	    *rewrite.min_file_size_bytes > *rewrite.max_file_size_bytes) {
		throw InvalidInputException(
		    "iceberg_rewrite_data_files: 'min_file_size_bytes' (" + std::to_string(*rewrite.min_file_size_bytes) +
		    ") must be <= 'max_file_size_bytes' (" + std::to_string(*rewrite.max_file_size_bytes) + ")");
	}
	// a target given here is checked against the thresholds now, which default to 75% and 180% of it
	if (rewrite.target_file_size_bytes) {
		auto target = *rewrite.target_file_size_bytes;
		auto min_size = rewrite.min_file_size_bytes.value_or(target * 3 / 4);
		auto max_size = rewrite.max_file_size_bytes.value_or(target * 9 / 5);
		if (target <= min_size) {
			throw InvalidInputException("iceberg_rewrite_data_files: 'target_file_size_bytes' (" +
			                            std::to_string(target) + ") must be > 'min_file_size_bytes' (" +
			                            std::to_string(min_size) + ")");
		}
		if (target >= max_size) {
			throw InvalidInputException("iceberg_rewrite_data_files: 'target_file_size_bytes' (" +
			                            std::to_string(target) + ") must be < 'max_file_size_bytes' (" +
			                            std::to_string(max_size) + ")");
		}
	}
	auto parts = ParseQualifiedName(rewrite.name);
	if (parts.size() == 3) {
		auto databases =
		    QueryInTransaction(context, "SELECT count(*) FROM duckdb_databases() WHERE lower(database_name) = lower(" +
		                                    SQLString(parts[0]) + ")");
		if (databases.empty() || GetInt(databases[0][0], 0) == 0) {
			throw CatalogError("Catalog \"" + parts[0] + "\" does not exist!");
		}
	}
	auto object = RequireCatalogTable(context, rewrite.name, "iceberg_rewrite_data_files");
	VerifyEncryption(*object.loaded, object.name, true);
	ThrowIfRewriteFollowsChanges(object, false);
	// the rewrite runs later, when the search path may name another table
	rewrite.name = CanonicalTableName(object);
	input.RegisterDatabaseAccess(object.database->database_name, DatabaseAccess::ALTER_CATALOG);
	// Spark's result columns
	for (auto column : {"rewritten_data_files_count", "added_data_files_count", "rewritten_bytes_count",
	                    "failed_data_files_count", "removed_delete_files_count"}) {
		input.AddResultColumn(column, factory.ParseType("BIGINT"));
	}
	input.SetBindData<RewriteDataFiles>(std::move(rewrite));
}

int64_t TargetFileSizeProperty(const IcebergTableMetadata &metadata) {
	for (auto property : {"write.parquet.target-file-size-bytes", "write.target-file-size-bytes"}) {
		auto entry = metadata.properties.find(property);
		if (entry != metadata.properties.end()) {
			auto bytes = ParseByteSize(entry->second, property);
			if (bytes < MIN_TARGET_FILE_SIZE_BYTES) {
				throw InvalidInputException("iceberg_rewrite_data_files: '" + std::string(property) +
				                            "' must be >= " + std::to_string(MIN_TARGET_FILE_SIZE_BYTES) +
				                            " bytes, got " + std::to_string(bytes));
			}
			return bytes;
		}
	}
	return DEFAULT_TARGET_FILE_SIZE_BYTES;
}

//! The files of a group the rewrite may pick, and how many files and bytes of it are eligible
struct RewriteBucket {
	int64_t eligible_count = 0;
	int64_t eligible_bytes = 0;
	bool too_many_deletes = false;
	std::vector<std::pair<const IcebergManifestWithEntries *, const IcebergManifestEntry *>> retained;
};

void RewriteDataFilesInit(TableFunction::InitGlobalInput &input) {
	auto &context = input.GetContext();
	auto &rewrite = input.GetBindData<RewriteDataFiles>();
	RewriteDataFilesState result;
	auto object = FindCatalogObject(context, rewrite.name, true);
	if (!object || !object->loaded) {
		throw CatalogError("Table with name " + rewrite.name + " does not exist!");
	}
	auto key = TableKey(object->schema->encoded, object->name);
	auto state = object->transaction->GetState(key, object->loaded);
	auto &metadata = state->table.metadata;
	if (metadata.format_version < 2) {
		throw NotImplementedException("iceberg_rewrite_data_files on Iceberg V" +
		                              std::to_string(metadata.format_version) + " tables");
	}
	RequireWritableVersion(metadata);
	auto target = rewrite.target_file_size_bytes ? *rewrite.target_file_size_bytes : TargetFileSizeProperty(metadata);
	// Spark's SizeBasedFileRewriter: files under 75% or over 180% of the target are rewritten
	auto min_size = rewrite.min_file_size_bytes.value_or(target * 3 / 4);
	auto max_size = rewrite.max_file_size_bytes.value_or(target * 9 / 5);
	if (min_size > max_size) {
		throw InvalidInputException("iceberg_rewrite_data_files: resolved 'min_file_size_bytes' (" +
		                            std::to_string(min_size) + ") must be <= 'max_file_size_bytes' (" +
		                            std::to_string(max_size) + ")");
	}
	if (target <= min_size) {
		throw InvalidInputException("iceberg_rewrite_data_files: resolved 'target_file_size_bytes' (" +
		                            std::to_string(target) + ") must be > 'min_file_size_bytes' (" +
		                            std::to_string(min_size) + ")");
	}
	if (target >= max_size) {
		throw InvalidInputException("iceberg_rewrite_data_files: resolved 'target_file_size_bytes' (" +
		                            std::to_string(target) + ") must be < 'max_file_size_bytes' (" +
		                            std::to_string(max_size) + ")");
	}
	ThrowIfRewriteFollowsChanges(*object, true);
	auto output_spec_id = rewrite.output_spec_id.value_or(metadata.default_spec_id);
	if (!metadata.partition_specs.count(output_spec_id)) {
		throw InvalidInputException("iceberg_rewrite_data_files: 'output_spec_id' " + std::to_string(output_spec_id) +
		                            " does not exist in the table partition specs");
	}
	if (output_spec_id != metadata.default_spec_id) {
		throw InvalidInputException("iceberg_rewrite_data_files: 'output_spec_id' " + std::to_string(output_spec_id) +
		                            " is not the table's current default partition spec " +
		                            std::to_string(metadata.default_spec_id) +
		                            "; rewriting data files into a historical partition spec is not supported");
	}
	const IcebergSnapshot *current =
	    metadata.current_snapshot_id ? metadata.FindSnapshot(*metadata.current_snapshot_id) : nullptr;
	if (!current) {
		input.SetGlobalState<RewriteDataFilesState>(result);
		return;
	}
	if (!current->sequence_number) {
		throw InvalidConfigurationException("snapshot.sequence_number is not set");
	}
	IcebergOptions options;
	auto manifests = std::make_shared<std::vector<IcebergManifestWithEntries>>(
	    ReadSnapshotManifests(context, state->table, *current, options));

	std::vector<std::pair<const IcebergManifestWithEntries *, const IcebergManifestEntry *>> delete_files;
	for (auto &manifest : *manifests) {
		if (manifest.manifest.content != ManifestContent::DELETES) {
			continue;
		}
		for (auto &entry : manifest.entries) {
			if (entry.status != EntryStatus::DELETED && (entry.data_file.content == FileContent::POSITION_DELETES ||
			                                             entry.data_file.content == FileContent::EQUALITY_DELETES)) {
				delete_files.emplace_back(&manifest, &entry);
			}
		}
	}
	auto is_deletion_vector = [](const IcebergDataFile &file) {
		return Lower(file.file_format) == "puffin";
	};
	// Iceberg Java's BinPackRewriteFilePlanner: tooManyDeletes || tooHighDeleteRatio
	auto too_many_deletes = [&](const IcebergManifestWithEntries &manifest, const IcebergManifestEntry &entry) {
		if (rewrite.delete_file_threshold == 0) {
			return true;
		}
		auto &data_file = entry.data_file;
		std::vector<const IcebergDataFile *> matched;
		bool has_deletion_vector = false;
		for (auto &candidate : delete_files) {
			if (!DeleteFileAppliesTo(metadata, candidate.first->manifest, *candidate.second, manifest.manifest,
			                         entry)) {
				continue;
			}
			matched.push_back(&candidate.second->data_file);
			has_deletion_vector = has_deletion_vector || is_deletion_vector(candidate.second->data_file);
		}
		int64_t delete_file_count = 0;
		int64_t file_scoped_deleted_rows = 0;
		for (auto delete_file : matched) {
			// a deletion vector supersedes the position delete files of its data file
			if (has_deletion_vector && delete_file->content == FileContent::POSITION_DELETES &&
			    !is_deletion_vector(*delete_file)) {
				continue;
			}
			delete_file_count++;
			if (delete_file->content == FileContent::POSITION_DELETES && SingleReferencedDataFile(*delete_file) &&
			    delete_file->record_count > 0 && file_scoped_deleted_rows < data_file.record_count) {
				file_scoped_deleted_rows +=
				    std::min(delete_file->record_count, data_file.record_count - file_scoped_deleted_rows);
			}
		}
		if (delete_file_count >= rewrite.delete_file_threshold) {
			return true;
		}
		if (delete_file_count == 0 || data_file.record_count <= 0) {
			return false;
		}
		return static_cast<double>(file_scoped_deleted_rows) / static_cast<double>(data_file.record_count) >=
		       rewrite.delete_ratio_threshold;
	};
	auto consider = [&](RewriteBucket &bucket, const IcebergManifestWithEntries &manifest,
	                    const IcebergManifestEntry &entry) {
		auto size = entry.data_file.file_size_in_bytes;
		// a threshold of 0 takes a file without deletes too
		auto deletes =
		    (!delete_files.empty() || rewrite.delete_file_threshold == 0) && too_many_deletes(manifest, entry);
		if (!rewrite.rewrite_all && !deletes && size >= min_size && size <= max_size) {
			return;
		}
		bucket.too_many_deletes = bucket.too_many_deletes || deletes;
		bucket.eligible_count++;
		bucket.eligible_bytes += size;
		if (rewrite.max_files_to_rewrite &&
		    static_cast<int64_t>(bucket.retained.size()) >= *rewrite.max_files_to_rewrite) {
			return;
		}
		bucket.retained.emplace_back(&manifest, &entry);
	};
	// Spark's SizeBasedFileRewriter: a lone file over the maximum is split, a group with too many deletes is
	// rewritten whatever its size, and otherwise it takes enough files, or two files with more than the target
	auto qualifies = [&](const RewriteBucket &bucket) {
		if (rewrite.rewrite_all || (bucket.eligible_count == 1 && bucket.eligible_bytes > max_size) ||
		    bucket.too_many_deletes || bucket.eligible_count >= rewrite.min_input_files) {
			return true;
		}
		return bucket.eligible_count >= 2 && bucket.eligible_bytes > target;
	};
	auto live_data = [](const IcebergManifestEntry &entry) {
		return entry.status != EntryStatus::DELETED && entry.data_file.content == FileContent::DATA;
	};
	std::vector<RewriteBucket *> order;
	RewriteBucket unpartitioned_bucket;
	std::map<std::string, RewriteBucket> per_partition;
	RewriteBucket other_specs;
	if (metadata.GetPartitionSpec(metadata.default_spec_id).IsUnpartitioned()) {
		auto complete = [&]() {
			return rewrite.max_files_to_rewrite &&
			       static_cast<int64_t>(unpartitioned_bucket.retained.size()) >= *rewrite.max_files_to_rewrite &&
			       qualifies(unpartitioned_bucket);
		};
		for (auto &manifest : *manifests) {
			if (manifest.manifest.content != ManifestContent::DATA || complete()) {
				continue;
			}
			for (auto &entry : manifest.entries) {
				if (!live_data(entry)) {
					continue;
				}
				consider(unpartitioned_bucket, manifest, entry);
				if (complete()) {
					break;
				}
			}
		}
		order.push_back(&unpartitioned_bucket);
	} else {
		for (auto &manifest : *manifests) {
			if (manifest.manifest.content != ManifestContent::DATA) {
				continue;
			}
			auto &spec = metadata.GetPartitionSpec(manifest.manifest.partition_spec_id);
			for (auto &entry : manifest.entries) {
				if (!live_data(entry)) {
					continue;
				}
				if (manifest.manifest.partition_spec_id != output_spec_id) {
					consider(other_specs, manifest, entry);
					continue;
				}
				// the partition values by field id, length-prefixed
				std::vector<std::pair<int32_t, std::optional<std::string>>> values;
				for (auto &value : entry.data_file.partition) {
					int32_t field_id = 0;
					for (auto &field : spec.fields) {
						if (field.name == value.first) {
							field_id = field.field_id;
						}
					}
					values.emplace_back(field_id, value.second);
				}
				std::sort(values.begin(), values.end());
				std::string bucket_key;
				for (auto &value : values) {
					bucket_key += std::to_string(value.first) + ":" +
					              (value.second ? std::to_string(value.second->size()) + ":" + *value.second
					                            : std::string("NULL")) +
					              ";";
				}
				consider(per_partition[bucket_key], manifest, entry);
			}
		}
		for (auto &bucket : per_partition) {
			order.push_back(&bucket.second);
		}
		order.push_back(&other_specs);
	}
	std::vector<std::pair<const IcebergManifestWithEntries *, const IcebergManifestEntry *>> selected;
	auto remaining = rewrite.max_files_to_rewrite.value_or(std::numeric_limits<int64_t>::max());
	for (auto bucket : order) {
		if (remaining == 0) {
			break;
		}
		if (!qualifies(*bucket)) {
			continue;
		}
		for (auto &candidate : bucket->retained) {
			if (remaining == 0) {
				break;
			}
			selected.push_back(candidate);
			remaining--;
		}
	}
	if (selected.empty()) {
		input.SetGlobalState<RewriteDataFilesState>(result);
		return;
	}
	// the selected files are read through the table, which applies their deletes
	IcebergFileChanges changes;
	changes.manifests = manifests;
	changes.operation = "replace";
	std::string paths;
	std::set<std::string> rewritten_paths;
	int64_t selected_rows = 0;
	for (auto &candidate : selected) {
		auto &file = candidate.second->data_file;
		paths +=
		    (paths.empty() ? "" : ", ") + SQLString(options.ResolvePath(state->table.table_location, file.file_path));
		changes.removed_files[candidate.first->manifest.manifest_path].insert(RemovedFileKey(file));
		rewritten_paths.insert(file.file_path);
		result.rewritten_bytes += file.file_size_in_bytes;
		selected_rows += file.record_count;
	}
	result.rewritten_data_files = static_cast<int64_t>(selected.size());
	// a delete file goes along when every live data file it applies to is rewritten; dangling deletes stay, as
	// Spark's remove-dangling-deletes defaults to false
	std::vector<std::pair<const IcebergManifestWithEntries *, const IcebergManifestEntry *>> live_files;
	for (auto &manifest : *manifests) {
		if (manifest.manifest.content != ManifestContent::DATA) {
			continue;
		}
		for (auto &entry : manifest.entries) {
			if (live_data(entry)) {
				live_files.emplace_back(&manifest, &entry);
			}
		}
	}
	auto live_file = [&](const std::string &path)
	    -> const std::pair<const IcebergManifestWithEntries *, const IcebergManifestEntry *> * {
		for (auto &file : live_files) {
			if (file.second->data_file.file_path == path) {
				return &file;
			}
		}
		return nullptr;
	};
	auto fully_applied = [&](const IcebergManifestWithEntries &manifest, const IcebergManifestEntry &entry) {
		auto &delete_file = entry.data_file;
		auto has_reference = delete_file.referenced_data_file && !delete_file.referenced_data_file->empty();
		if (delete_file.content == FileContent::EQUALITY_DELETES) {
			return has_reference && rewritten_paths.count(*delete_file.referenced_data_file) > 0;
		}
		// a deletion vector is one blob of a Puffin file others may share, and must name its data file
		if (delete_file.content_offset && !has_reference) {
			return false;
		}
		auto referenced = SingleReferencedDataFile(delete_file);
		if (referenced) {
			auto live = rewritten_paths.count(*referenced) ? live_file(*referenced) : nullptr;
			return live &&
			       DeleteFileAppliesTo(metadata, manifest.manifest, entry, live->first->manifest, *live->second);
		}
		bool matched = false;
		for (auto &live : live_files) {
			if (!DeleteFileAppliesTo(metadata, manifest.manifest, entry, live.first->manifest, *live.second)) {
				continue;
			}
			if (!rewritten_paths.count(live.second->data_file.file_path)) {
				return false;
			}
			matched = true;
		}
		return matched;
	};
	// a file of several deletion vectors is identified with the offset of each
	auto identity = [](const IcebergDataFile &file) {
		return file.file_path + "@" + (file.content_offset ? std::to_string(*file.content_offset) : std::string());
	};
	std::set<std::string> blocked;
	std::vector<std::pair<const IcebergManifestWithEntries *, const IcebergManifestEntry *>> removable;
	for (auto &candidate : delete_files) {
		if (fully_applied(*candidate.first, *candidate.second)) {
			removable.push_back(candidate);
		} else {
			blocked.insert(identity(candidate.second->data_file));
		}
	}
	std::set<std::string> removed_identities;
	for (auto &candidate : removable) {
		auto &file = candidate.second->data_file;
		if (blocked.count(identity(file))) {
			continue;
		}
		changes.removed_files[candidate.first->manifest.manifest_path].insert(RemovedFileKey(file));
		if (removed_identities.insert(identity(file)).second) {
			result.removed_delete_files++;
		}
	}
	// the rows the rewrite must write: the selected rows less at most the rows of the position deletes that apply;
	// an equality delete may remove any number of them
	std::optional<int64_t> max_deleted_rows = 0;
	std::set<std::string> counted;
	for (auto &candidate : delete_files) {
		bool applies = false;
		for (auto &data : selected) {
			if (DeleteFileAppliesTo(metadata, candidate.first->manifest, *candidate.second, data.first->manifest,
			                        *data.second)) {
				applies = true;
				break;
			}
		}
		if (!applies) {
			continue;
		}
		auto &delete_file = candidate.second->data_file;
		if (delete_file.content == FileContent::EQUALITY_DELETES) {
			max_deleted_rows.reset();
			break;
		}
		if (counted.insert(identity(delete_file)).second) {
			*max_deleted_rows += std::min(delete_file.record_count, selected_rows - *max_deleted_rows);
		}
	}
	auto connection = context.ConnectInTransaction();
	auto directory = DataDirectory(metadata);
	auto fs = context.GetFileSystem();
	if (!fs.Exists(directory)) {
		CreateMissingParents(fs, directory);
		fs.CreateDirectory(directory);
	}
	auto table_name = SQLIdentifier(object->database->database_name) + "." + SchemaSQL(*object->schema) + "." +
	                  SQLIdentifier(object->name);
	// on v3 the rows keep their row lineage
	auto lineage = HasRowLineage(metadata, metadata.GetSchema(metadata.current_schema_id));
	std::string lineage_select;
	if (lineage) {
		lineage_select = std::string(", t.") + ROW_ID_COLUMN_NAME + " AS " + ROW_ID_IDENTITY_COLUMN + ", t." +
		                 LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_NAME + " AS " + SEQUENCE_NUMBER_KEEP_COLUMN;
	}
	auto from = "(SELECT t.*" + lineage_select + " FROM " + table_name + " t WHERE t.filename IN (" + paths + "))";
	changes.data_files =
	    WriteDataFiles(connection, metadata, directory, from, nullptr, {}, target, lineage, {}, lineage);
	// files none of whose rows are live are only removed: no empty file replaces them
	std::vector<IcebergDataFileWritten> kept;
	for (auto &file : changes.data_files) {
		if (file.record_count > 0) {
			kept.push_back(std::move(file));
			continue;
		}
		try {
			fs.Remove(options.ResolvePath(state->table.table_location, file.path));
		} catch (...) {
		}
	}
	changes.data_files = std::move(kept);
	int64_t written = 0;
	for (auto &file : changes.data_files) {
		written += file.record_count;
	}
	auto at_least = max_deleted_rows ? selected_rows - *max_deleted_rows : int64_t(0);
	if (written > selected_rows || written < at_least) {
		// nothing references the files written
		for (auto &file : changes.data_files) {
			try {
				fs.Remove(options.ResolvePath(state->table.table_location, file.path));
			} catch (...) {
			}
		}
		throw CatalogError("iceberg_rewrite_data_files: the rewritten files hold " + std::to_string(written) +
		                   " rows, but the " + std::to_string(selected.size()) + " files selected hold " +
		                   std::to_string(selected_rows) + " rows before deletes and at least " +
		                   std::to_string(std::max<int64_t>(at_least, 0)) +
		                   " after them, so the rewrite would change the table's data; nothing was committed");
	}
	// the rewritten rows keep the data sequence number of the snapshot, so equality deletes still apply to them
	changes.data_sequence_number = *current->sequence_number;
	result.added_data_files = static_cast<int64_t>(changes.data_files.size());
	std::lock_guard<std::mutex> update_guard(object->transaction->update_lock);
	StageFileChanges(context, *object->transaction, *object->schema, object->name, object->loaded, options, changes);
	{
		std::lock_guard<std::mutex> guard(object->transaction->lock);
		object->transaction->pending[key].rewrites = true;
	}
	RecordWrittenFiles(context, *object->transaction,
	                   object->database->database_name + "." + object->schema->key + "." + object->name,
	                   "REWRITE_DATA_FILES", changes.data_files);
	input.SetGlobalState<RewriteDataFilesState>(result);
}

void RewriteDataFilesExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<RewriteDataFilesState>();
	auto chunk = input.GetOutputChunk();
	if (state.done) {
		for (idx_t i = 0; i < 5; i++) {
			chunk.GetVector(i).SetSize(0);
		}
		return;
	}
	state.done = true;
	auto &factory = input.GetContext().GetFactory();
	// a rewrite commits whole or not at all, so no file fails on its own
	int64_t values[] = {state.rewritten_data_files, state.added_data_files, state.rewritten_bytes, 0,
	                    state.removed_delete_files};
	for (idx_t i = 0; i < 5; i++) {
		auto output = chunk.GetVector(i);
		output.SetSize(1);
		output.SetValue(0, Value::Create(factory, values[i]));
	}
}

//! The properties of a schema, with the changes of the transaction
std::map<std::string, std::string> SchemaProperties(Context &context, const CatalogObject &object) {
	auto &database = *object.database;
	auto response = Request(context, database.options, database.Url("namespaces/" + object.schema->encoded), false,
	                        true, HttpMethod::HTTP_GET, std::string(), false, std::string(), true);
	if (response.missing) {
		throw CatalogError("Schema with name " + object.schema->key + " does not exist!");
	}
	std::map<std::string, std::string> properties;
	JsonDocument doc(response.body, "namespace");
	size_t index, max;
	yyjson_val *key, *value;
	yyjson_obj_foreach(yyjson_obj_get(doc.Root(), "properties"), index, max, key, value) {
		properties[yyjson_get_str(key)] = yyjson_is_str(value) ? yyjson_get_str(value) : JsonWrite(value);
	}
	auto &transaction = *object.transaction;
	std::lock_guard<std::mutex> guard(transaction.lock);
	auto pending = transaction.schema_properties.find(object.schema->key);
	if (pending != transaction.schema_properties.end()) {
		for (auto &change : pending->second.second) {
			if (change.second) {
				properties[change.first] = *change.second;
			} else {
				properties.erase(change.first);
			}
		}
	}
	return properties;
}

void SchemaPropertiesBindReplace(TableFunction::BindReplaceInput &input) {
	auto &context = input.GetContext();
	auto name = ArgumentText(input, 0);
	auto object = FindCatalogObject(context, name, false);
	if (!object) {
		throw InvalidInputException("Cannot call iceberg_schema_properties on a "
		                            "schema of a non-iceberg catalog");
	}
	input.ReplaceWithQuery(PropertiesQuery(SchemaProperties(context, *object)));
}

void UnreachableBind(TableFunction::BindInput &) {
	throw InternalException("The function is replaced by a query before it is bound");
}

void UnreachableExec(TableFunction::ExecInput &) {
}

void RegisterNameFunction(Extension &extension, Factory &factory, const std::string &name,
                          TableFunction::BindReplaceCallback callback) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.WithSignature([&](FunctionSignature &signature) { signature.AddParameter(factory.ParseType("VARCHAR")); });
	function.SetBindReplaceCallback(callback);
	function.SetBindCallback(UnreachableBind);
	function.SetExecCallback(UnreachableExec);
	extension.Register(function);
}

template <bool TABLE, bool SET>
void PropertyChangeBindTemplate(TableFunction::BindInput &input) {
	PropertyChangeBind(input, TABLE, SET);
}

void RegisterPropertyChange(Extension &extension, Factory &factory, const std::string &name,
                            TableFunction::BindCallback bind, const std::string &argument_type) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(argument_type == "ANY" ? factory.CreateType(LogicalTypeId::ANY)
		                                              : factory.ParseType(argument_type));
	});
	function.SetBindCallback(bind);
	function.SetInitGlobalCallback(PropertyChangeInit);
	function.SetExecCallback(PropertyChangeExec);
	extension.Register(function);
}

void RegisterCatalogFunctions(Extension &extension, Factory &factory) {
	RegisterNameFunction(extension, factory, "iceberg_load_table_response", LoadTableResponseBindReplace);
	RegisterNameFunction(extension, factory, "iceberg_view_metadata", ViewMetadataBindReplace);
	RegisterNameFunction(extension, factory, "iceberg_table_properties", TablePropertiesBindReplace);
	RegisterNameFunction(extension, factory, "iceberg_schema_properties", SchemaPropertiesBindReplace);
	RegisterPropertyChange(extension, factory, "set_iceberg_table_properties", PropertyChangeBindTemplate<true, true>,
	                       "ANY");
	RegisterPropertyChange(extension, factory, "remove_iceberg_table_properties",
	                       PropertyChangeBindTemplate<true, false>, "VARCHAR[]");
	RegisterPropertyChange(extension, factory, "set_iceberg_schema_properties", PropertyChangeBindTemplate<false, true>,
	                       "ANY");
	RegisterPropertyChange(extension, factory, "remove_iceberg_schema_properties",
	                       PropertyChangeBindTemplate<false, false>, "VARCHAR[]");
	auto rollback = TableFunction::Create(factory);
	rollback.SetName("iceberg_rollback_to_snapshot");
	rollback.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.CreateType(LogicalTypeId::ANY));
	});
	rollback.SetBindCallback(RollbackToSnapshotBind);
	rollback.SetInitGlobalCallback(RollbackToSnapshotInit);
	rollback.SetExecCallback(RollbackToSnapshotExec);
	extension.Register(rollback);

	auto move = TableFunction::Create(factory);
	move.SetName("iceberg_move_column");
	move.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "first", factory.ParseType("BOOLEAN"));
		signature.AddTypedKwarg("options", "after", factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "before", factory.ParseType("VARCHAR"));
	});
	move.SetBindCallback(MoveColumnBind);
	move.SetInitGlobalCallback(MoveColumnInit);
	move.SetExecCallback(MoveColumnExec);
	extension.Register(move);

	auto rewrite = TableFunction::Create(factory);
	rewrite.SetName("iceberg_rewrite_data_files");
	rewrite.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		auto any = factory.CreateType(LogicalTypeId::ANY);
		signature.AddTypedKwarg("options", "target_file_size_bytes", any);
		signature.AddTypedKwarg("options", "min_file_size_bytes", any);
		signature.AddTypedKwarg("options", "max_file_size_bytes", any);
		signature.AddTypedKwarg("options", "min_input_files", factory.ParseType("BIGINT"));
		signature.AddTypedKwarg("options", "max_files_to_rewrite", factory.ParseType("BIGINT"));
		signature.AddTypedKwarg("options", "delete_file_threshold", any);
		signature.AddTypedKwarg("options", "delete_ratio_threshold", factory.ParseType("DOUBLE"));
		signature.AddTypedKwarg("options", "rewrite_all", factory.ParseType("BOOLEAN"));
		signature.AddTypedKwarg("options", "output_spec_id", factory.ParseType("INTEGER"));
	});
	rewrite.SetBindCallback(RewriteDataFilesBind);
	rewrite.SetInitGlobalCallback(RewriteDataFilesInit);
	rewrite.SetExecCallback(RewriteDataFilesExec);
	extension.Register(rewrite);

	auto expire = TableFunction::Create(factory);
	expire.SetName(EXPIRE_SNAPSHOTS_NAME);
	expire.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "older_than", factory.ParseType("TIMESTAMP"));
		signature.AddTypedKwarg("options", "retain_last", factory.ParseType("BIGINT"));
		signature.AddTypedKwarg("options", "snapshot_ids", factory.CreateType(LogicalTypeId::ANY));
		signature.AddTypedKwarg("options", "clean_expired_files", factory.ParseType("BOOLEAN"));
	});
	expire.SetBindCallback(ExpireSnapshotsBind);
	expire.SetInitGlobalCallback(ExpireSnapshotsInit);
	expire.SetExecCallback(ExpireSnapshotsExec);
	extension.Register(expire);

	auto orphan = TableFunction::Create(factory);
	orphan.SetName(REMOVE_ORPHAN_FILES_NAME);
	orphan.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "older_than", factory.ParseType("TIMESTAMP"));
		signature.AddTypedKwarg("options", "location", factory.ParseType("VARCHAR"));
		signature.AddTypedKwarg("options", "dry_run", factory.ParseType("BOOLEAN"));
	});
	orphan.SetBindCallback(RemoveOrphanFilesBind);
	orphan.SetInitGlobalCallback(RemoveOrphanFilesInit);
	orphan.SetExecCallback(RemoveOrphanFilesExec);
	orphan.SetToStringCallback(RemoveOrphanFilesToString);
	extension.Register(orphan);
}

} // namespace

std::optional<IcebergResolvedTable> ResolveCatalogTable(Context &context, const std::string &name, bool committed) {
	auto object = FindCatalogObject(context, name, true);
	if (!object) {
		// a table of another catalog is not a table location
		auto parts = ParseQualifiedName(name);
		if (parts.size() == 3 && name.find_first_of("/\\") == std::string::npos &&
		    std::none_of(parts.begin(), parts.end(), [](const std::string &part) { return part.empty(); })) {
			auto rows = QueryInTransaction(
			    context, "SELECT count(*) FROM duckdb_tables() WHERE database_name = " + SQLString(parts[0]) +
			                 " AND schema_name = " + SQLString(parts[1]) + " AND table_name = " + SQLString(parts[2]));
			if (!rows.empty() && GetInt(rows[0][0], 0) > 0) {
				throw InvalidInputException("Table " + name + " is not an Iceberg table");
			}
		}
		return std::nullopt;
	}
	if (!object->loaded) {
		return std::nullopt;
	}
	VerifyEncryption(*object->loaded, object->name, false);
	if (committed) {
		std::lock_guard<std::mutex> guard(object->transaction->lock);
		auto pending = object->transaction->pending.find(std::make_pair(object->schema->encoded, object->name));
		if (pending != object->transaction->pending.end() && pending->second.base) {
			return pending->second.base->table;
		}
	}
	return object->loaded->table;
}

void RegisterCatalog(Extension &extension, Factory &factory) {
	auto secret = SecretFunction::Create(factory);
	secret.SetType("iceberg").SetProvider("config").SetDefault();
	auto varchar = factory.ParseType("VARCHAR");
	for (auto name : {"client_id", "client_secret", "oauth2_server_uri", "oauth2_scope", "oauth2_grant_type", "uri",
	                  "endpoint", "token"}) {
		secret.AddNamedParameter(name, varchar);
	}
	secret.SetCreateCallback(CreateIcebergSecret);
	extension.Register(secret);

	auto catalog = VirtualCatalog::Create<IcebergRestDatabase>(factory, "iceberg");
	catalog.SetTimeTravel(true);
	catalog.SetInsertOverwrite(true);
	// a namespace of several levels is a nested schema path, as `my_lake.parent.child.t`
	catalog.SetNestedSchemas(true);
	// the alter and comment callbacks report the original's messages for alterations that do not apply
	catalog.SetValidatesAlterations(true);
	catalog.SetTableClauseSupported(TableClause::PARTITIONED_BY)
	    .SetTableClauseSupported(TableClause::SORTED_BY)
	    .SetTableClauseSupported(TableClause::WITH_OPTIONS);
	extension.Register(catalog);
	RegisterCatalogFunctions(extension, factory);
}

} // namespace iceberg_v2
