#include "iceberg_v2.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstring>
#include <ctime>

namespace iceberg_v2 {

//===--------------------------------------------------------------------===//
// SHA-256, HMAC and SigV4
//===--------------------------------------------------------------------===//
namespace {

class Sha256 {
public:
	Sha256() {
		static constexpr uint32_t INITIAL[8] = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
		                                        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
		std::memcpy(state, INITIAL, sizeof(state));
	}

	void Update(const std::string &data) {
		for (auto c : data) {
			buffer[buffer_size++] = static_cast<uint8_t>(c);
			if (buffer_size == 64) {
				Transform();
				buffer_size = 0;
			}
		}
		length += data.size();
	}

	std::string Finish() {
		uint64_t bits = length * 8;
		buffer[buffer_size++] = 0x80;
		if (buffer_size > 56) {
			while (buffer_size < 64) {
				buffer[buffer_size++] = 0;
			}
			Transform();
			buffer_size = 0;
		}
		while (buffer_size < 56) {
			buffer[buffer_size++] = 0;
		}
		for (int i = 7; i >= 0; i--) {
			buffer[buffer_size++] = static_cast<uint8_t>(bits >> (i * 8));
		}
		Transform();
		std::string digest(32, '\0');
		for (idx_t i = 0; i < 8; i++) {
			for (idx_t b = 0; b < 4; b++) {
				digest[i * 4 + b] = static_cast<char>(state[i] >> (24 - b * 8));
			}
		}
		return digest;
	}

private:
	static uint32_t Rotate(uint32_t x, uint32_t n) {
		return (x >> n) | (x << (32 - n));
	}

	void Transform() {
		static constexpr uint32_t K[64] = {
		    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
		    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
		    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
		    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
		    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
		    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
		    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
		    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};
		uint32_t w[64];
		for (idx_t i = 0; i < 16; i++) {
			w[i] = (uint32_t(buffer[i * 4]) << 24) | (uint32_t(buffer[i * 4 + 1]) << 16) |
			       (uint32_t(buffer[i * 4 + 2]) << 8) | uint32_t(buffer[i * 4 + 3]);
		}
		for (idx_t i = 16; i < 64; i++) {
			auto s0 = Rotate(w[i - 15], 7) ^ Rotate(w[i - 15], 18) ^ (w[i - 15] >> 3);
			auto s1 = Rotate(w[i - 2], 17) ^ Rotate(w[i - 2], 19) ^ (w[i - 2] >> 10);
			w[i] = w[i - 16] + s0 + w[i - 7] + s1;
		}
		uint32_t a = state[0], b = state[1], c = state[2], d = state[3];
		uint32_t e = state[4], f = state[5], g = state[6], h = state[7];
		for (idx_t i = 0; i < 64; i++) {
			auto s1 = Rotate(e, 6) ^ Rotate(e, 11) ^ Rotate(e, 25);
			auto choice = (e & f) ^ (~e & g);
			auto temp1 = h + s1 + choice + K[i] + w[i];
			auto s0 = Rotate(a, 2) ^ Rotate(a, 13) ^ Rotate(a, 22);
			auto majority = (a & b) ^ (a & c) ^ (b & c);
			auto temp2 = s0 + majority;
			h = g;
			g = f;
			f = e;
			e = d + temp1;
			d = c;
			c = b;
			b = a;
			a = temp1 + temp2;
		}
		state[0] += a;
		state[1] += b;
		state[2] += c;
		state[3] += d;
		state[4] += e;
		state[5] += f;
		state[6] += g;
		state[7] += h;
	}

	uint32_t state[8];
	uint8_t buffer[64];
	idx_t buffer_size = 0;
	uint64_t length = 0;
};

std::string Sha256Raw(const std::string &data) {
	Sha256 hash;
	hash.Update(data);
	return hash.Finish();
}

std::string Hex(const std::string &bytes) {
	static constexpr const char *HEX = "0123456789abcdef";
	std::string result;
	for (auto c : bytes) {
		auto byte = static_cast<unsigned char>(c);
		result += HEX[byte >> 4];
		result += HEX[byte & 15];
	}
	return result;
}

//! URI-encodes as SigV4 asks: everything but the unreserved characters, and '/' when `keep_slash`
std::string SigV4Encode(const std::string &text, bool keep_slash) {
	static constexpr const char *HEX = "0123456789ABCDEF";
	std::string result;
	for (auto c : text) {
		auto byte = static_cast<unsigned char>(c);
		if (isalnum(byte) || c == '-' || c == '_' || c == '.' || c == '~' || (keep_slash && c == '/')) {
			result += c;
		} else {
			result += '%';
			result += HEX[byte >> 4];
			result += HEX[byte & 15];
		}
	}
	return result;
}

bool IsAwsRegion(const std::string &token) {
	static constexpr const char *PREFIXES[] = {"us-", "eu-", "ap-", "sa-", "ca-", "me-", "af-", "il-", "mx-"};
	bool has_prefix = false;
	for (auto prefix : PREFIXES) {
		if (StartsWith(token, prefix)) {
			has_prefix = true;
		}
	}
	return has_prefix && isdigit(static_cast<unsigned char>(token.back()));
}

//! The host of a URL or of a host string, without scheme, port or path
std::string HostParts(const std::string &url) {
	auto start = url.find("://");
	start = start == std::string::npos ? 0 : start + 3;
	auto end = url.find_first_of("/?", start);
	return url.substr(start, end == std::string::npos ? std::string::npos : end - start);
}

} // namespace

std::string UrlDecode(const std::string &text) {
	std::string result;
	for (idx_t i = 0; i < text.size(); i++) {
		if (text[i] == '%' && i + 2 < text.size() && isxdigit(static_cast<unsigned char>(text[i + 1])) &&
		    isxdigit(static_cast<unsigned char>(text[i + 2]))) {
			result += static_cast<char>(std::stoi(text.substr(i + 1, 2), nullptr, 16));
			i += 2;
		} else {
			result += text[i];
		}
	}
	return result;
}

std::string Sha256Hex(const std::string &data) {
	return Hex(Sha256Raw(data));
}

std::string HmacSha256(const std::string &key_p, const std::string &data) {
	auto key = key_p.size() > 64 ? Sha256Raw(key_p) : key_p;
	key.resize(64, '\0');
	std::string inner(64, '\0');
	std::string outer(64, '\0');
	for (idx_t i = 0; i < 64; i++) {
		inner[i] = static_cast<char>(key[i] ^ 0x36);
		outer[i] = static_cast<char>(key[i] ^ 0x5c);
	}
	return Sha256Raw(outer + Sha256Raw(inner + data));
}

std::string AmzDate() {
	auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
	std::tm parts {};
#ifdef _WIN32
	gmtime_s(&parts, &now);
#else
	gmtime_r(&now, &parts);
#endif
	char buffer[32];
	std::strftime(buffer, sizeof(buffer), "%Y%m%dT%H%M%SZ", &parts);
	return buffer;
}

void SignRequest(HttpRequest &request, const AwsCredentials &credentials, const std::string &region,
                 const std::string &service, const std::string &amz_date) {
	// scheme://host[:port][/path][?query]
	auto &url = request.url;
	auto scheme_end = url.find("://");
	auto host_start = scheme_end == std::string::npos ? 0 : scheme_end + 3;
	auto path_start = url.find_first_of("/?", host_start);
	auto host = url.substr(host_start, path_start == std::string::npos ? std::string::npos : path_start - host_start);
	std::string path = "/";
	std::string query;
	if (path_start != std::string::npos) {
		auto query_start = url.find('?', path_start);
		if (url[path_start] == '/') {
			path =
			    url.substr(path_start, query_start == std::string::npos ? std::string::npos : query_start - path_start);
		}
		if (query_start != std::string::npos) {
			query = url.substr(query_start + 1);
		}
	}
	// services other than S3 sign the path encoded once more
	auto canonical_uri = SigV4Encode(path, true);
	std::vector<std::pair<std::string, std::string>> parameters;
	if (!query.empty()) {
		for (auto &parameter : Split(query, '&')) {
			if (parameter.empty()) {
				continue;
			}
			auto equals = parameter.find('=');
			auto name = parameter.substr(0, equals);
			auto value = equals == std::string::npos ? std::string() : parameter.substr(equals + 1);
			parameters.emplace_back(SigV4Encode(UrlDecode(name), false), SigV4Encode(UrlDecode(value), false));
		}
	}
	std::sort(parameters.begin(), parameters.end());
	std::string canonical_query;
	for (auto &parameter : parameters) {
		canonical_query += (canonical_query.empty() ? "" : "&") + parameter.first + "=" + parameter.second;
	}

	request.headers.emplace_back("X-Amz-Date", amz_date);
	if (!credentials.session_token.empty()) {
		request.headers.emplace_back("X-Amz-Security-Token", credentials.session_token);
	}
	std::map<std::string, std::string> signed_headers;
	signed_headers["host"] = host;
	for (auto &header : request.headers) {
		auto name = Lower(header.first);
		// as the original (catalog/rest/storage/aws.cpp), the access delegation header is signed too
		if (name == "x-iceberg-access-delegation") {
			header.first = "X-Iceberg-Access-Delegation";
		}
		if (StartsWith(name, "x-amz-") || (name == "x-iceberg-access-delegation" && !header.second.empty())) {
			signed_headers[name] = header.second;
		}
	}
	std::string canonical_headers;
	std::string signed_names;
	for (auto &header : signed_headers) {
		canonical_headers += header.first + ":" + header.second + "\n";
		signed_names += (signed_names.empty() ? "" : ";") + header.first;
	}
	std::string method;
	switch (request.method) {
	case HttpMethod::HTTP_GET:
		method = "GET";
		break;
	case HttpMethod::HTTP_POST:
		method = "POST";
		break;
	case HttpMethod::HTTP_PUT:
		method = "PUT";
		break;
	case HttpMethod::HTTP_DELETE:
		method = "DELETE";
		break;
	case HttpMethod::HTTP_HEAD:
		method = "HEAD";
		break;
	default:
		throw InvalidInputException("Can not sign a request of this HTTP method");
	}
	auto body = request.method == HttpMethod::HTTP_POST || request.method == HttpMethod::HTTP_PUT ? request.body
	                                                                                              : std::string();
	auto canonical_request = method + "\n" + canonical_uri + "\n" + canonical_query + "\n" + canonical_headers + "\n" +
	                         signed_names + "\n" + Sha256Hex(body);
	auto date = amz_date.substr(0, 8);
	auto scope = date + "/" + region + "/" + service + "/aws4_request";
	auto string_to_sign = "AWS4-HMAC-SHA256\n" + amz_date + "\n" + scope + "\n" + Sha256Hex(canonical_request);
	auto signing_key = HmacSha256(
	    HmacSha256(HmacSha256(HmacSha256("AWS4" + credentials.secret, date), region), service), "aws4_request");
	auto signature = Hex(HmacSha256(signing_key, string_to_sign));
	request.headers.emplace_back("Authorization", "AWS4-HMAC-SHA256 Credential=" + credentials.key_id + "/" + scope +
	                                                  ", SignedHeaders=" + signed_names + ", Signature=" + signature);
}

std::string GetAwsRegion(const std::string &url) {
	auto host = HostParts(url);
	for (auto &part : Split(host, '.')) {
		if (IsAwsRegion(part)) {
			return part;
		}
	}
	throw InvalidInputException("Could not parse AWS region from host: " + host);
}

std::string GetAwsService(const std::string &url) {
	auto host = HostParts(url);
	auto parts = Split(host, '.');
	for (idx_t i = 1; i < parts.size(); i++) {
		if (IsAwsRegion(parts[i])) {
			return parts[i - 1];
		}
	}
	throw InvalidInputException("Could not parse AWS service from host: " + host);
}

} // namespace iceberg_v2
