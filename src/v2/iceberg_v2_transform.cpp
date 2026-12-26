//===----------------------------------------------------------------------===//
// iceberg_bucket and iceberg_truncate: the Iceberg partition transforms, per
// https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements
//===----------------------------------------------------------------------===//
#include "iceberg_v2.hpp"

#include <algorithm>

namespace iceberg_v2 {

namespace {

//===--------------------------------------------------------------------===//
// Hashing
//===--------------------------------------------------------------------===//
inline uint32_t RotateLeft(uint32_t x, uint8_t r) {
	return (x << r) | (x >> (32 - r));
}

//! MurmurHash3 x86 32-bit with seed 0, as Iceberg buckets with
int32_t Murmur3Hash32(const uint8_t *data, idx_t len) {
	constexpr uint32_t C1 = 0xcc9e2d51;
	constexpr uint32_t C2 = 0x1b873593;
	uint32_t h1 = 0;
	const idx_t nblocks = len / 4;
	for (idx_t i = 0; i < nblocks; i++) {
		auto block = data + i * 4;
		uint32_t k1 = static_cast<uint32_t>(block[0]) | (static_cast<uint32_t>(block[1]) << 8) |
		              (static_cast<uint32_t>(block[2]) << 16) | (static_cast<uint32_t>(block[3]) << 24);
		k1 *= C1;
		k1 = RotateLeft(k1, 15);
		k1 *= C2;
		h1 ^= k1;
		h1 = RotateLeft(h1, 13);
		h1 = h1 * 5 + 0xe6546b64;
	}
	const uint8_t *tail = data + nblocks * 4;
	uint32_t k1 = 0;
	switch (len & 3) {
	case 3:
		k1 ^= static_cast<uint32_t>(tail[2]) << 16;
		// fallthrough
	case 2:
		k1 ^= static_cast<uint32_t>(tail[1]) << 8;
		// fallthrough
	case 1:
		k1 ^= tail[0];
		k1 *= C1;
		k1 = RotateLeft(k1, 15);
		k1 *= C2;
		h1 ^= k1;
	}
	h1 ^= static_cast<uint32_t>(len);
	h1 ^= h1 >> 16;
	h1 *= 0x85ebca6b;
	h1 ^= h1 >> 13;
	h1 *= 0xc2b2ae35;
	h1 ^= h1 >> 16;
	return static_cast<int32_t>(h1);
}

//! An int64 as 8 little-endian bytes; ints are sign-extended to it first
int32_t HashInt64(int64_t value) {
	uint8_t bytes[8];
	for (int i = 0; i < 8; i++) {
		bytes[i] = static_cast<uint8_t>(static_cast<uint64_t>(value) >> (i * 8));
	}
	return Murmur3Hash32(bytes, 8);
}

int32_t HashBytes(std::string_view value) {
	return Murmur3Hash32(reinterpret_cast<const uint8_t *>(value.data()), value.size());
}

//! The minimal big-endian two's complement bytes of an unscaled decimal
int32_t HashUnscaled(const uint8_t *big_endian, idx_t length) {
	idx_t start = 0;
	while (start < length - 1) {
		uint8_t sign_extension = (big_endian[start + 1] & 0x80) ? 0xFF : 0x00;
		if (big_endian[start] != sign_extension) {
			break;
		}
		start++;
	}
	return Murmur3Hash32(big_endian + start, length - start);
}

int32_t HashDecimal(int64_t unscaled) {
	uint8_t bytes[8];
	for (int i = 0; i < 8; i++) {
		bytes[i] = static_cast<uint8_t>(static_cast<uint64_t>(unscaled) >> (56 - 8 * i));
	}
	return HashUnscaled(bytes, 8);
}

int32_t HashDecimal(int128_t unscaled) {
	uint8_t bytes[16];
	for (int i = 0; i < 8; i++) {
		bytes[i] = static_cast<uint8_t>(static_cast<uint64_t>(unscaled.upper) >> (56 - 8 * i));
		bytes[8 + i] = static_cast<uint8_t>(unscaled.lower >> (56 - 8 * i));
	}
	return HashUnscaled(bytes, 16);
}

int64_t FloorDiv(int64_t a, int64_t b) {
	auto quotient = a / b;
	if ((a % b != 0) && ((a < 0) != (b < 0))) {
		quotient--;
	}
	return quotient;
}

int32_t Bucket(int32_t buckets, int32_t hash) {
	if (buckets <= 0) {
		throw InvalidInputException("iceberg_bucket: modulo must be a positive integer, got " +
		                            std::to_string(buckets));
	}
	return (hash & 0x7FFFFFFF) % buckets;
}

void CheckWidth(int32_t width) {
	if (width <= 0) {
		throw InvalidInputException("iceberg_truncate: width must be a positive integer, got " + std::to_string(width));
	}
}

int64_t TruncateInteger(int32_t width, int64_t value) {
	CheckWidth(width);
	int64_t w = width;
	auto remainder = value % w;
	if (remainder < 0) {
		remainder += w;
	}
	// as the original (include/common/iceberg_hash.hpp:54-66), writers wrap the lowest partition key to
	// the source type's width: subtract in unsigned arithmetic so this also works at the signed minimum
	return static_cast<int64_t>(static_cast<uint64_t>(value) - static_cast<uint64_t>(remainder));
}

//! The byte length of the first `width` code points of a UTF-8 string
idx_t TruncatedStringLength(std::string_view text, idx_t width) {
	idx_t code_points = 0;
	for (idx_t i = 0; i < text.size(); i++) {
		if ((static_cast<unsigned char>(text[i]) & 0xC0) != 0x80) {
			if (code_points == width) {
				return i;
			}
			code_points++;
		}
	}
	return text.size();
}

//===--------------------------------------------------------------------===//
// Binding
//===--------------------------------------------------------------------===//
//! Checks a constant first argument at bind time
void CheckConstantArgument(FunctionBindInput &input, bool bucket) {
	auto value = input.TryGetConstantArgument(0);
	if (!value || value->IsNull()) {
		return;
	}
	auto number = value->Get<int32_t>();
	if (bucket) {
		Bucket(number, 0);
	} else {
		CheckWidth(number);
	}
}

void BucketBind(ScalarFunction::BindInput &input) {
	CheckConstantArgument(input, true);
}

void TruncateBind(ScalarFunction::BindInput &input) {
	CheckConstantArgument(input, false);
}

//! The DECIMAL overloads take ANY: only a DECIMAL argument binds, as with a
//! DECIMAL parameter
struct DecimalData {
	LogicalTypeId storage = LogicalTypeId::BIGINT;

	bool operator==(const DecimalData &other) const {
		return storage == other.storage;
	}
};

void DecimalCheck(FunctionBindInput &input, const char *name) {
	auto type = input.GetArgType(1);
	if (type.GetTypeId() == LogicalTypeId::DECIMAL) {
		// a decimal wider than Iceberg's is not stored as an integer
		VerifyIcebergDecimal(type);
	}
	if (type.GetTypeId() != LogicalTypeId::DECIMAL || type.GetDecimalInternalTypeId() == LogicalTypeId::BIGNUM) {
		throw BinderException(std::string("No function matches the given name and argument types '") + name + "(" +
		                      input.GetArgType(0).ToText() + ", " + type.ToText() + ")'");
	}
}

void BucketDecimalBind(ScalarFunction::BindInput &input) {
	DecimalCheck(input, "iceberg_bucket");
	CheckConstantArgument(input, true);
	input.SetBindData<DecimalData>(DecimalData {input.GetArgType(1).GetDecimalInternalTypeId()});
}

void TruncateDecimalResolve(ScalarFunction::ResolveTypesInput &input) {
	DecimalCheck(input, "iceberg_truncate");
	input.SetReturnType(input.GetArgType(1));
}

void TruncateDecimalBind(ScalarFunction::BindInput &input) {
	DecimalCheck(input, "iceberg_truncate");
	CheckConstantArgument(input, false);
	input.SetBindData<DecimalData>(DecimalData {input.GetArgType(1).GetDecimalInternalTypeId()});
}

//===--------------------------------------------------------------------===//
// Execution
//===--------------------------------------------------------------------===//
void BucketInteger(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, int32_t>(input,
	                                                   [](int32_t n, int32_t v) { return Bucket(n, HashInt64(v)); });
}

void BucketBigint(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, int64_t>(input,
	                                                   [](int32_t n, int64_t v) { return Bucket(n, HashInt64(v)); });
}

void BucketString(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, std::string_view>(
	    input, [](int32_t n, std::string_view v) { return Bucket(n, HashBytes(v)); });
}

void BucketDate(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, date_t>(input,
	                                                  [](int32_t n, date_t v) { return Bucket(n, HashInt64(v.days)); });
}

void BucketTimestamp(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, timestamp_t>(
	    input, [](int32_t n, timestamp_t v) { return Bucket(n, HashInt64(v.micros)); });
}

void BucketTimestampTz(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, timestamp_tz_t>(
	    input, [](int32_t n, timestamp_tz_t v) { return Bucket(n, HashInt64(v.micros)); });
}

void BucketTimestampNs(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, timestamp_ns_t>(
	    input, [](int32_t n, timestamp_ns_t v) { return Bucket(n, HashInt64(FloorDiv(v.nanos, 1000))); });
}

void BucketTimestampTzNs(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, timestamp_tz_ns_t>(
	    input, [](int32_t n, timestamp_tz_ns_t v) { return Bucket(n, HashInt64(FloorDiv(v.nanos, 1000))); });
}

void BucketTime(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, dtime_t>(
	    input, [](int32_t n, dtime_t v) { return Bucket(n, HashInt64(v.micros)); });
}

void BucketUUID(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, uuid_t>(input, [](int32_t n, uuid_t v) {
		auto decoded = v.Decode();
		return Bucket(n, Murmur3Hash32(decoded.bytes, 16));
	});
}

void BucketDecimal(ScalarFunction::ExecInput &input) {
	switch (input.GetBindData<DecimalData>().storage) {
	case LogicalTypeId::SMALLINT:
		ScalarExecutor::Execute<int32_t, int32_t, int16_t>(
		    input, [](int32_t n, int16_t v) { return Bucket(n, HashDecimal(static_cast<int64_t>(v))); });
		break;
	case LogicalTypeId::INTEGER:
		ScalarExecutor::Execute<int32_t, int32_t, int32_t>(
		    input, [](int32_t n, int32_t v) { return Bucket(n, HashDecimal(static_cast<int64_t>(v))); });
		break;
	case LogicalTypeId::BIGINT:
		ScalarExecutor::Execute<int32_t, int32_t, int64_t>(
		    input, [](int32_t n, int64_t v) { return Bucket(n, HashDecimal(v)); });
		break;
	default:
		ScalarExecutor::Execute<int32_t, int32_t, int128_t>(
		    input, [](int32_t n, int128_t v) { return Bucket(n, HashDecimal(v)); });
		break;
	}
}

void TruncateIntegerExec(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int32_t, int32_t, int32_t>(
	    input, [](int32_t w, int32_t v) { return static_cast<int32_t>(TruncateInteger(w, v)); });
}

void TruncateBigintExec(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int64_t, int32_t, int64_t>(input,
	                                                   [](int32_t w, int64_t v) { return TruncateInteger(w, v); });
}

void TruncateStringExec(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<std::string_view, int32_t, std::string_view>(input, [](int32_t w, std::string_view v) {
		CheckWidth(w);
		return v.substr(0, TruncatedStringLength(v, static_cast<idx_t>(w)));
	});
}

void TruncateBlobExec(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<std::string_view, int32_t, std::string_view>(input, [](int32_t w, std::string_view v) {
		CheckWidth(w);
		return v.substr(0, std::min<idx_t>(static_cast<idx_t>(w), v.size()));
	});
}

#ifdef __SIZEOF_INT128__
int128_t TruncateHuge(int32_t width, int128_t value) {
	CheckWidth(width);
	auto v =
	    static_cast<__int128>((static_cast<unsigned __int128>(static_cast<uint64_t>(value.upper)) << 64) | value.lower);
	__int128 w = width;
	auto result = v - (((v % w) + w) % w);
	int128_t out;
	out.lower = static_cast<uint64_t>(result);
	out.upper = static_cast<int64_t>(result >> 64);
	return out;
}
#else
int128_t TruncateHuge(int32_t, int128_t) {
	throw NotImplementedException("iceberg_truncate: DECIMAL wider than 18 "
	                              "digits is not supported on this platform");
}
#endif

void TruncateDecimal(ScalarFunction::ExecInput &input) {
	switch (input.GetBindData<DecimalData>().storage) {
	case LogicalTypeId::SMALLINT:
		ScalarExecutor::Execute<int16_t, int32_t, int16_t>(
		    input, [](int32_t w, int16_t v) { return static_cast<int16_t>(TruncateInteger(w, v)); });
		break;
	case LogicalTypeId::INTEGER:
		ScalarExecutor::Execute<int32_t, int32_t, int32_t>(
		    input, [](int32_t w, int32_t v) { return static_cast<int32_t>(TruncateInteger(w, v)); });
		break;
	case LogicalTypeId::BIGINT:
		ScalarExecutor::Execute<int64_t, int32_t, int64_t>(input,
		                                                   [](int32_t w, int64_t v) { return TruncateInteger(w, v); });
		break;
	default:
		ScalarExecutor::Execute<int128_t, int32_t, int128_t>(input, TruncateHuge);
		break;
	}
}

LogicalType ParseOrAny(Factory &factory, const std::string &type) {
	return type == "ANY" ? factory.CreateType(LogicalTypeId::ANY) : factory.ParseType(type);
}

void RegisterOverload(Extension &extension, Factory &factory, const char *name, const char *type,
                      const char *return_type, ScalarFunction::ExecCallback exec, ScalarFunction::BindCallback bind) {
	auto function = ScalarFunction::Create(factory);
	function.SetName(name);
	function.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("INTEGER"));
		signature.AddParameter(ParseOrAny(factory, type));
		signature.SetReturnType(ParseOrAny(factory, return_type));
	});
	function.SetBindCallback(bind);
	function.SetExecCallback(exec);
	extension.Register(function);
}

struct Overload {
	const char *type;
	ScalarFunction::ExecCallback exec;
};

//===--------------------------------------------------------------------===//
// ICEBERG_FIXED: a BLOB of a fixed length, written ICEBERG_FIXED(n)
//===--------------------------------------------------------------------===//
constexpr const char *FIXED_TYPE_NAME = "ICEBERG_FIXED";

void BindFixedType(const LogicalType &type) {
	if (type.GetParam(0).GetValue().Get<int32_t>() <= 0) {
		throw InvalidInputException("ICEBERG_FIXED length must be a positive integer");
	}
}

//! Writes the bytes of `blob` into the result, refusing those of another length than the result's ICEBERG_FIXED
template <bool TRY>
void WriteFixed(ScalarFunction::ExecInput &input, const Vector &blob) {
	auto result = input.GetResult();
	auto length = result.GetLogicalType().GetParam(0).GetValue().Get<int32_t>();
	auto view = blob.GetView();
	auto validity = result.GetValidityMutable();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		if (!view.IsValid(i)) {
			validity.SetInvalid(i);
			continue;
		}
		auto bytes = view.Data<blob_t>()[view.SelAt(i)].view();
		if (bytes.size() != static_cast<size_t>(length)) {
			if (TRY) {
				validity.SetInvalid(i);
				continue;
			}
			throw InvalidInputException("Expected " + std::to_string(length) + " bytes for ICEBERG_FIXED(" +
			                            std::to_string(length) + "), got " + std::to_string(bytes.size()));
		}
		result.AssignString(i, bytes);
	}
}

//! A cast to ICEBERG_FIXED(n): the value as a BLOB, which must have n bytes
template <bool TRY>
void ToFixedExec(ScalarFunction::ExecInput &input) {
	auto source = input.GetArg(0);
	if (source.GetLogicalType().GetTypeId() == LogicalTypeId::BLOB) {
		WriteFixed<TRY>(input, source);
		return;
	}
	auto &factory = input.GetContext().GetFactory();
	std::vector<LogicalType> types;
	types.push_back(factory.ParseType("BLOB"));
	DataChunk converted(factory, types);
	auto blob = converted.GetVector(0);
	if (TRY) {
		source.TryCast(factory, blob);
	} else {
		source.Cast(factory, blob);
	}
	WriteFixed<TRY>(input, blob);
}

void FixedToBlobExec(ScalarFunction::ExecInput &input) {
	auto source = input.GetArg(0);
	auto result = input.GetResult();
	auto view = source.GetView();
	auto validity = result.GetValidityMutable();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		if (!view.IsValid(i)) {
			validity.SetInvalid(i);
			continue;
		}
		result.AssignString(i, view.Data<blob_t>()[view.SelAt(i)].view());
	}
}

ScalarFunction MakeFixedCastFunction(Factory &factory, const LogicalType &source, const LogicalType &target,
                                     ScalarFunction::ExecCallback exec) {
	auto function = ScalarFunction::Create(factory);
	function.SetName("iceberg_fixed_cast");
	function.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter("value", source);
		signature.SetReturnType(target);
	});
	function.SetExecCallback(exec);
	return function;
}

void RegisterFixedCast(Extension &extension, Factory &factory, const LogicalType &source, const LogicalType &target,
                       ScalarFunction::ExecCallback exec, ScalarFunction::ExecCallback try_exec, int64_t cost) {
	auto function = MakeFixedCastFunction(factory, source, target, exec);
	auto try_function = MakeFixedCastFunction(factory, source, target, try_exec);
	auto cast = CastFunction::Create(factory);
	cast.SetSourceType(source).SetTargetType(target).SetImplicitCastCost(cost);
	cast.SetFunction(function).SetTryFunction(try_function);
	extension.Register(cast);
}

void RegisterFixedType(Extension &extension, Factory &factory) {
	auto blob = factory.ParseType("BLOB");
	auto type = CustomType::Create(factory);
	type.SetName(FIXED_TYPE_NAME).SetBaseType(blob);
	type.AddParameter("length", factory.ParseType("INTEGER")).SetBindCallback(BindFixedType);
	extension.Register(type);
	auto fixed = blob.WithAlias(factory, FIXED_TYPE_NAME);
	// JSON is an alias of VARCHAR, and must not bypass the length check
	for (auto source : {"BLOB", "VARCHAR", "JSON", "UUID", "BIT", "VARIANT"}) {
		RegisterFixedCast(extension, factory, factory.ParseType(source), fixed, ToFixedExec<false>, ToFixedExec<true>,
		                  -1);
	}
	RegisterFixedCast(extension, factory, fixed, fixed, ToFixedExec<false>, ToFixedExec<true>, -1);
	RegisterFixedCast(extension, factory, fixed, blob, FixedToBlobExec, FixedToBlobExec, 0);
}

} // namespace

void RegisterTransformFunctions(Extension &extension, Factory &factory) {
	RegisterFixedType(extension, factory);
	static constexpr Overload BUCKETS[] = {{"INTEGER", BucketInteger},
	                                       {"BIGINT", BucketBigint},
	                                       {"VARCHAR", BucketString},
	                                       {"BLOB", BucketString},
	                                       {"DATE", BucketDate},
	                                       {"TIMESTAMP", BucketTimestamp},
	                                       {"TIMESTAMPTZ", BucketTimestampTz},
	                                       {"TIMESTAMP_NS", BucketTimestampNs},
	                                       {"TIMESTAMPTZ_NS", BucketTimestampTzNs},
	                                       {"TIME", BucketTime},
	                                       {"UUID", BucketUUID}};
	for (auto &overload : BUCKETS) {
		RegisterOverload(extension, factory, "iceberg_bucket", overload.type, "INTEGER", overload.exec, BucketBind);
	}
	RegisterOverload(extension, factory, "iceberg_bucket", "ANY", "INTEGER", BucketDecimal, BucketDecimalBind);

	RegisterOverload(extension, factory, "iceberg_truncate", "INTEGER", "INTEGER", TruncateIntegerExec, TruncateBind);
	RegisterOverload(extension, factory, "iceberg_truncate", "BIGINT", "BIGINT", TruncateBigintExec, TruncateBind);
	RegisterOverload(extension, factory, "iceberg_truncate", "VARCHAR", "VARCHAR", TruncateStringExec, TruncateBind);
	RegisterOverload(extension, factory, "iceberg_truncate", "BLOB", "BLOB", TruncateBlobExec, TruncateBind);

	auto decimal = ScalarFunction::Create(factory);
	decimal.SetName("iceberg_truncate");
	decimal.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter(factory.ParseType("INTEGER"));
		signature.AddParameter(factory.CreateType(LogicalTypeId::ANY));
		signature.SetReturnType(factory.CreateType(LogicalTypeId::ANY));
	});
	decimal.SetResolveTypesCallback(TruncateDecimalResolve);
	decimal.SetBindCallback(TruncateDecimalBind);
	decimal.SetExecCallback(TruncateDecimal);
	extension.Register(decimal);
}

} // namespace iceberg_v2
