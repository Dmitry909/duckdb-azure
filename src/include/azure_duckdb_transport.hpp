#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/main/http/http_util.hpp"

#include <azure/core/context.hpp>
#include <azure/core/http/transport.hpp>
#include <azure/core/io/body_stream.hpp>
#include <memory>
#include <span>
#include <string>

namespace duckdb {

class Context;

class AzureWriteBodyStream final : public Azure::Core::IO::BodyStream {
public:
	explicit AzureWriteBodyStream(std::span<const HTTPBodyPiece> pieces_p);

	int64_t Length() const override {
		return NumericCast<int64_t>(size);
	}
	void Rewind() override {
		reader.Seek(0);
	}
	std::span<const HTTPBodyPiece> Pieces() const {
		return pieces;
	}

private:
	size_t OnRead(uint8_t *buffer, size_t count, Azure::Core::Context const &context) override;

	std::span<const HTTPBodyPiece> pieces;
	HTTPBodyReader reader;
	idx_t size = 0;
};

const Azure::Core::Context::Key &AzureReadTargetsKey();
const Azure::Core::Context::Key &AzureWriteBodyKey();

//! The layer that retries a failed request: DuckDB's HTTP layer, or the retry policy of the Azure client, for which
//! DuckDB sends each request once
enum class AzureRetryLayer : uint8_t { DUCKDB, SDK };

// HttpTransport backed by DuckDB's HTTPUtil (the httpfs curl client and its
// connection cache when httpfs is loaded), replacing the Azure SDK's own
// libcurl transport. Proxy settings override the ones resolved from the
// context. A request connects within the connection timeout its context
// sets (HttpConnectionTimeout), as with the SDK's own transports.
std::shared_ptr<Azure::Core::Http::HttpTransport> CreateDuckDBTransport(Context &context, const std::string &proxy,
                                                                        const std::string &proxy_username,
                                                                        const std::string &proxy_password,
                                                                        AzureRetryLayer retry_layer);

} // namespace duckdb
