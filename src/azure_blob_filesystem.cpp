#include "azure_blob_filesystem.hpp"

#include "azure_duckdb_transport.hpp"
#include "azure_http_state.hpp"
#include "azure_storage_account_client.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_lookup_info.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/logging/file_system_logger.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database.hpp"
#include "include/azure_blob_filesystem.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <azure/core/base64.hpp>
#include <azure/core/io/body_stream.hpp>
#include <azure/storage/blobs.hpp>
#include <azure/storage/blobs/blob_options.hpp>

#include <cerrno>
#include <cstdlib>

namespace duckdb {

// Encode uint32 as big-endian 4 bytes → base64 (always 8 chars, same length for all IDs)
static std::string MakeBlockId(uint32_t i) {
	uint8_t bytes[4] = {uint8_t(i >> 24), uint8_t(i >> 16), uint8_t(i >> 8), uint8_t(i)};
	return Azure::Core::Convert::Base64Encode({bytes, bytes + 4});
}

const string AzureBlobStorageFileSystem::SCHEME = "azure";
const string AzureBlobStorageFileSystem::SHORT_SCHEME = "az";

const string AzureBlobStorageFileSystem::PATH_PREFIX = "azure://";
const string AzureBlobStorageFileSystem::SHORT_PATH_PREFIX = "az://";

//////// AzureBlobContextState ////////
AzureBlobContextState::AzureBlobContextState(Azure::Storage::Blobs::BlobServiceClient client,
                                             const AzureOptions &options)
    : AzureContextState(options), service_client(std::move(client)) {
}

Azure::Storage::Blobs::BlobContainerClient
AzureBlobContextState::GetBlobContainerClient(const std::string &blobContainerName) const {
	return service_client.GetBlobContainerClient(blobContainerName);
}

//////// AzureWriteBlock ////////
namespace {

class CopiedBytes final : public FileWriteHold {
public:
	explicit CopiedBytes(AllocatedData data_p) : data(std::move(data_p)) {
	}

	AllocatedData data;
};

} // namespace

void AzureWriteBlock::Hold(const_data_ptr_t data, idx_t count, unique_ptr<FileWriteHold> hold) {
	pieces.push_back({data, count});
	holds.push_back(std::move(hold));
	size += count;
	room = 0;
}

idx_t AzureWriteBlock::Copy(Allocator &allocator, idx_t block_size, const_data_ptr_t data, idx_t count) {
	if (room == 0) {
		D_ASSERT(size < block_size);
		room = block_size - size;
		auto buffer = make_uniq<CopiedBytes>(allocator.Allocate(room));
		tail = buffer->data.get();
		pieces.push_back({tail, 0});
		holds.push_back(std::move(buffer));
	}
	const auto copied = MinValue(count, room);
	memcpy(tail, data, copied);
	tail += copied;
	room -= copied;
	pieces.back().size += copied;
	size += copied;
	return copied;
}

//////// AzureBlobStorageFileHandle ////////
AzureBlobStorageFileHandle::AzureBlobStorageFileHandle(AzureBlobStorageFileSystem &fs, const OpenFileInfo &info,
                                                       FileOpenFlags flags, const AzureOptions &opts,
                                                       Azure::Storage::Blobs::BlockBlobClient blob_client_p,
                                                       DatabaseInstance &db_p)
    : AzureFileHandle(fs, info, flags, FileType::FILE_TYPE_INVALID, opts), db(db_p),
      blob_client(std::move(blob_client_p)) {
}

Azure::Storage::Blobs::BlockBlobClient AzureBlobStorageFileHandle::CurrentBlobClient() {
	return file_system.Cast<AzureBlobStorageFileSystem>().ConnectBlob(db, path);
}

AzureBlobStorageFileHandle::~AzureBlobStorageFileHandle() {
	staging.reset();
}

void AzureBlobStorageFileHandle::PutBlock(const string &block_id, std::span<const HTTPBodyPiece> body) {
	Send([&](const Azure::Storage::Blobs::BlockBlobClient &client) {
		AzureWriteBodyStream body_stream(body);
		client.StageBlock(block_id, body_stream, Azure::Storage::Blobs::StageBlockOptions(),
		                  staging_context.WithValue(AzureWriteBodyKey(), &body_stream));
	});
}

void AzureBlobStorageFileHandle::StageBlock(const string &block_id, std::span<const HTTPBodyPiece> body) {
	try {
		PutBlock(block_id, body);
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem staging a block of '%s' failed with %s Reason Phrase: %s", path,
		                  e.ErrorCode, e.ReasonPhrase);
	} catch (const Exception &) {
		throw;
	} catch (const std::exception &e) {
		throw IOException("AzureBlobStorageFileSystem staging a block of '%s' failed: %s", path, e.what());
	}
}

void AzureBlobStorageFileHandle::StageWriteBuffer() {
	if (write_block.Size() == 0) {
		return;
	}
	auto block_id = MakeBlockId(static_cast<uint32_t>(committed_block_count) + staged_block_count);
	if (options.write_blocks_in_flight <= 1) {
		PutBlock(block_id, write_block.Pieces());
		staged_block_count++;
		write_block = AzureWriteBlock();
		return;
	}
	if (!staging) {
		staging = make_uniq<TaskExecutor>(TaskScheduler::GetScheduler(db), TaskSchedulerType::ASYNC);
	}
	if (staging->HasError()) {
		staging->ThrowError();
	}
	staged_block_count++;
	staging->ScheduleTask([this, block_id = std::move(block_id),
	                       block = std::exchange(write_block, {})]() mutable { StageBlock(block_id, block.Pieces()); },
	                      "AzureStageBlockTask", options.write_blocks_in_flight);
}

void AzureBlobStorageFileHandle::StageIfFull() {
	if (write_block.Size() < options.write_block_size) {
		return;
	}
	StageWriteBuffer();
	if (options.write_staged_blocks_per_commit > 0 && staged_block_count >= options.write_staged_blocks_per_commit) {
		Sync();
	}
}

void AzureBlobStorageFileHandle::Sync() {
	if (!(flags.OpenForWriting() || flags.OpenForAppending())) {
		return;
	}
	if (aborted) {
		throw IOException("Cannot sync '%s': its write was aborted", path);
	}
	try {
		StageWriteBuffer();
		if (staging) {
			staging->WorkOnTasks();
		}
		if (staged_block_count == 0) {
			return;
		}
		std::vector<std::string> all_ids;
		const auto total = static_cast<uint32_t>(committed_block_count) + staged_block_count;
		all_ids.reserve(total);
		for (uint32_t i = 0; i < total; i++) {
			all_ids.push_back(MakeBlockId(i));
		}
		auto res =
		    Send([&](const Azure::Storage::Blobs::BlockBlobClient &client) { return client.CommitBlockList(all_ids); });
		last_modified = AzureBlobStorageFileSystem::ToTimestamp(res.Value.LastModified);
		etag = AzureBlobStorageFileSystem::StripETagQuotes(res.Value.ETag.ToString());
		committed_block_count += staged_block_count;
		staged_block_count = 0;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem FileSync of '%s' failed with %s Reason Phrase: %s", GetPath(),
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

void AzureBlobStorageFileHandle::Close() {
	if (aborted) {
		return;
	}
	Sync();
	DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
}

void AzureBlobStorageFileHandle::Abort() {
	if (aborted) {
		return;
	}
	AzureFileHandle::Abort();
	staging_context.Cancel();
	if (staging) {
		staging->CancelAndDrain();
	}
	write_block = AzureWriteBlock();
}

//////// AzureBlobStorageFileSystem ////////
unique_ptr<AzureFileHandle> AzureBlobStorageFileSystem::CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
                                                                     Context &context) {
	if (flags.Compression() != FileCompressionType::UNCOMPRESSED) {
		throw InternalException("Unsupported(INTERNAL): cannot open an Azure blob in compressed mode");
	}
	if (flags.OpenForReading() && (flags.OpenForWriting() || flags.OpenForAppending())) {
		throw NotImplementedException("Unsupported: cannot open an Azure blob in read+write mode");
	}
	if (flags.OpenForAppending()) {
		throw NotImplementedException("Unsupported: cannot open an Azure blob in append mode");
	}

	auto parsed_url = ParseUrl(info.path);
	auto storage_context = GetOrCreateStorageContext(context, info.path, parsed_url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(parsed_url.container);
	auto blob_client = container.GetBlockBlobClient(parsed_url.path);

	auto handle = make_uniq<AzureBlobStorageFileHandle>(*this, info, flags, storage_context->options,
	                                                    std::move(blob_client), context.GetDatabase());
	if (!handle->PostConstruct()) {
		return nullptr;
	}
	return std::move(handle);
}

bool AzureBlobStorageFileSystem::CanHandleFile(const string &fpath) {
	return fpath.rfind(PATH_PREFIX, 0) * fpath.rfind(SHORT_PATH_PREFIX, 0) == 0;
}

vector<OpenFileInfo> AzureBlobStorageFileSystem::Glob(Context &context, const string &path) {
	auto azure_url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, path, azure_url);

	// Azure matches on prefix, not glob pattern, so we take a substring until the first wildcard
	auto first_wildcard_pos = azure_url.path.find_first_of("*[\\");
	if (first_wildcard_pos == string::npos) {
		vector<OpenFileInfo> rv;
		if (FileExists(context, path)) {
			rv.emplace_back(path);
		}
		return rv;
	}

	string shared_path = azure_url.path.substr(0, first_wildcard_pos);
	auto container_client = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(azure_url.container);

	const auto pattern_splits = StringUtil::Split(azure_url.path, "/");
	vector<OpenFileInfo> result;

	Azure::Storage::Blobs::ListBlobsOptions options;
	options.Prefix = shared_path;

	const auto path_result_prefix =
	    (azure_url.is_fully_qualified ? (azure_url.prefix + azure_url.storage_account_name + '.' + azure_url.endpoint +
	                                     '/' + azure_url.container)
	                                  : (azure_url.prefix + azure_url.container));
	while (true) {
		// Perform query
		Azure::Storage::Blobs::ListBlobsPagedResponse res;
		try {
			res = container_client.ListBlobs(options);
		} catch (Azure::Storage::StorageException &e) {
			throw IOException("AzureBlobStorageFileSystem Read to %s failed with %s Reason Phrase: %s", path,
			                  e.ErrorCode, e.ReasonPhrase);
		}

		// Assuming that in the majority of the case it's wildcard
		result.reserve(result.size() + res.Blobs.size());

		// Ensure that the retrieved element match the expected pattern
		for (const auto &key : res.Blobs) {
			vector<string> key_splits = StringUtil::Split(key.Name, "/");
			bool is_match =
			    MatchGlob(key_splits.begin(), key_splits.end(), pattern_splits.begin(), pattern_splits.end());

			if (is_match) {
				auto result_full_url = path_result_prefix + '/' + key.Name;
				OpenFileInfo info(result_full_url);
				info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
				auto &options = info.extended_info->options;
				options.emplace("file_size", Value::BIGINT(key.BlobSize));
				options.emplace("last_modified", Value::TIMESTAMP(ToTimestamp(key.Details.LastModified)));
				auto etag = StripETagQuotes(key.Details.ETag.ToString());
				if (!etag.empty()) {
					options.emplace("etag", Value(std::move(etag)));
				}
				result.push_back(info);
			}
		}

		// Manage Azure pagination
		if (res.NextPageToken) {
			options.ContinuationToken = res.NextPageToken;
		} else {
			break;
		}
	}

	return result;
}

// Caller beware -- this is always recursive, performance may be terrible.
bool AzureBlobStorageFileSystem::ListFilesExtended(Context &context, const string &path_in,
                                                   const std::function<void(OpenFileInfo &info)> &callback) {
	if (path_in.find('*') != string::npos) {
		throw InvalidInputException("ListFiles does not support globs");
	}
	// Normalize: to end with '/' so it's a clear dir prefix
	auto path = AsDirectoryPath(path_in);
	auto url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, path, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);

	// NOTE: this code fakes dir listings by keeping a small cache of seen directories. Since blob store has no such
	// concept, it's up to us to track and release them in the result. This plays a role in overwrite detection, so
	// we do the work here.
	set<string> seen_dirs;

	bool rv = false;
	const Azure::Storage::Blobs::ListBlobsOptions options = {/* .Prefix = */ url.path};
	// NOTE: there's a LOT of metadata available, and tags, etc. -- see
	// https://github.com/Azure/azure-sdk-for-cpp/blob/main/sdk/storage/azure-storage-blobs/inc/azure/storage/blobs/rest_client.hpp#L1134
	// (struct BlobItemDetails) and
	// https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs
	for (auto page = container.ListBlobs(options); page.HasPage(); page.MoveToNextPage()) {
		for (auto &blob : page.Blobs) {
			// blob list returns _full paths_, so chop off the prefix first
			auto child = blob.Name.substr(url.path.size());
			// file case
			auto slash_pos = child.find('/');
			if (slash_pos == string::npos) {
				rv = true;
				OpenFileInfo info(child);
				info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
				auto &options = info.extended_info->options;
				options.emplace("type", Value("file"));
				options.emplace("file_size", Value::BIGINT(blob.BlobSize));
				options.emplace("last_modified", Value::TIMESTAMP(ToTimestamp(blob.Details.LastModified)));
				auto etag = StripETagQuotes(blob.Details.ETag.ToString());
				if (!etag.empty()) {
					options.emplace("etag", Value(std::move(etag)));
				}
				callback(info);
			} else {
				// chop off slash + tail, take the remainder and treat as directory, caching it in seen to avoid repeat.
				auto dir = child.substr(0, slash_pos);
				if (seen_dirs.find(dir) == seen_dirs.end()) {
					rv = true;
					seen_dirs.insert(dir);
					OpenFileInfo info(dir);
					info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
					auto &options = info.extended_info->options;
					options.emplace("type", Value("directory"));
					options.emplace("last_modified", Value::TIMESTAMP(ToTimestamp(blob.Details.LastModified)));
					callback(info);
				}
			}
		}
	}
	return rv;
}

bool AzureBlobStorageFileSystem::LoadRemoteFileInfo(AzureFileHandle &handle) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();

	if (afh.IsRemoteLoaded()) {
		return true;
	}

	// handling a couple situations here:
	// - exclusive create: create only if missing, atomically; if it exists, nullptr (NULL_IF_EXISTS) or throw
	// - does exist, just get the data
	// - does exist, truncate (same API as create)
	// - doesn't exist, must be created (file; dir create doesn't happen here)
	// - doesn't exist, don't create

	auto set_props = [&](bool is_dir, idx_t length, timestamp_t last_mod, const string &etag) {
		afh.is_remote_loaded = true; // always set loaded
		afh.file_type = is_dir ? FileType::FILE_TYPE_DIR : FileType::FILE_TYPE_REGULAR;
		afh.length = is_dir ? 0 : length;
		afh.last_modified = last_mod;
		afh.etag = StripETagQuotes(etag);
		afh.file_offset = 0; // always reset offset state
	};

	auto create_file = [&]() {
		auto res_create = afh.BlobClient()->CommitBlockList({});
		set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
	};
	auto truncate_file = create_file;

	if (WantsExclusiveCreate(afh.flags)) {
		// As O_CREAT | O_EXCL: one conditional create, so of two concurrent creators only one gets a handle
		Azure::Storage::Blobs::CommitBlockListOptions create_opts;
		create_opts.AccessConditions.IfNoneMatch = Azure::ETag::Any();
		const auto token = NewExclusiveCreateToken();
		create_opts.Metadata[EXCLUSIVE_CREATE_TOKEN_KEY] = token;
		try {
			auto res_create = afh.BlobClient()->CommitBlockList({}, create_opts);
			set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
			return true;
		} catch (const Azure::Storage::StorageException &e) {
			if (!IsAlreadyExists(e)) {
				throw;
			}
		}
		// DuckDB's HTTP layer retries a create whose answer was lost (a dropped connection, a 5xx). If the lost attempt
		// went through, the retry sees "already exists"; the path then carries our token, and the file is ours.
		auto res_props = afh.BlobClient()->GetProperties();
		if (HasExclusiveCreateToken(res_props.Value.Metadata, token)) {
			set_props(false, res_props.Value.BlobSize, ToTimestamp(res_props.Value.LastModified),
			          res_props.Value.ETag.ToString());
			return true;
		}
		if (afh.flags.ReturnNullIfExists()) {
			return false;
		}
		// errno=EEXIST, as LocalFileSystem reports it, so callers can tell "exists" without matching the text
		throw IOException({{"errno", std::to_string(EEXIST)}},
		                  "AzureBlobStorageFileSystem will not open file: '%s', ExclusiveCreate specified while file "
		                  "already exists.",
		                  afh.path);
	}

	try {
		auto res_props = afh.BlobClient()->GetProperties();
		if (afh.flags.OpenForWriting() && afh.flags.OverwriteExistingFile()) {
			truncate_file();
			return true;
		}
		// NOTE: honor convention for S3/Azure "foo/" empty file -> "foo" dir marker
		auto is_dir = StringUtil::EndsWith(afh.GetPath(), "/");
		if (!is_dir) {
			// NOTE: IFF blob proto connection to ADLSv2, check header `X-Ms-Meta-Hdi_isfolder` in raw resp
			// for is_dir;
			// The function MetadataIncidatesIsDirectory does this, albeit as `_detail` non-public api.
			// see https://forum.rclone.org/t/does-rclone-support-azure-data-lake-gen2/23940/5
			// and
			auto ite = res_props.Value.Metadata.find("hdi_isFolder"); // NOTE: Metadata is case-insensitive
			is_dir |= (ite != res_props.Value.Metadata.end() && ite->second == "true");
		}
		set_props(is_dir, res_props.Value.BlobSize, ToTimestamp(res_props.Value.LastModified),
		          res_props.Value.ETag.ToString());
		return true;
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && afh.flags.OpenForWriting() &&
		    (afh.flags.OverwriteExistingFile() || afh.flags.CreateFileIfNotExists())) {
			create_file();
			return true;
		}
		throw;
	}
}

bool AzureBlobStorageFileSystem::DirectoryExists(Context &context, const string &dirname) {
	// NOTE: existance of directory makes no sense in Blob -- since the concept isn't present.
	// That said we fake it -- if glob(dir/*) returns anything at all, say it exists, otherwise not.
	// If we want to, could add an option to behave in this, way, always return true or even always false.
	// This mechanism of relying on dir/ is also frequently used to fake dirs in e.g. S3, so it's consistent
	// with other common practice.
	// auto handle = OpenFile(context, dirname, FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
	auto dir_slashed = AsDirectoryPath(dirname);
	auto dir_url = ParseUrl(dir_slashed);
	auto storage_context = GetOrCreateStorageContext(context, dir_slashed, dir_url);
	auto container_client = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(dir_url.container);

	Azure::Storage::Blobs::ListBlobsOptions options;
	options.Prefix = dir_url.path;
	Azure::Storage::Blobs::ListBlobsPagedResponse res;
	try {
		res = container_client.ListBlobs(options);
	} catch (Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem Read to %s failed with %s Reason Phrase: %s", dir_slashed,
		                  e.ErrorCode, e.ReasonPhrase);
	}
	return !res.Blobs.empty();
}

bool AzureBlobStorageFileSystem::FileExists(Context &context, const string &filename) {
	auto handle = OpenFile(context, filename, FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
	if (handle != nullptr) {
		auto &sfh = handle->Cast<AzureBlobStorageFileHandle>();
		return sfh.length >= 0; // aka return true; -- avoid optimizers and shenanigans -- deref handle to be sure
	}
	return false;
}

void AzureBlobStorageFileSystem::RemoveFile(Context &context, const string &filename) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(context, filename, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
	auto blob_client = container.GetBlockBlobClient(url.path);
	try {
		blob_client.Delete();
	} catch (Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem Delete of %s failed with %s Reason Phrase: %s", filename,
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

bool AzureBlobStorageFileSystem::TryRemoveFile(Context &context, const string &filename) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(context, filename, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
	auto blob_client = container.GetBlockBlobClient(url.path);
	return blob_client.DeleteIfExists().Value.Deleted;
}

void AzureBlobStorageFileSystem::ReadRange(AzureFileHandle &handle, idx_t file_offset,
                                           std::span<const FileReadTarget> targets,
                                           optional_ptr<FileReadProgress> progress) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();
	FileReadTargetWriter sink(targets, progress);
	const auto buffer_out_len = sink.Capacity();
	if (buffer_out_len == 0) {
		return;
	}

	// Transport failures are retried below (duckdb retry);
	// a delivered-but-short body is deterministic, so it fails immediately.
	try {
		Azure::Core::Http::HttpRange range;
		range.Offset = (int64_t)file_offset;
		range.Length = (int64_t)buffer_out_len;
		Azure::Storage::Blobs::DownloadBlobOptions options;
		options.Range = range;
		if (!afh.etag.empty()) {
			options.AccessConditions.IfMatch = Azure::ETag("\"" + afh.etag + "\"");
		}
		afh.Send([&](const Azure::Storage::Blobs::BlockBlobClient &client) {
			client.Download(options, Azure::Core::Context().WithValue(AzureReadTargetsKey(), &sink));
		});
	} catch (const Azure::Storage::StorageException &e) {
		if (e.StatusCode == Azure::Core::Http::HttpStatusCode::PreconditionFailed) {
			throw IOException(
			    "AzureBlobStorageFileSystem Read to '%s' failed: the blob changed after it was opened, its "
			    "ETag is no longer %s",
			    afh.path, afh.etag);
		}
		throw IOException("AzureBlobStorageFileSystem Read to '%s' failed with %s Reason Phrase: %s", afh.path,
		                  e.ErrorCode, e.ReasonPhrase);
	} catch (const Azure::Core::RequestFailedException &e) {
		throw IOException("AzureBlobStorageFileSystem Read to '%s' failed: %s", afh.path, e.what());
	}
	if (sink.Written() < buffer_out_len) {
		throw IOException("AzureBlobStorageFileSystem Read to '%s' returned %llu of %llu requested bytes", afh.path,
		                  (uint64_t)sink.Written(), (uint64_t)buffer_out_len);
	}
}

Azure::Storage::Blobs::BlockBlobClient AzureBlobStorageFileSystem::ConnectBlob(DatabaseInstance &db,
                                                                               const string &path) {
	const auto parsed_url = ParseUrl(path);
	return GetOrCreateStorageContext(db.GetContext(), path, parsed_url)
	    ->As<AzureBlobContextState>()
	    .GetBlobContainerClient(parsed_url.container)
	    .GetBlockBlobClient(parsed_url.path);
}

shared_ptr<AzureContextState> AzureBlobStorageFileSystem::CreateStorageContext(Context &context, const string &path,
                                                                               const AzureParsedUrl &parsed_url) {
	auto azure_options = ParseAzureOptions(context);

	return make_shared_ptr<AzureBlobContextState>(ConnectToBlobStorageAccount(context, path, parsed_url),
	                                              azure_options);
}

int64_t AzureBlobStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();
	Write(handle, buffer, nr_bytes, afh.file_offset);
	// LOG in Write()
	return nr_bytes;
}

void AzureBlobStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	D_ASSERT(nr_bytes >= 0);
	WriteAt(handle, static_cast<const_data_ptr_t>(buffer), static_cast<idx_t>(nr_bytes), location, nullptr);
}

void AzureBlobStorageFileSystem::WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location,
                                           uint32_t crc32c, unique_ptr<FileWriteHold> hold) {
	WriteAt(handle, buffer, nr_bytes, location, std::move(hold));
}

void AzureBlobStorageFileSystem::WriteAt(FileHandle &handle, const_data_ptr_t data, idx_t size, idx_t location,
                                         unique_ptr<FileWriteHold> hold) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();

	if (!(afh.flags.OpenForWriting() || afh.flags.OpenForAppending())) {
		throw InternalException("Write called on file opened in read mode");
	}
	if (afh.aborted) {
		throw IOException("Cannot write to '%s': its write was aborted", afh.path);
	}

	D_ASSERT(location == afh.file_offset);

	if (hold) {
		afh.write_block.Hold(data, size, std::move(hold));
		afh.StageIfFull();
	} else {
		auto &allocator = BufferManager::GetBufferManager(afh.Database()).GetBufferAllocator();
		for (idx_t done = 0; done < size;) {
			done += afh.write_block.Copy(allocator, afh.options.write_block_size, data + done, size - done);
			afh.StageIfFull();
		}
	}

	afh.file_offset += size;
	afh.length += size;
	DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, size, afh.file_offset);
}

void AzureBlobStorageFileSystem::FileSync(FileHandle &handle) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();
	afh.Sync();
}

} // namespace duckdb
