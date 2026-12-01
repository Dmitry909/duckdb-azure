#include "azure_dfs_filesystem.hpp"

#include "azure_duckdb_transport.hpp"
#include "azure_storage_account_client.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/logging/file_system_logger.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/database.hpp"

#include <algorithm>
#include <azure/storage/blobs/blob_options.hpp>
#include <azure/storage/common/storage_exception.hpp>
#include <azure/storage/files/datalake.hpp>
#include <azure/storage/files/datalake/datalake_directory_client.hpp>
#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>
#include <azure/storage/files/datalake/datalake_options.hpp>
#include <azure/storage/files/datalake/datalake_responses.hpp>
#include <cerrno>
#include <cstddef>
#include <filesystem>

namespace duckdb {
const string AzureDfsStorageFileSystem::SCHEME = "abfss";
const string AzureDfsStorageFileSystem::PATH_PREFIX = "abfss://";
const string AzureDfsStorageFileSystem::UNSECURE_SCHEME = "abfs";
const string AzureDfsStorageFileSystem::UNSECURE_PATH_PREFIX = "abfs://";

inline static bool IsDfsScheme(const string &fpath) {
	return fpath.rfind(AzureDfsStorageFileSystem::PATH_PREFIX, 0) == 0 ||
	       fpath.rfind(AzureDfsStorageFileSystem::UNSECURE_PATH_PREFIX, 0) == 0;
}

static void Walk(const Azure::Storage::Files::DataLake::DataLakeFileSystemClient &fs, const string &path,
                 const vector<string> &pattern_splits, idx_t pattern_index, vector<OpenFileInfo> &out_result) {
	D_ASSERT(pattern_index < pattern_splits.size());
	auto directory_client = fs.GetDirectoryClient(path);
	const auto &pattern = pattern_splits[pattern_index];
	const bool recursive = pattern == "**";

	Azure::Storage::Files::DataLake::ListPathsOptions options;
	while (true) {
		Azure::Storage::Files::DataLake::ListPathsPagedResponse res;
		try {
			res = directory_client.ListPaths(recursive, options);
		} catch (const Azure::Storage::StorageException &e) {
			if (e.ErrorCode == "PathNotFound") {
				return;
			}
			throw;
		}

		for (const auto &elt : res.Paths) {
			if (elt.IsDirectory) {
				if (!recursive && pattern_index + 1 < pattern_splits.size()) {
					const auto separator = elt.Name.rfind('/');
					const auto name_start = separator == string::npos ? 0 : separator + 1;
					if (Glob(elt.Name.data() + name_start, elt.Name.length() - name_start, pattern.data(),
					         pattern.length())) {
						Walk(fs, elt.Name, pattern_splits, pattern_index + 1, out_result);
					}
				}
			} else {
				const auto key_splits = StringUtil::Split(elt.Name, "/");
				if (AzureStorageFileSystem::MatchGlob(key_splits.begin(), key_splits.end(), pattern_splits.begin(),
				                                      pattern_splits.end())) {
					OpenFileInfo info(elt.Name);
					info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
					auto &options = info.extended_info->options;
					// The SDK reports 0 when the listing omits contentLength, so a 0 is not known to be the real size;
					// without file_size, opening the file fetches it with a HEAD.
					if (elt.FileSize > 0) {
						options.emplace("file_size", Value::BIGINT(elt.FileSize));
					}
					options.emplace("last_modified",
					                Value::TIMESTAMP(AzureStorageFileSystem::ToTimestamp(elt.LastModified)));
					auto etag = AzureStorageFileSystem::StripETagQuotes(elt.ETag);
					if (!etag.empty()) {
						options.emplace("etag", Value(std::move(etag)));
					}
					out_result.push_back(info);
				}
			}
		}

		if (res.NextPageToken) {
			options.ContinuationToken = res.NextPageToken;
		} else {
			break;
		}
	}
}

//////// AzureDfsContextState ////////
AzureDfsContextState::AzureDfsContextState(Azure::Storage::Files::DataLake::DataLakeServiceClient client,
                                           const AzureOptions &options)
    : AzureContextState(options), service_client(std::move(client)) {
}

Azure::Storage::Files::DataLake::DataLakeFileSystemClient
AzureDfsContextState::GetDfsFileSystemClient(const std::string &file_system_name) const {
	return service_client.GetFileSystemClient(file_system_name);
}

//////// AzureDfsContextState ////////
AzureDfsStorageFileHandle::AzureDfsStorageFileHandle(AzureDfsStorageFileSystem &fs, const OpenFileInfo &info,
                                                     FileOpenFlags flags, const AzureOptions &options,
                                                     Azure::Storage::Files::DataLake::DataLakeFileClient client,
                                                     DatabaseInstance &db_p)
    : AzureFileHandle(fs, info, flags, FileType::FILE_TYPE_INVALID, options), db(db_p), file_client(std::move(client)) {
}

Azure::Storage::Files::DataLake::DataLakeFileClient AzureDfsStorageFileHandle::CurrentFileClient() {
	return file_system.Cast<AzureDfsStorageFileSystem>().ConnectFile(db, path);
}

void AzureDfsStorageFileHandle::StageWriteBuffer() {
	if (write_buffer_offset == 0) {
		return;
	}
	const HTTPBodyPiece body {write_buffer.get(), write_buffer_offset};
	Send([&](const Azure::Storage::Files::DataLake::DataLakeFileClient &client) {
		AzureWriteBodyStream body_stream({&body, 1});
		client.Append(body_stream, staged_offset, Azure::Storage::Files::DataLake::AppendFileOptions(),
		              Azure::Core::Context().WithValue(AzureWriteBodyKey(), &body_stream));
	});
	staged_offset += write_buffer_offset;
	staged_block_count++;
	write_buffer_offset = 0;
}

void AzureDfsStorageFileHandle::Sync(bool close) {
	if (!(flags.OpenForWriting() || flags.OpenForAppending())) {
		return;
	}
	if (aborted) {
		throw IOException("Cannot sync '%s': its write was aborted", path);
	}
	try {
		StageWriteBuffer();
		if (staged_block_count == 0 && !close) {
			return;
		}
		Azure::Storage::Files::DataLake::FlushFileOptions flush_opts;
		flush_opts.Close = close;
		auto res = Send([&](const Azure::Storage::Files::DataLake::DataLakeFileClient &client) {
			return client.Flush(staged_offset, flush_opts);
		});
		last_modified = AzureStorageFileSystem::ToTimestamp(res.Value.LastModified);
		etag = AzureStorageFileSystem::StripETagQuotes(res.Value.ETag.ToString());
		committed_block_count += staged_block_count;
		staged_block_count = 0;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem FileSync of '%s' failed with %s Reason Phrase: %s", GetPath(),
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

void AzureDfsStorageFileHandle::Close() {
	if (aborted) {
		return;
	}
	Sync(true);
	DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
}

void AzureDfsStorageFileHandle::Abort() {
	AzureFileHandle::Abort();
	write_buffer.reset();
	write_buffer_offset = 0;
}

//////// AzureDfsStorageFileSystem ////////
static Azure::Storage::Files::DataLake::DataLakeFileClient FileClientOf(AzureContextState &context,
                                                                        const AzureParsedUrl &url) {
	// A trailing '/' is only a directory hint, not part of the resource name. Some DFS endpoints (e.g. OneLake)
	// reject a GetProperties on a trailing-slash path with 403 AuthenticationFailed, so strip it for the client.
	auto file_path = url.path;
	if (file_path.size() > 1 && file_path.back() == '/') {
		file_path.pop_back();
	}
	return context.As<AzureDfsContextState>().GetDfsFileSystemClient(url.container).GetFileClient(file_path);
}

unique_ptr<AzureFileHandle> AzureDfsStorageFileSystem::CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
                                                                    Context &context) {
	return CreateHandle(info, flags, context, info.path);
}

unique_ptr<AzureFileHandle> AzureDfsStorageFileSystem::CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
                                                                    Context &context, const string &secret_path) {
	if (flags.Compression() != FileCompressionType::UNCOMPRESSED) {
		throw InternalException("Unsupported(INTERNAL): cannot open an Azure file in compressed mode");
	}
	if (flags.OpenForAppending()) {
		throw NotImplementedException("Unsupported: cannot open an Azure file in append mode");
	}
	if (flags.OpenForReading() && (flags.OpenForWriting() || flags.OpenForAppending())) {
		throw NotImplementedException("Unsupported: cannot open an Azure file in read+write mode");
	}

	auto parsed_url = ParseUrl(info.path);
	auto storage_context = GetOrCreateStorageContext(context, secret_path, parsed_url);
	auto handle =
	    make_uniq<AzureDfsStorageFileHandle>(*this, info, flags, storage_context->options,
	                                         FileClientOf(*storage_context, parsed_url), context.GetDatabase());
	if (!handle->PostConstruct()) {
		return nullptr;
	}
	return std::move(handle);
}

Azure::Storage::Files::DataLake::DataLakeFileClient AzureDfsStorageFileSystem::ConnectFile(DatabaseInstance &db,
                                                                                           const string &path) {
	const auto parsed_url = ParseUrl(path);
	return FileClientOf(*GetOrCreateStorageContext(db.GetContext(), path, parsed_url), parsed_url);
}

bool AzureDfsStorageFileSystem::CanHandleFile(const string &fpath) {
	return IsDfsScheme(fpath);
}

FileExistence AzureDfsStorageFileSystem::TryDirectoryExists(Context &context, const string &dirname,
                                                            optional_ptr<ErrorData> error) {
	try {
		if (ParseUrl(dirname).path.empty()) {
			return FileExistence::EXISTS;
		}
		// Not OpenFile: a trailing '/' on the handle's path would make LoadRemoteFileInfo report a file as a directory,
		// so only the secret lookup uses '<dir>/'
		auto handle = CreateHandle(OpenFileInfo(dirname), FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS, context,
		                           AsDirectoryPath(dirname));
		if (!handle) {
			return FileExistence::MISSING;
		}
		handle->TryAddLogger(context);
		DUCKDB_LOG_FILE_SYSTEM_OPEN((*handle));
		return handle->GetType() == FileType::FILE_TYPE_DIR ? FileExistence::EXISTS : FileExistence::MISSING;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

void AzureDfsStorageFileSystem::CreateDirectory(Context &context, const string &dirname) {
	CreateDirectoryExtended(context, dirname, {CreateDirectoryMode::SINGLE});
}

bool AzureDfsStorageFileSystem::CreateDirectoryExtended(Context &context, const string &dirname,
                                                        const CreateDirectoryOptions &options) {
	auto dir_url = ParseUrl(dirname);
	if (dir_url.path.empty()) {
		return false;
	}
	auto storage_context = GetOrCreateStorageContext(context, AsDirectoryPath(dirname), dir_url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(dir_url.container);
	try {
		return file_system_client.GetDirectoryClient(dir_url.path).CreateIfNotExists().Value.Created;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException({{"status_code", std::to_string(int(e.StatusCode))}},
		                  "AzureDfsStorageFileSystem creating directory '%s' failed with %s Reason Phrase: %s", dirname,
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

FileExistence AzureDfsStorageFileSystem::TryFileExists(Context &context, const string &filename,
                                                       optional_ptr<ErrorData> error) {
	try {
		auto handle = OpenFile(context, filename, FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
		const bool is_file =
		    handle && handle->Cast<AzureDfsStorageFileHandle>().GetType() == FileType::FILE_TYPE_REGULAR;
		return is_file ? FileExistence::EXISTS : FileExistence::MISSING;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

void AzureDfsStorageFileSystem::RemoveFile(Context &context, const string &filename) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(context, filename, url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto file_client = file_system_client.GetFileClient(url.path);
	try {
		file_client.Delete();
	} catch (Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem Delete of %s failed with %s Reason Phrase: %s", filename,
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

bool AzureDfsStorageFileSystem::TryRemoveFile(Context &context, const string &filename) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(context, filename, url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto file_client = file_system_client.GetFileClient(url.path);
	return file_client.DeleteIfExists().Value.Deleted;
}

void AzureDfsStorageFileSystem::RemoveDirectory(Context &context, const string &directory) {
	auto url = ParseUrl(directory);
	auto storage_context = GetOrCreateStorageContext(context, AsDirectoryPath(directory), url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	try {
		file_system_client.GetDirectoryClient(url.path).DeleteRecursiveIfExists();
	} catch (Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem removal of directory %s failed with %s Reason Phrase: %s",
		                  directory, e.ErrorCode, e.ReasonPhrase);
	}
}

vector<OpenFileInfo> AzureDfsStorageFileSystem::Glob(Context &context, const string &path) {
	auto azure_url = ParseUrl(path);

	// If path does not contains any wildcard, we assume that an absolute path therefor nothing to do
	auto first_wildcard_pos = azure_url.path.find_first_of("*[\\");
	if (first_wildcard_pos == string::npos) {
		vector<OpenFileInfo> rv;
		if (FileExists(context, path)) {
			rv.emplace_back(path);
		}
		return rv;
	}

	// The path contains wildcard try to list file with the minimum calls
	auto dfs_storage_service = ConnectToDfsStorageAccount(context, path, azure_url);
	auto dfs_filesystem_client = dfs_storage_service.GetFileSystemClient(azure_url.container);

	const auto pattern_splits = StringUtil::Split(azure_url.path, "/");
	idx_t pattern_index = 0;
	string shared_path;
	for (const auto &part : pattern_splits) {
		if (part.find_first_of("*[\\") != string::npos) {
			break;
		}
		if (!shared_path.empty()) {
			shared_path += '/';
		}
		shared_path += part;
		pattern_index++;
	}
	vector<OpenFileInfo> result;
	try {
		Walk(dfs_filesystem_client, shared_path, pattern_splits, pattern_index, result);
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem Read to %s failed with %s Reason Phrase: %s", path, e.ErrorCode,
		                  e.ReasonPhrase);
	}

	if (!result.empty()) {
		// the results keep the form of the pattern, <container>@<account>.<endpoint>/ or
		// <account>.<endpoint>/<container>/, so a caller can compare them with paths built from the same prefix
		const auto path_result_prefix = path.substr(0, path.length() - azure_url.path.length());
		for (auto &elt : result) {
			elt.path = path_result_prefix + elt.path;
		}
	}

	return result;
}

bool AzureDfsStorageFileSystem::ListFilesExtended(Context &context, const string &path_in,
                                                  const std::function<void(OpenFileInfo &info)> &callback,
                                                  const ListFilesOptions &listing) {
	if (path_in.find('*') != string::npos) {
		throw InvalidInputException("ListFiles does not support globs");
	}
	auto url = ParseUrl(path_in);
	auto storage_context = GetOrCreateStorageContext(context, AsDirectoryPath(path_in), url);
	auto fs = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto dir_client = fs.GetDirectoryClient(url.path);

	auto child_strip_len = url.path.size() + (StringUtil::EndsWith(url.path, "/") ? 0 : 1);
	bool rv = false;
	try {
		for (auto page = dir_client.ListPaths(listing.recursive); page.HasPage(); page.MoveToNextPage()) {
			for (auto &child : page.Paths) {
				if (listing.recursive && child.IsDirectory) {
					continue;
				}
				rv = true;
				// Strangely, the DataLake API returns whole path, where the Blob API (correctly?)
				// only returns the child name without prefix.
				OpenFileInfo info(child.Name.substr(child_strip_len));
				info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
				auto &options = info.extended_info->options;
				Value file_type(child.IsDirectory ? "directory" : "file");
				options.emplace("type", std::move(file_type));
				// a 0 can be a contentLength the listing omitted (see Walk)
				if (child.FileSize > 0) {
					options.emplace("file_size", Value::BIGINT(UnsafeNumericCast<int64_t>(child.FileSize)));
				}
				options.emplace("last_modified", Value::TIMESTAMP(ToTimestamp(child.LastModified)));
				if (!child.IsDirectory) {
					auto etag = StripETagQuotes(child.ETag);
					if (!etag.empty()) {
						options.emplace("etag", Value(std::move(etag)));
					}
				}

				// NOTE: there's a LOT of metadata available, and tags, etc. -- see
				// https://github.com/Azure/azure-sdk-for-cpp/blob/main/sdk/storage/azure-storage-blobs/inc/azure/storage/blobs/rest_client.hpp#L1134
				// (struct BlobItemDetails) and
				// https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs
				callback(info);
			}
		}
	} catch (const Azure::Storage::StorageException &e) {
		if (e.ErrorCode == "PathNotFound" || e.ErrorCode == "FilesystemNotFound") {
			return rv;
		}
		throw IOException("AzureDfsStorageFileSystem listing of '%s' failed with %s Reason Phrase: %s", path_in,
		                  e.ErrorCode, e.ReasonPhrase);
	}
	return rv;
}

bool AzureDfsStorageFileSystem::LoadRemoteFileInfo(AzureFileHandle &handle) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();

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
		auto res_create = afh.FileClient()->Create();
		set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
	};
	auto truncate_file = create_file;

	if (WantsExclusiveCreate(afh.flags)) {
		// As O_CREAT | O_EXCL: one conditional create, so of two concurrent creators only one gets a handle
		Azure::Storage::Files::DataLake::CreateFileOptions create_opts;
		create_opts.AccessConditions.IfNoneMatch = Azure::ETag::Any();
		const auto token = NewExclusiveCreateToken();
		create_opts.Metadata[EXCLUSIVE_CREATE_TOKEN_KEY] = token;
		try {
			auto res_create = afh.FileClient()->Create(create_opts);
			set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
			return true;
		} catch (const Azure::Storage::StorageException &e) {
			if (!IsAlreadyExists(e)) {
				throw;
			}
		}
		// DuckDB's HTTP layer retries a create whose answer was lost (a dropped connection, a 5xx). If the lost attempt
		// went through, the retry sees "already exists"; the path then carries our token, and the file is ours.
		auto res_props = afh.FileClient()->GetProperties();
		if (HasExclusiveCreateToken(res_props.Value.Metadata, token)) {
			set_props(false, res_props.Value.FileSize, ToTimestamp(res_props.Value.LastModified),
			          res_props.Value.ETag.ToString());
			return true;
		}
		if (afh.flags.ReturnNullIfExists()) {
			return false;
		}
		// errno=EEXIST, as LocalFileSystem reports it, so callers can tell "exists" without matching the text
		throw IOException({{"errno", std::to_string(EEXIST)}},
		                  "AzureDfsStorageFileSystem will not open file: '%s', ExclusiveCreate specified while file "
		                  "already exists.",
		                  afh.path);
	}

	try {
		auto res_props = afh.FileClient()->GetProperties();
		if (afh.flags.OpenForWriting() && afh.flags.OverwriteExistingFile()) {
			truncate_file();
			return true;
		}
		// NOTE: honor convention for S3/Azure "foo/" empty file -> "foo" dir marker
		auto is_dir = StringUtil::EndsWith(afh.GetPath(), "/") || res_props.Value.IsDirectory;
		set_props(is_dir, res_props.Value.FileSize, ToTimestamp(res_props.Value.LastModified),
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

void AzureDfsStorageFileSystem::ReadRange(AzureFileHandle &handle, idx_t file_offset,
                                          std::span<const FileReadTarget> targets,
                                          optional_ptr<FileReadProgress> progress) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	FileReadTargetWriter sink(targets, progress);
	const auto buffer_out_len = sink.Capacity();
	if (buffer_out_len == 0) {
		return;
	}

	try {
		Azure::Core::Http::HttpRange range;
		range.Offset = (int64_t)file_offset;
		range.Length = (int64_t)buffer_out_len;
		Azure::Storage::Files::DataLake::DownloadFileOptions options;
		options.Range = range;
		afh.Send([&](const Azure::Storage::Files::DataLake::DataLakeFileClient &client) {
			client.Download(options, Azure::Core::Context().WithValue(AzureReadTargetsKey(), &sink));
		});
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem Read to '%s' failed with %s Reason Phrase: "
		                  "%s",
		                  afh.path, e.ErrorCode, e.ReasonPhrase);
	} catch (const Azure::Core::RequestFailedException &e) {
		throw IOException("AzureDfsStorageFileSystem Read to '%s' failed: %s", afh.path, e.what());
	}
	if (sink.Written() < buffer_out_len) {
		throw IOException("AzureDfsStorageFileSystem Read to '%s' returned %llu of %llu requested "
		                  "bytes",
		                  afh.path, (uint64_t)sink.Written(), (uint64_t)buffer_out_len);
	}
}

shared_ptr<AzureContextState> AzureDfsStorageFileSystem::CreateStorageContext(Context &context, const string &path,
                                                                              const AzureParsedUrl &parsed_url) {
	auto azure_options = ParseAzureOptions(context);

	return make_shared_ptr<AzureDfsContextState>(ConnectToDfsStorageAccount(context, path, parsed_url), azure_options);
}

int64_t AzureDfsStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	Write(handle, buffer, nr_bytes, afh.file_offset);
	return nr_bytes;
}

// Write pipeline: data accumulates in write_buffer; full blocks are Append'd to Azure (staged, not yet visible);
// on Sync/Close, staged blocks are committed via Flush.
void AzureDfsStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	D_ASSERT(nr_bytes >= 0);
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	D_ASSERT(afh.file_offset + nr_bytes >= afh.file_offset); // no overflow

	if (!(afh.flags.OpenForWriting() || afh.flags.OpenForAppending())) {
		throw InternalException("Write called on file opened in read mode");
	}
	if (afh.aborted) {
		throw IOException("Cannot write to '%s': its write was aborted", afh.path);
	}

	if (location != afh.file_offset || location != afh.length) {
		throw InternalException("Write supported only sequentially or at location=0");
	}

	const idx_t block_sz = afh.options.write_block_size;
	auto *src = static_cast<const uint8_t *>(buffer);
	idx_t remaining = static_cast<idx_t>(nr_bytes);

	while (remaining > 0) {
		if (!afh.write_buffer) {
			afh.write_buffer = duckdb::unique_ptr<data_t[]>(new data_t[block_sz]);
		}
		idx_t space = block_sz - afh.write_buffer_offset;
		idx_t to_copy = MinValue<idx_t>(space, remaining);
		memcpy(afh.write_buffer.get() + afh.write_buffer_offset, src, to_copy);
		afh.write_buffer_offset += to_copy;
		src += to_copy;
		remaining -= to_copy;

		if (afh.write_buffer_offset == block_sz) {
			afh.StageWriteBuffer();
			if (afh.options.write_staged_blocks_per_commit > 0 &&
			    afh.staged_block_count >= afh.options.write_staged_blocks_per_commit) {
				afh.Sync();
			}
		}
	}

	afh.file_offset += nr_bytes;
	afh.length += nr_bytes;
	DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, nr_bytes, afh.file_offset - nr_bytes);
}

void AzureDfsStorageFileSystem::FileSync(FileHandle &handle) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	afh.Sync();
}

} // namespace duckdb
