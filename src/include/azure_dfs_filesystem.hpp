#pragma once

#include "azure_filesystem.hpp"
#include "duckdb/common/file_lookup_info.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>
#include <azure/storage/files/datalake/datalake_service_client.hpp>
#include <string>
#include <vector>

namespace duckdb {

class AzureDfsContextState : public AzureContextState {
public:
	AzureDfsContextState(Azure::Storage::Files::DataLake::DataLakeServiceClient client, const AzureOptions &options);
	Azure::Storage::Files::DataLake::DataLakeFileSystemClient
	GetDfsFileSystemClient(const std::string &file_system_name) const;

private:
	Azure::Storage::Files::DataLake::DataLakeServiceClient service_client;
};

class AzureDfsStorageFileSystem;

class AzureDfsStorageFileHandle : public AzureFileHandle {
public:
	AzureDfsStorageFileHandle(AzureDfsStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags,
	                          const AzureOptions &options, Azure::Storage::Files::DataLake::DataLakeFileClient client,
	                          DatabaseInstance &db);
	~AzureDfsStorageFileHandle() override = default;

	void StageWriteBuffer();
	void Sync(bool close = false);
	void Close() override;
	void Abort() override;
	shared_ptr<const Azure::Storage::Files::DataLake::DataLakeFileClient> FileClient() {
		return file_client.Get();
	}
	//! Sends [request] through the file's client, and after a 403 through one of the secret as it is now
	template <class REQUEST>
	auto Send(REQUEST &&request) {
		return file_client.Send(request, [this] { return CurrentFileClient(); });
	}

public:
	duckdb::unique_ptr<data_t[]> write_buffer;
	idx_t write_buffer_offset = 0;
	// Bytes sent to Append (staged on server, committed or not): always <= file_offset,
	// with file_offset - staged_offset == write_buffer_offset.
	idx_t staged_offset = 0;
	uint32_t staged_block_count = 0;
	uint32_t committed_block_count = 0;

private:
	Azure::Storage::Files::DataLake::DataLakeFileClient CurrentFileClient();

	DatabaseInstance &db;
	AzureHandleClient<Azure::Storage::Files::DataLake::DataLakeFileClient> file_client;
};

class AzureDfsStorageFileSystem : public AzureStorageFileSystem {
public:
	vector<OpenFileInfo> Glob(Context &context, const string &path) override;
	bool ListFilesExtended(Context &context, const string &path_in,
	                       const std::function<void(OpenFileInfo &info)> &callback,
	                       const ListFilesOptions &listing) override;
	bool SupportsListFilesExtended() const override {
		return true;
	}

	bool CanHandleFile(const string &fpath) override;
	void CreateDirectory(Context &context, const string &directory) override;
	bool CreateDirectoryExtended(Context &context, const string &directory,
	                             const CreateDirectoryOptions &options) override;
	FileExistence TryDirectoryExists(Context &context, const string &filename, optional_ptr<ErrorData> error) override;
	FileExistence TryFileExists(Context &context, const string &filename, optional_ptr<ErrorData> error) override;
	string GetName() const override {
		return "AzureDfsStorageFileSystem";
	}

	// From AzureFilesystem
	bool LoadRemoteFileInfo(AzureFileHandle &handle) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void FileSync(FileHandle &handle) override;

	void RemoveFile(Context &context, const string &filename) override;
	virtual bool TryRemoveFile(Context &context, const string &filename) override;
	void RemoveDirectory(Context &context, const string &directory) override;
	//! A client for the file at [path], made from the secret as it is now
	Azure::Storage::Files::DataLake::DataLakeFileClient ConnectFile(DatabaseInstance &db, const string &path);

public:
	static const string SCHEME;
	static const string PATH_PREFIX;
	static const string UNSECURE_SCHEME;
	static const string UNSECURE_PATH_PREFIX;

protected:
	// From AzureFilesystem
	const string &GetContextPrefix() const override {
		return PATH_PREFIX;
	}
	shared_ptr<AzureContextState> CreateStorageContext(Context &context, const string &path,
	                                                   const AzureParsedUrl &parsed_url) override;
	unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags, Context &context) override;
	// As CreateHandle, with the secret looked up for secret_path instead of info.path
	unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags, Context &context,
	                                         const string &secret_path);

	void ReadRange(AzureFileHandle &handle, idx_t file_offset, std::span<const FileReadTarget> targets,
	               optional_ptr<FileReadProgress> progress) override;
};

} // namespace duckdb
