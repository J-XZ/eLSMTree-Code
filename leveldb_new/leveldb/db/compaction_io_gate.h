#ifndef STORAGE_LEVELDB_DB_COMPACTION_IO_GATE_H_
#define STORAGE_LEVELDB_DB_COMPACTION_IO_GATE_H_

#include "db/version_set.h"
#include "leveldb/status.h"
#include "table/two_level_iterator.h"

#include <functional>
#include <string>
#include <vector>

namespace leveldb {

class Env;
class Iterator;

using OpenCompactionOutputFn = std::function<Status(CompactionState*)>;
using FinishCompactionOutputFn =
    std::function<Status(CompactionState*, Iterator*)>;

Status FinishCompactionOutputFileOnEnv(CompactionState* compact,
                                       Iterator* input, Env* env,
                                       const std::string& dbname);

void AbandonOpenCompactionOutput(CompactionState* compact, Env* env = nullptr);
Status CloseAndRemoveUnpublishedBlob(Env* env, WritableFile* file);

void ReclaimCompactionOutputFiles(
    Env* env, const std::string& dbname,
    const std::vector<CompactionState::Output>& outputs, int storage_slot = -1);

void ReclaimCompactionDataBlocks(
    Env* env, std::vector<spdk_env::BlockReturnExtent>* extents,
    int storage_slot = -1);

Status WriteCompactionOutputTables(
    CompactionState* compact,
    const std::vector<DataBlockMeta*>& data_blocks_new,
    uint64_t max_output_file_size, uint64_t block_size,
    const OpenCompactionOutputFn& open_output,
    const FinishCompactionOutputFn& finish_output);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_COMPACTION_IO_GATE_H_
