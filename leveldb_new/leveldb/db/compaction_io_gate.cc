#include "db/compaction_io_gate.h"

#include "db/filename.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/table_builder.h"

#include <utility>

namespace leveldb {

Status CloseAndRemoveUnpublishedBlob(Env* env, WritableFile* file) {
  const auto* meta = file->GetBlobMeta();
  if (meta == nullptr || meta->GetZkVersion() >= 0) {
    return Status::NotSupported("file is not a deferred BlobFS object");
  }
  file->Close();
  return env->RemoveDeferredBlob(*meta);
}

Status FinishCompactionOutputFileOnEnv(CompactionState* compact,
                                       Iterator* input, Env* env,
                                       const std::string& dbname) {
  assert(compact != nullptr);
  assert(compact->outfile != nullptr);
  assert(compact->builder != nullptr);

  const uint64_t output_number = compact->current_output()->number;
  assert(output_number != 0);
  const std::string fname = TableFileName(dbname, output_number);

  Status s = input != nullptr ? input->status() : Status::OK();
  const uint64_t current_entries = compact->builder->NumEntries();
  const uint64_t current_block_cnt = compact->builder->DataBlockCnt();
  if (s.ok()) {
    s = compact->builder->Finish(true);
  } else {
    compact->builder->Abandon();
  }
  const uint64_t current_bytes = compact->builder->FileSize();
  compact->current_output()->file_size = current_bytes;
  compact->total_bytes += current_bytes;
  delete compact->builder;
  compact->builder = nullptr;

  if (s.ok()) {
    s = compact->outfile->Sync();
  }
  if (s.ok()) {
    s = compact->outfile->Close();
  }
  if (!s.ok() && env->SupportsDeferredBlobPublish()) {
    const auto* blob = compact->outfile->GetBlobMeta();
    if (blob != nullptr && blob->GetZkVersion() < 0 &&
        blob->HasCompleteBlobfsMeta()) {
      compact->current_output()->cleanup_uncertain =
          !CloseAndRemoveUnpublishedBlob(env, compact->outfile).ok();
      compact->current_output()->deferred_reclaimed = true;
    }
  }
  delete compact->outfile;
  compact->outfile = nullptr;

  if (!s.ok() && !compact->current_output()->deferred_reclaimed) {
    if (compact->storage_slot < 0) {
      env->RemoveFile(fname);
    } else {
      env->RemoveFile(fname, compact->storage_slot);
    }
    return s;
  }
  if (current_entries == 0 && current_block_cnt == 0) {
    return s;
  }
  return s;
}

void AbandonOpenCompactionOutput(CompactionState* compact, Env* env) {
  if (compact->builder != nullptr) {
    compact->builder->Abandon();
    delete compact->builder;
    compact->builder = nullptr;
  }
  if (compact->outfile != nullptr) {
    const auto* blob = compact->outfile->GetBlobMeta();
    if (env != nullptr && env->SupportsDeferredBlobPublish() &&
        blob != nullptr && blob->GetZkVersion() < 0) {
      compact->current_output()->cleanup_uncertain =
          !CloseAndRemoveUnpublishedBlob(env, compact->outfile).ok();
      compact->current_output()->deferred_reclaimed = true;
    } else {
      compact->outfile->Close();
    }
    delete compact->outfile;
    compact->outfile = nullptr;
  }
}

void ReclaimCompactionOutputFiles(
    Env* env, const std::string& dbname,
    const std::vector<CompactionState::Output>& outputs, int storage_slot) {
  for (const auto& out : outputs) {
    if (out.number == 0 || out.deferred_reclaimed) {
      continue;
    }
    const auto name = TableFileName(dbname, out.number);
    if (storage_slot < 0) {
      env->RemoveFile(name);
    } else {
      env->RemoveFile(name, storage_slot);
    }
  }
}

void ReclaimCompactionDataBlocks(
    Env* env, std::vector<spdk_env::BlockReturnExtent>* extents,
    int storage_slot) {
  if (env == nullptr || extents == nullptr || extents->empty()) return;
  env->ReturnDataBlockExtents(std::exchange(*extents, {}), storage_slot);
}

Status WriteCompactionOutputTables(
    CompactionState* compact,
    const std::vector<DataBlockMeta*>& data_blocks_new,
    uint64_t max_output_file_size, uint64_t block_size,
    const OpenCompactionOutputFn& open_output,
    const FinishCompactionOutputFn& finish_output) {
  const bool is_l0_intra =
      compact->compaction != nullptr && compact->compaction->is_l0_intra();
  std::vector<L0OutputBlockBloomInput> sst_bloom_inputs;
  Status s;
  for (size_t i = 0; i < data_blocks_new.size(); ++i) {
    if (compact->builder == nullptr) {
      s = open_output(compact);
      if (!s.ok()) {
        return s;
      }
      compact->current_output()->smallest.DecodeFrom(
          Slice{data_blocks_new[i]->min_internal_key.data(),
                data_blocks_new[i]->min_internal_key.size()});
    }

    compact->builder->AddDataBlock(data_blocks_new[i]->offset,
                                   data_blocks_new[i]->size,
                                   data_blocks_new[i]->min_internal_key,
                                   data_blocks_new[i]->max_internal_key);
    s = compact->builder->status();
    if (!s.ok()) {
      return s;
    }
    if (is_l0_intra) {
      const auto& block = *data_blocks_new[i];
      sst_bloom_inputs.push_back({ExtractUserKey(block.min_internal_key),
                                  ExtractUserKey(block.max_internal_key),
                                  block.source_file_number, block.source_bloom,
                                  block.rewritten_bloom});
    }

    const bool last = (i + 1 == data_blocks_new.size());
    const uint64_t block_limit =
        block_size == 0 ? 0 : max_output_file_size / block_size;
    if ((block_limit > 0 && compact->builder->DataBlockCnt() >
                                static_cast<int>(block_limit) - 1) ||
        last) {
      compact->current_output()->largest.DecodeFrom(
          Slice{data_blocks_new[i]->max_internal_key.data(),
                data_blocks_new[i]->max_internal_key.size()});
      s = finish_output(compact, nullptr);
      if (!s.ok()) {
        return s;
      }
      if (is_l0_intra) {
        compact->current_output()->bloom_for_L0 = BuildL0OutputBloom(
            sst_bloom_inputs, compact->compaction->user_comparator());
        sst_bloom_inputs.clear();
      }
    }
  }
  return s;
}

}  // namespace leveldb
