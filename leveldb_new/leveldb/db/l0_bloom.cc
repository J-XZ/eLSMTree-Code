#include "db/l0_bloom.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <utility>

#include "db/tombstone_gc.h"
#include "xzxz.pb.h"

namespace leveldb {

namespace {

bool BloomSizeFits(unsigned int entries, double fpr) {
  if (entries < 1000 || !(fpr > 0.0 && fpr < 1.0)) return false;
  const double bits_per_entry = -std::log(fpr) / 0.480453013918201;
  const long double bits = static_cast<long double>(entries) * bits_per_entry;
  return bits >= 1 && bits <= kMaxSingleL0BloomBytes * 8 &&
         std::ceil(0.693147180559945 * bits_per_entry) <=
             std::numeric_limits<decltype(bloom::hashes)>::max();
}

}  // namespace

L0BloomBitmap::~L0BloomBitmap() {
  if (filter_.ready != 0) bloom_free(&filter_);
}

std::shared_ptr<const L0BloomBitmap> L0BloomBitmap::FromRawBloom(bloom* raw) {
  if (raw == nullptr || raw->ready == 0 || raw->bf == nullptr) return nullptr;
  std::shared_ptr<L0BloomBitmap> out(new L0BloomBitmap);
  out->filter_ = *raw;
  *raw = {};
  return out;
}

std::shared_ptr<const L0BloomBitmap> L0BloomBitmap::BuildFromKeys(
    const std::vector<std::string>& user_keys, double fpr) {
  if (user_keys.size() > std::numeric_limits<unsigned int>::max())
    return nullptr;
  const auto entries =
      std::max(1000u, static_cast<unsigned int>(user_keys.size()));
  if (!BloomSizeFits(entries, fpr)) return nullptr;
  std::shared_ptr<L0BloomBitmap> out(new L0BloomBitmap);
  if (bloom_init2(&out->filter_, entries, fpr) != 0) return nullptr;
  for (const auto& key : user_keys) {
    if (key.size() > std::numeric_limits<int>::max()) return nullptr;
    bloom_add(&out->filter_, key.data(), static_cast<int>(key.size()));
  }
  return out;
}

bool L0BloomBitmap::MayContain(const Slice& user_key) const {
  if (user_key.size() > std::numeric_limits<int>::max()) {
    return true;
  }
  return bloom_check(&filter_, user_key.data(),
                     static_cast<int>(user_key.size())) != 0;
}

size_t L0BloomBitmap::WireBytesUpperBound() const { return filter_.bytes + 48; }

bool L0BloomBitmap::ToPb(L0BloomBitmapPb* pb, size_t* budget_remaining) const {
  if (filter_.bytes == 0 || filter_.bytes > kMaxSingleL0BloomBytes) {
    return false;
  }
  const size_t charge = WireBytesUpperBound();
  if (budget_remaining && charge > *budget_remaining) return false;

  pb->set_entries(filter_.entries);
  pb->set_error(filter_.error);
  pb->set_bits(filter_.bits);
  pb->set_hashes(filter_.hashes);
  pb->set_bitmap(filter_.bf, filter_.bytes);
  if (budget_remaining) *budget_remaining -= charge;
  return true;
}

std::shared_ptr<const L0BloomBitmap> L0BloomBitmap::FromPb(
    const L0BloomBitmapPb& pb) {
  if (pb.bitmap().empty() || pb.bitmap().size() > kMaxSingleL0BloomBytes ||
      !BloomSizeFits(pb.entries(), pb.error())) {
    return nullptr;
  }
  std::shared_ptr<L0BloomBitmap> out(new L0BloomBitmap);
  if (bloom_init2(&out->filter_, pb.entries(), pb.error()) != 0 ||
      out->filter_.bits != pb.bits() ||
      out->filter_.bytes != pb.bitmap().size() ||
      out->filter_.hashes != pb.hashes()) {
    return nullptr;
  }
  std::memcpy(out->filter_.bf, pb.bitmap().data(), out->filter_.bytes);
  return out;
}

std::shared_ptr<const L0BloomHolder> L0BloomHolder::FromBitmap(
    std::shared_ptr<const L0BloomBitmap> bitmap) {
  if (!bitmap) return nullptr;
  std::shared_ptr<L0BloomHolder> out(new L0BloomHolder);
  out->whole_bitmap_ = std::move(bitmap);
  return out;
}

std::shared_ptr<const L0BloomHolder> L0BloomHolder::FromRawBloom(bloom* raw) {
  return FromBitmap(L0BloomBitmap::FromRawBloom(raw));
}

std::shared_ptr<const L0BloomHolder> L0BloomHolder::FromKeys(
    const std::vector<std::string>& user_keys, double fpr) {
  return FromBitmap(L0BloomBitmap::BuildFromKeys(user_keys, fpr));
}

std::shared_ptr<const L0BloomHolder> L0BloomHolder::FromSpans(
    std::vector<L0BloomSpan> spans, const Comparator* user_cmp) {
  if (std::any_of(spans.begin(), spans.end(), [user_cmp](const auto& span) {
        return user_cmp->Compare(span.min_user_key, span.max_user_key) > 0;
      })) {
    return nullptr;
  }
  std::stable_sort(
      spans.begin(), spans.end(), [user_cmp](const auto& a, const auto& b) {
        return user_cmp->Compare(a.min_user_key, b.min_user_key) < 0;
      });
  size_t count = 0;
  for (auto& span : spans) {
    if (count != 0) {
      auto& previous = spans[count - 1];
      if (previous.bitmap == span.bitmap &&
          (span.bitmap ||
           previous.source_file_number == span.source_file_number) &&
          user_cmp->Compare(previous.max_user_key, span.min_user_key) >= 0) {
        if (user_cmp->Compare(previous.max_user_key, span.max_user_key) < 0) {
          previous.max_user_key = std::move(span.max_user_key);
        }
        if (previous.source_file_number != span.source_file_number) {
          previous.source_file_number = 0;
        }
        continue;
      }
    }
    if (&spans[count] != &span) spans[count] = std::move(span);
    ++count;
  }
  spans.resize(count);
  if (count > kMaxL0BloomSpans) {
    auto& tail = spans[kMaxL0BloomSpans - 1];
    for (size_t i = kMaxL0BloomSpans; i < count; ++i) {
      if (user_cmp->Compare(tail.max_user_key, spans[i].max_user_key) < 0) {
        tail.max_user_key = std::move(spans[i].max_user_key);
      }
    }
    tail.bitmap.reset();
    tail.source_file_number = 0;
    spans.resize(kMaxL0BloomSpans);
  }
  if (std::none_of(spans.begin(), spans.end(),
                   [](const auto& span) { return span.bitmap != nullptr; })) {
    return nullptr;
  }

  std::shared_ptr<L0BloomHolder> out(new L0BloomHolder);
  out->spans_ = std::move(spans);
  out->prefix_max_span_.reserve(out->spans_.size());
  size_t greatest = 0;
  for (size_t i = 0; i < out->spans_.size(); ++i) {
    if (user_cmp->Compare(out->spans_[greatest].max_user_key,
                          out->spans_[i].max_user_key) < 0) {
      greatest = i;
    }
    out->prefix_max_span_.push_back(greatest);
  }
  return out;
}

void L0BloomHolder::AppendLeafSpansForRange(
    const Slice& min_uk, const Slice& max_uk,
    uint64_t fallback_source_file_number, const Comparator* user_cmp,
    std::vector<L0BloomSpan>* out) const {
  if (user_cmp->Compare(min_uk, max_uk) > 0) return;
  if (!UserComparatorIsBytewise(user_cmp)) {
    out->push_back({min_uk.ToString(), max_uk.ToString(), nullptr, 0});
    return;
  }
  if (whole_bitmap_) {
    out->push_back({min_uk.ToString(), max_uk.ToString(), whole_bitmap_,
                    fallback_source_file_number});
    return;
  }
  std::string next_uncovered = min_uk.ToString();
  for (const auto& span : spans_) {
    if (user_cmp->Compare(span.max_user_key, min_uk) < 0) continue;
    if (user_cmp->Compare(span.min_user_key, max_uk) > 0) break;
    const Slice first = user_cmp->Compare(span.min_user_key, min_uk) < 0
                            ? min_uk
                            : Slice(span.min_user_key);
    const Slice last = user_cmp->Compare(span.max_user_key, max_uk) > 0
                           ? max_uk
                           : Slice(span.max_user_key);
    if (user_cmp->Compare(next_uncovered, first) < 0) {
      std::string gap_end = first.ToString();
      if (gap_end.back() == '\0') gap_end.pop_back();
      out->push_back({next_uncovered, std::move(gap_end), nullptr, 0});
    }
    out->push_back({first.ToString(), last.ToString(), span.bitmap,
                    span.source_file_number != 0
                        ? span.source_file_number
                        : fallback_source_file_number});
    if (user_cmp->Compare(next_uncovered, last) <= 0) {
      next_uncovered = last.ToString();
      next_uncovered.push_back('\0');
    }
  }
  if (user_cmp->Compare(next_uncovered, max_uk) <= 0) {
    out->push_back({std::move(next_uncovered), max_uk.ToString(), nullptr, 0});
  }
}

bool L0BloomHolder::MayContain(const Slice& user_key,
                               const Comparator* user_cmp) const {
  if (!UserComparatorIsBytewise(user_cmp)) return true;
  if (whole_bitmap_) return whole_bitmap_->MayContain(user_key);

  const auto first = std::lower_bound(
      prefix_max_span_.begin(), prefix_max_span_.end(), user_key,
      [&](size_t index, const Slice& key) {
        return user_cmp->Compare(spans_[index].max_user_key, key) < 0;
      });
  for (size_t i = first - prefix_max_span_.begin(); i < spans_.size(); ++i) {
    const auto& span = spans_[i];
    if (user_cmp->Compare(span.min_user_key, user_key) > 0) break;
    if (user_cmp->Compare(span.max_user_key, user_key) >= 0 &&
        (!span.bitmap || span.bitmap->MayContain(user_key))) {
      return true;
    }
  }
  return false;
}

bool L0BloomHolder::ToPb(L0BloomPb* pb, size_t* budget_remaining) const {
  pb->Clear();
  size_t available =
      budget_remaining ? *budget_remaining : std::numeric_limits<size_t>::max();
  size_t remaining = available;
  if (whole_bitmap_) {
    if (!whole_bitmap_->ToPb(pb->add_bitmaps(), &remaining)) {
      pb->Clear();
      return false;
    }
  } else {
    std::unordered_map<const L0BloomBitmap*, int> indices;
    for (const auto& span : spans_) {
      auto* out = pb->add_spans();
      out->set_min_user_key(span.min_user_key);
      out->set_max_user_key(span.max_user_key);
      if (!span.bitmap) {
        out->set_bitmap_index(-2);
      } else if (span.source_file_number != 0) {
        out->set_bitmap_index(-1);
        out->set_source_file_number(span.source_file_number);
      } else {
        const auto [it, inserted] =
            indices.try_emplace(span.bitmap.get(), pb->bitmaps_size());
        if (inserted && !span.bitmap->ToPb(pb->add_bitmaps(), &remaining)) {
          pb->Clear();
          return false;
        }
        out->set_bitmap_index(it->second);
      }
    }
  }
  const size_t serialized_bytes = pb->ByteSizeLong();
  if (serialized_bytes > available) {
    pb->Clear();
    return false;
  }
  if (budget_remaining) {
    *budget_remaining = std::min(remaining, available - serialized_bytes);
  }
  return true;
}

std::shared_ptr<const L0BloomHolder> L0BloomHolder::FromPb(
    const L0BloomPb& pb, const Comparator* user_cmp,
    const SourceBloomResolver& resolver) {
  if (pb.bitmaps_size() > static_cast<int>(kMaxL0BloomSpans) ||
      pb.spans_size() > static_cast<int>(kMaxL0BloomSpans) ||
      pb.ByteSizeLong() > kMaxWireL0BloomBytesPerEdit) {
    return nullptr;
  }
  if (pb.spans().empty()) {
    return pb.bitmaps_size() == 1
               ? FromBitmap(L0BloomBitmap::FromPb(pb.bitmaps(0)))
               : nullptr;
  }

  std::vector<std::shared_ptr<const L0BloomBitmap>> bitmaps;
  bitmaps.reserve(pb.bitmaps_size());
  for (const auto& bitmap : pb.bitmaps()) {
    bitmaps.push_back(L0BloomBitmap::FromPb(bitmap));
  }

  std::vector<L0BloomSpan> spans;
  spans.reserve(pb.spans_size());
  for (const auto& span : pb.spans()) {
    if (user_cmp->Compare(span.min_user_key(), span.max_user_key()) > 0)
      return nullptr;
    const int index = span.bitmap_index();
    if (index >= 0 && index < pb.bitmaps_size()) {
      spans.push_back(
          {span.min_user_key(), span.max_user_key(), bitmaps[index], 0});
      continue;
    }
    if (index == -1 && span.source_file_number() != 0 && resolver) {
      if (auto source = resolver(span.source_file_number())) {
        source->AppendLeafSpansForRange(
            span.min_user_key(), span.max_user_key(), span.source_file_number(),
            user_cmp, &spans);
        continue;
      }
    }
    spans.push_back({span.min_user_key(), span.max_user_key(), nullptr, 0});
  }
  return FromSpans(std::move(spans), user_cmp);
}

std::shared_ptr<const L0BloomHolder> BuildL0OutputBloom(
    const std::vector<L0OutputBlockBloomInput>& blocks,
    const Comparator* user_cmp) {
  if (blocks.empty() || !UserComparatorIsBytewise(user_cmp)) return nullptr;

  const auto& first_bitmap = blocks.front().rewritten_bloom;
  if (first_bitmap &&
      std::all_of(blocks.begin(), blocks.end(), [&](const auto& block) {
        return block.rewritten_bloom == first_bitmap;
      })) {
    return L0BloomHolder::FromBitmap(first_bitmap);
  }

  std::vector<L0BloomSpan> spans;
  spans.reserve(blocks.size());
  for (const auto& block : blocks) {
    if (block.rewritten_bloom || !block.source_bloom) {
      spans.push_back({block.min_user_key.ToString(),
                       block.max_user_key.ToString(), block.rewritten_bloom,
                       0});
    } else {
      const size_t first = spans.size();
      block.source_bloom->AppendLeafSpansForRange(
          block.min_user_key, block.max_user_key, block.source_file_number,
          user_cmp, &spans);
      for (size_t i = first; i < spans.size(); ++i) {
        if (spans[i].bitmap)
          spans[i].source_file_number = block.source_file_number;
      }
    }
  }

  size_t count = 0;
  for (auto& span : spans) {
    if (count != 0) {
      auto& previous = spans[count - 1];
      if (previous.bitmap == span.bitmap &&
          user_cmp->Compare(previous.min_user_key, span.min_user_key) <= 0) {
        if (user_cmp->Compare(previous.max_user_key, span.max_user_key) < 0) {
          previous.max_user_key = std::move(span.max_user_key);
        }
        if (previous.source_file_number != span.source_file_number) {
          previous.source_file_number = 0;
        }
        continue;
      }
    }
    if (&spans[count] != &span) spans[count] = std::move(span);
    ++count;
  }
  spans.resize(count);
  return L0BloomHolder::FromSpans(std::move(spans), user_cmp);
}

void L0BloomRegistry::Put(uint64_t file_number,
                          std::shared_ptr<const L0BloomHolder> holder) {
  if (!holder) return;
  auto& shard = shards_[file_number % shards_.size()];
  std::lock_guard lock(shard.mu);
  shard.map.insert_or_assign(file_number, std::move(holder));
}

std::shared_ptr<const L0BloomHolder> L0BloomRegistry::Get(
    uint64_t file_number) const {
  const auto& shard = shards_[file_number % shards_.size()];
  std::lock_guard lock(shard.mu);
  const auto found = shard.map.find(file_number);
  return found == shard.map.end() ? nullptr : found->second;
}

void L0BloomRegistry::EraseBatch(const std::set<uint64_t>& file_numbers) {
  for (uint64_t file_number : file_numbers) {
    auto& shard = shards_[file_number % shards_.size()];
    std::lock_guard lock(shard.mu);
    shard.map.erase(file_number);
  }
}

void L0BloomRegistry::PruneToLive(
    const std::unordered_set<uint64_t>& live_l0_files) {
  for (auto& shard : shards_) {
    std::lock_guard lock(shard.mu);
    std::erase_if(shard.map, [&](const auto& entry) {
      return !live_l0_files.contains(entry.first);
    });
  }
}

}  // namespace leveldb
