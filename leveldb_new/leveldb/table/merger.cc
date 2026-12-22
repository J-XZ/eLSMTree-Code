// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "table/merger.h"

#include <utility>
#include <vector>

#include "distributed_env_util/const_value.h"
#include "leveldb/comparator.h"
#include "leveldb/iterator.h"
#include "table/iterator_wrapper.h"

namespace leveldb {

namespace {
class MergingIterator : public Iterator {
 public:
  MergingIterator(const Comparator* comparator, Iterator** children, int n)
      : comparator_(comparator),
        children_(new IteratorWrapper[n]),
        n_(n),
        use_heap_(config::MergingHeapEnabled() &&
                  n_ > config::kMergingHeapThreshold),
        current_(nullptr),
        direction_(kForward) {
    if (use_heap_) {
      heap_.reserve(n_);
    }
    for (int i = 0; i < n; i++) {
      children_[i].Set(children[i]);
    }
  }

  ~MergingIterator() override { delete[] children_; }

  bool Valid() const override { return (current_ != nullptr); }

  void SeekToFirst() override {
    for (int i = 0; i < n_; i++) {
      children_[i].SeekToFirst();
    }
    PositionCurrent(true);
    direction_ = kForward;
  }

  void SeekToLast() override {
    for (int i = 0; i < n_; i++) {
      children_[i].SeekToLast();
    }
    PositionCurrent(false);
    direction_ = kReverse;
  }

  void Seek(const Slice& target) override {
    for (int i = 0; i < n_; i++) {
      children_[i].Seek(target);
    }
    PositionCurrent(true);
    direction_ = kForward;
  }

  void Next() override {
    assert(Valid());

    // Ensure that all children are positioned after key().
    // If we are moving in the forward direction, it is already
    // true for all of the non-current_ children since current_ is
    // the smallest child and key() == current_->key().  Otherwise,
    // we explicitly position the non-current_ children.
    const bool changed_direction = direction_ != kForward;
    if (changed_direction) {
      for (int i = 0; i < n_; i++) {
        IteratorWrapper* child = &children_[i];
        if (child != current_) {
          child->Seek(key());
          if (child->Valid() &&
              comparator_->Compare(key(), child->key()) == 0) {
            child->Next();
          }
        }
      }
      direction_ = kForward;
    }

    current_->Next();
    if (use_heap_ && !changed_direction) {
      UpdateHeapRoot(true);
    } else {
      PositionCurrent(true);
    }
  }

  void Prev() override {
    assert(Valid());

    // Ensure that all children are positioned before key().
    // If we are moving in the reverse direction, it is already
    // true for all of the non-current_ children since current_ is
    // the largest child and key() == current_->key().  Otherwise,
    // we explicitly position the non-current_ children.
    const bool changed_direction = direction_ != kReverse;
    if (changed_direction) {
      for (int i = 0; i < n_; i++) {
        IteratorWrapper* child = &children_[i];
        if (child != current_) {
          child->Seek(key());
          if (child->Valid()) {
            // Child is at first entry >= key().  Step back one to be < key()
            child->Prev();
          } else {
            // Child has no entries >= key().  Position at last entry.
            child->SeekToLast();
          }
        }
      }
      direction_ = kReverse;
    }

    current_->Prev();
    if (use_heap_ && !changed_direction) {
      UpdateHeapRoot(false);
    } else {
      PositionCurrent(false);
    }
  }

  Slice key() const override {
    assert(Valid());
    return current_->key();
  }

  Slice value() override {
    assert(Valid());
    return current_->value();
  }

  Status status() const override {
    Status status;
    for (int i = 0; i < n_; i++) {
      status = children_[i].status();
      if (!status.ok()) {
        break;
      }
    }
    return status;
  }

 private:
  // Which direction is the iterator moving?
  enum Direction { kForward, kReverse };

  void FindSmallest();
  void FindLargest();

  void PositionCurrent(bool forward) {
    if (use_heap_) {
      RebuildHeap(forward);
    } else if (forward) {
      FindSmallest();
    } else {
      FindLargest();
    }
  }

  bool Precedes(int a, int b, bool forward) const {
    const int cmp =
        comparator_->Compare(children_[a].key(), children_[b].key());
    return forward ? cmp < 0 || (cmp == 0 && a < b)
                   : cmp > 0 || (cmp == 0 && a > b);
  }

  void SiftDown(size_t root, bool forward);
  void RebuildHeap(bool forward);
  void UpdateHeapRoot(bool forward);

  const Comparator* comparator_;
  IteratorWrapper* children_;
  int n_;
  const bool use_heap_;
  IteratorWrapper* current_;
  Direction direction_;
  std::vector<int> heap_;
};

void MergingIterator::SiftDown(size_t root, bool forward) {
  while (root < heap_.size() / 2) {
    size_t best = 2 * root + 1;
    const size_t right = best + 1;
    if (right < heap_.size() && Precedes(heap_[right], heap_[best], forward)) {
      best = right;
    }
    if (!Precedes(heap_[best], heap_[root], forward)) {
      break;
    }
    std::swap(heap_[root], heap_[best]);
    root = best;
  }
}

void MergingIterator::RebuildHeap(bool forward) {
  heap_.clear();
  for (int i = 0; i < n_; ++i) {
    if (children_[i].Valid()) {
      heap_.push_back(i);
    }
  }
  for (size_t i = heap_.size() / 2; i > 0; --i) {
    SiftDown(i - 1, forward);
  }
  current_ = heap_.empty() ? nullptr : &children_[heap_[0]];
}

void MergingIterator::UpdateHeapRoot(bool forward) {
  if (!current_->Valid()) {
    heap_[0] = heap_.back();
    heap_.pop_back();
  }
  if (!heap_.empty()) {
    SiftDown(0, forward);
  }
  current_ = heap_.empty() ? nullptr : &children_[heap_[0]];
}

void MergingIterator::FindSmallest() {
  IteratorWrapper* smallest = nullptr;
  for (int i = 0; i < n_; i++) {
    IteratorWrapper* child = &children_[i];
    if (child->Valid()) {
      if (smallest == nullptr) {
        smallest = child;
      } else if (comparator_->Compare(child->key(), smallest->key()) < 0) {
        smallest = child;
      }
    }
  }
  current_ = smallest;
}

void MergingIterator::FindLargest() {
  IteratorWrapper* largest = nullptr;
  for (int i = n_ - 1; i >= 0; i--) {
    IteratorWrapper* child = &children_[i];
    if (child->Valid()) {
      if (largest == nullptr) {
        largest = child;
      } else if (comparator_->Compare(child->key(), largest->key()) > 0) {
        largest = child;
      }
    }
  }
  current_ = largest;
}
}  // namespace

Iterator* NewMergingIterator(const Comparator* comparator, Iterator** children,
                             int n) {
  assert(n >= 0);
  if (n == 0) {
    return NewEmptyIterator();
  } else if (n == 1) {
    return children[0];
  } else {
    return new MergingIterator(comparator, children, n);
  }
}

}  // namespace leveldb
