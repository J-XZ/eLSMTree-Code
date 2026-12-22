//
//  ycsbc.cc
//  YCSB-cpp
//
//  Copyright (c) 2020 Youngjae Lee <ls4154.lee@gmail.com>.
//  Copyright (c) 2014 Jinglei Ren <jinglei@ren.systems>.
//

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <unistd.h>

#include <exception>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "client.h"
#include "client/compaction_idle.h"
#include "core_workload.h"
#include "db_factory.h"
#include "measurements.h"
#include "thread_safe_printx.h"
#include "utils/countdown_latch.h"
#include "utils/rate_limit.h"
#include "utils/utils.h"

#include <pthread.h>
#include <sched.h>
#include <sstream>

std::atomic<bool> first_op = true;
std::mutex start_time_m;
std::chrono::time_point<std::chrono::system_clock> start_time;

namespace ycsbc {
namespace {
std::vector<int> g_ycsb_cpu_cores;

std::vector<int> ParseCpuList(const std::string &s) {
  std::vector<int> out;
  std::stringstream ss(s);
  std::string tok;
  while (std::getline(ss, tok, ',')) {
    if (tok.empty()) {
      continue;
    }
    const auto dash = tok.find('-');
    if (dash == std::string::npos) {
      out.push_back(std::stoi(tok));
      continue;
    }
    const int first = std::stoi(tok.substr(0, dash));
    const int last  = std::stoi(tok.substr(dash + 1));
    if (first > last) {
      std::throw_with_nested(std::runtime_error("kYcsbCpuCores range is inverted"));
    }
    for (int cpu = first; cpu <= last; ++cpu) {
      out.push_back(cpu);
    }
  }
  return out;
}
}  // namespace

void BindClientThreadToYcsbCores(int thread_index) {
  if (g_ycsb_cpu_cores.empty()) {
    return;
  }
  const int core = g_ycsb_cpu_cores[static_cast<size_t>(thread_index) % g_ycsb_cpu_cores.size()];
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(core, &cpuset);
  const int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
  if (rc != 0) {
    throw std::runtime_error(
      std::string("ycsb client thread ") + std::to_string(thread_index) + " bind core " +
      std::to_string(core) + " failed: " + std::strerror(rc)
    );
  }
  thread_safe_print::ThreadSafePrintLine(
    "ycsb client thread ", thread_index, " bound to core ", core
  );
}

void LoadYcsbClientCpuCores(const std::string &raw) { g_ycsb_cpu_cores = ParseCpuList(raw); }
}  // namespace ycsbc

void UsageMessage(const char *command);
bool StrStartWith(const char *str, const char *pre);
void ParseCommandLine(int argc, const char *argv[], ycsbc::utils::Properties &props);

bool CompactionIdleSampleEnabled() {
  const char *e = std::getenv("ELSMTREE_COMPACTION_IDLE_SAMPLE");
  return e != nullptr && e[0] == '1' && e[1] == '\0';
}

std::chrono::system_clock::time_point PhaseStartTime() {
  std::lock_guard<std::mutex> lock(start_time_m);
  return start_time;
}

void BeginPhase() {
  std::lock_guard<std::mutex> lock(start_time_m);
  start_time = std::chrono::system_clock::now();
  first_op   = true;
}

void StatusThread(
  ycsbc::Measurements *measurements, ycsbc::utils::CountDownLatch *latch, int interval,
  ycsbc::DB *sample_db
) {
  pthread_setname_np(pthread_self(), "ycsb_status");
  using namespace std::chrono;
  const bool sample_idle = CompactionIdleSampleEnabled();
  bool done              = false;
  while (true) {
    const auto now = system_clock::now();
    if (measurements->have_record()) {
      const auto elapsed      = duration_cast<seconds>(now - PhaseStartTime());
      const std::time_t now_c = system_clock::to_time_t(now);
      std::tm local{};
      localtime_r(&now_c, &local);
      std::stringstream ss;
      ss << std::put_time(&local, "%F %T") << ' ' << elapsed.count()
         << " sec: " << measurements->GetStatusMsg();
      thread_safe_print::ThreadSafePrintLine(ss.str());
    }
    if (sample_idle && sample_db != nullptr) {
      leveldb::ElsMClient *raw = sample_db->GetElsMClient();
      if (raw != nullptr) {
        std::string snap;
        const bool ok = raw->GetDbProperty("leveldb.compaction-idle", &snap).ok();
        thread_safe_print::ThreadSafePrintLine(
          "compaction-idle sample: ", ok ? snap : "GET_PROPERTY_FAILED"
        );
      }
    }

    if (done) {
      break;
    }
    done = latch->AwaitFor(interval);
  };
}

void RateLimitThread(
  std::string rate_file, std::vector<ycsbc::utils::RateLimiter *> rate_limiters,
  ycsbc::utils::CountDownLatch *latch
) {
  std::ifstream ifs;
  ifs.open(rate_file);

  if (!ifs.is_open()) {
    ycsbc::utils::Exception("failed to open: " + rate_file);
  }

  int64_t num_threads = rate_limiters.size();

  int64_t last_time   = 0;
  while (!ifs.eof()) {
    int64_t next_time;
    int64_t next_rate;
    ifs >> next_time >> next_rate;

    if (next_time <= last_time) {
      ycsbc::utils::Exception("invalid rate file");
    }

    bool done = latch->AwaitFor(next_time - last_time);
    if (done) {
      break;
    }
    last_time = next_time;

    for (auto *x : rate_limiters) {
      x->SetRate(next_rate / num_threads);
    }
  }
}

bool CompactionTraceEnabled() {
  const char *e = std::getenv("ELSMTREE_COMPACTION_TRACE");
  return e != nullptr && e[0] == '1' && e[1] == '\0';
}

bool FlushActiveMemTablesAfterLoad(leveldb::ElsMClient &db) {
  const auto start             = std::chrono::steady_clock::now();
  const leveldb::Status status = db.FlushActiveMemTables();
  const auto ms =
    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start)
      .count();
  if (!status.ok()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
      "failed to flush active memtables after load: ", status.ToString()
    );
    return false;
  }
  thread_safe_print::ThreadSafePrintLine("flushed active memtables after load in ", ms, " ms");
  return true;
}

bool WaitUntilCompactionIdle(leveldb::ElsMClient &db) {
  constexpr int kNeedStable = 3;
  constexpr int kPeriodSec  = 2;
  constexpr int kTimeoutSec = 1800;
  int stable                = 0;
  int waited                = 0;
  const bool trace          = CompactionTraceEnabled();
  if (trace) {
    thread_safe_print::ThreadSafePrintLine(
      "wait_compaction_after_load: idle iff scheduled=running=imm=flushing=needs=bg_error=0 "
      "and score<1 for 3 consecutive 2s samples"
    );
  }
  while (waited < kTimeoutSec) {
    std::string snap;
    const bool ok = db.GetDbProperty("leveldb.compaction-idle", &snap).ok();
    if (trace) {
      thread_safe_print::ThreadSafePrintLine(
        "compaction-idle sample: ", ok ? snap : "GET_PROPERTY_FAILED"
      );
    }
    if (ok && leveldb::CompactionIdleSatisfied(snap)) {
      stable++;
      if (stable >= kNeedStable) {
        thread_safe_print::ThreadSafePrintLine("compaction idle stable after ", waited, "s");
        return true;
      }
    } else {
      stable = 0;
    }
    std::this_thread::sleep_for(std::chrono::seconds(kPeriodSec));
    waited += kPeriodSec;
  }
  thread_safe_print::ThreadSafePrintLineToAllert(
    "wait_compaction_after_load: timeout after ", kTimeoutSec, "s; failing run"
  );
  return false;
}

#ifdef YCSB_KV_LOG
class KvLogStopWatcher {
 public:
  explicit KvLogStopWatcher(const std::string &path) {
    if (path.empty()) {
      return;
    }
    if (access(path.c_str(), F_OK) == 0) {
      ycsbc::stop_requested.store(true, std::memory_order_relaxed);
      return;
    }
    worker_ = std::thread([path] {
      while (!ycsbc::stop_requested.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        if (access(path.c_str(), F_OK) == 0) {
          ycsbc::stop_requested.store(true, std::memory_order_relaxed);
        }
      }
    });
  }

  ~KvLogStopWatcher() {
    if (worker_.joinable()) {
      ycsbc::stop_requested.store(true, std::memory_order_relaxed);
      worker_.join();
    }
  }

 private:
  std::thread worker_;
};

int main(const int argc, const char *argv[]) try {
#else
int main(const int argc, const char *argv[]) {
#endif
#ifndef NDEBUG
  thread_safe_print::ThreadSafePrintLineToAllert("Debug mode is on.");
#else
  thread_safe_print::ThreadSafePrintLine("Debug mode is off.");
#endif

  thread_safe_print::ThreadSafePrintLine("pid: ", getpid());

  ycsbc::utils::Properties props;
  ParseCommandLine(argc, argv, props);
  ycsbc::LoadYcsbClientCpuCores(props.GetProperty("kYcsbCpuCores", ""));

  const bool do_load        = (props.GetProperty("doload", "false") == "true");
  const bool do_transaction = (props.GetProperty("dotransaction", "false") == "true");
  const bool wait_compaction_after_load =
    (props.GetProperty("wait_compaction_after_load", "false") == "true");
  if (!do_load && !do_transaction) {
    std::cerr << "No operation to do" << std::endl;
    std::throw_with_nested(std::runtime_error("No operation to do"));
  }

  const std::string threadcount = props.GetProperty("threadcount", "1");
  const int load_threads        = std::stoi(props.GetProperty("load_threadcount", threadcount));
  const int run_threads         = std::stoi(props.GetProperty("run_threadcount", threadcount));
  if (load_threads <= 0 || run_threads <= 0) {
    throw std::invalid_argument("load_threadcount and run_threadcount must be positive");
  }
  const int db_pool_size           = std::max(load_threads, run_threads);
  const bool skip_sleep_after_load = props.GetProperty("skip_sleep_after_load", "false") == "true";
  const auto run_stop_file         = props.GetProperty("run_stop_file", "");

  thread_safe_print::ThreadSafePrintLine("thread cnt:", db_pool_size);
  std::unique_ptr<ycsbc::Measurements> measurements(ycsbc::CreateMeasurements(&props));
  if (measurements == nullptr) {
    throw std::runtime_error("Unknown measurements name");
  }

  std::vector<std::unique_ptr<ycsbc::DB>> dbs;
  std::vector<bool> db_inited(db_pool_size, false);
  for (int i = 0; i < db_pool_size; ++i) {
    std::unique_ptr<ycsbc::DB> db(ycsbc::DBFactory::CreateDB(&props, measurements.get()));
    if (db == nullptr) {
      throw std::runtime_error("Unknown database name " + props["dbname"]);
    }
    dbs.push_back(std::move(db));
  }
  const auto cleanup = [&](int rc) {
    for (int i = 0; i < db_pool_size; ++i) {
      if (db_inited[i]) {
        dbs[i]->Cleanup();
      }
    }
    return rc;
  };
  const auto init_first_db = [&] {
    if (!db_inited[0]) {
      dbs[0]->Init();
      db_inited[0] = true;
    }
    return dbs[0]->GetElsMClient();
  };
  if (props.GetProperty("dbname", "") == "leveldb") {
    init_first_db();
  }
  std::atomic<bool> abort_flag{false};
  ycsbc::CoreWorkload wl;
  wl.Init(props);
  const bool show_status    = props.GetProperty("status", "false") == "true";
  const int status_interval = std::stoi(props.GetProperty("status.interval", "10"));
#ifdef YCSB_KV_LOG
  KvLogStopWatcher kv_log_watcher(props.GetProperty("kv_log_stop_file"));
#endif

  if (do_load) {
    ycsbc::ResetTraceBarrier(load_threads);
    thread_safe_print::ThreadSafePrintLine("start load");
    const int64_t total_ops = std::stoll(props[ycsbc::CoreWorkload::RECORD_COUNT_PROPERTY]);
    ycsbc::utils::CountDownLatch latch(load_threads);
    BeginPhase();
    std::future<void> status_future;
    if (show_status) {
      status_future = std::async(
        std::launch::async, StatusThread, measurements.get(), &latch, status_interval, dbs[0].get()
      );
    }
    std::vector<std::future<ycsbc::ClientThreadResult>> client_threads;
    for (int i = 0; i < load_threads; ++i) {
      const int64_t thread_ops = total_ops / load_threads + (i < total_ops % load_threads);
      client_threads.emplace_back(
        std::async(
          std::launch::async, ycsbc::ClientThread, dbs[i].get(), &wl, thread_ops, true,
          !db_inited[i], &latch, nullptr, i, skip_sleep_after_load, nullptr, &abort_flag
        )
      );
    }

    ycsbc::ClientThreadResult total;
    for (int i = 0; i < load_threads; ++i) {
      const auto result      = client_threads[i].get();
      total.ok_ops          += result.ok_ops;
      total.fail_ops        += result.fail_ops;
      total.outcome_unknown |= result.outcome_unknown;
      db_inited[i]           = true;
    }
    const double runtime =
      std::chrono::duration<double>(std::chrono::system_clock::now() - PhaseStartTime()).count() -
      (skip_sleep_after_load ? 0 : kSleepAfterLoad);
    if (status_future.valid()) {
      status_future.wait();
    }

    if (total.outcome_unknown) {
      return cleanup(4);
    }
    if (total.fail_ops) {
      return cleanup(2);
    }
#ifdef YCSB_KV_LOG
    if (ycsbc::stop_requested.load(std::memory_order_relaxed)) {
      return cleanup(0);
    }
#endif
    std::cout << "Load runtime(sec): " << runtime << std::endl;
    std::cout << "Load operations(ops): " << total.ok_ops << std::endl;
    std::cout << "Load throughput(ops/sec): " << total.ok_ops / runtime << std::endl;
    std::cout << "Load latency: " << measurements->GetStatusMsg() << std::endl;
  }

  measurements->Reset();
  const auto sleep_after_load =
    std::chrono::seconds(std::stoi(props.GetProperty("sleepafterload", "0")));
  if (!skip_sleep_after_load && sleep_after_load.count() > 0) {
    thread_safe_print::ThreadSafePrintLine("sleep after load", sleep_after_load.count());
    std::this_thread::sleep_for(sleep_after_load);
  }

  if (wait_compaction_after_load) {
    auto *db = init_first_db();
    if (!db) {
      thread_safe_print::ThreadSafePrintLineToAllert(
        "wait_compaction_after_load: no LevelDB handle"
      );
      return cleanup(2);
    }
    if (do_load && !FlushActiveMemTablesAfterLoad(*db)) {
      return cleanup(2);
    }
    if (!WaitUntilCompactionIdle(*db)) {
      return cleanup(2);
    }
  }
  if (!do_transaction) {
    return cleanup(0);
  }

  const int run_rounds    = std::max(1, std::stoi(props.GetProperty("runrounds", "1")));
  const int64_t ops_limit = std::stoll(props.GetProperty("limit.ops", "0"));
  const auto rate_file    = props.GetProperty("limit.file", "");
  const int64_t total_ops = std::stoll(props[ycsbc::CoreWorkload::OPERATION_COUNT_PROPERTY]);

  for (int round = 1; round <= run_rounds; ++round) {
    ycsbc::ResetTraceBarrier(run_threads);
    measurements->Reset();
    std::vector<std::unique_ptr<ycsbc::utils::RateLimiter>> owned_rate_limiters;
    std::vector<ycsbc::utils::RateLimiter *> rate_limiters;
    for (int i = 0; i < run_threads; ++i) {
      ycsbc::utils::RateLimiter *rlim = nullptr;
      if (ops_limit > 0 || !rate_file.empty()) {
        const int64_t per_thread_ops = ops_limit / run_threads;
        owned_rate_limiters.emplace_back(
          std::make_unique<ycsbc::utils::RateLimiter>(per_thread_ops, per_thread_ops)
        );
        rlim = owned_rate_limiters.back().get();
      }
      rate_limiters.push_back(rlim);
    }

    ycsbc::utils::CountDownLatch latch(run_threads);
    std::atomic<bool> run_stop_flag{false};
    std::atomic<bool> stop_watcher{false};
    std::thread watcher;
    BeginPhase();
    std::future<void> status_future;
    if (show_status) {
      status_future = std::async(
        std::launch::async, StatusThread, measurements.get(), &latch, status_interval, dbs[0].get()
      );
    }
    std::vector<std::future<ycsbc::ClientThreadResult>> client_threads;
    for (int i = 0; i < run_threads; ++i) {
      const int64_t thread_ops = total_ops / run_threads + (i < total_ops % run_threads);
      client_threads.emplace_back(
        std::async(
          std::launch::async, ycsbc::ClientThread, dbs[i].get(), &wl, thread_ops, false,
          !db_inited[i], &latch, rate_limiters[i], i, skip_sleep_after_load,
          run_stop_file.empty() ? nullptr : &run_stop_flag, &abort_flag
        )
      );
    }
    std::future<void> rlim_future;
    if (!rate_file.empty()) {
      rlim_future =
        std::async(std::launch::async, RateLimitThread, rate_file, rate_limiters, &latch);
    }
    if (!run_stop_file.empty()) {
      watcher = std::thread([&] {
        while (!stop_watcher.load(std::memory_order_acquire)) {
          if (access(run_stop_file.c_str(), F_OK) == 0) {
            run_stop_flag.store(true, std::memory_order_release);
            return;
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
      });
    }

    ycsbc::ClientThreadResult total;
    std::exception_ptr worker_error;
    for (int i = 0; i < run_threads; ++i) {
      try {
        const auto result      = client_threads[i].get();
        total.ok_ops          += result.ok_ops;
        total.fail_ops        += result.fail_ops;
        total.outcome_unknown |= result.outcome_unknown;
        db_inited[i]           = true;
      } catch (...) {
        if (!worker_error) {
          worker_error = std::current_exception();
        }
      }
    }
    const double runtime =
      std::chrono::duration<double>(std::chrono::system_clock::now() - PhaseStartTime()).count();
    if (status_future.valid()) {
      status_future.wait();
    }
    stop_watcher.store(true, std::memory_order_release);
    if (watcher.joinable()) {
      watcher.join();
    }
    if (rlim_future.valid()) {
      rlim_future.wait();
    }
    if (total.outcome_unknown) {
      return cleanup(4);
    }
    if (worker_error) {
      std::rethrow_exception(worker_error);
    }

    std::cout << "Run round " << round << " of " << run_rounds << std::endl;
    std::cout << "Run runtime(sec): " << runtime << std::endl;
    std::cout << "Run operations(ops): " << total.ok_ops << std::endl;
    std::cout << "Run failed_operations(ops): " << total.fail_ops << std::endl;
    std::cout << "Run throughput(ops/sec): " << total.ok_ops / runtime << std::endl;
    std::cout << "Run latency: " << measurements->GetStatusMsg() << std::endl;
    if (wl.dataintegrity()) {
      const uint64_t mismatch = wl.integrity_mismatch(), verified_ok = wl.integrity_ok();
      std::cout << "DATAINTEGRITY mismatch=" << mismatch << " verified_ok=" << verified_ok
                << std::endl;
    }
#ifdef YCSB_KV_LOG
    if (ycsbc::stop_requested.load(std::memory_order_relaxed)) {
      break;
    }
#endif
    if (run_stop_flag.load(std::memory_order_acquire)) {
      break;
    }
  }

  const bool integrity_failed =
    wl.dataintegrity() && (wl.integrity_mismatch() != 0 || wl.integrity_ok() == 0);
  return cleanup(integrity_failed ? 3 : 0);
}
#ifdef YCSB_KV_LOG
catch (const std::exception &error) {
  std::cerr << "ycsb_kvlog: " << error.what() << std::endl;
  return 2;
}
#endif

void ParseCommandLine(int argc, const char *argv[], ycsbc::utils::Properties &props) {
  int argindex = 1;
  while (argindex < argc && StrStartWith(argv[argindex], "-")) {
    if (strcmp(argv[argindex], "-load") == 0) {
      props.SetProperty("doload", "true");
      argindex++;
    } else if (strcmp(argv[argindex], "-run") == 0 || strcmp(argv[argindex], "-t") == 0) {
      props.SetProperty("dotransaction", "true");
      argindex++;
    } else if (strcmp(argv[argindex], "-threads") == 0) {
      argindex++;
      if (argindex >= argc) {
        UsageMessage(argv[0]);
        std::cerr << "Missing argument value for -threads" << std::endl;
        exit(0);
      }
      props.SetProperty("threadcount", argv[argindex]);
      argindex++;
    } else if (strcmp(argv[argindex], "-db") == 0) {
      argindex++;
      if (argindex >= argc) {
        UsageMessage(argv[0]);
        std::cerr << "Missing argument value for -db" << std::endl;
        exit(0);
      }
      props.SetProperty("dbname", argv[argindex]);
      argindex++;
    } else if (strcmp(argv[argindex], "-P") == 0) {
      argindex++;
      if (argindex >= argc) {
        UsageMessage(argv[0]);
        std::cerr << "Missing argument value for -P" << std::endl;
        exit(0);
      }
      std::string filename(argv[argindex]);
      std::ifstream input(argv[argindex]);
      try {
        props.Load(input);
      } catch (const std::string &message) {
        std::cerr << message << std::endl;
        exit(0);
      }
      input.close();
      argindex++;
    } else if (strcmp(argv[argindex], "-p") == 0) {
      argindex++;
      if (argindex >= argc) {
        UsageMessage(argv[0]);
        std::cerr << "Missing argument value for -p" << std::endl;
        exit(0);
      }
      std::string prop(argv[argindex]);
      size_t eq = prop.find('=');
      if (eq == std::string::npos) {
        std::cerr << "Argument '-p' expected to be in key=value format "
                     "(e.g., -p operationcount=99999)"
                  << std::endl;
        exit(0);
      }
      props.SetProperty(
        ycsbc::utils::Trim(prop.substr(0, eq)), ycsbc::utils::Trim(prop.substr(eq + 1))
      );
      argindex++;
    } else if (strcmp(argv[argindex], "-s") == 0) {
      props.SetProperty("status", "true");
      argindex++;
    } else {
      UsageMessage(argv[0]);
      std::cerr << "Unknown option '" << argv[argindex] << "'" << std::endl;
      exit(0);
    }
  }

  if (argindex == 1 || argindex != argc) {
    UsageMessage(argv[0]);
    exit(0);
  }
}

void UsageMessage(const char *command) {
  std::cout << "Usage: " << command
            << " [options]\n"
               "Options:\n"
               "  -load: run the loading phase of the workload\n"
               "  -t: run the transactions phase of the workload\n"
               "  -run: same as -t\n"
               "  -threads n: execute using n threads (default: 1)\n"
               "  -db dbname: specify the name of the DB to use (default: basic)\n"
               "  -P propertyfile: load properties from the given file. Multiple "
               "files can\n"
               "                   be specified, and will be processed in the order "
               "specified\n"
               "  -p name=value: specify a property to be passed to the DB and "
               "workloads\n"
               "                 multiple properties can be specified, and override "
               "any\n"
               "                 values in the propertyfile\n"
               "  -s: print status every 10 seconds (use status.interval prop to "
               "override)"
            << std::endl;
}

inline bool StrStartWith(const char *str, const char *pre) {
  return strncmp(str, pre, strlen(pre)) == 0;
}
