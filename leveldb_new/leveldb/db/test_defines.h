#ifndef LEVELDB_DB_TEST_DEFINES_H_
#define LEVELDB_DB_TEST_DEFINES_H_

#define REUSE_DATA_BLOCK

#define SUB_COMPACTION

#define SUB_COMPACTION_MAX_PARALLEL 4

#define USE_OPT_NVMF_COMPACTION

// #define DISABLE_REPLICATION

#define ENABLE_BATCH_REPLICATION

// #define DISABLE_REARRANGE

// #define TEST_NVMEOF_RW_BREAKDOWN
#ifdef TEST_NVMEOF_RW_BREAKDOWN
#define TEST_NVMEOF_RW_BK_W(x) x
#else
#define TEST_NVMEOF_RW_BK_W(x)
#endif

// #define TEST_TD_RW_BREAKDOWN
#ifdef TEST_TD_RW_BREAKDOWN
#define TEST_TD_RW_BK_W(x) x
#else
#define TEST_TD_RW_BK_W(x)
#endif

// #define TEST_OP_W_BREAKDOWN
#ifdef TEST_OP_W_BREAKDOWN
#define TEST_OP_W_BK_W(x) x
#else
#define TEST_OP_W_BK_W(x)
#endif

// #define TEST_TD_W_BREAKDOWN
#ifdef TEST_TD_W_BREAKDOWN
#define TEST_TD_W_BK_W(x) x
#else
#define TEST_TD_W_BK_W(x)
#endif

// #define WAIT_COMPACTION_WHEN_GET

// #define DOUBLE_GET

#endif
