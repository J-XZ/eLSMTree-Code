#ifndef ELSMTREE_HA_PROBE_H_
#define ELSMTREE_HA_PROBE_H_

/*
 * Replica HA and blobfs-proxy HA recovery timestamps.
 *
 * Covers FA_TS, METADATA_DAEMON_TIMING, and blobfs/blobstore load-stage NOTICELOG
 * used to measure failover. One switch for the whole class.
 *
 * Default: off (this line stays commented in the committed tree).
 * To measure HA recovery, uncomment the next line and rebuild ycsb,
 * cn_copy1, metadata_daemon, plus SPDK blob / blobfs / nvme.
 *
 * Load put / XzDK breakdown uses DIAG_LOAD_PUT_PROF and DIAG_XZDK_PROF;
 * those are unrelated and stay off.
 */
/* #define ELSMTREE_HA_FA_TS */

/* Client-side BlobFS metadata latency for all files and for replica files. */
/* #define ELSMTREE_BLOB_META */

#endif /* ELSMTREE_HA_PROBE_H_ */
