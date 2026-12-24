# Changelog

## 0.1.0 (unreleased)

- Add Hadoop Common configuration, filesystem, Writable, SequenceFile, and RPC APIs.
- Add HDFS clients and services for storage, replication, recovery, HA, federation, and WebHDFS.
- Add YARN resource management, scheduling, reservations, and application execution.
- Add local and YARN MapReduce runners, job formats, and Hadoop shell commands.
- Include Hadoop default configuration resources and Java interoperability checks.

### Fixes since earlier development builds

Tested against Hadoop 3.5.0 client libraries and Hadoop 3.3.6 HDFS services.

HDFS with Java services:

- Java DataNodes can join a TypeScript NameNode. They now get the leases they need
  to report their blocks, and the command to register again.
- Lease recovery and truncate finish when a TypeScript DataNode works for a Java
  NameNode.
- Block length and generation stamp are no longer swapped in recovery and
  truncate messages. With a Java service on the other side, this destroyed data.
- Hadoop's `dfsadmin -report` and `-listOpenFiles` work with the NameNode.

HDFS data safety:

- The NameNode keeps replicas with an unexpected length or generation stamp until
  a good replica exists. Before, it deleted them even if they were the only copies.
- Unfinished replicas of deleted files, and all internal blocks of deleted
  erasure-coded files, are removed from the DataNodes.
- Images and edit logs can be exchanged with Hadoop, including attributes, quotas,
  snapshots, erasure coding policies and leases.
- Retried `addBlock` calls return the block that was already allocated.

HDFS behavior:

- Path rules, permission checks, quotas, reserved names, group inheritance,
  exception classes and most messages match Hadoop's NameNode.
- The cost of a change, block report or replication pass no longer grows with the
  size of the namespace. DataNodes report new and deleted blocks incrementally.
- Writers and readers keep working on a file that is renamed.
- With `dfs.permissions.enabled=false`, every user can run superuser operations.
- The time between checkpoints grows with the namespace, up to
  `dfs.namenode.checkpoint.txns`. Before, every 1,000 edits wrote all of it.
- Open files show their locations before the DataNodes report them.

Common:

- Deprecated configuration names, time durations, number formats and globs follow
  Hadoop.
- `hadoop-fs` has `-find`, `-text` and `-expunge`.
- `ObjectWritable`, `WritableUtils` strings, `Path.toString()` and block tokens use
  Hadoop's formats.
- Unknown RPC methods and protocols are reported with Hadoop's exception classes.

YARN and MapReduce:

- An application whose master unregisters ends as `FINISHED`. Read `finalStatus`
  for its outcome.
- The NodeManager's container port accepts only NMTokens.
- The ResourceManager keeps 1,000 completed applications.
- Failed and killed jobs call the committer's `abortJob`.
- Reducers reuse the key object while they advance through the values.

Upgrading a development cluster:

- Stop the whole cluster first. NameNodes and DataNodes from before and after these
  fixes can't work together.
- Earlier builds misread new images and can't replay new attribute and lease
  records, so back up the NameNode directory first.
- `ObjectWritable` data written by earlier builds can't be read.
