# hadoop-typescript

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Apache Hadoop implemented in TypeScript, beginning with the Hadoop 3.5.0
configuration and cluster foundations. The project grows across Hadoop Common,
HDFS, YARN, and MapReduce, with Apache's release documentation and Java source
as the behavioral reference.

[Quick start](#quick-start) · [Development](#development) · [License](#license)

## Quick start

Use Node.js 22.15 or later to build the package from a local checkout.

```sh
npm install
npm run build
```

See [command-line usage](#submit-from-the-command-line) for HDFS and YARN examples.

<details>
<summary>Contents</summary>

- [Quick start](#quick-start)
- [Current capabilities](#current-capabilities)
- [Read indexed rows from a Java MapFile](#read-indexed-rows-from-a-java-mapfile)
- [Read selected byte ranges](#read-selected-byte-ranges)
- [HDFS centralized caching](#hdfs-centralized-caching)
- [HDFS RPC retries](#hdfs-rpc-retries)
- [Development](#development)
- [Kerberos and delegation tokens](#kerberos-and-delegation-tokens)
- [ResourceManager REST API](#resourcemanager-rest-api)
- [Run MapReduce on YARN](#run-mapreduce-on-yarn)
- [Submit from the command line](#submit-from-the-command-line)
- [Compatibility reference](#compatibility-reference)
- [License](#license)

</details>

## Current capabilities

- Load the Hadoop 3.5.0 core, HDFS, YARN, and MapReduce default configuration
  resources. Configurations reuse parsed bundled defaults and load site
  settings independently. Call `reloaded()` to reread files and retain overrides.
- Apply Hadoop XML configuration resources in order, including final-property
  protection and variable expansion.
- Read typed configuration values and record their source resources. Read
  durations such as `30s` or `5m` with `getTimeDuration`.
- Accept Hadoop's deprecated configuration names, such as `fs.default.name` and
  `dfs.block.size`, and apply them to the current names.
- Build a single Hadoop configuration or a subsystem-specific configuration.
- Copy configuration state for MapReduce jobs while adding Hadoop's MapReduce
  defaults.
- Normalize Hadoop paths and preserve their URI scheme, authority, escaping,
  parent and child resolution, and qualification behavior.
- Expand filesystem paths with Hadoop-style wildcard, character-class, escaped,
  and brace-group glob patterns.
- Use shared filesystem status, permission, seekable input stream, and
  synchronized output stream types.
- Access local storage through the filesystem registry to open, create, append,
  list, rename, delete, and create directories with Hadoop-style paths.
- Route filesystem operations across configured ViewFS mount tables, including
  nested links, fallback paths, regex and merge mounts, Nfly replication, and target metadata.
- Expose federation mounts through an HDFS ClientProtocol RPC router with a
  shared mount store and NameNode membership monitoring.
- Serialize primitive values, byte arrays, and UTF-8 text with Hadoop-compatible
  Writable encodings, compare Writable values through object or serialized-byte
  comparators, resolve ordered serializers from `io.serializations`, and compose
  values with Hadoop-compatible array, map, sorted-map, and generic Writables.
  Encode `ObjectWritable` primitives, strings, arrays, Writables, enums, and
  delimited protobuf messages with Java class names. Provide explicit type
  descriptors for values with several possible Java wire types. Register
  custom Writable classes by their Java class names for map class-table
  interoperability, resolve compression codecs by filename, Java class name,
  or alias, and stream Hadoop BZip2Codec, DefaultCodec, DeflateCodec, GzipCodec,
  Lz4Codec, SnappyCodec, and ZStandardCodec data with standard BZip2 streams,
  Hadoop block framing for LZ4 and Snappy, configurable codec buffers, and custom
  provider extension points. Reuse in-memory data buffers.
- Read Hadoop SequenceFile versions 1 through 6 from byte buffers and write
  Java-compatible v6 buffers with Writable class names, sorted metadata, sync
  markers, and NONE, RECORD, or BLOCK compression.
- Encode and decode protobuf wire fields, including delimited messages used by
  Hadoop RPC.
- Encode Hadoop IPC connection preambles and frame protobuf RPC calls with the
  Hadoop 3.5.0 request and response headers.
- Open multiplexed Hadoop IPC connections with simple, Kerberos, or
  Hadoop DIGEST-MD5 token authentication, call protobuf RPC methods, and return
  decoded response message bytes. Retry connection setup with Hadoop's configured
  connection and timeout retry counts and retry interval, and honor configured
  RPC timeouts, response-length limits, and idle connection pings. Supply
  serialized token identifier and password bytes on the client, and a token
  resolver on the server to bind calls to the authenticated token user. Negotiate
  authentication, integrity, or privacy protection and apply Hadoop proxy-user
  and service authorization policies.
- Serve protocol-buffer RPC methods over Hadoop IPC with multiplexed calls,
  user context, and protocol-version routing.
- Encode Hadoop 3.5 MapReduce `job.split` and `job.splitmetainfo` artifacts from
  Writable input splits, including Java-compatible `FileSplit` records,
  block-location metadata, and filesystem persistence. Generate `TextInputFormat`
  splits with Hadoop block locality, split size bounds, hidden-path filtering,
  recursive directory discovery, glob patterns, and codec capabilities. Read
  those splits with a Hadoop-compatible `LineRecordReader`, including byte
  offsets, split-edge ownership, CR/LF/CRLF and configured delimiters, UTF-8 BOM
  removal, line-length limits, and streamed compression codecs. After skipping
  oversized lines, the reader uses the returned record's starting byte offset
  as its key, even when the file is split differently. Hadoop 3.5's Java reader
  can retain the first skipped line's offset in this case. Parse text
  records into `Text` key/value pairs with `KeyValueTextInputFormat`, including
  Hadoop's configured first-byte separator and default tab separator. Identify
  jobs, tasks, and attempts with Hadoop-compatible IDs and Writable formats.
  Configure jobs through Java-compatible `Job` and `JobContext` properties,
  Hadoop class names, registered TypeScript implementations, Writable type
  fallback, reducer counts, working directories, and cleanup settings.
  Run configured jobs locally with mapper and reducer lifecycles, map-only
  output, per-map combining, hash partitioning, Writable-key sorting and
  grouping with configurable raw comparators, and staged output commits.
  Spill map outputs into Hadoop-compatible IFile partition segments with VInt
  lengths, EOF markers, and CRC32 checksums. Bound the map buffer with
  `mapreduce.task.io.sort.mb` and `mapreduce.map.sort.spill.percent`, merge
  sorted runs with `mapreduce.task.io.sort.factor`, stream reducer values by
  group, apply the configured per-map spill-file limit, and spool map and reduce
  outputs under `mapreduce.cluster.local.dir`. Apply configured map-output
  codecs with streaming IFile compression and checksum validation. Retry local
  map and reduce tasks according to Hadoop's attempt limits, with fresh attempt
  IDs, contexts, and isolated task output for every retry. Expose grouped
  MapReduce counters with signed 64-bit values, Hadoop Writable serialization,
  built-in task and job groups, task-scoped per-scheme filesystem activity
  counters, custom groups, and successful-attempt totals.
  Configure file-backed paths through `FileInputFormat` and
  `FileOutputFormat`; write UTF-8 output through `TextOutputFormat` with
  configurable separators and compression codecs.
  Submit TypeScript jobs to YARN with `YarnMapReduceRunner`. Run map and
  reduce tasks in containers, exchange IFile segments through a shared
  filesystem, retry interrupted attempts, select successful outputs, and
  publish staged job output with aggregated counters. Read individual splits
  through a compact index and retain Hadoop's split artifacts.
- Connect YARN clients to a ResourceManager through
  `ApplicationClientProtocolPB`, allocate application IDs, submit and report
  applications, request force-kill, and read cluster metrics using Hadoop's
  ResourceManager address and scheduler allocation defaults. Carry optional
  reservation IDs in application submissions using Hadoop's protobuf field 15.
  With `yarn.resourcemanager.ha.enabled`, resolve each protocol's addresses from
  `yarn.resourcemanager.ha.rm-ids` and the corresponding address or hostname
  settings. Fail over client, scheduler, administration, and ResourceTracker
  calls to the active ResourceManager using bounded retries and stable RPC IDs.
  Create default children for reservable CapacityScheduler plans and serve
  reservation submission, update, deletion, and listing over ResourceManager
  RPC. Plan time-based requests with Hadoop's four reservation interpreters,
  demand-weighted ordered stage windows, aligned low-cost placement, and a
  greedy event-boundary fallback. Support allocations that repeat at their
  configured period until deletion, with period-aware capacity checks,
  per-user time-window limits, queue activation, and reservation listing. Apply
  the configured default or dominant resource
  calculator and plan capacity; publish active reservations through queue
  entitlements on the configured plan follower interval. When both
  `yarn.acl.enable` and `yarn.acl.reservation-enable` are enabled, apply
  per-plan submit, list, and administer ACLs using
  `acl_submit_reservations`, `acl_list_reservations`, and
  `acl_administer_reservations`; reservation owners can list by ID, update, and
  delete their reservations. Move applications into each plan's default queue
  when a reservation queue expires, and route mapped submissions to the default
  or matching active reservation queue.
  Encode and decode custom `ResourceProto` values with their names, units, types,
  tags, and attributes. Register Hadoop-class-named TypeScript
  `YarnResourceCalculator` implementations per ResourceManager, and carry
  configured countable resource vectors through NodeManager registration,
  ordinary application placement and accounting, queue and user limits, scheduler
  ordering, partition metrics, cluster reservation capacity, and reservation
  admission. Configure custom resources
  with `yarn.resource-types` and their `yarn.resource-types.<name>` allocation,
  type, tag, and unit settings. Select `DominantResourceCalculator` through
  `yarn.scheduler.capacity.resource-calculator` to calculate limits across
  countable resource dimensions. The default calculator uses memory for its
  calculations. Accept NodeManager registration and health heartbeats
  through `ResourceTrackerPB`, track response
  IDs and liveness, and include active, unhealthy, and lost nodes in metrics.
  Accept a NodeManager utilization sampler and report node and aggregate-container
  memory, CPU, and custom-resource usage during registration and heartbeats.
  Serve `ApplicationMasterProtocolPB` with AMRM-token attempt identity,
  registration and completion lifecycle, progress and tracking updates, and
  retry-safe allocation heartbeat sequencing. Apply normalized resource asks,
  allocate containers on healthy NodeManager heartbeats with host/default-rack
  locality and blacklist checks, account for resource use, and return allocations and
  completion reports to registered application masters. Allocate ApplicationMaster
  resources from submitted applications and launch managed ApplicationMasters through
  NodeManager container management with Hadoop-compatible per-attempt AMRM credentials,
  retry failed managed attempts within Hadoop's configured limits, track ApplicationMaster
  liveness, set submit-time and web-proxy environment values, and deliver container cleanup
  requests over NodeManager heartbeats. Localize named launch-context resources through
  registered FileSystem schemes, verify source timestamps, file sizes, and public access
  permissions, and extract JAR, ZIP, TAR, TAR.GZ, and TGZ resources before execution.
  Apply Hadoop JAR pattern filtering and preserve the localized resources in each
  container's work directory. Run Linux containers as resolved operating-system
  users with `YarnLinuxContainerExecutor`, `setpriv`, private work directories,
  supplementary groups, and process-group shutdown; configure `resolveIdentity`
  and run the NodeManager as root on Linux. Process YARN SchedulingRequests with
  node and rack placement constraints, batch ordering through `SERIAL` and
  `POPULAR_TAGS`. Supply custom TypeScript `YarnPlacementAlgorithm` strategies
  through the `placementAlgorithm` ResourceManager option and validate their
  assignments against node resources, queue headroom, and placement constraints
  before allocation. Configure cluster-wide placement rules through
  `globalPlacementConstraints` and manage them with the ResourceManager's
  add, get, and remove methods; combine request, application, and global rules
  for matching single-tag SchedulingRequests. Load and validate CapacityScheduler
  queue hierarchies and capacities, resolve submitted queue
  names to canonical paths, schedule by relative queue use with priority/FIFO
  application ordering, and enforce configured queue maximum capacities and
  per-user limits. Identify CapacityScheduler reservation queues through their
  Hadoop-compatible `reservable` queue setting. Apply legacy and JSON placement
  mappings, and create flexible
  v2 dynamic parent and leaf queues with weighted capacities, capacity and
  user-limit and queue ACL template inheritance, queue-count and depth limits,
  and idle-queue expiration. Enforce inherited queue submit/admin ACLs using
  Hadoop group resolution. Manage centralized, distributed, and
  delegated-centralized node labels through ResourceManager administration,
  NodeManager reports, and an injectable ResourceManager mapping provider with
  Hadoop's new-node and periodic refresh intervals. Persist label definitions
  and centralized or delegated host-wide and node-specific mappings with
  Hadoop-compatible `nodelabel.mirror` and `nodelabel.editlog` files, startup
  replay, and snapshot recovery. Support NodeManager config and script providers,
  plus an injectable TypeScript provider, and query cluster and node mappings
  through `YarnClient`. Schedule ApplicationMaster and task requests against
  accessible node-label partitions and their CapacityScheduler capacities.
  Share idle resources on non-exclusive partitions through a default-partition
  scheduling pass and a fallback pass with Hadoop's scheduling-opportunity threshold.
  Reserve task and ApplicationMaster resources when a request fits a node but
  waits for running containers to release enough capacity. Fulfill reservations
  on heartbeats, include them in queue and user limits, release stale requests,
  continue searching other nodes by default, and use Hadoop's starvation-based
  re-reservation formula with per-queue maximum allocations.
  Serve per-partition node-label metrics, active NodeManager counts, and resource
  totals as JSON and XML at `/ws/v1/cluster/get-rm-node-labels`. Register
  NodeManagers with the ResourceManager, exchange
  container-token master keys through heartbeats, serve Hadoop's
  `ContainerManagementProtocol` for start, stop, and status requests, verify
  HMAC-SHA1 container tokens, and report executor lifecycle status back to the
  ResourceManager. Persist NodeManager container state in a private atomic
  filesystem snapshot and recover supervised Linux process groups after restart;
  reconcile recovered container reports with the ResourceManager. Configure
  recovery with `yarn.nodemanager.recovery.enabled`, set the snapshot location
  with `yarn.nodemanager.recovery.dir`, and enable supervised process recovery
  with `yarn.nodemanager.recovery.supervised`. Deliver launch credentials to
  Linux container processes in private files and set
  `HADOOP_TOKEN_FILE_LOCATION` for token-authenticated Hadoop RPC clients.
- Run uniform YARN task sets from an ApplicationMaster with resource allocation,
  NodeManager-token-authenticated container launch, completion tracking,
  progress reporting, retry limits, and application unregistration. Track failed
  and interrupted attempts separately, reconcile uncertain launches with the
  NodeManager, and wait for container release before retrying an unconfirmed
  launch. Set `maximumInfrastructureRetries` to bound retries after YARN
  interruptions; `maximumAttempts` limits failed attempts. Reconnect and
  resynchronize after ResourceManager changes, retain rotated AMRM tokens, and
  wait for unregistration to be confirmed. Configure the reconnect window with
  `yarn.resourcemanager.connect.max-wait.ms` and
  `yarn.resourcemanager.connect.retry-interval.ms`. Assign task stages to run
  later groups after all earlier groups succeed. When a submission keeps
  containers across application attempts, persist the STARTED updates from
  `onTaskStatus` and supply them as `retainedTaskAttempts` with the restored
  task statuses. The runner reattaches known containers, retries missing
  attempts, and releases containers with zero saved tasks.
- Manage file and directory metadata through the HDFS client protocol, including
  file creation, block allocation and completion, permissions, owner/group
  changes, timestamps, paged listings, regular-file close-state queries, and
  lease recovery for closed files, finalized last blocks with minimum
  replication, and active blocks recovered from DataNode replicas; check
  requested access against HDFS mode bits and ACLs.
- Read block locations with `HdfsNameNodeClient.getLocatedFileInfo` or stream
  directory entries with `HdfsFileSystem.listLocatedStatus`. Use
  `HdfsNameNodeClient.listBatchedStatus` to page through multiple paths and
  receive each path's index, entries, and any remote exception. Pass
  `needLocation` to include block locations. The NameNode and federation router
  honor `dfs.batched.ls.limit` for the number of input paths. RPC failures use
  Hadoop Java exception class names on the wire.
- Query DataNode and storage reports with `getDatanodeReport` and
  `getDatanodeStorageReport`. Reports include capacity, usage, heartbeat time,
  storage details, and Hadoop report categories. The NameNode requires a
  superuser for these calls. Federation combines reports for shared DataNodes.
- Query preferred block size, enclosing encryption roots, NameNode state,
  and edit-log transaction IDs through the HDFS client. Use `msync` to wait
  for pending namespace operations. `getAdditionalDatanode` requests replacement
  targets for an active write pipeline.
- Report checksum failures to the NameNode after replica fallback. The NameNode
  excludes reported corrupt replicas from reads and reconstruction sources and
  retains them until healthy replacements are available. DataNodes also report
  corrupt source shards found during striped reconstruction.
- Stream new HDFS files through acknowledged DataNode write pipelines, with
  NameNode block allocation, checksum packets, synchronization, completion, and
  periodic client lease renewal while output streams remain open.
- Register HDFS with the shared filesystem API for metadata operations, remote
  random-access reads with replica fallback and per-stream source selection,
  streamed file creation, and append writes that continue in a new block from a
  direct NameNode URI or a configured HA nameservice, file concatenation, and
  symbolic links with client-side traversal across relative paths and filesystem
  URIs.
- Register `webhdfs://` and `swebhdfs://` clients for metadata operations,
  ACLs, XAttrs, quotas, block storage policies, NameNode-to-DataNode redirected
  reads and streamed writes, and configured HTTP NameNode failover.
- Connect to HDFS HA nameservices through configured NameNode RPC addresses,
  rotate endpoints on standby responses and connection failures, and preserve
  Hadoop call IDs and retry counts for idempotent and at-most-once ClientProtocol
  operations.
- Encode, decode, and reconstruct HDFS striped block groups with Hadoop-compatible
  GF(256) RS, RS-Legacy, and XOR coding, including the built-in RS-LEGACY policy.
- Serve HDFS DataTransfer v28 block reads and pipelined writes across configured
  DataNode replicas, with persistent local stores, packet checksums, and
  acknowledgements. Preserve partial RBW replicas and recovery state across
  restarts, reconcile replica states and lengths through InterDatanodeProtocol
  v6, and commit recovered blocks through DatanodeProtocol v28.
- Complete the Hadoop DataNodeProtocol v28 namespace handshake, registration,
  storage heartbeats, and full block reports for independently started
  DataNodes; persist NameNode namespace identity and separate DataNode and
  storage UUIDs, select replicated and erasure-coded reconstruction work in
  Hadoop's shared priority order, assign source DataNodes by queued stream
  load, and deliver transfers on each source's next heartbeat. Batch each
  block's missing replicas into one source task with multiple pipeline
  targets, and count that task once toward stream limits. Prioritize
  single-copy and very-low-redundancy repairs, enforce the
  configured normal and hard stream limits, expire pending reconstructions by
  the configured timeout, and apply
  `dfs.namenode.replication.work.multiplier.per.iteration` across replicated
  and erasure-coded repairs on each redundancy interval. Classify striped
  groups with Hadoop's data/parity recovery priorities. Maintain replica
  counts with transfer commands. Place blocks with Hadoop's default,
  rack-fault-tolerant, available-space, upgrade-domain, and node-group policies.
  Node-group placement uses the full
  network path and keeps replicas in distinct node groups. Reconcile existing
  replicas when topology changes, and retain useful rack and failure-domain
  spread when trimming extras. The available-space policies compare DataNode
  used-space percentages with Hadoop's preference, tolerance, and local-node
  settings. Upgrade-domain placement reads per-host `upgradeDomain` values from
  the JSON `dfs.hosts` file when `dfs.namenode.hosts.provider.classname` uses
  `CombinedHostFileManager`; `dfs.namenode.upgrade.domain.factor` controls the
  number of distinct domains used for replicas.
  Resolve rack locations from configured host mappings, two-column topology
  files, or batched topology scripts, with writer-aware locality and a
  `/default-rack` fallback. Retain configured DataNode startup for local
  clusters.
- Serve the HDFS ClientProtocol through a persistent single-NameNode namespace,
  with file leases, directory operations, block allocation, DataNode-backed
  block locations, renewable writer leases, retryable lease recovery, owner/group
  permissions, and sticky-bit checks using the configured
  `dfs.permissions.enabled` and `dfs.permissions.superusergroup` settings,
  configured static group mappings, cached Unix group lookup, and an injectable
  server-side resolver; check requested path access through Java-compatible
  `FsAction` values and manage access and default ACLs with permission masks and
  POSIX ACL inheritance.
- Manage HDFS extended attributes through ClientProtocol across Hadoop's user,
  trusted, security, system, and raw namespaces, with namespace permission rules,
  configured per-inode count and size limits, and persistence through edit-log
  replay, JSON namespace state, FSImage checkpoints, and snapshots.
- Return Hadoop ClientProtocol content summaries with file and directory counts,
  logical lengths, replicated block space, under-construction block reservations,
  and snapshot-retained namespace and storage accounting.
- Start the NameNode in threshold-based safe mode and release namespace writes
  after the configured complete-block, live-DataNode, and extension thresholds;
  expose Hadoop safe mode actions through the HDFS client API. Rename paths
  atomically with Hadoop's `RenameOption.OVERWRITE` flag, and use
  `RenameOption.TO_TRASH` to enforce delete permissions when the caller supplies
  a trash destination.
- Persist and reload NameNode state through Hadoop 3.5 `HDFSIMG1` checkpoints
  with transaction IDs, MD5 sidecars, and configurable per-section compression,
  and import existing JSON namespace state. Retain imported delegation-token
  sections and persist cache pools and directives across checkpoints. Append and replay Hadoop 3.5
  checksummed edit records for directory,
  file, symbolic-link, and block lifecycle operations, plus permission, owner,
  time, and ACL metadata; save checkpoints through the HDFS client API while
  safe mode is active, with `timeWindow` in seconds and `txGap` in transactions.

Start an HDFS NameNode on its own with a configured `blockPoolId`.
Independent DataNodes connect with `nameNode: { host, port }` and the same
`blockPoolId`. The NameNode persists the namespace identity and
uses the version handshake, heartbeats, block reports, and transfer commands to
coordinate placement, reads, and replica maintenance. The NameNode accepts
incremental received and deleted block reports as well as full reports in both
Hadoop block-list formats, including reports for multiple storage volumes.
DataNode lifelines can use a separate endpoint configured with
`dfs.namenode.lifeline.rpc-address` and the optional
`dfs.namenode.lifeline.rpc-bind-host`. By default, the NameNode accepts lifelines on its main RPC endpoint. `getLifelineAddress()` returns the
bound address of a configured lifeline endpoint.
The NameNode handles DataNode disk error reports and requests re-registration
after a fatal disk failure or heartbeat expiry.
Erasure-coded repairs are dispatched through Hadoop DataNode reconstruction
commands. TypeScript DataNodes can reconstruct and stream missing internal
blocks to the selected storage volumes. Configure worker concurrency with
`dfs.datanode.ec.reconstruction.threads` and the reported transfer weight with
`dfs.datanode.ec.reconstruction.xmits.weight`. The NameNode uses heartbeat
transfer counts when scheduling work on each DataNode.

Local DataNodes store Hadoop checksum headers and chunk checksums in `.meta`
files alongside their block data. Existing block manifests receive checksum
metadata on first startup after upgrading. New blocks retain checksums through
appends, recovery, and truncation. Recovery records the checksum of a partial
chunk before truncation so interrupted recovery can verify the retained data.
Locally configured DataNodes participate in replica repair and invalidation
and contribute their finalized replicas to startup safe-mode thresholds.
Striped groups count toward safe mode when enough distinct internal blocks
are available to recover their data.

Enable the NameNode's WebHDFS service with the `web` option. The HTTP endpoint
serves metadata and streams redirected file operations through the listener to
the DataNodes.

~~~ts
import { HdfsConfiguration } from 'hadoop-typescript/common/config';
import { HdfsDataNodeServer, HdfsNameNodeServer } from 'hadoop-typescript/hdfs';

const configuration = new HdfsConfiguration();
configuration.set('dfs.replication', '1');
const blockPoolId = 'BP-local';
const dataNode = new HdfsDataNodeServer({
  dataDirectory: './data/datanode', blockPoolId, configuration,
});
const nameNode = new HdfsNameNodeServer({
  namespaceDirectory: './data/namenode', blockPoolId, dataNode, configuration,
  web: { httpAddress: { host: '127.0.0.1', port: 9870 }, advertisedHost: 'localhost' },
});
await nameNode.listen();
console.log(nameNode.getWebAddresses());
~~~

Use `dfs.http.policy` to select `HTTP_ONLY`, `HTTPS_ONLY`, or `HTTP_AND_HTTPS`.
The listener reads `dfs.namenode.http-address` and
`dfs.namenode.https-address` when addresses are omitted. Supply Node.js TLS
server options in `web.tls` for HTTPS and set `web.advertisedHost` to the
hostname clients use for redirected requests. For Kerberos, configure
`dfs.web.authentication.kerberos.principal` and
`dfs.web.authentication.kerberos.keytab` alongside the NameNode's security
settings. The HTTP service also accepts `web.kerberos` and `web.cookieSecret`.
Use `hadoop.http.authentication.signature.secret.file` to retain the cookie
signing secret across restarts.

Replicated HDFS appends fill the final partial block before allocating another.
Use `HdfsNameNodeClient.appendOutputStream(path, { newBlock: true })` to start
on a fresh block. Erasure-coded appends start a new block group. HDFS output
streams support `hflush()` and `hsync()`. Pass `HdfsSyncFlag.UPDATE_LENGTH` to
publish the current length to the NameNode, or `HdfsSyncFlag.END_BLOCK` to
finish the current block. Check `hasCapability('hsync')` when working with
different filesystem backends.

The NameNode can capture open-file lengths when creating snapshots by setting
`dfs.namenode.snapshot.capture.openfiles` to `true`. With the default setting,
open files continue to follow their live length until their snapshot metadata
is captured.

Paths, permissions, quotas and errors follow Hadoop's NameNode:

- Files that are being written can be deleted, renamed and overwritten. A writer
  continues after a rename and reports an error after a delete or overwrite.
- A reader keeps reading the file it opened, even after a rename or overwrite.
  Open the file again to see data that a writer added later.
- Another client can take over a file 60 seconds after its writer last renewed
  its lease. The NameNode closes abandoned files after
  `dfs.namenode.lease-hard-limit-sec`, 1,200 seconds by default.
- Space quotas count every replica, and the parity blocks of erasure-coded files.
  Storage-type quotas count only files with a storage policy.
- Remove a directory’s snapshots before renaming or deleting it.
- With `dfs.permissions.enabled` set to `false`, every user can run the operations
  that otherwise need a superuser.

It differs from Hadoop in these points:

- Overwriting a file by renaming needs the same rights in a sticky directory as
  deleting that file.
- The writer continues on the remaining DataNodes during an outage.
  The NameNode restores the replication level afterwards.

The NameNode saves a checkpoint after as many edits as the namespace has entries,
at least 1,000 and at most `dfs.namenode.checkpoint.txns`.

For an HDFS HA nameservice, configure `dfs.nameservices`,
`dfs.ha.namenodes.<nameservice>`, and an RPC address for each NameNode with
`dfs.namenode.rpc-address.<nameservice>.<namenode-id>`, then use
`hdfs://<nameservice>`. The client follows Hadoop's failover attempt limits and
jittered backoff settings, and applies method safety annotations when replaying
ambiguous network failures for ClientProtocol calls.

For WebHDFS, use `webhdfs://<host>:<http-port>/<path>` or
`swebhdfs://<host>:<https-port>/<path>`. Configure HTTP NameNode addresses for
each HA NameNode with
`dfs.namenode.http-address.<nameservice>.<namenode-id>`; the client follows
NameNode redirects to DataNodes for file reads and writes. Encrypted reads use
the KMS URI advertised by `GETSERVERDEFAULTS`, or
the KMS URI set in `hadoop.security.key.provider.path` when the advertised URI
is empty or ignored.
Native HDFS reads, creates, and appends use KMS to unwrap data keys for AES-CTR
and SM4-CTR. Reads support random-access offsets. The bundled NameNode creates
encryption zones with `HdfsFileSystem.createEncryptionZone(path, keyName)` and
generates an encrypted data key for each new file. Configure its
`hadoop.security.key.provider.path` with a KMS URI such as
`kms://http@kms.example:16000/kms`. KMS supports Hadoop simple authentication
using `user.name` and Kerberos HTTP negotiation. Superusers can access ciphertext and encryption
attributes through `/.reserved/raw` for copying between matching zones.
After rolling a KMS key, use `HdfsFileSystem.reencryptEncryptionZone(path,
HdfsReencryptAction.START)` to update the zone's encrypted file keys. Use
`listReencryptionStatus()` to inspect progress or `HdfsReencryptAction.CANCEL`
to stop a run. The NameNode persists progress with the zone and resumes it
after a restart.
WebHDFS also supports enabling and
disabling snapshots, creating, renaming, and deleting snapshots, and listing
snapshots and snapshottable directories. Both clients can compare two snapshots
or compare a snapshot with the current directory. Named snapshot comparisons
use paginated listings when the NameNode supports them. Per-directory erasure coding policies
can be read, listed, set, and unset through WebHDFS, with policy enablement
managed through the same client. HDFS and WebHDFS clients both list the erasure
coding codecs and coders supported by the cluster.

Manage erasure coding policies with `hadoop-ec`. The NameNode persists custom
policies and their states in its edit log and checkpoints. Use `-replicate` to
set a directory to replicated storage, and `-unsetPolicy` to restore inheritance:

~~~sh
hadoop-ec -fs hdfs://nn.example:8020 -listPolicies
hadoop-ec -fs hdfs://nn.example:8020 -setPolicy -path /warehouse -policy RS-6-3-1024k
hadoop-ec -fs hdfs://nn.example:8020 -setPolicy -path /warehouse/hot -replicate
hadoop-ec -fs hdfs://nn.example:8020 -verifyClusterSetup -policy RS-6-3-1024k
hadoop-ec -fs hdfs://nn.example:8020 -addPolicies -policyFile user_ec_policies.xml
~~~

Use `-enablePolicy`, `-disablePolicy`, and `-removePolicy` with `-policy name`
to manage policy states. HDFS exposes these operations through the filesystem
API. WebHDFS also supports setting, listing, enabling, and disabling policies.

Use `getStatus()` to read filesystem capacity, used space, and remaining space
as `bigint` values. Local filesystems report the volume containing the supplied
path; HDFS reports cluster storage. The bundled NameNode also advertises its
TypeScript erasure coding implementations through codec discovery.

### Read indexed rows from a Java MapFile

Hadoop's [MapFile](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/io/MapFile.html)
stores a sorted table in a directory with two SequenceFiles, `index` and
`data`. Open that directory with the key and value
classes used by the writer. This example reads integer keys and text values
from the table used by the [Java interoperability check](#development).

```ts
import { HdfsConfiguration } from 'hadoop-typescript/common/config';
import { HadoopUri, Path } from 'hadoop-typescript/common/fs';
import { IntWritable, MapFileReader, Text } from 'hadoop-typescript/common/io';
import { HdfsFileSystem } from 'hadoop-typescript/hdfs';

const fs = new HdfsFileSystem(new HdfsConfiguration(), new HadoopUri('hdfs', 'nn1.example:8020', '/'));
try {
  const table = await MapFileReader.open(fs, new Path('/java/table'), {
    keyClass: IntWritable, valueClass: Text,
  });
  try {
    const keys = [42, 5, 4, 42].map(id => new IntWritable(id));
    const rows = await table.getMany(keys);
    console.log(rows.map(row => row?.toString().split(':')[0] ?? null));
    // ['row-21', null, 'row-2', 'row-21']
  } finally {
    await table.close();
  }
} finally {
  await fs.close();
}
```

`get(key)` returns one Writable value or `null` for an absent key.
`getMany(keys)` preserves request order and gives repeated keys independent
values. The reader holds the index in memory, finds the selected intervals
by binary search and reads each interval once per batch. It supports plain,
record-compressed and block-compressed data. For custom sort orders, supply
the writer's comparator through the `comparator` option.

For large tables, choose an index interval that fits your memory budget.
The reader groups selected intervals into 8 MiB batches and reads a larger
interval on its own. The size limit for the index or a single interval
is 2,147,483,647 bytes.

An open HDFS reader keeps its file identity and original visible length as
block locations refresh. It can switch replicas during a read. Reopen the
table to see a newly published version.

### Read selected byte ranges

Use `readVectored` for disjoint byte ranges and `readFullyAt` to fill an
existing buffer at a file offset. Both preserve the sequential cursor.
For example, the first four bytes and final eight bytes of a
[Parquet file](https://parquet.apache.org/docs/file-format/)
identify its format and the size of its footer metadata.

```ts
import type { FileSystem, Path } from 'hadoop-typescript/common/fs';

async function readParquetMetadata(fs: FileSystem, path: Path) {
  const input = await fs.open(path);
  try {
    const size = input.getLength();
    if (size < 12n) throw new Error('Expected a Parquet header and footer');
    const [header, trailer] = await input.readVectored([
      { offset: 0, length: 4 },
      { offset: size - 8n, length: 8 },
    ]);
    if (header?.toString('latin1') !== 'PAR1' || trailer?.toString('latin1', 4) !== 'PAR1') {
      throw new Error('Expected a Parquet file with a plaintext footer');
    }
    const length = trailer.readUInt32LE(0);
    const offset = size - 8n - BigInt(length);
    if (offset < 4n) throw new Error('Invalid Parquet metadata length');
    const metadata = Buffer.alloc(length);
    await input.readFullyAt(metadata, offset);
    return metadata;
  } finally {
    await input.close();
  }
}
```

Offsets accept `bigint` or safe integers. Results follow request order.
By default, each batch runs up to four reads concurrently and merges ranges
with gaps below 16 KiB into reads of up to 1 MiB. Set `concurrency`,
`minSeekSize` and `maxReadSize` in the second argument to `readVectored` or
`getMany`. Set `maxReadSize: 0` to issue separate reads. Filesystem statistics
include bytes fetched across merged gaps.

Pass `{ signal: controller.signal }` to `readVectored` or `getMany` to cancel
queued work and follow-up reads. Both wait for active reads to settle and
preserve the reason supplied to `controller.abort(reason)`.

### Use with Hadoop services

Java and TypeScript NameNodes, DataNodes and clients can work together. The
following combinations were tested with Hadoop 3.3.6 in simple authentication mode.

- TypeScript DataNodes with a Java NameNode.
- Java DataNodes with a TypeScript NameNode, also next to TypeScript DataNodes.
- Hadoop's `dfsadmin`, `ec`, `cacheadmin` and `storagepolicies` commands with a
  TypeScript NameNode.

The TypeScript NameNode answers `dfsadmin -report`, `-listOpenFiles`, `-safemode`,
`-saveNamespace` and `-printTopology`. Use a Java NameNode for `-refreshNodes`,
`-rollEdits`, `-metasave`, `-restoreFailedStorage`, `-setBalancerBandwidth`,
`-rollingUpgrade` and the web service required by `hdfs fsck`.

Use `getFileChecksum(path)` for HDFS and WebHDFS file checksums. The HDFS
client also accepts a byte length for prefix checksums and supports both
`MD5MD5CRC` and `COMPOSITE_CRC` through `dfs.checksum.combine.mode`.
Replicated and striped files use DataNode checksums; the client can reconstruct
missing striped data when calculating a checksum. Use `getTrashRoot(path)` and
`getTrashRoots(allUsers)` to locate trash directories, including HDFS encryption
zones and configured snapshot trash roots.

ViewFS combines filesystem namespaces using a named mount table:

```ts
import { Configuration, FileSystem, Path } from 'hadoop-typescript';

const conf = new Configuration();
conf.set('fs.viewfs.mounttable.analytics.link./warehouse', 'hdfs://nn1.example:8020/warehouse');
conf.set('fs.viewfs.mounttable.analytics.link./projects', 'hdfs://nn2.example:8020/projects');
conf.set('fs.viewfs.mounttable.analytics.linkFallback', 'hdfs://nn1.example:8020/home');
const fs = FileSystem.get('viewfs://analytics/', conf);
try {
  const entries = await fs.listStatus(new Path('/'));
} finally {
  await fs.close();
}
```

Mount tables also support `linkMergeSlash` for a single root target and a
`homedir` prefix. Nested mounts are enabled by default. Configure
`fs.viewfs.rename.strategy` to select the permitted rename scope and
`fs.viewfs.trash.force-inside-mount-point` to place trash roots within mounts.

Use `linkMerge` to combine directories or `linkNfly` to replicate files:

~~~ts
conf.set('fs.viewfs.mounttable.analytics.linkMerge./users',
  'hdfs://nn1.example:8020/users,hdfs://nn2.example:8020/users');
conf.set('fs.viewfs.mounttable.analytics.linkNfly.minReplication=2,readMostRecent=true,repairOnRead=true./replicas',
  'hdfs://nn1.example:8020/data,hdfs://nn2.example:8020/data,hdfs://nn3.example:8020/data');
~~~

Merge listings use the first configured entry for duplicate names. New paths
use the first target containing a parent directory. Renames require the source
to exist in one target. Nfly writes stage files on each target and commit once
the configured minimum number of replicas succeeds. Reads can select the most
recent replica and optionally repair older or missing copies. Target order is
the default read preference. `getMountTargets` returns configured destinations;
`getMountPointStatuses` reports each target's capacity.

Use `linkRegex` to derive a target from path capture groups:

~~~ts
conf.set('fs.viewfs.mounttable.analytics.linkRegex.^/user/(?<username>\\w+)',
  'hdfs://nn.example:8020/users/$username');
conf.set('fs.viewfs.mounttable.analytics.linkRegex.replaceresolveddstpath:_:-#.^/teams/(\\w+)',
  'hdfs://nn.example:8020/teams/$1');
~~~

Regex mounts take precedence over static links. Targets accept `$name`,
`$1`, and braced group references. The optional `replaceresolveddstpath`
interceptor rewrites the expanded destination with a pattern and replacement.
Absolute paths inherit `fs.defaultFS` when you omit the scheme.

For a shared RPC endpoint, create a static federation router:

~~~ts
import { HdfsFederationRouter } from 'hadoop-typescript';

const router = new HdfsFederationRouter({
  host: '127.0.0.1',
  port: 8020,
  allowSimpleAuthentication: true,
  nameservices: [
    { id: 'east', endpoints: [{ host: 'nn-east.example', port: 8020 }] },
    { id: 'west', endpoints: [{ host: 'nn-west.example', port: 8020 }] },
  ],
  mounts: [
    { source: '/warehouse', nameserviceId: 'east', destination: '/warehouse' },
    { source: '/projects', nameserviceId: 'west', destination: '/projects' },
  ],
});
await router.listen();
try {
  console.log(router.getAddress());
} finally {
  await router.close();
}
~~~

Each nameservice can list multiple HA endpoints. Set its `blockPoolId` to route
block reports and pipeline updates. The router combines mount listings and
filesystem statistics, forwards lease renewals, and routes operations by the
longest matching mount. Rename and concat use a single nameservice. Global
defaults and policy listings come from `defaultNameserviceId`, or the first
configured nameservice. Nameservices share checksum and key provider settings;
data transfer encryption uses a single nameservice. Resolve symbolic links
explicitly through their translated router paths. The example enables simple
authentication for a trusted local environment. For secured routing, configure
Kerberos and the upstream credentials, or supply a `tokenResolver` and a
`connect` factory for the authenticated user's upstream identity.

Routers can share a mount table and NameNode observations through a filesystem:

~~~ts
import { FileSystemFederationStateStore, HdfsConfiguration, HdfsFederationRouter } from 'hadoop-typescript';

const configuration = new HdfsConfiguration();
const stateStore = new FileSystemFederationStateStore('hdfs://state-nn:8020/federation', configuration);
const router = new HdfsFederationRouter({
  port: 8020,
  allowSimpleAuthentication: true,
  configuration,
  stateStore,
  membershipMonitor: { routerId: 'router-1' },
  nameservices: [
    { id: 'east', endpoints: [{ host: 'nn-east-1', port: 8020 }, { host: 'nn-east-2', port: 8020 }] },
  ],
  mounts: [{ source: '/warehouse', nameserviceId: 'east', destination: '/warehouse' }],
});
await router.listen();
~~~

The first router initializes the mount table. Call `getMountTable()` to read
the local revision and `updateMountTable(revision, mounts)` to publish a
replacement. The update returns false if another writer has advanced the
revision. Routers refresh their snapshots every `stateRefreshMs` (60 seconds
by default). Each request uses one snapshot throughout its lifetime.

Content summaries and quota usage at virtual mount parents aggregate the
underlying locations. Paths covered by an ancestor in the same nameservice
are counted once.

The monitor publishes NameNode status every `intervalMs` (30 seconds by
default). Fresh observations prioritize active endpoints and supply block pool
IDs. Configure `membershipExpirationMs` to control freshness. Supply `rpcOptions`
or a custom `probe` for authenticated monitoring. Each router needs a unique
`routerId` and access to the state directory. The filesystem store uses JSON
records and atomic file publication; mount revisions remain available for
inspection. Custom stores can implement `HdfsFederationStateStore`.

### Router mount administration

Enable the Hadoop RouterAdminProtocol listener with an explicit authorization
policy and a shared state store:

~~~ts
const router = new HdfsFederationRouter({
  port: 8020,
  configuration,
  stateStore,
  tokenResolver,
  connect,
  nameservices,
  mounts,
  admin: {
    port: 8111,
    defaultOwner: 'hdfs',
    defaultGroup: 'supergroup',
    authorize: ({ effectiveUser }) => effectiveUser === 'hdfs',
  },
});
await router.listen();
const adminAddress = router.getAdminAddress();
~~~

The listener supports adding, updating, removing, listing, and refreshing
single destination mounts, including bulk additions. Mount records retain
ownership, mode, timestamps, destination order, and read-only settings.
Configure the Hadoop client with the listener address using
`dfs.federation.router.admin-address`. The listener binds to `127.0.0.1` by
default; set `admin.host` to choose another address.

The authorization callback receives the operation, path, current mount (or
nearest parent for additions), and proposed mount for changes. Listing calls
the policy for the requested path and each matching mount. Nameservice
operations also provide `nameserviceId`. Use authenticated RPC identities and a
shared policy for routers in the same federation.

The listener also supports router safe mode, destination lookup, and
federation wide nameservice enablement and disablement. Safe mode applies to
the current router and allows reads. Nameservice changes use shared revisions
and propagate at the configured refresh interval. Custom stores can provide
`getDisabledNameservices` and `compareAndSetDisabledNameservices` for this
capability.

Supply `admin.refreshSuperUserGroupsConfiguration` to refresh a custom proxy
user policy. Mount quotas and multiple destination routing can be managed by a
custom federation implementation.

The filesystem shell runs the same commands from a terminal or from TypeScript:

~~~sh
hadoop-fs -fs hdfs://nn.example:8020 -ls /
hadoop-fs -fs webhdfs://nn.example:9870 -mkdir -p /warehouse/events
hadoop-fs -fs webhdfs://nn.example:9870 -put -f ./events.json /warehouse/events/
hadoop-fs -fs webhdfs://nn.example:9870 -du -h -s /warehouse
hadoop-fs -help
~~~

~~~ts
import { FsShell, HdfsConfiguration } from 'hadoop-typescript';

const conf = new HdfsConfiguration();
conf.set('fs.defaultFS', 'hdfs://nn.example:8020');
const exitCode = await new FsShell(conf).run(['-ls', '/warehouse']);
~~~

The shell supports listing, copying, moving, deleting, directory creation,
timestamps, permissions, ownership, replication, checksums, quotas, disk usage,
file reads, append, merge, concatenation, truncation, ACLs, extended attributes
and snapshots. Paths accept filesystem URIs and Hadoop glob patterns. Use
`-usage <command>` for options.
The `-fs`, `-conf` and `-Dkey=value` options set the filesystem, load a
configuration file and override properties for one invocation. Deletion uses
the configured trash policy; `-skipTrash` deletes immediately. The library
accepts custom input and output streams and an abort signal for follow and wait
operations. It returns 0 on success, 1 on an operation failure and 2 for invalid
arguments.

`-find` searches a directory tree with `-name` and `-iname` patterns. `-text`
decodes gzip and other compressed files, SequenceFiles and Avro files.
`-expunge` deletes trash checkpoints older than `fs.trash.interval` and turns
the current trash into a new checkpoint; `-immediate` empties the trash:

~~~sh
hadoop-fs -fs hdfs://nn.example:8020 -find /warehouse -name '*.seq'
hadoop-fs -fs hdfs://nn.example:8020 -text /warehouse/events.seq
hadoop-fs -fs hdfs://nn.example:8020 -expunge
~~~

`-text` reads a whole SequenceFile into memory and refuses files over 1 GiB.

For HDFS and WebHDFS, manage access lists, attributes and snapshots:

~~~sh
hadoop-fs -fs hdfs://nn.example:8020 -setfacl -m user:analyst:r-x /warehouse
hadoop-fs -fs hdfs://nn.example:8020 -getfacl /warehouse
hadoop-fs -fs hdfs://nn.example:8020 -setfattr -n user.source -v ingest /warehouse
hadoop-fs -fs hdfs://nn.example:8020 -allowSnapshot /warehouse
hadoop-fs -fs hdfs://nn.example:8020 -createSnapshot /warehouse daily
hadoop-fs -fs hdfs://nn.example:8020 -snapshotDiff /warehouse daily .
~~~

Use `.` for the current directory and snapshot names for saved snapshots.
The TypeScript clients also expose `getSnapshotDiffReport` and
`getSnapshotDiffReportListing` for programmatic access. Use
`snapshotDiffReportListingRemoteIterator` to stream pages between two named
snapshots.

The shell also exposes storage policy operations with `-getStoragePolicy`,
`-setStoragePolicy`, `-unsetStoragePolicy`, `-listStoragePolicies` and
`-satisfyStoragePolicy`.

To move existing replicas to their policy's storage types, set
`dfs.storage.policy.satisfier.mode=external` on the NameNode and run the
external service with a HDFS superuser identity.

~~~sh
hadoop-sps -fs hdfs://nn.example:8020
hadoop-fs -fs hdfs://nn.example:8020 -setStoragePolicy /warehouse ALL_SSD
hadoop-fs -fs hdfs://nn.example:8020 -satisfyStoragePolicy /warehouse
~~~

The service also accepts an HA nameservice through the usual HDFS
configuration. Use the same authentication and data-transfer settings as the
cluster. The TypeScript API exposes `HdfsStoragePolicySatisfier.connect`,
`start`, `runOnce` and `close` for managed service lifecycles. The service
supports replicated files and the HOT, COLD and ALL_SSD policies for striped
files. Set `NODE_DEBUG=hdfs-sps` to follow block movements.

To use upgrade-domain placement, configure
`dfs.namenode.hosts.provider.classname` as
`org.apache.hadoop.hdfs.server.blockmanagement.CombinedHostFileManager`, point
`dfs.hosts` at a JSON array of DataNode entries with `hostName`,
`upgradeDomain`, and an optional transfer `port`, and set
`dfs.block.replicator.classname` to
`org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyWithUpgradeDomain`.
The domain factor defaults to the file replication factor. Each DataNode uses
its transfer address as the default placement domain.

To use node-group placement, set `dfs.use.dfs.network.topology` to `false`,
`net.topology.impl` to
`org.apache.hadoop.net.NetworkTopologyWithNodeGroup`, and
`net.topology.nodegroup.aware` to `true`. Set
`dfs.block.replicator.classname` to
`org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyWithNodeGroup`.
Configure the topology script or table to return paths such as `/rack/nodegroup`
for each DataNode. Paths may include additional levels for larger network
hierarchies, such as `/datacenter/rack/nodegroup`.

Each DataNode saves its UUIDs in `DN_IDENTITY` and its NameNode namespace
binding in `BP_IDENTITY` under `dataDirectory`, then reuses them on restart.
Configure `datanodeUuid` and `storageUuid` independently; supplying only
`storageUuid` assigns it to both identifiers for compatibility.

## HDFS centralized caching

Manage cache pools and directives through the HDFS filesystem API or the
`hadoop-cacheadmin` command. Directives select files or the immediate files in
a directory. The NameNode assigns replicas to DataNodes with available cache
capacity and reports their progress through the listing commands.

~~~sh
hadoop-cacheadmin -addPool analytics -limit 1073741824
hadoop-cacheadmin -addDirective -path /warehouse/events -pool analytics -replication 2 -ttl 1h
hadoop-cacheadmin -listDirectives -stats
hadoop-cacheadmin -listPools -stats
~~~

The filesystem exposes `addCachePool`, `modifyCachePool`, `removeCachePool`,
`listCachePools`, `addCacheDirective`, `modifyCacheDirective`,
`removeCacheDirective`, and `listCacheDirectives`. Listing pages include
`hasMore` and accept the last pool name or directive ID as the next cursor.

For locked-memory caching, set `dfs.datanode.max.locked.memory` in bytes and
build the optional Unix bridge after the TypeScript build.

~~~sh
npm run build:cache-lock
~~~

Set the operating system's locked-memory limit to accommodate the configured
capacity. Applications can also supply a `lockedMemoryProvider` to the
DataNode server.

For persistent caching, set `dfs.datanode.pmem.cache.dirs` to a comma-separated
list of existing writable directories. The DataNode uses Hadoop's
`hdfs_pmem_cache` layout on those volumes. Set
`dfs.datanode.pmem.cache.recovery` to control recovery of cached replicas at
startup. Recovered replicas are checked against the current block metadata.

## HDFS RPC retries

The NameNode retains successful responses for retryable mutations using the
client ID and call ID. Concurrent retries share the in-flight response. After a
restart, supported responses are recovered from the edits following the latest
checkpoint, including cache administration, file creation and append, renames,
deletions, snapshots, pipeline updates, extended attributes, and erasure-coding
policy changes.

Set `dfs.namenode.enable.retrycache` to enable or disable the cache. It is
enabled by default. `dfs.namenode.retrycache.expirytime.millis` controls
retention and defaults to `600000`. `dfs.namenode.retrycache.heap.percent`
controls the share of the Node.js heap limit used to estimate cache capacity
and defaults to `0.03`.

## Development

Use Node.js 22.15 or later.

```sh
npm install
npm run build
npm test
```

To check HDFS interoperability locally, use a JDK with `java` and `javac` on
the path. Set `HADOOP_JAVA_CLASSPATH` to the Hadoop 3.5 client API, runtime
and logging jars. With a Hadoop installation, run

```sh
HADOOP_JAVA_CLASSPATH="$(hadoop classpath --glob)" npm run test:java
```

The check starts a temporary NameNode and two DataNodes. Java writes a
replicated file and three indexed MapFiles using plain, record-compressed
and block-compressed data. TypeScript opens the plain table, stops one
DataNode and reads selected rows through the same reader. The check reports
how many bytes those lookups used and verifies rows from both compressed tables.

## Kerberos and delegation tokens

Build the optional system GSSAPI bridge for Kerberos RPC and HTTP authentication.
Linux and FreeBSD builds use a C compiler, Node.js headers, and Kerberos
development libraries. macOS uses the system GSS framework. Set
`NODE_INCLUDE_DIR`, `GSSAPI_INCLUDE_DIR`, `GSSAPI_LIBRARY`, `KRB5_LIBRARY`, `CC`,
or `CFLAGS` when the build tools need custom locations.

```sh
npm run build
npm run build:gssapi
```

The process uses the system Kerberos credential cache. Set `KRB5CCNAME` to select
a cache and keep its ticket current for outbound connections. RPC options also
accept a custom `HadoopGssApi` provider and an explicit credential cache. A
`HadoopKerberosHttpAuthenticator` can use a custom provider directly.

Set `hadoop.security.authentication=kerberos` in the Hadoop configuration.
Configure each service principal and keytab for its listener.

| Service | Principal | Keytab |
| --- | --- | --- |
| NameNode | `dfs.namenode.kerberos.principal` | `dfs.namenode.keytab.file` |
| DataNode | `dfs.datanode.kerberos.principal` | `dfs.datanode.keytab.file` |
| Federation router | `dfs.federation.router.kerberos.principal` | `dfs.federation.router.keytab.file` |
| ResourceManager | `yarn.resourcemanager.principal` | `yarn.resourcemanager.keytab` |
| NodeManager | `yarn.nodemanager.principal` | `yarn.nodemanager.keytab` |

Use `_HOST` in a service principal to substitute the configured service hostname.
Set `hadoop.rpc.protection` to `authentication`, `integrity`, or `privacy`.
For HDFS DataNode transfers, enable `dfs.block.access.token.enable` and select
`dfs.data.transfer.protection` or `dfs.encrypt.data.transfer`. Configure
`hadoop.security.auth_to_local` for principal-to-user rules, and
`hadoop.proxyuser.<user>.hosts`, `.users`, or `.groups` for proxy access. Enable
`hadoop.security.authorization` to apply the service ACLs in `hadoop-policy.xml`.

HDFS and WebHDFS clients select matching delegation tokens from the Hadoop
credential file named by `HADOOP_TOKEN_FILE_LOCATION`. Use
`getDelegationToken`, `renewDelegationToken`, and `cancelDelegationToken` on the
HDFS or WebHDFS filesystem to manage tokens. The WebHDFS URL helpers encode and
decode Hadoop Writable tokens. Use `swebhdfs` and HTTPS KMS endpoints to protect
HTTP traffic and token URLs in transit.

Filesystem operations resolve relative paths against the authenticated user's
working directory. Call `await filesystem.initialize()` before reading the home
or working directory synchronously when the identity comes from Kerberos or a
delegation token. On macOS, explicit keytab and credential-cache selection can
use a custom GSSAPI provider.

The `./common/config` entry point exports the configuration APIs. The
`./common/security` entry point exports Hadoop user-to-group mapping and
credential storage helpers. The
`./common/fs` entry point exports the Hadoop filesystem APIs, local filesystem,
paths, and URI types. The `./common/io` entry point exports Writable,
serialization, SequenceFile, and binary data APIs. The `./common/ipc` entry
point exports Hadoop RPC headers, connection context, framing, and client APIs.
The `./hdfs`
entry point exports the NameNode client, registered HDFS filesystem, input and
output streams, and metadata types. The `./yarn` entry point exports the YARN
ResourceManager client and server, ResourceTracker client, application and node
protocol types, cluster metrics, and ReservationId encoding and allocation when
the ReservationSystem is enabled. The ResourceManager serves reservation
submit, update, delete, and list calls with in-memory plan state, while
`YarnClient` encodes reservation definitions and allocation states for those
calls. Register custom resource calculators through the ResourceManager's
`resourceCalculators` option, keyed by the configured Hadoop calculator class
name. The `./mapreduce` entry point exports
Hadoop-compatible `FileSplit`, `TextInputFormat`, `LineRecordReader`,
`KeyValueTextInputFormat`, `Job`, `JobContext`, MapReduce class registration,
`FileInputFormat`, `FileOutputFormat`, `TextOutputFormat`, local job execution,
job/task/attempt IDs, and job split file serialization. Import `./hdfs` as well
for jobs that use HDFS paths, which registers the HDFS filesystem.

## ResourceManager REST API

The ResourceManager serves Hadoop's cluster REST API under `/ws/v1/cluster`.
Read cluster information, metrics, scheduler queues, applications, nodes, and
node labels using JSON or XML. The `/scheduler` endpoint reports queue capacities,
partition usage, users, and recent scheduling operations. Application endpoints
support submission, termination, queue moves, priority changes, and attempt and
live-container reports. The YARN client exposes the same reports through
`getApplicationAttempts`, `getApplicationAttemptReport`, `getContainers`, and
`getContainerReport`. Use `getApplications` to filter by application type,
state, user, queue, tags, name, time range, or visibility. Use `getClusterNodes`
to retrieve node reports, optionally filtered by node state. Application reports
include resource usage and resource-seconds, and node reports include available
capabilities, usage, labels, attributes, and reported utilization. Node label
endpoints support adding, removing, and replacing labels.

Use `getQueueInfo({ queueName, includeApplications, includeChildQueues, recursive })`
to read queue capacities, partition configurations, usage, and visible active
applications. `getQueueUserAcls()` returns the caller's permissions for each queue.
An unknown or ambiguous queue name returns `undefined`.

Set `applicationTimeouts` on submission with a
`Map([[YarnApplicationTimeoutType.LIFETIME, 300n]])` for a 300-second lifetime.
Use `updateApplicationTimeouts(applicationId, timeouts)` to set an absolute
expiry such as `2030-01-01T12:00:00.000+0000`. Reports include the expiry and
remaining seconds. CapacityScheduler queues support
`maximum-application-lifetime` and `default-application-lifetime` in seconds.
The ResourceManager also exposes application timeouts under
`/ws/v1/cluster/apps/{appid}/timeouts` and updates them through `/timeout`.

Use `getResourceTypeInfo()` to read the configured resource names and units.
ApplicationMaster registration includes resource types and scheduler resource
types. Its `resourceTypes` and `resourceProfiles` fields can be read with
`decodeYarnResourceTypeInfo` and `decodeYarnResourceProfiles` from the
`./yarn` entry point.

Enable resource profiles with
`yarn.resourcemanager.resource-profiles.enabled` and place
`resource-profiles.json` in the configuration directory. Set
`yarn.resourcemanager.resource-profiles.source-file` to choose another file.
Each profile supplies memory and virtual cores and can include configured
custom resources with units. The ResourceManager converts incoming custom
resource values to the configured units for scheduling. For example

~~~json
{
  "default": { "memory-mb": 1024, "vcores": 1 },
  "large": { "memory-mb": 8192, "vcores": 4 }
}
~~~

The ResourceManager supplies `minimum` and `maximum` from the configured
allocation limits. Use `getResourceProfiles()` to retrieve the profile map or
`getResourceProfile(name)` to retrieve one profile.

Use `YarnResourceManagerAdminClient.updateNodeResource` to change the capacity
of registered nodes. Each update supplies a node ID, resource vector, and an
optional `overCommitTimeoutMs`. A positive timeout gives applications time to
release selected containers, zero preempts immediately, and the default
`-1` lets existing containers finish. NodeManagers receive the updated capacity
on their next heartbeat. Application reports include preempted resources.

For persistent node capacity overrides, configure
`yarn.resource.dynamic.nodes` in `dynamic-resources.xml`. Each node uses
`yarn.resource.dynamic.<host:port>.memory`,
`yarn.resource.dynamic.<host:port>.vcores`, and
`yarn.resource.dynamic.<host:port>.overcommittimeout`.
Call `refreshNodesResources()` to reload the file and apply its updates.

Use `YarnResourceManagerAdminClient.getGroupsForUser(user)` to look up a
user's Hadoop groups. Call `refreshUserToGroupsMappings()` to clear cached
lookups. A custom `groupResolver` supplied to the ResourceManager may expose
an asynchronous `refresh()` method to reload its own mappings as well.
Both operations use the YARN administrator ACL.

Call `refreshClusterMaxPriority()` after changing
`yarn.cluster.max-application-priority` to apply the new limit to subsequent
application submissions and priority updates. File-backed settings are read
again while programmatic configuration overrides remain in effect.

Use `refreshAdminAcls()` to reload `yarn.admin.acl` and
`refreshSuperUserGroupsConfiguration()` to reload proxy-user rules.
YARN-specific `yarn.resourcemanager.proxyuser.` settings take precedence over
the corresponding `hadoop.proxyuser.` settings. When
`hadoop.security.authorization` is enabled, `refreshServiceAcls()` reloads
the RPC service policy from `hadoop-policy.xml`.

Call `refreshQueues()` to reload CapacityScheduler queues and placement
rules. The ResourceManager retains live applications and reservation
allocations. A refresh that removes a queue with live applications or a plan
with stored reservations is rejected before the new configuration is applied.

Configure `yarn.resourcemanager.nodes.include-path` and
`yarn.resourcemanager.nodes.exclude-path` to control registered nodes.
`refreshNodes()` reloads the files and decommissions excluded nodes.
Use `YarnDecommissionType.GRACEFUL` with `refreshNodes({ decommissionType })`
to let existing applications finish. Set `decommissionTimeoutSeconds` for a
time limit, or use `-1` to wait indefinitely. XML exclude files can supply a
per-host timeout. `YarnDecommissionType.FORCEFUL` completes outstanding
decommissions. Use `checkForDecommissioningNodes()` to list draining nodes.

Use `mapAttributesToNodes()` with `YarnNodeAttributeMappingOperation.ADD`,
`REMOVE`, or `REPLACE` to manage centralized `rm.yarn.io` attributes.
Mappings are stored under `yarn.node-attribute.fs-store.root-dir` and are
combined with values supplied by `nodeAttributesResolver`. Set
`failOnUnknownNodes` to require registered node hosts. The YARN client exposes
`getClusterNodeAttributes()`, `getNodesToAttributes()`, and
`getAttributesToNodes()` for querying the mappings.

NodeManagers can also report distributed `nm.yarn.io` attributes during
registration and heartbeats. Set `yarn.nodemanager.node-attributes.provider` to
`config` and configure
`yarn.nodemanager.node-attributes.provider.configured-node-attributes` with
colon-separated records such as `gpu,STRING,enabled:zone,STRING,west`.
For a script provider, set the provider to `script` and configure
`yarn.nodemanager.node-attributes.provider.script.path`. The script emits one
`NODE_ATTRIBUTE:gpu,STRING,enabled` record per line. Optional script arguments
and timeouts use the provider's `script.opts` and `fetch-timeout-ms` settings.
The `fetch-interval-ms` and `yarn.nodemanager.node-attributes.resync-interval-ms`
settings control refresh and reporting intervals.

For a custom source, pass `nodeAttributesProvider` to
`YarnNodeManagerServer`. Its `getNodeAttributes(signal)` method returns an array
of `{ prefix: 'nm.yarn.io', name, value }` records. The ResourceManager combines
these values with centralized attributes for queries and placement constraints.

~~~ts
import { YarnResourceManagerServer } from 'hadoop-typescript/yarn';

const manager = new YarnResourceManagerServer({ host: '127.0.0.1', webappPort: 8088 });
await manager.listen();
const response = await fetch('http://127.0.0.1:8088/ws/v1/cluster/info', {
  headers: { accept: 'application/json' },
});
console.log(await response.json());
await manager.close();
~~~

For simple authentication, supply `user.name` in the query string for writes.
Configure `yarn.resourcemanager.webapp.spnego-principal` and
`yarn.resourcemanager.webapp.spnego-keytab-file` for Kerberos HTTP
authentication. Hadoop proxy-user rules and application and administrator ACLs
apply to authenticated requests. Set `yarn.webapp.enable-rest-app-submissions`
to control REST submissions and `yarn.resourcemanager.webapp.rest-csrf.enabled`
to enable the browser CSRF header requirement.

Set `yarn.http.policy` to `HTTP_ONLY`, `HTTPS_ONLY`, or `HTTP_AND_HTTPS`.
For HTTPS, provide Node TLS server options through `webappTls`. Configure
listener addresses with `yarn.resourcemanager.webapp.address` and
`yarn.resourcemanager.webapp.https.address`. Use `getWebappAddresses()` to
read the bound addresses, including ports assigned dynamically.

When the application master unregisters, the application enters the `FINISHED`
state. Read `finalStatus` to distinguish successful and failed runs. The ResourceManager keeps
the latest 1,000 completed applications; set
`yarn.resourcemanager.max-completed-applications` to change this limit.
Containers that nobody starts are released after
`yarn.resourcemanager.rm.container-allocation.expiry-interval-ms`.

As in Hadoop, the NodeManager's container port accepts only NMTokens, also with
simple authentication. ApplicationMasters receive these tokens with their
container allocations.

The YARN client also exposes `moveApplicationAcrossQueues` and
`updateApplicationPriority` over RPC. Set `yarn.cluster.max-application-priority`
to configure the cluster priority ceiling. Queue defaults and
`acl_application_max_priority` control application priorities per queue.

## Run MapReduce on YARN

Install the built runtime and Node.js on the worker hosts, or provide them as
YARN local resources. The command runs in each container's working directory.
Make the Hadoop configuration available there through `HADOOP_CONF_DIR`.
Use a shared filesystem for the input, staging directory, and output.

~~~ts
import { HadoopConfiguration } from 'hadoop-typescript/common/config';
import { FileInputFormat, FileOutputFormat, Job } from 'hadoop-typescript/mapreduce';

const job = Job.getInstance(new HadoopConfiguration(), 'identity');
FileInputFormat.setInputPaths(job, 'hdfs://analytics/data/input');
FileOutputFormat.setOutputPath(job, 'hdfs://analytics/data/output');
job.setNumReduceTasks(0).setYarnExecution({
  command: ['node', '/opt/hadoop-typescript/dist/mapreduce/yarn-cli.js'],
  environment: { HADOOP_CONF_DIR: '/etc/hadoop/conf' },
});
const succeeded = await job.waitForCompletion();
~~~

For custom classes, register them on the submitting job and export
`registerMapReduceClasses(registry)` from a JavaScript module. Set `modulePath`
to that module's container path. Register the same class names and roles in
both places. `localResources` can distribute the runtime and module as YARN
files or archives.

Use `YarnMapReduceRunner.submit` to receive a job handle. The handle exposes
the application report, completion polling, counters, and cleanup. Successful
jobs clean up their staging files by default; set `keepStagingFiles` to retain
them. The handle's `cleanupError` reports a cleanup failure. Failed and killed
jobs call the committer's `abortJob`, which removes its pending `_temporary`
output. Worker output and job files remain for inspection and explicit cleanup.
Jobs submitted through `waitForCompletion` expose their handle through
`getYarnJobHandle()`.
An abort signal stops completion polling. Use `YarnClient.forceKillApplication`
to request application termination.

As in Hadoop, a reducer reads every key into the same object, and the key changes
as the reducer advances through the values. Copy a key to keep it for later.

The runner supports `FileSplit` and registered Writable input splits. Register
each custom split under the `writable` role on the submitting job and in the
worker module. Its zero-argument constructor creates the instance used to read
its fields. Custom input formats can supply path-independent splits. Their
record readers receive the default filesystem and can open other
filesystems as needed. File splits are qualified on submission.

Shuffle segments use a shared filesystem.
Configure the ApplicationMaster and task resources through the options or
Hadoop's YARN and MapReduce settings. Supply Hadoop credentials through
`credentials` or `HADOOP_TOKEN_FILE_LOCATION`. The runner forwards the selected
delegation token kinds to containers; HDFS tokens are selected by default.
Set `taskCredentialKinds` to include other required delegation token kinds.

MapReduce allows two ApplicationMaster attempts by default. Set
`mapreduce.am.max-attempts` to adjust the limit within the ResourceManager's
configured maximum. With `FileOutputCommitter`, a restarted master restores
completed tasks from shared checkpoints and reruns active tasks. Set
`yarn.app.mapreduce.am.job.recovery.enable` to `false` to replay the job.
Custom committers use a full replay after a master restart.

Map and reduce speculation are enabled by default with the built-in
`FileOutputCommitter`. The master uses task progress and completed task
durations to select slow attempts. The first successful attempt supplies the
output, and the master releases the other containers. Worker files stay in a
separate staging directory until the winner is committed.

Set `mapreduce.map.speculative` or `mapreduce.reduce.speculative` to
`false` to disable speculation for a stage. The
`mapreduce.job.speculative.*` settings control the number of concurrent
speculative attempts and the scan intervals. Workers report progress every
three seconds by default; set `mapreduce.task.progress-report.interval` in
milliseconds to adjust the interval. Custom committers run one attempt at a time.

Completed jobs publish Hadoop history files and a redacted job configuration
under `mapreduce.jobhistory.intermediate-done-dir`. Configure this directory
on a shared filesystem with permissions for the submitting user and the
Hadoop JobHistory Server. The default format is binary; set
`mapreduce.jobhistory.jhist.format` to `json` for text history.

`await handle.getHistoryPath()` returns the published path. Read either format
with `readHadoopJobHistory` or print its events with:

~~~sh
hadoop-mapreduce history hdfs://analytics/mr-history/tmp/user/job_....jhist
~~~

History includes attempt times, container locations, diagnostics, and counters.
On a publication error, the job handle retains the staging files and exposes
the cleanup error for inspection.

## Submit from the command line

Export a job factory from a JavaScript module:

~~~js
import { FileInputFormat, FileOutputFormat, Job } from 'hadoop-typescript/mapreduce';

export function createYarnJob() {
  const job = Job.getInstance(undefined, 'identity');
  FileInputFormat.setInputPaths(job, 'hdfs://analytics/data/input');
  FileOutputFormat.setOutputPath(job, 'hdfs://analytics/data/output');
  job.setNumReduceTasks(0);
  return {
    job,
    options: { command: ['node', '/opt/hadoop-typescript/dist/mapreduce/yarn-cli.js'] },
  };
}
~~~

~~~sh
hadoop-mapreduce submit ./job.mjs --wait
hadoop-mapreduce status application_1234567890000_0001
hadoop-mapreduce kill application_1234567890000_0001
~~~

Omit `--wait` to return the application ID immediately. Interrupting a wait
stops polling. Use `kill` to request application termination. The factory
accepts the same execution options as `YarnMapReduceRunner.submit`.

## Compatibility reference

The included default XML resources come from Apache Hadoop 3.5.0. Runtime
behavior follows the corresponding Java implementation as the TypeScript
subsystems are developed.

## License

Apache License 2.0. See [LICENSE](../LICENSE), [NOTICE](../NOTICE), and
[third-party notices](../THIRD_PARTY_NOTICES.md).
