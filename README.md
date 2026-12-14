# hadoop-typescript

Apache Hadoop implemented in TypeScript, beginning with the Hadoop 3.5.0
configuration and cluster foundations. The project grows across Hadoop Common,
HDFS, YARN, and MapReduce, with Apache's release documentation and Java source
as the behavioral reference.

## Current capabilities

- Load the Hadoop 3.5.0 core, HDFS, YARN, and MapReduce default configuration
  resources.
- Apply Hadoop XML configuration resources in order, including final-property
  protection and variable expansion.
- Read typed configuration values and record their source resources.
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
- Serialize primitive values, byte arrays, and UTF-8 text with Hadoop-compatible
  Writable encodings, compare Writable values through object or serialized-byte
  comparators, resolve ordered serializers from `io.serializations`, and compose
  values with Hadoop-compatible array, map, sorted-map, and generic Writables.
  Encode `ObjectWritable` primitives, strings, arrays, Writables, enums, and
  delimited protobuf messages with Java class names; provide explicit type
  descriptors where TypeScript values do not identify a Java wire type. Register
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
- Open multiplexed Hadoop IPC connections with simple authentication or
  Hadoop DIGEST-MD5 token authentication, call protobuf RPC methods, and return
  decoded response message bytes. Supply serialized token identifier and
  password bytes on the client, and a token resolver on the server to bind calls
  to the authenticated token user.
- Serve protocol-buffer RPC methods over Hadoop IPC with multiplexed calls,
  user context, and protocol-version routing.
- Encode Hadoop 3.5 MapReduce `job.split` and `job.splitmetainfo` artifacts from
  Writable input splits, including Java-compatible `FileSplit` records,
  block-location metadata, and filesystem persistence. Generate `TextInputFormat`
  splits with Hadoop block locality, split size bounds, hidden-path filtering,
  recursive directory discovery, glob patterns, and codec capabilities. Read
  those splits with a Hadoop-compatible `LineRecordReader`, including byte
  offsets, split-edge ownership, CR/LF/CRLF and configured delimiters, UTF-8 BOM
  removal, line-length limits, and streamed compression codecs. Parse text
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
- Connect YARN clients to a ResourceManager through
  `ApplicationClientProtocolPB`, allocate application IDs, submit and report
  applications, request force-kill, and read cluster metrics using Hadoop's
  ResourceManager address and scheduler allocation defaults. Carry optional
  reservation IDs in application submissions using Hadoop's protobuf field 15.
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
  type, tag, and unit settings. Accept NodeManager registration and health heartbeats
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
  progress reporting, retry limits, and application unregistration.
- Manage file and directory metadata through the HDFS client protocol, including
  file creation, block allocation and completion, permissions, owner/group
  changes, timestamps, paged listings, regular-file close-state queries, and
  lease recovery for closed files, finalized last blocks with minimum
  replication, and active blocks recovered from DataNode replicas; check
  requested access against HDFS mode bits and ACLs.
- Stream new HDFS files through acknowledged DataNode write pipelines, with
  NameNode block allocation, checksum packets, synchronization, completion, and
  periodic client lease renewal while output streams remain open.
- Register HDFS with the shared filesystem API for metadata operations, remote
  random-access reads with replica fallback and per-stream source selection,
  streamed file creation, and append writes that continue in a new block from a
  direct NameNode URI, file concatenation, and symbolic links with client-side
  traversal across relative paths and filesystem URIs.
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
  and import existing JSON namespace state. Append and replay Hadoop 3.5
  checksummed edit records for directory,
  file, symbolic-link, and block lifecycle operations, plus permission, owner,
  time, and ACL metadata; save checkpoints through the HDFS client API while
  safe mode is active, with `timeWindow` in seconds and `txGap` in transactions.

An HDFS NameNode can start with a configured `blockPoolId` and no in-process
DataNode. Independently started DataNodes connect with `nameNode: { host, port }`
and the same `blockPoolId`; the NameNode persists the namespace identity and
uses the version handshake, heartbeats, block reports, and transfer commands to
coordinate placement, reads, and replica maintenance.

To use upgrade-domain placement, configure
`dfs.namenode.hosts.provider.classname` as
`org.apache.hadoop.hdfs.server.blockmanagement.CombinedHostFileManager`, point
`dfs.hosts` at a JSON array of DataNode entries with `hostName`,
`upgradeDomain`, and an optional transfer `port`, and set
`dfs.block.replicator.classname` to
`org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyWithUpgradeDomain`.
The domain factor defaults to the file replication factor. DataNodes without a
configured domain use their transfer address as their placement domain.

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

## Development

Use Node.js 22.15 or later.

```sh
npm install
npm run build
```

The `./common/config` entry point exports the configuration APIs. The
`./common/security` entry point exports Hadoop user-to-group mapping. The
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

## Compatibility reference

The included default XML resources come from Apache Hadoop 3.5.0. Runtime
behavior follows the corresponding Java implementation as the TypeScript
subsystems are developed.

## License

Apache License 2.0. See [LICENSE](LICENSE), [NOTICE](NOTICE), and
[third-party notices](THIRD_PARTY_NOTICES.md).
