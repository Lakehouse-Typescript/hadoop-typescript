# Implementation roadmap

This project builds the Hadoop stack in TypeScript with Apache Hadoop 3.5.0 as
its compatibility reference.

## Hadoop Common

- Configuration resources, property types, final values, and substitutions.
- Hadoop paths, URI handling, filesystem contracts, and local storage.
- Read Hadoop SequenceFile versions 1 through 6 from byte buffers and write
  Java-compatible v6 buffers with Writable class names, sorted metadata, sync
  markers, and NONE, RECORD, or BLOCK compression.
- Extend Hadoop Common serialization and records, implement compression codecs,
  and add shared service utilities; the current foundation resolves serializers
  through `io.serializations` and supports Writable serializers, raw Writable
  comparators, collection Writables, `ObjectWritable` primitive, string, array,
  Writable, enum, and protobuf encodings, and Java-name class registration.
  Resolve compression codecs by filename suffix, class name, and alias, and
  stream BZip2Codec, DefaultCodec, DeflateCodec, GzipCodec, Lz4Codec,
  SnappyCodec, and ZStandardCodec data with standard BZip2 streams, Hadoop block
  framing for LZ4 and Snappy, and registered custom providers.
- User-to-group mapping, static overrides, and cached group lookup.
- Hadoop RPC framing, protocol negotiation, retries, simple authentication, and
  DIGEST-MD5 token authentication with authenticated user context.

## HDFS

- NameNode DataNodeProtocol v28 namespace handshake, persistent namespace and
  DataNode/storage identities, storage heartbeats, full block reports,
  live-node rack-aware, available-space, upgrade-domain, and node-group
  placement, replica invalidation, scheduled transfers, and repair of replica
  placement after topology changes.
- Persist NameNode metadata in Hadoop 3.5 protobuf FSImage checkpoints, load and
  save per-section compressed images through configured codecs, and verify
  committed checkpoints with MD5.
- Save FSImage checkpoints through ClientProtocol with Hadoop superuser,
  safe-mode, seconds-based `timeWindow`, and transaction-based `txGap` behavior.
- Query regular-file close state through ClientProtocol `isFileClosed`, with
  NameNode traversal checks and filesystem symlink handling.
- Renew active writer leases through ClientProtocol `renewLease` and the
  NameNode namespace; recover closed files and finalized last blocks through
  ClientProtocol `recoverLease`, retrying pending recoveries as block reports
  arrive. Recover active last blocks through InterDatanodeProtocol v6, persist
  RBW/RUR replica recovery state, reconcile replica state and length, and commit
  the new generation through DatanodeProtocol v28.
- Rename paths with ClientProtocol `rename2`, atomic `OVERWRITE` handling,
  `TO_TRASH` permission checks, and Hadoop `OP_RENAME` edit-log replay.
- Append and replay Hadoop 3.5 edit records for directory operations,
  permission, owner, and time metadata, file create/overwrite/append/close,
  block allocation, and block abandonment.
- Extend HDFS ACL compatibility across permission-mask edge cases, POSIX ACL
  inheritance, and FSImage checkpoint and edit-log metadata.
- Apply Hadoop 3.5 storage policy metadata through ClientProtocol, directory
  policy XAttrs, file policy IDs, inherited lookup, FSImage checkpoints,
  edit-log replay, and create-time policy selection.
- Integrate Hadoop 3.5 erasure coding policy metadata through ClientProtocol,
  directory XAttrs, inherited file policy IDs, FSImage checkpoints, edit-log
  replay, and FileStatus flags. Persist the separate contiguous and striped
  block ID high-water marks through FSImage, namespace snapshots, and edit-log
  replay; maintain completed block groups by reconstructing missing internal
  blocks from verified shard reads and placing recovered shards by storage
  policy.
- Add Hadoop-compatible GF(256) RS, RS-Legacy, and XOR stripe coding, shard
  reconstruction, internal-block sizing, and logical-to-striped offset mapping.
  Return striped per-index block locations and policy metadata. Create
  erasure-coded files with block-group allocation, policy-aware placement, and
  data-cell streams per internal block. Append through the next block group,
  generate parity for complete stripes, verify finalized groups, and read
  logical ranges with RS, RS-Legacy, or XOR reconstruction.
- Assign typed storage volumes to DataNodes, place block writes using each
  file's effective storage policy, and report replica storage UUIDs and types
  through block locations and policy-aware replication.
- Manage Hadoop XAttrs through ClientProtocol across user, trusted, security,
  system, and raw namespaces; enforce namespace permission rules and configured
  inode limits, and preserve values through edit logs, FSImage checkpoints,
  JSON state, and snapshots.
- Return Hadoop ClientProtocol content summaries with file and directory counts,
  logical lengths, replicated block space, under-construction block reservations,
  and snapshot-retained namespace and storage accounting.
- Continue extending edit-log coverage across namespace lifecycle operations
  and recovery behavior.
- Extend NameNode startup lifecycle and checkpoint scheduling.
- Select replicated and erasure-coded reconstruction work together in Hadoop's
  global priority order, assign source DataNodes by queued stream load, and
  deliver transfers on the source's next heartbeat.
  Batch each block's missing replicas into one source task with multiple
  pipeline targets, count queued work items against the configured normal and
  hard per-source stream limits, and expire pending reconstructions by the
  configured timeout. Classify striped groups with Hadoop's data/parity
  recovery priorities, and apply the configured per-iteration work multiplier
  across replicated and erasure-coded repairs.
  Continue extending DataNode recovery handling and transfer accounting across
  placement and storage policy changes.
- HDFS client reads and writes, block checksums, leases, and data transfer.
- High availability, federation, WebHDFS, and filesystem shell operations.

## YARN

- Serve the Hadoop 3.5.0 `ApplicationClientProtocolPB` over Hadoop IPC for new
  application IDs, submission, application reports, force-kill, and cluster
  metrics; use the configured ResourceManager address and maximum allocation,
  with Hadoop's default recovery-off application state. Launch unmanaged
  attempts immediately and provide their AMRM tokens only in the submitting
  user's report while the attempt is launched.
- Carry Hadoop `ResourceInformationProto` names, values, units, types, tags, and
  attributes through YARN resource records; apply configured resource vectors to
  application placement, node availability, container and reservation accounting,
  queue capacity and headroom, user limits, scheduler ordering, and partition
  metrics with a shared per-ResourceManager calculator.
- Allocate submitted managed ApplicationMasters using their normalized resource
  capability, launch them through NodeManager `ContainerManagementProtocol`, and
  inject per-attempt AMRM tokens in Hadoop `Credentials` storage, set submit-time
  and web-proxy environment values, and validate tokens on the ApplicationMaster
  protocol. Retry failed managed attempts by the submission and ResourceManager
  attempt limits, failure validity interval, Hadoop's non-counting exit statuses, and
  AM liveness expiry. Preserve live task containers between managed attempts when
  requested and return them to the new AM at registration. Report launch failures
  and unexpected ApplicationMaster exits.
  Deliver container cleanup requests through NodeManager heartbeats and stop containers
  before or after executor startup completes.
- Serve the Hadoop 3.5.0 `ResourceTrackerPB` protocol on its configured endpoint
  for NodeManager registration, heartbeat response sequencing, unregister, and
  liveness-based cluster metrics.
- Serve the Hadoop 3.5.0 `ApplicationMasterProtocolPB` on the configured scheduler
  endpoint with AMRM-token attempt identity, registration, progress and tracking
  updates, retry-safe heartbeat response sequencing, and application completion.
- Allocate normalized resource requests to healthy NodeManagers on heartbeats;
  report allocations and completions, account for used resources, and process
  container releases, blacklist updates, and node loss.
- Load and validate CapacityScheduler queue hierarchies and capacities, resolve
  submitted queue names to canonical paths, schedule by calculator-relative
  resource use with priority/FIFO application ordering, and enforce configured
  queue maximum capacities and per-user limits across resource vectors.
- Apply Hadoop 3.5 legacy CapacityScheduler queue mappings by user, group, and
  application name, including `%user`, `%primary_group`, `%secondary_group`,
  default-queue fallback, explicit-queue override configuration, and
  template-based legacy dynamic leaf queues with percentage capacities and
  application-lifetime capacity assignment. Apply ordered JSON placement rules
  from inline or file configuration, including supported policies, placeholders,
  fallback actions, and managed-parent leaf creation. Create flexible v2 parent
  and leaf hierarchies with weighted capacities, exact and wildcard capacity,
  user-limit, and queue ACL templates, maximum depth and queue-count limits, and
  idle-queue expiration. Enforce inherited submit and administer ACLs with
  Hadoop group resolution for application submission and queue-admin kills.
  Manage centralized, distributed, and delegated-centralized YARN node labels
  across filesystem-backed recovery, ResourceManager administration RPC
  updates, cluster and node mapping queries, host-wide and node-specific
  assignments, queue accessible labels and default expressions, per-partition
  capacities, and ApplicationMaster and task placement. Maintain Hadoop-compatible
  `nodelabel.mirror` and `nodelabel.editlog` files with migration from the earlier
  JSON snapshot. Refresh delegated mappings from an injectable ResourceManager
  provider on Hadoop's new-node and periodic intervals. Serve active NodeManager
  counts and per-partition resource totals through the ResourceManager node-label
  REST endpoint. Share idle resources on non-exclusive partitions with a
  default-partition scheduling pass, opportunity threshold, and fallback
  allocation pass. Reserve task and ApplicationMaster resources on nodes, account
  for them against queue and user limits, fulfill them on heartbeats, release stale
  requests, continue looking across nodes by default, and apply starvation-driven
  re-reservations using the queue maximum-allocation value. Encode and decode
  Hadoop 3.5 SchedulingRequests, execution types, resource sizing, registration
  constraint maps, simple/composite/timed placement constraints, rejected
  requests, and Container allocation tags. Validate Hadoop's configured placement
  handler and reject SchedulingRequests under its default `disabled` mode.
  Schedule requests through the configured handler, evaluate node and rack
  constraints across allocation-tag namespaces, and track tags through container
  allocation and completion. Resolve rack names and node attributes through
  ResourceManager providers. Plan batches across candidate nodes with temporary
  tag accounting, validate cross-request constraints, apply queue headroom and
  placement retries, and order batches through `SERIAL` or `POPULAR_TAGS`.
  Accept injected TypeScript placement algorithms and validate their plans
  against resources, queue headroom, and placement constraints. Configure and
  manage cluster-wide single-source-tag constraints and combine them with
  request and application rules. Evaluate ordered `DELAYED_OR` children within
  their opportunity or clock windows, including the final child. Allocate
  Encode Hadoop 3.5 reservation requests, definitions, allocation states, and
  application-submission ReservationIds, and provide submit, update, delete,
  and list ResourceManager client calls. Allocate monotonic ReservationIds
  through `getNewReservation` when the ReservationSystem is enabled, and
  discover CapacityScheduler plan queues through their `reservable` settings.
  Match Hadoop's demand-weighted execution windows, stage traversal, configured
  built-in and registered TypeScript resource calculators, aligned low-cost placement, and greedy
  event-boundary fallback for reservations. Project recurring allocation
  periods, which repeat until deletion, through capacity planning, per-user
  time-window admission, reservation queue activation, and time-range listing.
  Enforce Hadoop reservation ACLs for reservable plans, reservation RPC
  operations, and application submissions carrying ReservationIds. Move
  applications to the plan's default queue when reservation queues expire.
  Carry configured countable custom resource vectors through NodeManager
  registration, ordinary application scheduling, cluster reservation capacity,
  and reservation admission.
- ResourceManager application lifecycle and pluggable scheduling.
- Register NodeManagers, exchange container-token and NM-token keys, authenticate
  `ContainerManagementProtocol` operations with NM tokens, run start/stop/status
  methods through a configured container executor, and report health and
  container lifecycle over ResourceTracker heartbeats.
- Localize named container resources through registered FileSystem schemes,
  verify source timestamps, sizes, and public visibility, unpack JAR, ZIP, TAR,
  TAR.GZ, and TGZ resources, and apply Hadoop JAR pattern filtering.
- Run Linux containers with resolved operating-system identities, private work
  directories, and process-group shutdown through `YarnLinuxContainerExecutor`.
- Report NodeManager and aggregate-container utilization through registration and
  ResourceTracker heartbeats with an injected utilization sampler.
- Recover NodeManager container state through an atomic filesystem snapshot,
  reattach supervised Linux process groups, and reconcile container reports
  with the ResourceManager after restart.
- Continue ApplicationMaster recovery with durable task-attempt state and
  reconciliation of containers returned from previous application attempts.
- YARN client, service protocols, web endpoints, and cluster diagnostics.

## MapReduce

- Job and JobContext configuration with Java-compatible defaults, copied
  MapReduce resources, writable class fallback, and registered TypeScript
  implementations.
- Run configured jobs locally with mapper and reducer lifecycles, map-only
  output, combining, hash partitioning, Writable-key sorting, configurable
  sort/group/combiner comparators, and staged output commits.
- Spill map outputs to Hadoop-compatible IFile partition segments with VInt
  lengths, EOF markers, and CRC32 checksums. Bound each map buffer with
  `mapreduce.task.io.sort.mb` and `mapreduce.map.sort.spill.percent`, apply
  per-spill combiners, and merge sorted runs using
  `mapreduce.task.io.sort.factor`. Read reducer groups and write task output
  through disk-backed streams under `mapreduce.cluster.local.dir`, with the
  configured spill-file limit applied to each map task.
- Configure file input and output paths, read text and key/value records, and
  write UTF-8 text output with configurable separators and compression.
- Compress map-output IFile streams with the configured codec and verify
  compressed-stream CRC32 values before reducer merges.
- Encode Hadoop 3.5 `SPL` and `META-SPL` job split files from Writable input
  splits, including Java-compatible `FileSplit` serialization and filesystem
  persistence.
- Read Hadoop 3.5 `job.split` and `job.splitmetainfo` artifacts, restore
  Writable split payloads through a custom class factory, and retain task
  locality metadata.
- Generate `TextInputFormat` input splits with Hadoop-compatible block
  boundaries, split sizing, directory discovery, hidden-path filtering, and
  codec splittability.
- Read text splits with byte-accurate record offsets, split-edge ownership,
  configurable record delimiters, UTF-8 BOM removal, line-length limits, and
  streamed compressed input.
- Parse text records into `Text` keys and values with configurable separator
  bytes and Hadoop's default tab separator.
- Represent jobs, tasks, and attempts with Hadoop-compatible identifiers,
  parsing, ordering, and Writable serialization.
- Implement the Hadoop 3.5 `OutputCommitter` task and job lifecycle, including
  `FileOutputCommitter` algorithm versions 1 and 2, application-attempt paths,
  success markers, cleanup settings, repeatable commits, and task-output recovery.
- Extend task retries to YARN-backed jobs and add speculative execution; add
  YARN counters, history, and task diagnostics.
- Submit MapReduce jobs through YARN, coordinate map and reduce tasks from the
  ApplicationMaster, and run tasks in containers.
- Add MapReduce command-line tools.

## Compatibility

- Compare serialized values and configuration behavior with Hadoop 3.5.0 Java.
- Exercise the TypeScript services against Java Hadoop clients and clusters.
- Track protocol, filesystem, scheduling, and job-runtime behavior by subsystem.
