package org.apache.hadoop.hdfs.server.namenode;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.*;
import org.apache.hadoop.hdfs.*;
import org.apache.hadoop.hdfs.protocol.*;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockInfo;
import org.apache.hadoop.hdfs.server.namenode.snapshot.*;
import org.apache.hadoop.hdfs.util.ReadOnlyList;
import org.apache.hadoop.security.UserGroupInformation;

/**
 * Writes test/fixtures/hadoop-namenode with the NameNode code of Hadoop 3.3.6:
 *
 *   java -Dparallel=true -cp <hadoop-hdfs, its dependencies and this class> \
 *     org.apache.hadoop.hdfs.server.namenode.NameNodeFixture create <directory> <listing>
 *
 * "create" fills a new name directory, and "load" reads one. Both list every file, directory and snapshot.
 */
public class NameNodeFixture {
  static Configuration conf(String dir) {
    Configuration conf = new HdfsConfiguration();
    conf.set("dfs.namenode.name.dir", "file://" + dir);
    conf.set("dfs.namenode.edits.dir", "file://" + dir);
    conf.set("fs.defaultFS", "hdfs://localhost:1");
    conf.set("dfs.namenode.resource.du.reserved", "0");
    conf.set("dfs.namenode.safemode.threshold-pct", "0");
    conf.set("dfs.namenode.safemode.extension", "0");
    conf.set("dfs.permissions.enabled", "false");
    conf.set("dfs.namenode.fs-limits.min-block-size", "1024");
    conf.set("dfs.image.parallel.load", System.getProperty("parallel", "false"));
    conf.set("dfs.image.parallel.inode.threshold", "1");
    conf.set("dfs.image.parallel.target.sections", "4");
    conf.set("dfs.image.parallel.threads", "4");
    return conf;
  }

  static PrintStream out;

  static String attributes(INode inode, int snapshot) {
    StringBuilder text = new StringBuilder();
    text.append(inode.isDirectory() ? "d" : inode.isSymlink() ? "l" : "f").append(' ').append(inode.getId())
      .append(' ').append(inode.getUserName(snapshot)).append(':').append(inode.getGroupName(snapshot))
      .append(':').append(Integer.toOctalString(inode.getFsPermission(snapshot).toShort() & 01777))
      .append(" m=").append(inode.getModificationTime(snapshot));
    AclFeature acl = inode.isSymlink() ? null : inode.getAclFeature(snapshot);
    if (acl != null) {
      text.append(" acl=");
      for (int i = 0; i < acl.getEntriesSize(); i++) text.append(AclEntryStatusFormat.toAclEntry(acl.getEntryAt(i))).append(',');
    }
    XAttrFeature attributes = inode.isSymlink() ? null : inode.getXAttrFeature(snapshot);
    if (attributes != null) {
      TreeSet<String> names = new TreeSet<>();
      for (XAttr attr : attributes.getXAttrs()) {
        StringBuilder value = new StringBuilder();
        if (attr.getValue() != null) for (byte b : attr.getValue()) value.append(String.format("%02x", b));
        names.add(attr.getNameSpace().toString().toLowerCase() + "." + attr.getName() + "=" + value);
      }
      text.append(" x=").append(names);
    }
    if (inode.isSymlink()) text.append(" -> ").append(inode.asSymlink().getSymlinkString());
    if (inode.isFile()) {
      INodeFile file = inode.asFile();
      text.append(" r=").append(file.isStriped() ? "ec" + file.getErasureCodingPolicyID() : "" + file.getFileReplication(snapshot))
        .append(" size=").append(file.computeFileSize(snapshot)).append(" a=").append(file.getAccessTime(snapshot))
        .append(" pb=").append(file.getPreferredBlockSize());
      if (snapshot == Snapshot.CURRENT_STATE_ID) {
        for (BlockInfo block : file.getBlocks()) {
          text.append(' ').append(block.getBlockId()).append('/').append(block.getGenerationStamp()).append('/').append(block.getNumBytes());
        }
        if (file.isUnderConstruction()) text.append(" open=").append(file.getFileUnderConstructionFeature().getClientName());
      }
    } else if (inode.isDirectory() && snapshot == Snapshot.CURRENT_STATE_ID) {
      QuotaCounts quota = inode.getQuotaCounts();
      text.append(" q=").append(quota.getNameSpace()).append('/').append(quota.getStorageSpace())
        .append('/').append(quota.getTypeSpace(StorageType.DISK));
    }
    if (snapshot == Snapshot.CURRENT_STATE_ID) text.append(" sp=").append(inode.isSymlink() ? 0 : inode.getStoragePolicyID());
    return text.toString();
  }

  static void walk(String path, INode inode, int snapshot) {
    out.println((path.isEmpty() ? "/" : path) + " " + attributes(inode, snapshot));
    if (!inode.isDirectory()) return;
    ReadOnlyList<INode> children = inode.asDirectory().getChildrenList(snapshot);
    for (INode child : children) walk(path + "/" + child.getLocalName(), child, snapshot);
  }

  static void dump(FSNamesystem ns) throws Exception {
    INodeDirectory root = ns.getFSDirectory().getRoot();
    walk("", root, Snapshot.CURRENT_STATE_ID);
    SnapshottableDirectoryStatus[] listing = ns.getSnapshottableDirListing();
    if (listing != null) for (SnapshottableDirectoryStatus status : listing) {
      String path = status.getFullPath().toString();
      INodeDirectory directory = ns.getFSDirectory().getINode(path).asDirectory();
      out.println("snapshottable " + path + " " + status.getSnapshotNumber());
      TreeMap<Integer, String> names = new TreeMap<>();
      for (Snapshot snapshot : directory.getDirectorySnapshottableFeature().getSnapshotList()) names.put(snapshot.getId(), snapshot.getRoot().getLocalName());
      for (Map.Entry<Integer, String> snapshot : names.entrySet()) walk(path + "/.snapshot/" + snapshot.getValue(), directory, snapshot.getKey());
    }
    ContentSummary summary = ns.getContentSummary("/");
    out.println("summary " + summary.getFileCount() + " " + summary.getDirectoryCount() + " " + summary.getLength()
      + " snapshot " + summary.getSnapshotFileCount() + " " + summary.getSnapshotDirectoryCount() + " " + summary.getSnapshotLength());
    for (ErasureCodingPolicyInfo policy : ns.getErasureCodingPolicies()) {
      out.println("policy " + policy.getPolicy().getName() + " " + policy.getState());
    }
    BatchedRemoteIterator.BatchedEntries<CachePoolEntry> pools = ns.listCachePools("");
    for (int i = 0; i < pools.size(); i++) {
      CachePoolInfo info = pools.get(i).getInfo();
      out.println("pool " + info.getPoolName() + " " + info.getOwnerName() + " " + info.getGroupName() + " "
        + info.getMode() + " " + info.getLimit() + " " + info.getMaxRelativeExpiryMs());
    }
    BatchedRemoteIterator.BatchedEntries<CacheDirectiveEntry> directives =
      ns.listCacheDirectives(0, new CacheDirectiveInfo.Builder().build());
    for (int i = 0; i < directives.size(); i++) {
      CacheDirectiveInfo info = directives.get(i).getInfo();
      out.println("directive " + info.getId() + " " + info.getPath().toUri().getPath() + " " + info.getReplication() + " " + info.getPool());
    }
    out.println("ids " + ns.getFSDirectory().getLastInodeId() + " " + ns.getBlockManager().getBlockIdManager().getGenerationStamp());
  }

  static void write(FSNamesystem ns, String path, long... sizes) throws Exception {
    PermissionStatus permission = new PermissionStatus("root", "supergroup", new FsPermission((short) 0644));
    ns.startFile(path, permission, "writer", "host", EnumSet.of(CreateFlag.CREATE), true, (short) 3, 1048576L, null, null, null, false);
    INodeFile file = ns.getFSDirectory().getINode(path).asFile();
    ns.writeLock();
    try {
      for (long size : sizes) {
        Block block = ns.createNewBlock(file.getBlockType());
        block.setNumBytes(size);
        BlockInfo info = file.isStriped()
          ? new org.apache.hadoop.hdfs.server.blockmanagement.BlockInfoStriped(block,
            ns.getErasureCodingPolicyManager().getByID(file.getErasureCodingPolicyID()))
          : new org.apache.hadoop.hdfs.server.blockmanagement.BlockInfoContiguous(block, (short) 3);
        ns.getBlockManager().addBlockCollection(info, file);
        file.addBlock(info);
      }
      file.toCompleteFile(file.getModificationTime(), 0, (short) 0);
      ns.leaseManager.removeLease(file.getId());
      ns.getEditLog().logCloseFile(path, file);
    } finally {
      ns.writeUnlock();
    }
  }

  static void populate(FSNamesystem ns) throws Exception {
    PermissionStatus directory = new PermissionStatus("root", "supergroup", new FsPermission((short) 0755));
    for (String path : new String[] {"/snap/a/deep", "/snap/olddir/child", "/outside", "/empty", "/ec", "/other"}) ns.mkdirs(path, directory, true);
    write(ns, "/snap/a/file", 1048576, 77);
    write(ns, "/snap/gone", 10);
    write(ns, "/snap/moved", 11);
    write(ns, "/snap/a/\u00fcn\u00ef", 12);
    write(ns, "/snap/olddir/child/inner", 13);
    ns.setOwner("/snap/a/\u00fcn\u00ef", "alice", "users");
    ns.allowSnapshot("/snap");
    ns.createSnapshot("/snap", "s1", false);
    ns.delete("/snap/gone", false, false);
    ns.renameTo("/snap/moved", "/snap/a/moved2", false);
    ns.renameTo("/snap/olddir", "/snap/newdir", false);
    write(ns, "/snap/new", 5);
    ns.setPermission("/snap/a/file", new FsPermission((short) 0600));
    ns.renameTo("/snap/a/\u00fcn\u00ef", "/outside/away", false);
    ns.createSnapshot("/snap", "s2", false);
    ns.delete("/snap/newdir", true, false);
    write(ns, "/snap/newdir", 6);
    ns.setTimes("/snap/new", 1234567890123L, 1234567890124L);
    ns.createSnapshot("/snap", "s3", false);
    ns.renameTo("/snap/a/moved2", "/snap/moved", false);
    ns.setAcl("/empty", AclEntry.parseAclSpec("user::rwx,user:bob:r--,group::r-x,group:staff:rwx,mask::rwx,other::---,"
      + "default:user::rwx,default:user:bob:rw-,default:group::r-x,default:mask::rwx,default:other::---", true));
    EnumSet<XAttrSetFlag> create = EnumSet.of(XAttrSetFlag.CREATE);
    ns.setXAttr("/empty", XAttrHelper.buildXAttr("user.label", new byte[] {0, 1, -1}), create, false);
    ns.setXAttr("/empty", XAttrHelper.buildXAttr("trusted.none"), create, false);
    ns.setXAttr("/snap/new", XAttrHelper.buildXAttr("security.hdfs.unreadable.by.superuser"), create, false);
    ns.setQuota("/empty", 100, 1L << 40, null);
    ns.setQuota("/outside", HdfsConstants.QUOTA_DONT_SET, 5000000000L, StorageType.DISK);
    ns.setStoragePolicy("/outside", "ALL_SSD");
    ns.setStoragePolicy("/two-blocks".replace("two-blocks", "other"), "COLD");
    ns.enableErasureCodingPolicy("RS-3-2-1024k", false);
    ns.setErasureCodingPolicy("/ec", "RS-3-2-1024k", false);
    write(ns, "/ec/striped", 2500000);
    write(ns, "/two-blocks", 1048576, 3);
    ns.addCachePool(new CachePoolInfo("fast").setOwnerName("alice").setGroupName("users")
      .setMode(new FsPermission((short) 0750)).setLimit(1000L).setMaxRelativeExpiryMs(5000L), false);
    ns.addCacheDirective(new CacheDirectiveInfo.Builder().setPath(new Path("/two-blocks")).setReplication((short) 2)
      .setPool("fast").build(), EnumSet.of(CacheFlag.FORCE), false);
    for (String path : new String[] {"/more/snap", "/more/plain", "/more/ec"}) ns.mkdirs(path, directory, true);
    write(ns, "/more/one", 1048576, 1048576);
    write(ns, "/more/two", 1048576);
    write(ns, "/more/three", 40);
    ns.concat("/more/one", new String[] {"/more/two", "/more/three"}, false);
    write(ns, "/more/target", 21);
    write(ns, "/more/source", 22);
    ns.renameTo("/more/source", "/more/target", false, org.apache.hadoop.fs.Options.Rename.OVERWRITE);
    write(ns, "/more/times", 5);
    ns.setTimes("/more/times", 1111111111111L, 1111111111112L);
    ns.setReplication("/more/times", (short) 2);
    ns.setAcl("/more/times", AclEntry.parseAclSpec("user::rwx,user:bob:r--,group::r-x,mask::rwx,other::---", true));
    ns.removeAcl("/more/times");
    ns.setXAttr("/more/times", XAttrHelper.buildXAttr("user.a", new byte[] {1}), create, false);
    ns.setXAttr("/more/times", XAttrHelper.buildXAttr("user.b", new byte[] {2}), create, false);
    ns.removeXAttr("/more/times", XAttrHelper.buildXAttr("user.a"), false);
    write(ns, "/more/snap/kept", 3);
    write(ns, "/more/snap/dropped", 4);
    ns.allowSnapshot("/more/snap");
    ns.createSnapshot("/more/snap", "x1", false);
    ns.delete("/more/snap/dropped", false, false);
    ns.createSnapshot("/more/snap", "x2", false);
    write(ns, "/more/snap/late", 6);
    ns.createSnapshot("/more/snap", "x3", false);
    ns.renameSnapshot("/more/snap", "x3", "renamed", false);
    ns.deleteSnapshot("/more/snap", "x1", false);
    ns.allowSnapshot("/more/plain");
    ns.disallowSnapshot("/more/plain");
    ns.setQuota("/more/plain", 50, 1L << 30, null);
    ns.setQuota("/more/plain", -1, 1L << 31, null);
    ns.setErasureCodingPolicy("/more/ec", "RS-3-2-1024k", false);
    ns.unsetErasureCodingPolicy("/more/ec", false);
    ns.enableErasureCodingPolicy("XOR-2-1-1024k", false);
    ns.disableErasureCodingPolicy("XOR-2-1-1024k", false);
    ns.addErasureCodingPolicies(new org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy[] {
      new org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy(new org.apache.hadoop.io.erasurecode.ECSchema("rs", 4, 2), 65536)}, false);
    ns.addCachePool(new CachePoolInfo("gone").setOwnerName("alice").setGroupName("users").setMode(new FsPermission((short) 0755)), false);
    ns.addCachePool(new CachePoolInfo("slow").setOwnerName("alice").setGroupName("users").setMode(new FsPermission((short) 0755)), false);
    ns.modifyCachePool(new CachePoolInfo("slow").setOwnerName("bob").setLimit(77L), false);
    long cached = ns.addCacheDirective(new CacheDirectiveInfo.Builder().setPath(new Path("/more/one")).setReplication((short) 1)
      .setPool("slow").build(), EnumSet.of(CacheFlag.FORCE), false);
    long extra = ns.addCacheDirective(new CacheDirectiveInfo.Builder().setPath(new Path("/more/times")).setReplication((short) 1)
      .setPool("slow").build(), EnumSet.of(CacheFlag.FORCE), false);
    ns.modifyCacheDirective(new CacheDirectiveInfo.Builder().setId(cached).setReplication((short) 3).build(), EnumSet.of(CacheFlag.FORCE), false);
    ns.removeCacheDirective(extra, false);
    ns.removeCachePool("gone", false);
  }

  public static void main(String[] args) {
    try { run(args); } catch (Throwable error) { error.printStackTrace(); System.exit(1); }
  }

  static void run(String[] args) throws Exception {
    out = new PrintStream(new FileOutputStream(args[2]), true, "UTF-8");
    UserGroupInformation.setLoginUser(UserGroupInformation.createRemoteUser("root"));
    org.apache.hadoop.fs.FileSystem.enableSymlinks();
    String directory = args[1];
    Configuration conf = conf(directory);
    if (args[0].equals("create")) {
      NameNode.initMetrics(conf, org.apache.hadoop.hdfs.server.common.HdfsServerConstants.NamenodeRole.NAMENODE);
      new File(directory).mkdirs();
      FSImage image = new FSImage(conf, FSNamesystem.getNamespaceDirs(conf), FSNamesystem.getNamespaceEditsDirs(conf));
      FSNamesystem format = new FSNamesystem(conf, image);
      image.getEditLog().initJournalsForWrite();
      image.format(format, "CID-test", true);
      image.close();
    } else NameNode.initMetrics(conf, org.apache.hadoop.hdfs.server.common.HdfsServerConstants.NamenodeRole.NAMENODE);
    FSNamesystem ns = FSNamesystem.loadFromDisk(conf);
    if (args[0].equals("create")) {
      populate(ns);
      ns.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      ns.saveNamespace(0, 0);
    }
    dump(ns);
    out.close();
    System.exit(0);
  }
}
