import java.net.URI;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

public class HdfsClientInterop {
  public static void main(String[] args) throws Exception {
    Configuration config = new Configuration();
    config.setInt("ipc.client.connect.max.retries", 0);
    config.setInt("dfs.replication", 2);
    config.setBoolean("dfs.client.use.datanode.hostname", false);
    try (FileSystem fs = FileSystem.get(URI.create(args[0]), config)) {
      Path directory = new Path("/java");
      if (!fs.mkdirs(directory)) throw new AssertionError("mkdirs");
      Path path = new Path(directory, "data");
      byte[] expected = new byte[65536];
      for (int i = 0; i < expected.length; i++) expected[i] = (byte) (i % 251);
      try (FSDataOutputStream out = fs.create(path, true)) {
        out.write(expected);
      }
      if (fs.getFileStatus(path).getLen() != expected.length) throw new AssertionError("length");
      if (fs.getFileBlockLocations(path, 0, expected.length)[0].getHosts().length != 2) {
        throw new AssertionError("replicas");
      }
      byte[] actual = new byte[expected.length];
      try (FSDataInputStream in = fs.open(path)) {
        in.readFully(actual);
      }
      if (!Arrays.equals(actual, expected)) throw new AssertionError("content");
      if (!fs.rename(path, new Path(directory, "renamed"))) throw new AssertionError("rename");
    }
  }
}
