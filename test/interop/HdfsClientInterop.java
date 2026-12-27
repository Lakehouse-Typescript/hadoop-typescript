import java.net.URI;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.MapFile;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;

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

      MapFile.Writer.setIndexInterval(config, 4);
      // Three rows per compressed block puts some indexed keys in the middle of a block.
      config.setInt("io.seqfile.compress.blocksize", 5000);
      for (SequenceFile.CompressionType type : SequenceFile.CompressionType.values()) {
        String name = type == SequenceFile.CompressionType.NONE ? "table" : "table-" + type;
        Path table = fs.makeQualified(new Path(directory, name));
        try (MapFile.Writer writer = new MapFile.Writer(config, table,
            MapFile.Writer.keyClass(IntWritable.class), MapFile.Writer.valueClass(Text.class),
            MapFile.Writer.compression(type))) {
          for (int row = 0; row < 128; row++) {
            writer.append(new IntWritable(2 * row), new Text("row-" + row + ":" + "x".repeat(2048)));
          }
        }
        try (MapFile.Reader reader = new MapFile.Reader(table, config)) {
          Text value = new Text();
          if (reader.get(new IntWritable(42), value) == null || !value.toString().startsWith("row-21:")) {
            throw new AssertionError("indexed lookup " + type);
          }
          if (reader.get(new IntWritable(5), value) != null) throw new AssertionError("missing key " + type);
        }
      }
    }
  }
}
