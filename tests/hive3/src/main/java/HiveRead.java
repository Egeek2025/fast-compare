import java.util.*;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapred.*;
import org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat;
import org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe;
import org.apache.hadoop.hive.serde2.objectinspector.*;
import org.apache.hadoop.hive.serde2.ColumnProjectionUtils;
import org.apache.hadoop.hive.serde2.AbstractSerDe;
import org.apache.hadoop.hive.ql.io.orc.OrcInputFormat;
import org.apache.hadoop.hive.ql.io.orc.OrcSerde;
// Reads a .parquet file with ParquetHiveSerDe, a .orc file with OrcSerde (Hive's own ORC reader).
// args: file, comma column names, colon-separated hive types (as in a table's columns.types)
public class HiveRead {
  public static void main(String[] a) throws Exception {
    String file = a[0], cols = a[1], types = a[2];
    JobConf job = new JobConf();
    Properties p = new Properties();
    p.setProperty("columns", cols);
    p.setProperty("columns.types", types);
    job.set("columns", cols); job.set("columns.types", types);
    ColumnProjectionUtils.setReadAllColumns(job);
    boolean orc = file.endsWith(".orc");
    AbstractSerDe serde = orc ? new OrcSerde() : new ParquetHiveSerDe();
    serde.initialize(job, p);
    StructObjectInspector oi = (StructObjectInspector) serde.getObjectInspector();
    FileSystem fs = FileSystem.getLocal(job);
    Path path = new Path(file);
    long len = fs.getFileStatus(path).getLen();
    FileInputFormat.setInputPaths(job, path);
    try {
      FileSplit split = new FileSplit(path, 0, len, (String[]) null);
      @SuppressWarnings({"unchecked", "rawtypes"})
      RecordReader<Object, Writable> rr = orc ? (RecordReader) new OrcInputFormat().getRecordReader(split, job, Reporter.NULL)
                                              : (RecordReader) new MapredParquetInputFormat().getRecordReader(split, job, Reporter.NULL);
      Object k = rr.createKey(); Writable v = rr.createValue();
      long n = 0; String first = null;
      while (rr.next(k, v)) {
        Object row = serde.deserialize(v);
        StringBuilder sb = new StringBuilder();
        for (StructField f : oi.getAllStructFieldRefs()) {
          Object d = oi.getStructFieldData(row, f);
          Object j = d == null ? null : ((PrimitiveObjectInspector) f.getFieldObjectInspector()).getPrimitiveJavaObject(d);
          sb.append(f.getFieldName()).append('=').append(j).append(' ');
        }
        if (first == null) first = sb.toString();
        if (Boolean.getBoolean("all")) System.out.println("ROW " + sb);
        n++;
      }
      System.out.println("OK rows=" + n + " first: " + first);
    } catch (Throwable e) {
      System.out.println("FAIL " + e);
      Throwable c = e.getCause(); while (c != null) { System.out.println("  cause: " + c); c = c.getCause(); }
    }
  }
}
