import java.util.*;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapred.*;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.exec.vector.*;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedParquetRecordReader;
import org.apache.hadoop.hive.ql.io.orc.OrcInputFormat;
import org.apache.hadoop.hive.serde2.typeinfo.*;
import org.apache.hadoop.hive.serde2.ColumnProjectionUtils;
// Reads a file with Hive 3.1.3's vectorized readers, the default for Hive 3 queries: Parquet with
// VectorizedParquetRecordReader, ORC with OrcInputFormat (-Dd64=true: decimals up to precision 18 as
// DECIMAL_64, as Hive does for ORC). Prints every row. Needs Java 8 (Hive's plan code fails on newer).
// args: file, comma column names, colon-separated hive types
public class HiveVecRead {
  public static void main(String[] a) throws Exception {
    String file = a[0]; String[] cols = a[1].split(",");
    List<TypeInfo> tis = TypeInfoUtils.getTypeInfosFromTypeString(a[2].replace(':', ','));
    JobConf job = new JobConf(new HiveConf());
    job.set("columns", a[1]); job.set("columns.types", a[2]);
    job.setBoolean(HiveConf.ConfVars.HIVE_VECTORIZATION_ENABLED.varname, true);
    List<Integer> ids = new ArrayList<>(); for (int i = 0; i < cols.length; i++) ids.add(i);
    ColumnProjectionUtils.appendReadColumns(job, ids, Arrays.asList(cols), null);
    job.set(org.apache.hadoop.hive.serde.serdeConstants.LIST_COLUMNS, a[1]);
    job.set(org.apache.hadoop.hive.serde.serdeConstants.LIST_COLUMN_TYPES, a[2].replace(':', ','));
    org.apache.hadoop.hive.common.type.DataTypePhysicalVariation[] var = new org.apache.hadoop.hive.common.type.DataTypePhysicalVariation[tis.size()];
    for (int i = 0; i < var.length; i++) {
      TypeInfo ti = tis.get(i);
      boolean d64 = Boolean.getBoolean("d64") && file.endsWith(".orc") && ti instanceof DecimalTypeInfo && ((DecimalTypeInfo) ti).precision() <= 18;
      var[i] = d64 ? org.apache.hadoop.hive.common.type.DataTypePhysicalVariation.DECIMAL_64 : org.apache.hadoop.hive.common.type.DataTypePhysicalVariation.NONE;
    }
    if (Boolean.getBoolean("d64") && file.endsWith(".orc")) job.set("hive.vectorized.input.format.supports.enabled", "decimal_64");
    VectorizedRowBatchCtx ctx = new VectorizedRowBatchCtx(cols, tis.toArray(new TypeInfo[0]), var, null, 0, 0,
        new org.apache.hadoop.hive.ql.metadata.VirtualColumn[0], new String[0], null);
    MapWork mw = new MapWork(); mw.setVectorMode(true); mw.setVectorizedRowBatchCtx(ctx);
    job.set("hive.exec.plan", "file:///tmp/hiveread-plan"); job.set("mapred.input.dir.recursive","false"); Utilities.setMapWork(job, mw);
    Path path = new Path(file);
    long len = FileSystem.getLocal(job).getFileStatus(path).getLen();
    FileInputFormat.setInputPaths(job, path);
    FileSplit split = new FileSplit(path, 0, len, (String[]) null);
    try {
      @SuppressWarnings({"unchecked","rawtypes"})
      RecordReader<NullWritable, VectorizedRowBatch> rr = file.endsWith(".orc")
          ? (RecordReader) new OrcInputFormat().getRecordReader(split, job, Reporter.NULL)
          : new VectorizedParquetRecordReader(split, job);
      VectorizedRowBatch b = rr.createValue();
      long n = 0;
      while (rr.next(NullWritable.get(), b)) {
        for (int r = 0; r < b.size; r++) {
          int row = b.selectedInUse ? b.selected[r] : r;
          StringBuilder sb = new StringBuilder("ROW ");
          for (int c = 0; c < cols.length; c++) {
            ColumnVector cv = b.cols[c];
            int i = cv.isRepeating ? 0 : row;
            sb.append(cols[c]).append('=');
            if (!cv.noNulls && cv.isNull[i]) sb.append("null");
            else { StringBuilder v = new StringBuilder(); try { cv.stringifyValue(v, i); } catch (Exception e) { v.append("?" + e.getClass().getSimpleName()); } sb.append(v); }
            sb.append(' ');
          }
          System.out.println(sb); n++;
        }
      }
      System.out.println("OK rows=" + n);
    } catch (Throwable e) {
      System.out.println("FAIL " + e); e.printStackTrace(System.out);
    }
  }
}
