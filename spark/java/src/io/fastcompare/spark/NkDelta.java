package io.fastcompare.spark;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * Keyed diff ("delta") of two snapshots, distributed: rows of both sides are shuffled by
 * their key, and in every shuffle partition nkdiff's KeyedDiff (C++, via JNI) matches them.
 *
 * <p>Three ways to identify rows, as in {@code fastcmp delta}:
 * <ul>
 *   <li>{@code key} given: rows are matched by the key. Result rows have {@code _op} I (new
 *       row), U (changed row, new values, {@code _changed} lists the changed columns) or D
 *       (deleted key; only the key columns are filled unless {@code deleteValues}).
 *   <li>no key: every column not excluded is the identity, and the result is the multiset
 *       difference: I and D rows with {@code _count} copies, no updates.
 *   <li>{@code exclude} names or patterns (etl_time, plat_*): those columns are not compared
 *       but are kept in the output.
 * </ul>
 * Keys with several rows on a side: {@code onDuplicate} "fail" (default), "separate" (their
 * rows come out with {@code _op} XL or XR, left or right, and no change is derived from them)
 * or "multiset" (rows equal in every compared column cancel; the rest are D and I).
 *
 * <p>{@link #analyze} returns the analysis report (JSON and Markdown) instead of rows.
 */
public final class NkDelta {
  private NkDelta() {}

  static final int ROLE_KEY = 0, ROLE_COMPARE = 1, ROLE_CARRY = 2;

  /** Delta with partitions in executor memory, failing on duplicate keys, key-only tombstones. */
  public static Dataset<Row> delta(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                                   int numPartitions) {
    return delta(left, right, key, exclude, numPartitions, null, 16, "fail", false);
  }

  public static Dataset<Row> delta(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                                   int numPartitions, String spillDir, int nativePartitions, String onDuplicate,
                                   boolean deleteValues) {
    Plan p = new Plan(left, right, key, exclude, null);
    Dataset<Row> both = p.shuffled(numPartitions);
    Task fn = new Task(p, spillDir, nativePartitions, dupCode(onDuplicate), true, !deleteValues);
    JavaRDD<InternalRow> out = JavaRDD.fromRDD(NkDiff.toRdd(both), scala.reflect.ClassTag$.MODULE$.apply(InternalRow.class))
        .mapPartitions(fn);
    return NkDiff.internalCreateDataFrame(left, out.rdd(), p.outSchema);
  }

  /** Report with the default storage model (weekly checkpoints in year 1, monthly after, 10 years, read at most 4 F). */
  public static String[] analyze(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                                 int numPartitions, String table) {
    return analyze(left, right, key, exclude, numPartitions, null, 16, "multiset", null, table, -1, -1, 7, 30, 10, 4.0);
  }

  /**
   * Runs the matching without writing rows and returns {report JSON, report Markdown}.
   *
   * @param groupBy    column whose values group the counts (add a derived column such as
   *                   date_format(create_time, 'yyyy-MM') to both sides and exclude it), or null
   * @param leftBytes  stored size of the left snapshot; negative: summed from the input files
   * @param rightBytes the same for the right snapshot
   */
  public static String[] analyze(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                                 int numPartitions, String spillDir, int nativePartitions, String onDuplicate,
                                 String groupBy, String table, long leftBytes, long rightBytes,
                                 int checkpointDaysYear1, int checkpointDaysLater, int retentionYears,
                                 double maxReadFull) {
    Plan p = new Plan(left, right, key, exclude, groupBy);
    Dataset<Row> both = p.shuffled(numPartitions);
    Task fn = new Task(p, spillDir, nativePartitions, dupCode(onDuplicate), false, true);
    List<byte[]> parts = JavaRDD.fromRDD(NkDiff.toRdd(both), scala.reflect.ClassTag$.MODULE$.apply(InternalRow.class))
        .mapPartitions(fn::stats).collect();
    NkNative.load();
    byte[] merged = NkNative.mergeStats(parts.toArray(new byte[0][]));
    long lb = leftBytes >= 0 ? leftBytes : inputBytes(left);
    long rb = rightBytes >= 0 ? rightBytes : inputBytes(right);
    String[] labels = {table == null ? "" : table, describe(left), describe(right), groupBy == null ? "" : groupBy};
    byte[][] r = NkNative.report(merged, p.types, p.roles, p.names, labels, new long[] {lb, rb},
        new int[] {p.groupColumn, checkpointDaysYear1, checkpointDaysLater, retentionYears}, maxReadFull,
        exclude == null ? new String[0] : exclude);
    return new String[] {new String(r[0], StandardCharsets.UTF_8), new String(r[1], StandardCharsets.UTF_8)};
  }

  static int dupCode(String s) {
    if (s == null || s.equals("fail")) return 0;
    if (s.equals("separate")) return 1;
    if (s.equals("multiset")) return 2;
    throw new IllegalArgumentException("onDuplicate must be fail, separate or multiset: " + s);
  }

  /** Total size of the files a DataFrame reads (0 when it reads none or they cannot be listed). */
  static long inputBytes(Dataset<Row> df) {
    long n = 0;
    try {
      Configuration conf = df.sparkSession().sparkContext().hadoopConfiguration();
      for (String f : df.inputFiles()) {
        org.apache.hadoop.fs.Path path = new org.apache.hadoop.fs.Path(f);
        FileSystem fs = path.getFileSystem(conf);
        n += fs.getFileStatus(path).getLen();
      }
    } catch (IOException | RuntimeException e) {
      return 0;
    }
    return n;
  }

  static String describe(Dataset<Row> df) {
    String[] files = df.inputFiles();
    if (files.length == 0) return "";
    String f = files[0];
    int slash = f.lastIndexOf('/');
    return (slash > 0 ? f.substring(0, slash) : f) + (files.length > 1 ? " (" + files.length + " files)" : "");
  }

  static boolean glob(String pattern, String name) {
    StringBuilder re = new StringBuilder();
    for (char c : pattern.toLowerCase(Locale.ROOT).toCharArray()) {
      if (c == '*') re.append(".*");
      else if (c == '?') re.append('.');
      else re.append(Pattern.quote(String.valueOf(c)));
    }
    return name.toLowerCase(Locale.ROOT).matches(re.toString());
  }

  /** Column roles and types, the projected inputs and the output schema. */
  static final class Plan implements Serializable {
    private static final long serialVersionUID = 1L;
    final int[] kinds, types, prec, scale, roles;
    final String[] names;
    final int groupColumn;
    final StructType outSchema;
    final transient Dataset<Row> left, right;
    final transient Column[] keyCols;

    Plan(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude, String groupBy) {
      StructType ls = left.schema();
      int n = ls.fields().length;
      kinds = new int[n];
      types = new int[n];
      prec = new int[n];
      scale = new int[n];
      roles = new int[n];
      names = new String[n];
      Column[] lc = new Column[n + 1], rc = new Column[n + 1];
      List<Column> keys = new ArrayList<>();
      List<StructField> out = new ArrayList<>();
      out.add(DataTypes.createStructField("_op", DataTypes.StringType, false));
      out.add(DataTypes.createStructField("_count", DataTypes.LongType, false));
      out.add(DataTypes.createStructField("_changed", DataTypes.StringType, true));
      StructType rs = right.schema();
      if (rs.fields().length != n) {
        throw new IllegalArgumentException("left has " + n + " columns, right has " + rs.fields().length);
      }
      List<String> keyList = key == null ? Collections.emptyList() : java.util.Arrays.asList(key);
      int group = -1;
      for (int i = 0; i < n; i++) {
        StructField a = ls.fields()[i];
        StructField b = null;
        for (StructField f : rs.fields()) {
          if (f.name().equalsIgnoreCase(a.name())) b = f;
        }
        if (b == null) throw new IllegalArgumentException("column " + a.name() + " is not on the right side");
        if (!a.dataType().equals(b.dataType())) {
          throw new IllegalArgumentException("column " + a.name() + " differs: left " + a.dataType().simpleString()
              + ", right " + b.dataType().simpleString());
        }
        int k = NkDiff.kindOf(a.dataType());
        if (k < 0) {
          throw new IllegalArgumentException("column " + a.name() + ": type " + a.dataType().simpleString()
              + " is not supported (nested types and DECIMAL wider than 18 digits are not)");
        }
        if (k == NkDiff.K_DEC) {
          prec[i] = ((DecimalType) a.dataType()).precision();
          scale[i] = ((DecimalType) a.dataType()).scale();
        }
        kinds[i] = k;
        types[i] = NkDiff.typeOf(k);
        names[i] = a.name();
        boolean excluded = false;
        if (exclude != null) for (String p : exclude) excluded |= glob(p, a.name());
        boolean isKey = false;
        for (String kname : keyList) isKey |= kname.equalsIgnoreCase(a.name());
        if (isKey && excluded) throw new IllegalArgumentException("key column " + a.name() + " is also excluded");
        roles[i] = isKey ? ROLE_KEY : excluded ? ROLE_CARRY : keyList.isEmpty() ? ROLE_KEY : ROLE_COMPARE;
        if (groupBy != null && groupBy.equalsIgnoreCase(a.name())) group = i;
        lc[i] = NkDiff.normalize(left.col(NkDiff.quote(a.name())), k).as("c" + i);
        rc[i] = NkDiff.normalize(right.col(NkDiff.quote(b.name())), k).as("c" + i);
        if (roles[i] == ROLE_KEY) keys.add(col("c" + i));
        out.add(DataTypes.createStructField(a.name(), a.dataType(), true));
      }
      for (String kname : keyList) {
        boolean found = false;
        for (String nm : names) found |= nm.equalsIgnoreCase(kname);
        if (!found) throw new IllegalArgumentException("key column " + kname + " is not in the input");
      }
      if (keys.isEmpty()) throw new IllegalArgumentException("every column is excluded: nothing left to identify rows by");
      if (groupBy != null && group < 0) throw new IllegalArgumentException("group column " + groupBy + " is not in the input");
      groupColumn = group;
      lc[n] = lit(0).as("_nk_side");
      rc[n] = lit(1).as("_nk_side");
      this.left = left.select(lc);
      this.right = right.select(rc);
      keyCols = keys.toArray(new Column[0]);
      outSchema = DataTypes.createStructType(out);
    }

    Dataset<Row> shuffled(int numPartitions) {
      return left.unionAll(right).repartition(numPartitions, keyCols);
    }
  }

  /** One task: feeds its shuffle partition to KeyedDiff and returns the delta rows or the statistics. */
  static final class Task implements FlatMapFunction<Iterator<InternalRow>, InternalRow>, Serializable {
    private static final long serialVersionUID = 1L;
    final Plan p;
    final String spillDir;
    final int nativePartitions, onDuplicate;
    final boolean rows, tombstones;

    Task(Plan p, String spillDir, int nativePartitions, int onDuplicate, boolean rows, boolean tombstones) {
      this.p = p;
      this.spillDir = spillDir;
      this.nativePartitions = nativePartitions;
      this.onDuplicate = onDuplicate;
      this.rows = rows;
      this.tombstones = tombstones;
    }

    /** Opens a native handle, feeds the partition, returns {handle, cleanup}. */
    private Object[] run(Iterator<InternalRow> input) throws IOException {
      NkNative.load();
      Path dir = null;
      if (spillDir != null) {
        Path base = Paths.get(spillDir);
        Files.createDirectories(base);
        dir = Files.createTempDirectory(base, "nkdelta-");
      }
      final long h = NkNative.keyedCreate(p.types, p.roles, p.names, dir == null ? null : dir.toString(),
          nativePartitions, onDuplicate, p.groupColumn);
      final Path spill = dir;
      final boolean[] freed = {false};
      Runnable cleanup = () -> {
        synchronized (freed) {
          if (!freed[0]) {
            freed[0] = true;
            NkNative.keyedDestroy(h);
            if (spill != null) NkDiff.PartitionDiff.deleteTree(spill);
          }
        }
      };
      TaskContext tc = TaskContext.get();
      if (tc != null) tc.addTaskCompletionListener((org.apache.spark.util.TaskCompletionListener) ctx -> cleanup.run());
      try {
        ColumnBatch[] side = {new ColumnBatch(p.kinds, p.types, p.prec, p.scale),
                              new ColumnBatch(p.kinds, p.types, p.prec, p.scale)};
        int n = p.kinds.length;
        while (input.hasNext()) {
          InternalRow r = input.next();
          int s = r.getInt(n);
          ColumnBatch b = side[s];
          b.append(r);
          if (b.full()) b.flush((k, v, val, off, dat) -> NkNative.keyedAdd(h, s, k, v, val, off, dat));
        }
        side[0].flush((k, v, val, off, dat) -> NkNative.keyedAdd(h, 0, k, v, val, off, dat));
        side[1].flush((k, v, val, off, dat) -> NkNative.keyedAdd(h, 1, k, v, val, off, dat));
        byte[] stats = NkNative.keyedFinish(h, 4 << 20, rows, tombstones);
        return new Object[] {h, cleanup, stats};
      } catch (Throwable e) {
        cleanup.run();
        throw e;
      }
    }

    @Override
    public Iterator<InternalRow> call(Iterator<InternalRow> input) throws Exception {
      Object[] r = run(input);
      return new Output((Long) r[0], (Runnable) r[1]);
    }

    Iterator<byte[]> stats(Iterator<InternalRow> input) throws Exception {
      Object[] r = run(input);
      ((Runnable) r[1]).run();
      return Collections.singletonList((byte[]) r[2]).iterator();
    }

    /** Decodes the native chunks (see KeyedChunkSink in nkdiff_jni.cpp) into rows. */
    final class Output implements Iterator<InternalRow> {
      final long h;
      final Runnable cleanup;
      ByteBuffer buf;
      boolean done = false;
      final int[][] cols = new int[3][];  // input columns of each role, in order
      final UTF8String[] opNames = new UTF8String[128];
      final UTF8String[] compareNames;

      Output(long h, Runnable cleanup) {
        this.h = h;
        this.cleanup = cleanup;
        int[] cnt = new int[3];
        for (int r : p.roles) cnt[r]++;
        for (int k = 0; k < 3; k++) cols[k] = new int[cnt[k]];
        int[] at = new int[3];
        for (int i = 0; i < p.roles.length; i++) cols[p.roles[i]][at[p.roles[i]]++] = i;
        for (char c : new char[] {'I', 'U', 'D'}) opNames[c] = UTF8String.fromString(String.valueOf(c));
        opNames['L'] = UTF8String.fromString("XL");
        opNames['R'] = UTF8String.fromString("XR");
        compareNames = new UTF8String[cols[1].length];
        for (int i = 0; i < cols[1].length; i++) compareNames[i] = UTF8String.fromString(p.names[cols[1][i]]);
      }

      @Override
      public boolean hasNext() {
        while (!done && (buf == null || !buf.hasRemaining())) {
          byte[] c = NkNative.keyedNextChunk(h);
          if (c == null) {
            done = true;
            cleanup.run();
          } else {
            buf = ByteBuffer.wrap(c).order(ByteOrder.LITTLE_ENDIAN);
          }
        }
        return !done;
      }

      @Override
      public InternalRow next() {
        if (!hasNext()) throw new NoSuchElementException();
        int n = p.kinds.length;
        Object[] out = new Object[n + 3];
        out[0] = opNames[buf.get()];
        out[1] = buf.getLong();
        int nch = buf.getInt();
        if (nch > 0) {
          StringBuilder sb = new StringBuilder();
          for (int i = 0; i < nch; i++) {
            if (i > 0) sb.append(',');
            sb.append(compareNames[buf.getInt()]);
          }
          out[2] = UTF8String.fromString(sb.toString());
        }
        int[] len = {buf.getInt(), buf.getInt(), buf.getInt()};
        for (int k = 0; k < 3; k++) {
          if (len[k] == 0) continue;  // tombstone: values left NULL
          for (int i : cols[k]) out[i + 3] = ColumnBatch.readValue(buf, p.kinds[i], p.types[i], p.prec[i], p.scale[i]);
        }
        return new GenericInternalRow(out);
      }
    }
  }
}
