package io.fastcompare.spark;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Stream;

import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.rdd.RDD;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.ByteType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.FloatType;
import org.apache.spark.sql.types.IntegerType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.ShortType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampNTZType;
import org.apache.spark.sql.types.TimestampType;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.types.UTF8String;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.isnan;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;

/**
 * Multiset diff of two DataFrames with the same columns and no primary key, run distributed:
 * Spark shuffles the rows of both sides by a hash of all columns, and in every shuffle
 * partition nkdiff (C++, via JNI) cancels left copies against right copies.
 *
 * <p>Result: one row per distinct differing row, with {@code _side} ("left" or "right": the
 * side that has the extra copies), {@code _count} (how many extra copies) and the compared
 * columns. Same rules as fastcmp: NULL equals NULL, -0.0 equals 0.0 (output as 0.0), every
 * NaN equals every NaN.
 *
 * <pre>
 *   Dataset&lt;Row&gt; d = NkDiff.diff(left.drop("dt", "etl_time"), right.drop("dt", "etl_time"), 200);
 * </pre>
 */
public final class NkDiff {
  private NkDiff() {}

  // nkdiff::Type codes
  static final int T_INT64 = 1, T_INT32 = 2, T_FLOAT64 = 3, T_STRING = 4, T_BOOL = 5;
  // how a column is read from / written to Spark's internal rows
  static final int K_LONG = 0, K_INT = 1, K_SHORT = 2, K_BYTE = 3, K_DOUBLE = 4, K_FLOAT = 5, K_BOOL = 6,
      K_STRING = 7, K_BINARY = 8, K_DATE = 9, K_TS = 10, K_DEC = 11;

  /** Diff with partitions kept in executor memory. */
  public static Dataset<Row> diff(Dataset<Row> left, Dataset<Row> right, int numPartitions) {
    return diff(left, right, numPartitions, null, 16);
  }

  /**
   * @param numPartitions   shuffle partitions; each one is diffed by one task
   * @param spillDir        null: keep a task's rows in native memory; otherwise a local
   *                        directory on every executor where each task spills its rows
   * @param nativePartitions sub-partitions inside a task (power of two); only one is held
   *                        in a hash table at a time
   */
  public static Dataset<Row> diff(Dataset<Row> left, Dataset<Row> right, int numPartitions, String spillDir,
                                  int nativePartitions) {
    StructType ls = left.schema(), rs = right.schema();
    if (ls.fields().length != rs.fields().length) {
      throw new IllegalArgumentException("left has " + ls.fields().length + " columns, right has "
          + rs.fields().length);
    }
    int n = ls.fields().length;
    int[] kinds = new int[n], types = new int[n], prec = new int[n], scale = new int[n];
    Column[] lc = new Column[n + 1], rc = new Column[n + 1];
    Column[] keys = new Column[n];
    List<StructField> outFields = new ArrayList<>();
    outFields.add(DataTypes.createStructField("_side", DataTypes.StringType, false));
    outFields.add(DataTypes.createStructField("_count", DataTypes.LongType, false));
    for (int i = 0; i < n; i++) {
      StructField a = ls.fields()[i], b = rs.fields()[i];
      if (!a.name().equalsIgnoreCase(b.name()) || !a.dataType().equals(b.dataType())) {
        throw new IllegalArgumentException("column " + i + " differs: left " + a.name() + " "
            + a.dataType().simpleString() + ", right " + b.name() + " " + b.dataType().simpleString());
      }
      DataType t = a.dataType();
      int k = kindOf(t);
      if (k < 0) {
        throw new IllegalArgumentException("column " + a.name() + ": type " + t.simpleString()
            + " is not supported (nested types and DECIMAL wider than 18 digits are not)");
      }
      if (k == K_DEC) {
        prec[i] = ((DecimalType) t).precision();
        scale[i] = ((DecimalType) t).scale();
      }
      kinds[i] = k;
      types[i] = typeOf(k);
      lc[i] = normalize(left.col(quote(a.name())), k).as("c" + i);
      rc[i] = normalize(right.col(quote(b.name())), k).as("c" + i);
      keys[i] = col("c" + i);
      outFields.add(DataTypes.createStructField(a.name(), t, true));
    }
    lc[n] = lit(0).as("_nk_side");
    rc[n] = lit(1).as("_nk_side");
    Dataset<Row> both = left.select(lc).unionAll(right.select(rc)).repartition(numPartitions, keys);

    RDD<InternalRow> rows = toRdd(both);
    PartitionDiff fn = new PartitionDiff(kinds, types, prec, scale, spillDir, nativePartitions);
    JavaRDD<InternalRow> out = JavaRDD.fromRDD(rows, scala.reflect.ClassTag$.MODULE$.apply(InternalRow.class))
        .mapPartitions(fn);
    return internalCreateDataFrame(left, out.rdd(), DataTypes.createStructType(outFields));
  }

  /** How a Spark type is read and written, or -1 when it is not supported. */
  static int kindOf(DataType t) {
    if (t instanceof LongType) return K_LONG;
    if (t instanceof IntegerType) return K_INT;
    if (t instanceof ShortType) return K_SHORT;
    if (t instanceof ByteType) return K_BYTE;
    if (t instanceof DoubleType) return K_DOUBLE;
    if (t instanceof FloatType) return K_FLOAT;
    if (t instanceof BooleanType) return K_BOOL;
    if (t instanceof StringType) return K_STRING;
    if (t instanceof BinaryType) return K_BINARY;
    if (t instanceof DateType) return K_DATE;
    if (t instanceof TimestampType || t instanceof TimestampNTZType) return K_TS;
    if (t instanceof DecimalType && ((DecimalType) t).precision() <= 18) return K_DEC;
    return -1;
  }

  /** nkdiff::Type code of a kind. */
  static int typeOf(int k) {
    return (k == K_LONG || k == K_TS || k == K_DEC) ? T_INT64
        : (k == K_DOUBLE || k == K_FLOAT) ? T_FLOAT64
        : (k == K_BOOL) ? T_BOOL
        : (k == K_STRING || k == K_BINARY) ? T_STRING : T_INT32;
  }

  /** Equal values must shuffle to the same partition, so -0.0 and NaN payloads are made canonical first. */
  static Column normalize(Column c, int kind) {
    if (kind != K_DOUBLE && kind != K_FLOAT) return c;
    Column d = c.cast("double");
    return when(isnan(d), lit(Double.NaN)).when(d.equalTo(lit(0.0)), lit(0.0)).otherwise(d);
  }

  static String quote(String name) {
    return "`" + name.replace("`", "``") + "`";
  }

  @SuppressWarnings("unchecked")
  static RDD<InternalRow> toRdd(Dataset<Row> ds) {
    try {
      Object qe = ds.getClass().getMethod("queryExecution").invoke(ds);
      return (RDD<InternalRow>) qe.getClass().getMethod("toRdd").invoke(qe);
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException("cannot get the physical rows of the input", e);
    }
  }

  @SuppressWarnings("unchecked")
  static Dataset<Row> internalCreateDataFrame(Dataset<Row> any, RDD<InternalRow> rdd, StructType schema) {
    Object session = any.sparkSession();
    for (Method m : session.getClass().getMethods()) {
      if (m.getName().equals("internalCreateDataFrame") && m.getParameterCount() == 3) {
        try {
          return (Dataset<Row>) m.invoke(session, rdd, schema, false);
        } catch (ReflectiveOperationException e) {
          throw new RuntimeException("cannot create the result DataFrame", e);
        }
      }
    }
    throw new IllegalStateException("this Spark version has no SparkSession.internalCreateDataFrame");
  }

  /** Runs in one task: feeds its shuffle partition to nkdiff and returns the differing rows. */
  static final class PartitionDiff implements FlatMapFunction<Iterator<InternalRow>, InternalRow>, Serializable {
    private static final long serialVersionUID = 1L;
    final int[] kinds, types, prec, scale;
    final String spillDir;
    final int nativePartitions;

    PartitionDiff(int[] kinds, int[] types, int[] prec, int[] scale, String spillDir, int nativePartitions) {
      this.kinds = kinds;
      this.types = types;
      this.prec = prec;
      this.scale = scale;
      this.spillDir = spillDir;
      this.nativePartitions = nativePartitions;
    }

    @Override
    public Iterator<InternalRow> call(Iterator<InternalRow> input) throws Exception {
      NkNative.load();
      Path dir = null;
      if (spillDir != null) {
        Path base = Paths.get(spillDir);
        Files.createDirectories(base);
        dir = Files.createTempDirectory(base, "nkdiff-");
      }
      final long h = NkNative.create(types, dir == null ? null : dir.toString(), nativePartitions);
      final Path spill = dir;
      final boolean[] freed = {false};
      Runnable cleanup = () -> {
        synchronized (freed) {
          if (!freed[0]) {
            freed[0] = true;
            NkNative.destroy(h);
            if (spill != null) deleteTree(spill);
          }
        }
      };
      TaskContext tc = TaskContext.get();
      if (tc != null) tc.addTaskCompletionListener((org.apache.spark.util.TaskCompletionListener) ctx -> cleanup.run());
      try {
        ColumnBatch[] side = {new ColumnBatch(kinds, types, prec, scale), new ColumnBatch(kinds, types, prec, scale)};
        int n = kinds.length;
        while (input.hasNext()) {
          InternalRow r = input.next();
          int s = r.getInt(n);
          ColumnBatch b = side[s];
          b.append(r);
          if (b.full()) b.flush((rows, v, val, off, dat) -> NkNative.add(h, s, rows, v, val, off, dat));
        }
        side[0].flush((rows, v, val, off, dat) -> NkNative.add(h, 0, rows, v, val, off, dat));
        side[1].flush((rows, v, val, off, dat) -> NkNative.add(h, 1, rows, v, val, off, dat));
        NkNative.finish(h, 4 << 20);
      } catch (Throwable e) {
        cleanup.run();
        throw e;
      }
      return new Output(h, cleanup);
    }

    static void deleteTree(Path p) {
      try (Stream<Path> s = Files.walk(p)) {
        s.sorted(Comparator.reverseOrder()).forEach(x -> x.toFile().delete());
      } catch (IOException ignored) {
        // best effort
      }
    }

    /** Decodes the native result chunks ([side][count][len][encoded row] records) into rows. */
    final class Output implements Iterator<InternalRow> {
      final long h;
      final Runnable cleanup;
      ByteBuffer buf;
      boolean done = false;
      final UTF8String leftName = UTF8String.fromString("left"), rightName = UTF8String.fromString("right");

      Output(long h, Runnable cleanup) {
        this.h = h;
        this.cleanup = cleanup;
      }

      @Override
      public boolean hasNext() {
        while (!done && (buf == null || !buf.hasRemaining())) {
          byte[] c = NkNative.nextChunk(h);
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
        int n = kinds.length;
        Object[] out = new Object[n + 2];
        out[0] = buf.get() == 0 ? leftName : rightName;
        out[1] = buf.getLong();
        buf.getInt();  // encoded length; the columns below consume exactly that many bytes
        for (int i = 0; i < n; i++) out[i + 2] = ColumnBatch.readValue(buf, kinds[i], types[i], prec[i], scale[i]);
        return new GenericInternalRow(out);
      }
    }
  }
}
