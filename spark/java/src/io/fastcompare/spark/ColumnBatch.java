package io.fastcompare.spark;

import static io.fastcompare.spark.NkDiff.K_BINARY;
import static io.fastcompare.spark.NkDiff.K_BOOL;
import static io.fastcompare.spark.NkDiff.K_BYTE;
import static io.fastcompare.spark.NkDiff.K_DATE;
import static io.fastcompare.spark.NkDiff.K_DEC;
import static io.fastcompare.spark.NkDiff.K_DOUBLE;
import static io.fastcompare.spark.NkDiff.K_FLOAT;
import static io.fastcompare.spark.NkDiff.K_INT;
import static io.fastcompare.spark.NkDiff.K_LONG;
import static io.fastcompare.spark.NkDiff.K_SHORT;
import static io.fastcompare.spark.NkDiff.K_STRING;
import static io.fastcompare.spark.NkDiff.K_TS;
import static io.fastcompare.spark.NkDiff.T_BOOL;
import static io.fastcompare.spark.NkDiff.T_FLOAT64;
import static io.fastcompare.spark.NkDiff.T_INT32;
import static io.fastcompare.spark.NkDiff.T_INT64;

import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * One side's rows of the current batch in nkdiff's columnar layout (types.h): plain
 * primitive arrays handed to the native side with NkNative.add / keyedAdd. Columns
 * 0..n-1 of each InternalRow are read.
 */
final class ColumnBatch {
  static final int BATCH_ROWS = 32768;
  static final int MAX_STRING_BYTES = 16 << 20;

  /** Receives one full batch (see NkNative.add for the array layout). */
  interface Sink {
    void add(int rows, Object[] validity, Object[] values, Object[] offsets, Object[] data);
  }

  final int[] kinds, types, prec, scale;
  int rows = 0, maxData = 0;
  final byte[][] validity;
  final boolean[] hasNull;
  final Object[] values;
  final long[][] offsets;
  final byte[][] data;
  final int[] dataLen;

  ColumnBatch(int[] kinds, int[] types, int[] prec, int[] scale) {
    this.kinds = kinds;
    this.types = types;
    this.prec = prec;
    this.scale = scale;
    int n = kinds.length;
    validity = new byte[n][BATCH_ROWS];
    hasNull = new boolean[n];
    values = new Object[n];
    offsets = new long[n][];
    data = new byte[n][];
    dataLen = new int[n];
    for (int i = 0; i < n; i++) {
      switch (types[i]) {
        case T_INT64: values[i] = new long[BATCH_ROWS]; break;
        case T_INT32: values[i] = new int[BATCH_ROWS]; break;
        case T_FLOAT64: values[i] = new double[BATCH_ROWS]; break;
        case T_BOOL: values[i] = new byte[BATCH_ROWS]; break;
        default:
          offsets[i] = new long[BATCH_ROWS + 1];
          data[i] = new byte[1 << 16];
      }
    }
  }

  boolean full() {
    return rows == BATCH_ROWS || maxData > MAX_STRING_BYTES;
  }

  void append(InternalRow r) {
    final int k = rows;
    for (int i = 0; i < kinds.length; i++) {
      if (r.isNullAt(i)) {
        validity[i][k] = 0;
        hasNull[i] = true;
        if (offsets[i] != null) offsets[i][k + 1] = dataLen[i];
        continue;
      }
      validity[i][k] = 1;
      switch (kinds[i]) {
        case K_LONG: case K_TS: ((long[]) values[i])[k] = r.getLong(i); break;
        case K_DEC: ((long[]) values[i])[k] = r.getDecimal(i, prec[i], scale[i]).toUnscaledLong(); break;
        case K_INT: case K_DATE: ((int[]) values[i])[k] = r.getInt(i); break;
        case K_SHORT: ((int[]) values[i])[k] = r.getShort(i); break;
        case K_BYTE: ((int[]) values[i])[k] = r.getByte(i); break;
        case K_DOUBLE: case K_FLOAT: ((double[]) values[i])[k] = r.getDouble(i); break;
        case K_BOOL: ((byte[]) values[i])[k] = (byte) (r.getBoolean(i) ? 1 : 0); break;
        case K_STRING: {
          UTF8String s = r.getUTF8String(i);
          int len = s.numBytes();
          ensure(i, len);
          s.writeToMemory(data[i], Platform.BYTE_ARRAY_OFFSET + dataLen[i]);
          dataLen[i] += len;
          offsets[i][k + 1] = dataLen[i];
          break;
        }
        default: {  // K_BINARY
          byte[] bin = r.getBinary(i);
          ensure(i, bin.length);
          System.arraycopy(bin, 0, data[i], dataLen[i], bin.length);
          dataLen[i] += bin.length;
          offsets[i][k + 1] = dataLen[i];
        }
      }
      if (offsets[i] != null && dataLen[i] > maxData) maxData = dataLen[i];
    }
    rows++;
  }

  private void ensure(int i, int extra) {
    long need = (long) dataLen[i] + extra;
    if (need > data[i].length) {
      long cap = Math.max(need, (long) data[i].length * 2);
      if (cap > Integer.MAX_VALUE - 16) throw new IllegalStateException("string data too large");
      data[i] = Arrays.copyOf(data[i], (int) cap);
    }
  }

  void flush(Sink sink) {
    if (rows == 0) return;
    Object[] v = new Object[kinds.length];
    for (int i = 0; i < kinds.length; i++) v[i] = hasNull[i] ? validity[i] : null;
    sink.add(rows, v, values, offsets, data);
    rows = 0;
    maxData = 0;
    Arrays.fill(hasNull, false);
    Arrays.fill(dataLen, 0);
  }

  /** Reads one encoded value (tag byte first, encode.h) as Spark's internal representation; null for NULL. */
  static Object readValue(ByteBuffer buf, int kind, int type, int prec, int scale) {
    if (buf.get() == 0) return null;
    switch (type) {
      case T_INT64: {
        long x = buf.getLong();
        return kind == K_DEC ? Decimal.createUnsafe(x, prec, scale) : (Object) x;
      }
      case T_INT32: {
        int x = buf.getInt();
        return kind == K_SHORT ? (Object) (short) x : kind == K_BYTE ? (Object) (byte) x : (Object) x;
      }
      case T_FLOAT64: {
        double x = buf.getDouble();
        return kind == K_FLOAT ? (Object) (float) x : (Object) x;
      }
      case T_BOOL: return buf.get() != 0;
      default: {
        int len = buf.getInt();
        byte[] b = new byte[len];
        buf.get(b);
        return kind == K_BINARY ? b : UTF8String.fromBytes(b);
      }
    }
  }
}
