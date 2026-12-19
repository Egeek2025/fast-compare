package io.fastcompare.spark;

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** JNI entry points of libnkdiff_spark.so and how the library is found on an executor. */
final class NkNative {
  private NkNative() {}

  static native long create(int[] types, String spillDir, int partitions);

  static native void add(long h, int side, int rows, Object[] validity, Object[] values, Object[] offsets,
                         Object[] data);

  static native long[] finish(long h, int chunkBytes);

  static native byte[] nextChunk(long h);

  static native void destroy(long h);

  private static volatile boolean loaded = false;

  /**
   * Loads the library once per JVM. Order: system property nkdiff.lib (absolute path), the
   * file shipped with --files (SparkFiles), the copy packed in the jar under
   * native/linux-{x86_64,aarch64}/, then java.library.path.
   */
  static synchronized void load() {
    if (loaded) return;
    String name = "libnkdiff_spark.so";
    String p = System.getProperty("nkdiff.lib");
    if (p != null && new File(p).isFile()) {
      System.load(p);
      loaded = true;
      return;
    }
    try {
      String f = org.apache.spark.SparkFiles.get(name);
      if (new File(f).isFile()) {
        System.load(f);
        loaded = true;
        return;
      }
    } catch (Throwable ignored) {
      // no SparkContext files here
    }
    String arch = System.getProperty("os.arch");
    String dir = (arch.equals("aarch64") || arch.equals("arm64")) ? "linux-aarch64" : "linux-x86_64";
    try (InputStream in = NkNative.class.getResourceAsStream("/native/" + dir + "/" + name)) {
      if (in != null) {
        Path tmp = Files.createTempFile("nkdiff_spark", ".so");
        Files.copy(in, tmp, StandardCopyOption.REPLACE_EXISTING);
        tmp.toFile().deleteOnExit();
        System.load(tmp.toString());
        loaded = true;
        return;
      }
    } catch (java.io.IOException e) {
      throw new RuntimeException("cannot extract " + name + " from the jar", e);
    }
    System.loadLibrary("nkdiff_spark");
    loaded = true;
  }
}
