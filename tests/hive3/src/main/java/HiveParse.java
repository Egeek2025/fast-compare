import org.apache.hadoop.hive.ql.parse.*;
import java.nio.file.*;
// Parses each statement of a .sql file with Hive 3.1.3's own parser and prints the tree.
public class HiveParse {
  public static void main(String[] a) throws Exception {
    String sql = new String(Files.readAllBytes(Paths.get(a[0])), "UTF-8");
    org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.hive.conf.HiveConf();
    for (String st : sql.split(";")) {
      String s = st.replaceAll("(?m)^--.*$", "").trim();
      if (s.isEmpty()) continue;
      ASTNode n = new ParseDriver().parse(s, null);
      System.out.println("PARSED " + n.toStringTree().substring(0, Math.min(160, n.toStringTree().length())));
    }
  }
}
