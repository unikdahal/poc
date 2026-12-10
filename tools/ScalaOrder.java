import scala.collection.immutable.*;
import scala.Tuple2;
public class ScalaOrder {
  public static void main(String[] a) {
    scala.collection.immutable.Map<Object,Object> m = (scala.collection.immutable.Map) Map$.MODULE$.empty();
    long[] keys = {15,14,13,12,11,10,9,8};
    for (long k : keys) m = (scala.collection.immutable.Map) m.updated(Long.valueOf(k), "x");
    System.out.println(m.keys());
    scala.collection.immutable.Map<Object,Object> s = (scala.collection.immutable.Map) Map$.MODULE$.empty();
    String[] sk = {"alpha","beta","gamma","delta","epsilon","zeta","eta","theta","stdout","stderr"};
    for (String k : sk) s = (scala.collection.immutable.Map) s.updated(k, "x");
    System.out.println(s.keys());
    scala.collection.immutable.Map<Object,Object> im = (scala.collection.immutable.Map) Map$.MODULE$.empty();
    for (int k=0;k<40;k++) im = (scala.collection.immutable.Map) im.updated(Integer.valueOf(k*7), "x");
    System.out.println(im.keys());
    scala.collection.immutable.Map<Object,Object> big = (scala.collection.immutable.Map) Map$.MODULE$.empty();
    for (long k=1000000000000L;k<1000000000040L;k++) big = (scala.collection.immutable.Map) big.updated(Long.valueOf(k), "x");
    System.out.println(big.keys());
  }
}
