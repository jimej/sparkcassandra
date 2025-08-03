import com.datastax.driver.core.Cluster
import scala.collection.JavaConverters._
import scala.util.matching.Regex
import scala.util.parsing.json.JSON

/**
 * Created by jimlu on 4/30/15.
 */
object ScalaCassandra {
  def main(args: Array[String]) {
    // variables
    val node = "127.0.0.1";
    val keyspace = "observepoint_leveled";
    val nanotoms = 1000000

    // connect to cassandra
    println("Connecting");
    val cluster = Cluster.builder().addContactPoint(node).build();
    val session = cluster.connect(keyspace);
    println("Connected");
    // query pages
    var t0 = System.nanoTime()
    val pageresults = session.execute("select * from pages where audit_run_id = 83736").all().asScala;//83463
    val pages = pageresults.foldLeft(List[String]()) { (pages, row) =>pages :+ row.getString("url");}
    var t1 = System.nanoTime()
    println("Query pages: " + (t1 - t0) / nanotoms + "ms (" + pages.size +")")
    // query tags
    t0 = System.nanoTime()
    val tagresults = session.execute("select * from tags where audit_run_id = 83463 limit 200000").all().asScala;
//    val tags = tagresults.foldLeft(List[String]()) { (tags, row) =>tags :+ row.getString("account");}
    val pageAndVars = tagresults.filter(y=>y.getString("account")=="107098409").map(x=>(x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String,String]]))
        .map(x=>x._2.toList.map(y=>(y._1,(Set(y._2), Set(x._1)))))
        .map(z=>Map(z:_*))
        .reduceLeft((x,y) =>x ++ y.map{case(m,(n,p))=>m->(n ++ x.getOrElse(m, (Set(), Set()))._1, p ++ x.getOrElse(m, (Set(), Set()))._2)})
    pageAndVars foreach(z=>println("var: " + z._1 + "\t distinct values: " + z._2._1.size + "\t pages present: " + z._2._2.size))
    t1 = System.nanoTime()
    println("Query tags: " + (t1 - t0) / nanotoms)// + "ms (" + tags.size +")")  //Query tags: 807770


    // find pages matching regex
   t0 = System.nanoTime()
   val m1 = pages.foldLeft(List[String]()) { (pages, url) =>
   if (url.matches(".+privat.+")) { pages :+ url; } else pages}
      t1 = System.nanoTime()
   println("Regex pages: " + (t1 - t0) / nanotoms + "ms")
   // disconnect
   println("Disconnecting");
   cluster.close();
   println("Disconnected");
  }
}