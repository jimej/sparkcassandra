/**
 * Created by jimlu on 5/5/15.
 */
import java.io.{File, PrintWriter}

import com.datastax.driver.core.Cluster

import scala.util.parsing.json.JSON
import scala.collection.JavaConverters._

object ScalaCassandra_Domain extends App {
  val node = "10.2.1.55";
  val keyspace = "observepoint_leveled";
  val nano = 1000000

  val cluster = Cluster.builder().addContactPoint(node).build();
  val session = cluster.connect(keyspace);

  val tags = session.execute("select page_id, tag_id, variables from tags where audit_run_id = 83736 limit 200000").all().asScala;
  val pages = session.execute("select id, status, url from pages where audit_run_id = 83736 limit 200000").all().asScala;
//   tags foreach(x=> println(x.getString("page_id") + " :: " + x.getUUID("id")))

  val tags_filtered = tags.filter(_.getInt("tag_id")==119).map(row => (row.getString("page_id"), JSON.parseFull(row.getString("variables")).get.asInstanceOf[Map[String, String]])).filter(!_._2.get("cd14").isEmpty).map(x=>x._1) toSet
  val pages_filtered = pages.filter(_.getInt("status")==200).map(row => (row.getString("id"), row.getString("url"))).toList
  val result = pages_filtered.filter(x=>tags_filtered.contains(x._1))

  println(result.length)
  result foreach println
  cluster.close()
}
