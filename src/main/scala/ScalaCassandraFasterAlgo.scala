import java.io.{File, PrintWriter}

import com.datastax.driver.core.Cluster

import scala.util.parsing.json.JSON
import scala.collection.JavaConverters._

/**
 * Created by jimlu on 5/4/15.
 */
object ScalaCassandraFasterAlgo extends App{
  val node = "10.2.1.55";
  val keyspace = "observepoint_leveled";
  val nanotoms = 1000000

  val start = System.nanoTime()
  val cluster = Cluster.builder().addContactPoint(node).build();
  val session = cluster.connect(keyspace);


  val tagresults = session.execute("select * from tags where audit_run_id = 83463 limit 200000").all().asScala;//83463  //account='UA-12825753-21'
  //find all accounts
  val accounts = tagresults.groupBy(x=>x.getString("account")).keys
  val writer = new PrintWriter(new File("output_83463_remote_scala.txt"))
  accounts foreach {x=>
    val t0 = System.nanoTime()
    val tags_filtered = tagresults.filter(_.getString("account") ==  x)
    writer.println(x)
    println(x)
    val grouped = tags_filtered.map(x => (x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String, String]]))
      .flatMap(x => x._2.toList.map(y => (y._1, (Set(y._2), Set(x._1))))).toList.groupBy(x=>x._1).map(x=>(x._1, x._2.foldLeft((Set[String](),Set[String]()))((x,y)=>(x._1++y._2._1, x._2++y._2._2)))).map(x=>(x._1, (x._2._1.size, x._2._2.size)))
    grouped foreach writer.println
    grouped foreach println
  }
  println("the end")
  writer.close()
  cluster.close()
  val end = System.nanoTime()
  println("total time: " + (end-start)/nanotoms) //local: //remote: 301124
}
