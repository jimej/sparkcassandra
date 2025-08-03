/**
 * Created by jimlu on 4/29/15.
 */

import com.datastax.spark.connector._
import org.apache.spark._
import java.io._
import scala.util.parsing.json._

object PagesAndTags extends App {

  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55")
  val sc = new SparkContext("local", "test", conf)

  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(250000).where("audit_run_id=?", 83463)//83736
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(250000).where("audit_run_id=?", 83463).cache()

  tags.map(x=>(x.getString("account"),x.getString("page_id"), x.getString("variables")))

  //println(tags.groupBy(x=>x.getString("account")).count())

  //println(tags.groupBy(x=>x.getString("account")).first)

//  println(tags.map(x=>(x.getString("account"),x.getString("page_id"), x.getString("variables"))).groupBy(x=>x._1).first())

  val writer = new PrintWriter(new File("output_lg_a.txt"))

  val t0 = System.nanoTime()
  val cached = tags.map(x=>(x.getString("account"),x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String,String]].toList))
      .map(x=>x._3.map(y=>((x._1,y._1),(Set(y._2), Set(x._2)))))
      .map(x=>Map(x:_*)).cache()
  val t1 = System.nanoTime();
      cached.reduce((x,y)=> x ++ y.map{case(m,(n,p))=>m->(n ++ x.getOrElse(m, (Set(), Set()))._1, p ++ x.getOrElse(m, (Set(), Set()))._2)})
      .map(x=>(x._1._1,(x._1._2,(x._2._1,x._2._2))))
      .foreach(x=> {writer.println(x._1); writer.println(x._2._1 + ":" + x._2._2._1.size + "," + x._2._2._2.size )})
  writer.close()

  val t2 = System.nanoTime();
//  val writer1 = new PrintWriter(new File("output_lg_1.txt"))
//  cached.reduce((x,y)=> x ++ y.map{case(m,(n,p))=>m->(n ++ x.getOrElse(m, (Set(), Set()))._1, p ++ x.getOrElse(m, (Set(), Set()))._2)})
//    .map(x=>(x._1._1,(x._1._2,(x._2._1,x._2._2))))
//    .foreach(x=> {writer.println(x._1); writer.println(x._2._1 + ":" + x._2._2._1.size + "," + x._2._2._2.size )})
//  writer1.close()
//  val t3 = System.nanoTime();

  val nano = 1000000
  println("setup : " + (t1-t0)/nano)
  println("load & compute : " + (t2-t1)/nano)
//  println("second time compute : " + (t3-t2)/nano)

  /*
    setup : 10
    load & compute : 5251873
    second time compute : 4857971
   */
}
