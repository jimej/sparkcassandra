/**
 * Created by jimlu on 5/1/15.
 */

import com.datastax.spark.connector._
import org.apache.spark._
import java.io._
import scala.util.parsing.json._
import org.apache.spark.SparkContext._

object LogicQueries extends App {
  val conf = new SparkConf(true).set("spark.cassandra.connection.host", "127.0.0.1")
  val sc = new SparkContext("local", "test", conf)

  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(250000).where("audit_run_id=?", 83736).filter(x=>x.getString("account")== "UA-12825753-21")
  val tags_filtered = tags.filter(x=>x.getInt("duplicate") > 1 || x.getBoolean("valid")).cache()
  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(250000).where("audit_run_id=?", 83736).map(x=>(x.getString("id"), x)).cache()

  //find all accounts with conditions
  //find all variables with conditions
  //find all pages with conditions: variables; load time; jserrors; tags with duplicates, multiples etc.

  //find all accounts
  val keys = tags.groupBy(x=>x.getString("account")).keys.collect()
  println(keys.foldLeft("")((x,y) => x + "," +y))
  //find all pages
  val pages_ct = pages.keys
  println(pages_ct.count) //why 60 records with only 28 pages?


  println(tags_filtered.count())
  val grouped = tags.map(x => (x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String,String]]))
      .flatMap(x=>x._2.toList.map(y=> (y._1, (Set(y._2), Set(x._1)))))
      .reduceByKey((x,y)=>(x._1 ++ y._1, x._2 ++ y._2)).collect()
  grouped foreach(x=>println("var: " + x._1 + "\t #values: " + x._2._1.size + "\t #pages: " + x._2._2.size))

  tags.map(x=>(x.getString("page_id"), x)).leftOuterJoin(pages).map(x=>(x._1, x._2._1.getString("variables"), x._2._2.get.getString("url"))).collect() foreach (x=>println(x))

  //find all pages with jsErrors or corresponding to variable which has at least 2 values
  println("condition on column family tags OR condition on column family pages")
  val tags_mapped = tags.map(x => (x.getString("page_id"), JSON.parseFull(x.getString("variables")).get.asInstanceOf[Map[String,String]])).cache()
  val tags_limited = tags_mapped
                     .leftOuterJoin(pages)
                     .map(x=>((x._1, x._2._2.get.getString("url")), x._2._1))
                     .flatMap(x=>x._2.toList.map(y=>(y._1,(Set(y._2), Set(x._1)))))
                     .reduceByKey((x,y)=>(x._1 ++ y._1, x._2 ++ y._2))
                     .filter(x=>x._2._1.size ==1).map(x=>x._2._2).cache
  val pages_filtered = pages.filter(x=>x._2.getInt("js_errors")>=1)
  val pages_limited = tags_mapped.join(pages_filtered)
//                     .filter(x=> x._2 != None)
                     .map(x =>((x._1, x._2._2.getString("url")), x._2._1))
                     .flatMap(x=>x._2.toList.map(y=>(y._1,(Set(y._2), Set(x._1)))))
                     .reduceByKey((x,y)=>(x._1 ++ y._1, x._2 ++ y._2)).map(x=>x._2._2).cache
  val result = tags_limited.union(pages_limited).reduce((x,y)=> x++y)
                   result.foreach (x=>println(x))

  println(tags_limited.reduce((x,y)=> x++y).size + "+" +  pages_limited.reduce((x,y)=>x++y).size + ">=" + result.size)


}
