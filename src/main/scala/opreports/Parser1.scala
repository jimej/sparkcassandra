package opreports

//import com.datastax.spark.connector.{CassandraRow, SelectableColumnRef}
import com.twitter.util.Eval
import org.apache.spark.{SparkContext, SparkConf}
import org.apache.spark.rdd.RDD
import com.datastax.spark.connector._
import scala.util.parsing.json.JSON

import org.apache.spark.SparkContext._
import com.datastax.spark.connector._

/**
* Created by jimlu on 5/27/15.
*/
object Parser1 extends Serializable {
  //object Parser extends Serializable {
  val evaluate = new Eval with Serializable
  //  val sc = Constants.sc

  //may prefer lazy
  val sc = Adhoc1.sc
  /*val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("spark reports").setMaster("yarn-cluster")
  .set("spark.executor.memory", "384m").set("spark.driver.memory", "384m")
  val sc = new SparkContext(conf) with Serializable
  */
//  val tags =  sc.cassandraTable("observepoint_leveled", "tags").limit(2500) //Adhoc.tags
//  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500) //Adhoc.pages

  def parse(c:Composite):RDD[Product] = {

    val tags_cols = c.tags.split(",").toSeq.map(ColumnName(_).asInstanceOf[SelectableColumnRef])
    val pages_cols = c.pages.split(",").toSeq.map(ColumnName(_).asInstanceOf[SelectableColumnRef])
    println(parse(c.rt, tags_cols, pages_cols).first)
    parse(c.rt, tags_cols, pages_cols)
  }

  private def parse(t:Tree, tag_row:CassandraRow, page_row:CassandraRow, variables: Map[String,String]):Boolean = {
    t match {
      case c:Constraint => {
        val bi = c.bi
        val value = c.value
        println("code inside ===========================================================")
        val str = c.colVar match {

          case "tags" => tag_row.getString(c.name);
          case "pages" => page_row.getString(c.name);
          case "variables" => variables.get(c.name).get;
        }
        evaluate[Boolean](s""" "$str" $bi "$value" """)
      }
      case aot:AndOrTree => aot.logic match {
        case "and" => parse(aot.left, tag_row, page_row, variables) && parse(aot.right, tag_row, page_row, variables)
        case "or" =>  parse(aot.left, tag_row, page_row, variables) || parse(aot.right, tag_row, page_row, variables)
      }
    }
  }

  lazy val tryparse:Function1[Tuple4[Tree,CassandraRow,CassandraRow, Map[String,String]],Boolean]=(a:Tuple4[Tree,CassandraRow,CassandraRow, Map[String,String]]) => {
    a._1 match {
      case c:Constraint => {
        val bi = c.bi
        val value = c.value
        println("code inside ===========================================================")
        val str = c.colVar match {

          case "tags" => a._2.getString(c.name);
          case "pages" => a._3.getString(c.name);
          case "variables" => a._4.get(c.name).get;
        }
        evaluate[Boolean](s""" "$str" $bi "$value" """)
      }
      case aot:AndOrTree => aot.logic match {
        case "and" => tryparse((aot.left, a._2, a._3, a._4)) && tryparse((aot.right, a._2, a._3, a._4))
        case "or" =>  tryparse((aot.left, a._2, a._3, a._4)) || tryparse((aot.right, a._2, a._3, a._4))
      }
    }
  }

  private def parse(rt:RunTree, tags_cols:Seq[SelectableColumnRef], pages_cols:Seq[SelectableColumnRef]):RDD[Product] = rt match {
    case sr:SingleRun => {
      val tags =  sc.cassandraTable("observepoint_leveled", "tags").limit(2500).cache//Adhoc.tags
      val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500).cache

      val stags = tags.where("audit_run_id=?", sr.run_id).select(tags_cols:_*).keyBy(x=>x.getString("page_id"))
      val spages = pages.where("audit_run_id=?", sr.run_id).select(pages_cols:_*).keyBy(x=>x.getString("id"))
      println("code inside single run" + sr.run_id)
      stags.join(spages).cache.map(x=>(x._1,(x._2._1, x._2._2, JSON.parseFull(x._2._1.getString("variables")).get.asInstanceOf[Map[String, String]])))
        .filter(x=>parse(sr.t, x._2._1, x._2._2, x._2._3))
        .map(x=>(x._2._1.getString("account"), x._2._2.getString("url")))
    }
    case mr:MultiRun => mr.logic match {
      case "and" => parse(mr.left, tags_cols, pages_cols).intersection(parse(mr.right, tags_cols, pages_cols))
      case "or"  => parse(mr.left, tags_cols, pages_cols).union(parse(mr.right, tags_cols, pages_cols))
    }
  }
}
