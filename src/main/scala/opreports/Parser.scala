package opreports

//import com.datastax.spark.connector.{CassandraRow, SelectableColumnRef}
import com.twitter.util.Eval
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import com.datastax.spark.connector._
import scala.util.parsing.json.JSON

import org.apache.spark.SparkContext._
import com.datastax.spark.connector._

/**
* Created by jimlu on 5/27/15.
*/
object Parser extends Serializable {
  val evaluate = new Eval with Serializable
//  val sc = Constants.sc

  //may prefer lazy
val tags = Adhoc.tags
val pages = Adhoc.pages
//  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(2500)
//  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500)
//  def parse(ql:List[Composite]):Array[Product] = {
  def parse(ql:List[Composite]) = {

    ql foreach { c =>
      val tags_cols = c.tags.split(",").toSeq.map(ColumnName(_).asInstanceOf[SelectableColumnRef])
      val pages_cols = c.pages.split(",").toSeq.map(ColumnName(_).asInstanceOf[SelectableColumnRef])
      val result = parse(c.rt, tags_cols, pages_cols).collect
      println("save result logic")
    }
  }

  private def parse(t:Tree, tag_row:CassandraRow, page_row:CassandraRow, variables: Map[String,String]):Boolean = {
    t match {
      case c:Constraint => {
        val bi = c.bi
        val value = c.value
        val str:String = c.colVar match {

          case "tags" => tag_row.getString(c.name);//watch out if this returns Null or None
          case "pages" => page_row.getString(c.name);
          case "variables" => variables.get(c.name) match {
            case Some(s) => s
            case None => return false
            }
        }
        evaluate[Boolean](s""" "$str" $bi "$value" """)
      }
      case aot:AndOrTree => aot.logic match {
        case "and" => parse(aot.left, tag_row, page_row, variables) && parse(aot.right, tag_row, page_row, variables)
        case "or" =>  parse(aot.left, tag_row, page_row, variables) || parse(aot.right, tag_row, page_row, variables)
      }
    }
  }

  private def parse(rt:RunTree, tags_cols:Seq[SelectableColumnRef], pages_cols:Seq[SelectableColumnRef]):RDD[Product] = rt match {
    case sr:SingleRun => {
      val stags = tags.where("audit_run_id=?", sr.run_id).select(tags_cols:_*).keyBy(x=>x.getString("page_id"))
      val spages = pages.where("audit_run_id=?", sr.run_id).select(pages_cols:_*).keyBy(x=>x.getString("id"))
      stags.join(spages).map(x=>(x._1,(x._2._1, x._2._2, JSON.parseFull(x._2._1.getString("variables")).get.asInstanceOf[Map[String, String]])))
        .filter(x=>parse(sr.t, x._2._1, x._2._2, x._2._3)) //map to (CassandraRow, CassandraRow) to return, then sortBy
        .map(x=>(x._2._1.getString("account"), x._2._2.getString("url")))
    }
    case mr:MultiRun => mr.logic match {
      case "and" => parse(mr.left, tags_cols, pages_cols).intersection(parse(mr.right, tags_cols, pages_cols))
      case "or"  => parse(mr.left, tags_cols, pages_cols).union(parse(mr.right, tags_cols, pages_cols))
    }
  }
}
