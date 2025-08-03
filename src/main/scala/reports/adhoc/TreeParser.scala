package reports.adhoc

/**
 * Created by jimlu on 6/9/15.
 */
import com.twitter.util.Eval
import org.apache.spark.{SparkContext, SparkConf}
import org.apache.spark.rdd.RDD
import scala.util.parsing.json.JSON
import org.apache.spark.SparkContext._
import com.datastax.spark.connector._
import reports.common._

object TreeParser extends Serializable {
  val evaluate = new Eval with Serializable

  def processQueries(list:List[Composite], acct:String) = {
    list foreach { c =>
      parse(c).saveAsTextFile("hdfs://10.2.1.159:8020/user/test/" + acct + "/" + c.id)
    }
  }
  def parse(c:Composite):RDD[String] = {

    val tag_splits = c.tags.split(";")
    val page_splits = c.pages.split(";")
    val tags_cols = tag_splits(0).split(",").toSeq.map(_.trim)
    val pages_cols = page_splits(0).split(",").toSeq.map(_.trim)
    val variables = c.variables.split(",").toSeq.map(_.trim)
    val tags_sortBy = if(tag_splits.size == 2) tag_splits(1).split(",").toSeq.map(_.trim) else Seq[String]()
    val pages_sortBy = if(page_splits.size == 2) page_splits(1).split(",").toSeq.map(_.trim) else Seq[String]()


    val sc = Main.sc
    val colNames = sc.parallelize(Seq[Seq[String]](tags_cols ++ pages_cols ++ variables)).map(x=>x.mkString("\t"))
    colNames union parse(c.rt, tags_cols, pages_cols, tags_sortBy, pages_sortBy, variables)
  }

  private def parse(t:Tree, tag_row:CassandraRow, page_row:CassandraRow, variables: Map[String,String]):Boolean = {
    t match {
      case c:Constraint => {
        val bi = c.bi
        val value = c.value
        val str = c.colVar match {

          case "tags" => tag_row.getString(c.name);
          case "pages" => page_row.getString(c.name);
          case "variables" => variables.get(c.name) match {
            case Some(s) => s
            case None => return false
          };
        }
        evaluate[Boolean](s""" "$str" $bi "$value" """)
      }
      case aot:AndOrTree => aot.logic match {
        case "and" => parse(aot.left, tag_row, page_row, variables) && parse(aot.right, tag_row, page_row, variables)
        case "or" =>  parse(aot.left, tag_row, page_row, variables) || parse(aot.right, tag_row, page_row, variables)
      }
    }
  }

  private def parse(rt:RunTree, tags_cols:Seq[String], pages_cols:Seq[String], tags_sortBy:Seq[String], pages_sortBy:Seq[String], variables:Seq[String]):RDD[String] = rt match {
    case sr:SingleRun => {
      val sc = Main.sc
      val tags =  sc.cassandraTable("observepoint_leveled", "tags").limit(2500)
      val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500)
      val tags_ColRef = tags_cols.map(ColumnName(_).asInstanceOf[SelectableColumnRef])
      val pages_ColRef = pages_cols.map(ColumnName(_).asInstanceOf[SelectableColumnRef])
      val stags = tags.where("audit_run_id=?", sr.run_id).select(tags_ColRef:_*).keyBy(x=>x.getString("page_id"))
      val spages = pages.where("audit_run_id=?", sr.run_id).select(pages_ColRef:_*).keyBy(x=>x.getString("id"))
      println("code inside single run" + sr.run_id)
      val joined = stags.join(spages).map(x=>(x._1,(x._2._1, x._2._2, JSON.parseFull(x._2._1.getString("variables")).get.asInstanceOf[Map[String, String]])))
        .filter(x=>parse(sr.t, x._2._1, x._2._2, x._2._3))
      val len = tags_sortBy.size + pages_sortBy.size
      import scala.math.Ordering.Implicits.seqDerivedOrdering
      val sorted = joined.sortBy(x=> {
        tags_sortBy.map(x._2._1.getString(_)) ++ pages_sortBy.map(x._2._2.getString(_))
      })
      sorted.map(x=>Seq(tags_cols.map(x._2._1.getString(_)).mkString("\t"), pages_cols.map(x._2._2.getString(_)).mkString("\t"),
        variables.map(x._2._3.get(_).getOrElse("")).mkString("\t")).mkString("\t"))
    }
    case mr:MultiRun => mr.logic match {
      case "and" => parse(mr.left, tags_cols, pages_cols, tags_sortBy, pages_sortBy, variables).intersection(parse(mr.right, tags_cols, pages_cols, tags_sortBy, pages_sortBy, variables))
      case "or"  => parse(mr.left, tags_cols, pages_cols, tags_sortBy, pages_sortBy, variables).union(parse(mr.right, tags_cols, pages_cols, tags_sortBy, pages_sortBy, variables))
    }
  }
}

