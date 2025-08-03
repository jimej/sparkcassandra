///**
//* Created by jimlu on 5/21/15.
//*/
//
//import org.apache.spark.rdd.RDD
//import org.apache.spark.{SparkContext, SparkConf}
//import spray.json._
//import DefaultJsonProtocol._
//
//import com.datastax.spark.connector._
////import org.apache.spark._
//import java.io._
//import scala.util.parsing.json._
//import org.apache.spark.SparkContext._
//import com.twitter.util.Eval
//
//abstract class Tree
//case class AndOrTree(logic:String, left:Tree, right:Tree) extends Tree
//case class Constraint(colVar:String, name:String, bi:String, value:String) extends Tree
//
//sealed abstract class RunTree
//case class SingleRun(run_id:Int, t:Tree) extends RunTree //case class SingleRun(run_id:Int, aot:AndOrTree) extends RunTree
//case class MultiRun(logic:String, left:RunTree, right:RunTree) extends RunTree
//
//case class Composite(tags:String, pages:String, rt:RunTree)
//
//object MyJsonProtocol extends DefaultJsonProtocol {
//  implicit object TreeJsonFormat extends RootJsonFormat[Tree] {
//    def write(t:Tree) = t match {
//      case con:Constraint => con.toJson
//      case aot:AndOrTree => aot.toJson
//    }
//    def read(value:JsValue) = value match {
//      case obj:JsObject if obj.fields.contains("logic") => value.convertTo[AndOrTree]
//      case obj:JsObject => value.convertTo[Constraint]
//    }
//  }
//  implicit val constraintFormat=jsonFormat4(Constraint)
//  implicit val andOrTreeFormat=jsonFormat3(AndOrTree)
//
//  implicit object RunTreeJsonFormat extends RootJsonFormat[RunTree] {
//    def write(rt:RunTree) = rt match {
//      case sr:SingleRun => sr.toJson
//      case mr:MultiRun => mr.toJson
//    }
//    def read(value:JsValue) = value match {
//      case obj:JsObject if obj.fields.contains("logic") => value.convertTo[MultiRun]
//      case obj:JsObject => value.convertTo[SingleRun]
//    }
//  }
//  implicit val singleRunFormat=jsonFormat2(SingleRun)
//  implicit val multiRunFormat=jsonFormat3(MultiRun)
//
//  implicit val compositeFormat=jsonFormat3(Composite)
//}
//val test = AndOrTree("or", Constraint("column","x",">","1"), AndOrTree("and", Constraint("variable", "m","=","2"), Constraint("column","s","is","set")))
//import MyJsonProtocol._;
//val json = test.toJson
//val t = json.convertTo[Tree]
//def func(tr:Tree) = tr match { case aot:AndOrTree => println("and or tree"); case c:Constraint => println("constraint"); case _ =>println("no such case")};
//val sr1:SingleRun=SingleRun(20, test)
//val sr2:SingleRun=SingleRun(30, test);
//val mr=MultiRun("and", sr1, MultiRun("or",sr1,sr2))
//val compo_s=Composite("page_id","tag_id",sr1)
//val compo_m=Composite("","page",mr)
//def runType(rt:RunTree) = rt match{case sr:SingleRun => println("single run"); case mr:MultiRun => println("multi run")};
//
//
//val conf = new SparkConf(true).set("spark.cassandra.connection.host", "10.2.1.55").setAppName("spark reports").setMaster("local")
//val sc = new SparkContext(conf)
//object Parser {
//
//  val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(2500)
//  val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500)
//  val evaluate = new Eval
//  def parse(c:Composite, sc:SparkContext):Array[(String,String)] = {
//
////    val tags = sc.cassandraTable("observepoint_leveled", "tags").limit(2500)
////    val pages = sc.cassandraTable("observepoint_leveled", "pages").limit(2500)
////    val fields:String = c.result
//
////    val evaluate = new Eval
//    c.rt match {
//      case sr:SingleRun => {
//        val stags = tags.where("audit_run_id=?", sr.run_id).select(c.tags.split(",").asInstanceOf[SelectableColumnRef]).keyBy(x=>x.getString("page_id"))
//        val spages = pages.where("audit_run_id=?", sr.run_id)/*.select(c.pages)*/.keyBy(x=>x.getString("id"))
//        stags.join(spages).map(x=>(x._1,(x._2._1, x._2._2, JSON.parseFull(x._2._1.getString("variables")).get.asInstanceOf[Map[String, String]])))
//          .filter(x=>evaluate[Boolean] (parse(sr.t, x._2._1, x._2._2, x._2._3)))
//          .map(x=>(x._2._1.getString("account"), x._2._2.getString("url")))
//          //.collect
//      }
//      case mr:MultiRun => mr.logic match {
//        case "and" => parse(mr.left)//Array(("and", "and"))
//        case "or" => //Array(("or", "or"))
//      }
//    }
//  }
//
//  def parse(t:Tree, tag_row:CassandraRow, page_row:CassandraRow, variables: Map[String,String]):String = {
//    t match {
//      case c:Constraint => {
//        val bi = c.bi
//        val value = c.value
//        c.colVar match {
//
//          case "tags" => val temp =  tag_row.getString(c.name);s""" "$temp" + $bi + "$value" """
//          case "pages" => val temp = page_row.getString(c.name); s""" "$temp" + $bi + "$value" """
//          case "variables" => val temp = variables.get(c.name).get; s""" "$temp" + $bi + "$value" """
//        }
//      }
//      case aot:AndOrTree => aot.logic match {
//        case "and" => "(" + parse(aot.left, tag_row, page_row, variables) + ") && (" + parse(aot.right, tag_row, page_row, variables) + ")"
//        case "or" => "(" + parse(aot.left, tag_row, page_row, variables) + ") || (" + parse(aot.right, tag_row, page_row, variables) + ")"
//      }
//    }
//  }
//
//
//  def parse(rt:RunTree, tags_cols:SelectableColumnRef, pages_cols:SelectableColumnRef):RDD[Tuple2[String, String]] = rt match {
//    case sr:SingleRun => {
//      val stags = tags.where("audit_run_id=?", sr.run_id).select(tags_cols).keyBy(x=>x.getString("page_id"))
//      val spages = pages.where("audit_run_id=?", sr.run_id).select(pages_cols).keyBy(x=>x.getString("id"))
//      stags.join(spages).map(x=>(x._1,(x._2._1, x._2._2, JSON.parseFull(x._2._1.getString("variables")).get.asInstanceOf[Map[String, String]])))
//        .filter(x=>evaluate[Boolean] (parse(sr.t, x._2._1, x._2._2, x._2._3)))
//        .map(x=>(x._2._1.getString("account"), x._2._2.getString("url")))
//    }
//    case mr:MultiRun => mr.logic match {
//      case "and" => parse(mr.left, tags_cols, pages_cols).intersection(parse(mr.right, tags_cols, pages_cols))
//      case "or"  => parse(mr.left, tags_cols, pages_cols).union(parse(mr.right, tags_cols, pages_cols))
//    }
//  }
//}
//
