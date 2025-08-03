package opreports

/**
 * Created by jimlu on 5/27/15.
 */


import spray.json._

sealed abstract class Tree
case class AndOrTree(logic:String, left:Tree, right:Tree) extends Tree
case class Constraint(colVar:String, name:String, bi:String, value:String) extends Tree

sealed abstract class RunTree
case class SingleRun(run_id:String, t:Tree) extends RunTree
case class MultiRun(logic:String, left:RunTree, right:RunTree) extends RunTree

case class Composite(id:String, tags:String, pages:String, rt:RunTree)  //composite needs id for output file, result_tags, result_pages, sortby columns

case class Account(id:String, email:String)
case class Query(query_list:List[Composite])
case class QueryRoot(queries:Query)

//case class AdhocQuery(queries:List[Composite])

object OpJsonProtocol extends DefaultJsonProtocol {
  implicit object TreeJsonFormat extends RootJsonFormat[Tree] {
    def write(t:Tree) = t match {
      case con:Constraint => con.toJson
      case aot:AndOrTree => aot.toJson
    }
    def read(value:JsValue) = value match {
      case obj:JsObject if obj.fields.contains("logic") => value.convertTo[AndOrTree]
      case obj:JsObject => value.convertTo[Constraint]
    }
  }
  implicit val constraintFormat=jsonFormat4(Constraint)
  implicit val andOrTreeFormat=jsonFormat3(AndOrTree)

  implicit object RunTreeJsonFormat extends RootJsonFormat[RunTree] {
    def write(rt:RunTree) = rt match {
      case sr:SingleRun => sr.toJson
      case mr:MultiRun => mr.toJson
    }
    def read(value:JsValue) = value match {
      case obj:JsObject if obj.fields.contains("logic") => value.convertTo[MultiRun]
      case obj:JsObject => value.convertTo[SingleRun]
    }
  }
  implicit val singleRunFormat = jsonFormat2(SingleRun)
  implicit val multiRunFormat = jsonFormat3(MultiRun)

  implicit val compositeFormat = jsonFormat4(Composite)
  implicit val queryFormat = jsonFormat1(Query)
  implicit val acctFormat = jsonFormat2(Account)
  implicit val queryRootFormat=jsonFormat1(QueryRoot)
//  implicit val queries=jsonFormat1(AdhocQuery)
}

sealed abstract class PreComputedQuery //(queryType:String)
case class FullVendor(queryType:String = "full_vendor", reportId:String, runIds:String, accts:String) extends PreComputedQuery //("fullvendor")
case class SummaryStats(queryType:String = "summary_stats", reportId:String, runId:String) extends PreComputedQuery //("summary")
object PreComputedProtocol extends DefaultJsonProtocol {
  implicit object PreComputed extends RootJsonFormat[PreComputedQuery] {
    def write(q:PreComputedQuery) = q match {
      case full:FullVendor => full.toJson
      case summary:SummaryStats => summary.toJson
    }
    def read(value:JsValue) = value match {
      case obj:JsObject if obj.fields.contains("accts") => value.convertTo[FullVendor]
      case obj:JsObject => value.convertTo[SummaryStats]
    }

  }
  implicit val fullVendorFormat=jsonFormat4(FullVendor)
  implicit val summaryStatsFormat=jsonFormat3(SummaryStats)  //can use {}?
}