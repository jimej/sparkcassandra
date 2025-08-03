package reports.common

/**
 * Created by jimlu on 6/9/15.
 */
import spray.json._

sealed abstract class Tree
case class AndOrTree(logic:String, left:Tree, right:Tree) extends Tree
case class Constraint(colVar:String, name:String, bi:String, value:String) extends Tree

sealed abstract class RunTree
case class SingleRun(run_id:String, t:Tree) extends RunTree
case class MultiRun(logic:String, left:RunTree, right:RunTree) extends RunTree

case class Composite(id:String, tags:String, pages:String, variables:String, rt:RunTree)

case class Account(id:String, email:String)
case class Queries(queries:List[Composite])
case class BatchedQuery(batch:Queries)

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
  implicit val singleRunFormat=jsonFormat2(SingleRun)
  implicit val multiRunFormat=jsonFormat3(MultiRun)

  implicit val acctFormat = jsonFormat2(Account)
  implicit val compositeFormat=jsonFormat5(Composite)
  implicit val queriesFormat=jsonFormat1(Queries)
  implicit val batchedFormat=jsonFormat1(BatchedQuery)
}


sealed abstract class PreComputedQuery
case class FullVendor(queryType:String = "full_vendor", reportId:String, runIds:String, accts:String) extends PreComputedQuery
case class SummaryStats(queryType:String = "summary_stats", reportId:String, runId:String) extends PreComputedQuery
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
