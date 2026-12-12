package org.apache.spark.sql.lc

import scala.collection.mutable

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.UnresolvedFunction
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.types.{DataType, StructType}

import Registry.fail

class RunnerExtensions extends (SparkSessionExtensions => Unit) {
  private[lc] def resolve(session: SparkSession, name: String): Binding =
    Registry.resolve(session, name)

  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectParser((session, delegate) => new RunnerParser(name => resolve(session, name), delegate))
    extensions.injectPostHocResolutionRule(_ => ExtractCalls)
    // A global temporary view can carry an already analyzed plan from another session.
    // Validate its resolved bindings too, even if this query contained no runner syntax.
    extensions.injectCheckRule(session => plan => {
      plan.collectWithSubqueries { case e: Evaluate => e.binding }.foreach { binding =>
        if (resolve(session, binding.name) != binding)
          fail("A Python invocation cannot cross tenant or registration boundaries")
      }
    })
    extensions.injectPlannerStrategy(_ => RunnerStrategy)
  }
}

// Keep the module-qualified call away from Spark's catalog lookup. Everything inside
// it is still an ordinary Catalyst expression, including nested invocations.
private final class RunnerParser(resolve: String => Binding, delegate: ParserInterface)
    extends ParserInterface {
  private def plain(f: UnresolvedFunction): Boolean =
    !f.isDistinct && f.filter.isEmpty && !f.ignoreNulls

  private val replace: PartialFunction[Expression, Expression] = {
    case f: UnresolvedFunction if f.nameParts.size == 1 &&
        f.nameParts.head.equalsIgnoreCase("lc_python_runner") =>
      f.arguments.headOption match {
        case Some(inner: UnresolvedFunction) if inner.nameParts.size == 2 &&
            inner.nameParts.forall(_.matches("[a-zA-Z_][a-zA-Z0-9_]*")) && plain(f) && plain(inner) =>
          Call(resolve(inner.nameParts.mkString(".")), inner.arguments.size,
            inner.arguments ++ f.arguments.tail)
        case _ => fail("Expected lc_python_runner(module.function(args...), keys...)")
      }
  }

  override def parsePlan(sql: String): LogicalPlan =
    delegate.parsePlan(sql).transformAllExpressionsWithSubqueries(replace)
  override def parseQuery(sql: String): LogicalPlan =
    delegate.parseQuery(sql).transformAllExpressionsWithSubqueries(replace)
  override def parseExpression(sql: String): Expression = delegate.parseExpression(sql).transformDown(replace)
  override def parseTableIdentifier(sql: String): TableIdentifier = delegate.parseTableIdentifier(sql)
  override def parseFunctionIdentifier(sql: String): FunctionIdentifier = delegate.parseFunctionIdentifier(sql)
  override def parseMultipartIdentifier(sql: String): Seq[String] = delegate.parseMultipartIdentifier(sql)
  override def parseTableSchema(sql: String): StructType = delegate.parseTableSchema(sql)
  override def parseDataType(sql: String): DataType = delegate.parseDataType(sql)
}

private case class Call(binding: Binding, argc: Int, children: Seq[Expression])
    extends Expression with Unevaluable {
  override def dataType: DataType = binding.spec.output
  override def nullable: Boolean = false
  override def prettyName: String = "lc_python_runner"
  override protected def withNewChildrenInternal(next: IndexedSeq[Expression]): Call = copy(children = next)
}

private[lc] case class Evaluate(
    binding: Binding, args: Seq[Attribute], keys: Seq[Attribute],
    pass: Seq[Attribute], result: Attribute, child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = pass :+ result
  override def producedAttributes: AttributeSet = AttributeSet(result)
  override protected def withNewChildInternal(next: LogicalPlan): Evaluate = copy(child = next)
}

private object ExtractCalls extends Rule[LogicalPlan] {
  private def contains(expr: Expression): Boolean = expr.exists(_.isInstanceOf[Call])

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformDown {
    case Project(list, Filter(test, child)) if contains(test) =>
      rewrite(list, Some(test), child)
    case Project(list, child) if list.exists(contains) =>
      rewrite(list, None, child)
    case Filter(test, child) if contains(test) =>
      rewrite(child.output, Some(test), child)
    case other if other.expressions.exists(contains) =>
      fail("Only scalar expressions in SELECT and WHERE are supported")
  }

  private def rewrite(list: Seq[NamedExpression], test: Option[Expression],
      original: LogicalPlan): LogicalPlan = {
    var input = original
    val memo = mutable.Map.empty[Expression, Attribute]
    var groups = Seq.empty[(Expression, Attribute)]
    var reduced = false

    def rebind(expr: Expression): Expression = expr.transformDown {
      case e if groups.exists(_._1.semanticEquals(e)) =>
        groups.find(_._1.semanticEquals(e)).get._2
    }

    def extract(expr: Expression): Expression = expr.transformUp {
      case call: Call =>
        if (!call.resolved || call.children.exists(_.exists {
          case _: Generator | _: AggregateExpression | _: WindowExpression | _: SubqueryExpression => true
          case _ => false
        })) fail("Arguments and keys must be resolved scalar expressions")
        memo.getOrElseUpdate(call.canonicalized, {
          val summary = call.binding.spec.summary
          val arguments = if (call.argc == 0) original.output else call.children.take(call.argc)
          val by = call.children.drop(call.argc)
          if (by.exists(!_.deterministic)) fail("Grouping keys must be deterministic")
          val extra = mutable.ArrayBuffer.empty[NamedExpression]
          def materialize(e: Expression): Attribute = {
            val value = rebind(e)
            if (!value.references.subsetOf(input.outputSet))
              fail("A summary can only be combined with its keys or expressions over the summary")
            value match {
              case a: Attribute => a
              case _ =>
                val alias = Alias(value, s"_lc_arg_${extra.size}")()
                extra += alias
                alias.toAttribute
            }
          }
          val args = arguments.map(materialize)
          val keys = by.map(materialize)
          keys.foreach { a =>
            if (!Registry.supported(a.dataType)) fail(s"Unsupported grouping type ${a.dataType}")
          }
          if (keys.distinct.size != keys.size) fail("Duplicate grouping keys")
          if (args.isEmpty) fail("A zero-argument call needs an input relation")
          val pass = if (summary) keys else input.output
          val projection = if (summary) (args ++ keys).map(a =>
            extra.find(_.exprId == a.exprId).getOrElse(a)).distinct else input.output ++ extra
          val child = if (extra.isEmpty && !summary) input else Project(projection, input)
          val result = AttributeReference("_lc_result", call.dataType, nullable = false)()
          input = Evaluate(call.binding, args, keys, pass, result, child)
          if (summary) {
            groups = by.zip(keys)
            reduced = true
          }
          result
        })
    }

    test.foreach { predicate =>
      val condition = rebind(extract(predicate))
      if (!condition.references.subsetOf(input.outputSet)) fail("Invalid column after summary in WHERE")
      input = Filter(condition, input)
    }
    val projected = list.map(e => extract(e).asInstanceOf[NamedExpression])
    val finalList = projected.map { e =>
      val rebound = rebind(e).asInstanceOf[NamedExpression]
      if (reduced && !rebound.references.subsetOf(input.outputSet))
        fail("Non-grouped column after summary")
      rebound
    }
    // The explicit Python boundary hides lineage from Spark's generic column pruning.
    // Walk only the nodes inserted here, preserving SQL filter dependencies along the way.
    def prune(node: LogicalPlan, required: AttributeSet): LogicalPlan = {
      if (node eq original) {
        val keep = original.output.filter(required.contains)
        if (keep.length == original.output.length) original else Project(keep, original)
      } else node match {
        case e: Evaluate =>
          val pass = e.pass.filter(required.contains)
          e.copy(pass = pass, child = prune(e.child, AttributeSet(pass ++ e.args ++ e.keys)))
        case Filter(predicate, child) =>
          Filter(predicate, prune(child, required ++ predicate.references))
        case Project(columns, child) =>
          val keep = columns.filter(c => required.contains(c.toAttribute))
          Project(keep, prune(child, AttributeSet(keep.flatMap(_.references))))
        case _ => node
      }
    }
    Project(finalList, prune(input, AttributeSet(finalList.flatMap(_.references))))
  }
}

private object RunnerStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case e: Evaluate =>
      RunnerExec(e.binding, e.args, e.keys, e.pass, e.result, planLater(e.child)) :: Nil
    case _ => Nil
  }
}
