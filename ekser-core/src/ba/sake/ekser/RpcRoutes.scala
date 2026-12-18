package ba.sake.ekser

import ba.sake.tupson.*

/** Matches a method name to its result, like Sharaf's routes match a method and a path. The call is in scope as a
  * given [[RpcContext]]: `RpcContext.current`.
  */
type RpcRoutesDefinition = RpcContext ?=> PartialFunction[String, Json]

/** Methods as a partial function, so routes for separate groups of methods can be merged. Run them with
  * `RpcHandler(routes)`, which answers -32601 for a method that no route matches.
  *
  * {{{
  * val routes = RpcRoutes {
  *   case "add" =>
  *     val p = RpcContext.current.paramsAs[AddParams]
  *     RpcResult(p.a + p.b)
  * }
  * }}}
  */
// a class, not a type alias with `apply`, so the compiler infers the context function at construction
class RpcRoutes(val definition: RpcRoutesDefinition)

object RpcRoutes {

  /** Tries each one's routes in order; the first that matches the method wins. */
  def merge(routes: Seq[RpcRoutes]): RpcRoutes = {
    val merged: RpcRoutesDefinition =
      routes.map(_.definition).foldLeft[RpcRoutesDefinition](PartialFunction.empty)((acc, next) => acc.orElse(next))
    RpcRoutes(merged)
  }
}
