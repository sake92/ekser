package ba.sake.ekser.sharaf

import sttp.model.StatusCode
import ba.sake.tupson.*
import ba.sake.sharaf.*
import ba.sake.sharaf.routing.Path
import ba.sake.ekser.{Dispatcher, Message, RpcHandler, RpcId}

/** JSON-RPC 2.0 over HTTP as Sharaf routes: `POST <path>` with a message or a batch in the body.
  *
  *   - responses come back as `200` with `application/json`, errors included, as JSON-RPC over HTTP usually does
  *   - notifications only (no response to send): `204 No Content`
  *   - handlers get no `ctx.peer`, since HTTP can't call the client back
  *
  * Merge them with other routes, and wrap the handler with Sharaf's handlers for CORS, sessions or auth.
  */
object EkserRoutes {

  def apply(handler: RpcHandler, path: Path = Path("rpc")): Routes = {
    val dispatcher = Dispatcher(handler)
    Routes {
      case (POST, `path`) =>
        val responseJson = Message.parse(Request.current.bodyString) match {
          case Left(error) => Some(Message.toJsonAst(Message.Response(RpcId.Null, Left(error))))
          case Right(json) => dispatcher.dispatchJson(json)
        }
        responseJson match {
          case Some(json) => Response.withBody(json)
          case None       => Response.withStatus(StatusCode.NoContent)
        }
    }
  }
}
