//// 対話の取引の口 `GET /v2` の WebSocket。mist の WebSocket のプロセスは upgrade と frame の出し入れだけを持ち、
//// session の状態機械は dleam_ws(Erlang)の 1 プロセスに置く。text の frame は断って閉じる

import gleam/bit_array
import gleam/erlang/process.{type Pid, type Subject}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/list
import gleam/option.{Some}
import gleam/result
import gleam/string
import mist.{type Connection, type ResponseData}

/// session から WebSocket のプロセスへの知らせ(dleam_ws が {Tag, {to_client, Bin}} / {Tag, close} で送る)
pub type ToClient {
  ToClient(BitArray)
  Close
}

@external(erlang, "dleam_ws", "start_ws")
fn start_session(
  subject: Subject(ToClient),
  peer_ip: String,
  host: String,
) -> Pid

@external(erlang, "dleam_ws", "client_in")
fn client_in(session: Pid, data: BitArray) -> Nil

@external(erlang, "dleam_ws", "client_text")
fn client_text(session: Pid) -> Nil

@external(erlang, "dleam_ws", "client_closed")
fn client_closed(session: Pid) -> Nil

@external(erlang, "dleam_ws", "client_sent")
fn client_sent(session: Pid, bytes: Int) -> Nil

/// upgrade を求める `GET /v2` か(それ以外の `GET /v2` は 404)
pub fn is_upgrade(req: Request(Connection)) -> Bool {
  request.get_header(req, "upgrade")
  |> result.map(fn(v) { string.lowercase(v) == "websocket" })
  |> result.unwrap(False)
}

pub fn upgrade(req: Request(Connection)) -> Response(ResponseData) {
  let peer_ip = case mist.get_connection_info(req.body) {
    Ok(info) -> mist.ip_address_to_string(info.ip_address)
    Error(_) -> ""
  }
  mist.websocket(
    request: req,
    on_init: fn(_conn) {
      let subject = process.new_subject()
      // Host は host の id の照らしに使う(HTTP の口と同じ規則。dleam_ws:host_checked)
      let session = start_session(subject, peer_ip, req.host)
      #(session, Some(process.new_selector() |> process.select(subject)))
    },
    handler: fn(session, message, conn) {
      case message {
        mist.Binary(data) -> {
          client_in(session, data)
          mist.continue(session)
        }
        mist.Text(_) -> {
          client_text(session)
          mist.continue(session)
        }
        mist.Custom(ToClient(frame)) ->
          case mist.send_binary_frame(conn, frame) {
            Ok(_) -> {
              // 書けた byte を session に返す(client が読まない間に溜まる分の上限。dleam_ws の backlog)
              client_sent(session, bit_array.byte_size(frame))
              mist.continue(session)
            }
            Error(_) -> mist.stop()
          }
        mist.Custom(Close) -> mist.stop()
        mist.Closed | mist.Shutdown -> mist.stop()
      }
    },
    on_close: fn(session) { client_closed(session) },
  )
}

/// 試験用:frame の大きさの上限で割る(dleam_ws:frames/2 と同じ)
pub fn split(data: BitArray, max: Int) -> List(BitArray) {
  frames(data, max)
  |> list.map(fn(x) { x })
}

@external(erlang, "dleam_ws", "frames")
fn frames(data: BitArray, max: Int) -> List(BitArray)
