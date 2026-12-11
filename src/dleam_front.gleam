//// Dleam の前段。設定のファイルは env `DLEAM_FRONT_CONFIG` で渡す。

import dleam/config.{
  type DdlConf, type Limits, type MeterConf, type MonitorConf, type NodeConf,
  type PoolConf, type ProbeConf,
}
import dleam/server
import gleam/erlang/process
import gleam/io
import gleam/option.{type Option}
import logging
import mist

@external(erlang, "dleam_ffi", "start_backend")
fn start_backend(
  self_name: String,
  nodes: List(NodeConf),
  probe: ProbeConf,
  monitor: Option(MonitorConf),
  pool: PoolConf,
  limits: Limits,
  meter: Option(MeterConf),
  ddl: DdlConf,
) -> Nil

/// 経路表の写し(設定の route の節。無ければ使わない)
@external(erlang, "dleam_route", "start")
fn start_route(path: String) -> Nil

/// TCP の口(設定の tcp の節。無ければ開けない)
@external(erlang, "dleam_pgwire", "start")
fn start_tcp(path: String) -> Nil

/// 画面の口(設定の ledger・screen の節。無ければ開けない。dleam_screen:start/1)
@external(erlang, "dleam_screen", "start")
fn start_screen(path: String) -> Nil

/// IdP の SQL の口の上限の値(設定の idp_sql の節。無ければ全部既定。範囲の外なら起動を止める。dleam_idp_sql:start/1)
@external(erlang, "dleam_idp_sql", "start")
fn start_idp_sql(path: String) -> Nil

/// 起きる時に fd の soft の上限と port_limit を 1 行。ws_node_sessions + pretls_connections + core_conns + 256 が
/// soft を越えれば warning(便 C8。start_tcp の後に呼ぶ ── TCP の口の pretls_connections を読む)
@external(erlang, "dleam_ffi", "fd_report")
fn fd_report(ws_node_sessions: Int, core_conns: Int) -> Nil

/// default handler の formatter を、`{形, 引数}` を展開する物に替える(logging.configure の後に呼ぶ。便 K2b)
@external(erlang, "dleam_logfmt", "install")
fn install_log_format() -> Nil

@external(erlang, "dleam_ffi", "getenv")
fn getenv(name: String) -> String

@external(erlang, "dleam_ffi", "halt")
fn halt(code: Int) -> Nil

pub fn main() -> Nil {
  logging.configure()
  install_log_format()
  let path = getenv("DLEAM_FRONT_CONFIG")
  case config.load(path) {
    Error(message) -> {
      io.println_error("dleam-front: " <> message)
      halt(1)
    }
    Ok(conf) -> {
      start_backend(
        conf.self_name,
        conf.nodes,
        conf.probe,
        conf.monitor,
        conf.pool,
        conf.limits,
        conf.meter,
        conf.ddl,
      )
      start_route(path)
      start_tcp(path)
      fd_report(conf.limits.ws_node_sessions, conf.limits.core_conns)
      start_screen(path)
      start_idp_sql(path)
      let assert Ok(_) =
        mist.new(server.handler(conf))
        |> mist.bind(conf.listen_host)
        |> mist.port(conf.listen_port)
        |> mist.start
      process.sleep_forever()
    }
  }
}
