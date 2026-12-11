//// primary の判定表(設計 v2「前段は A・B の Postgres に直に聞いて primary を見分け」)。
////
//// 書ける primary は「recovery でなく、`synchronous_standby_names` が空でない台」だけ。
////
//// | recovery でない台 | 判定 |
//// |---|---|
//// | 0 台 | 書ける primary 無し(締め切りまで待たせ、戻らなければ 503) |
//// | 1 台 | 同期の受け手の設定が空でなければその台、空なら書ける primary 無し |
//// | 2 台以上 | monitor を引き、goal state が primary と言われた 1 台を採る(その台も同期の設定が空でないこと)。monitor に届かない・1 台に絞れないなら書ける primary 無しで #通知 |
////
//// 届かない台(見張りが繋がらない・切れた、問いが 3 周期返らない ── 往復中の問いは送ってから `probe.stall_ms` を越えた。便 C7、dleam_probe:seen_state/6)は数えない。

import gleam/list
import gleam/string

pub type NodeState {
  Unreachable
  Reachable(in_recovery: Bool, sync_names: String)
}

pub type Observation {
  Observation(name: String, state: NodeState)
}

pub type MonitorAnswer {
  NotAsked
  MonitorUnreachable
  /// goal state が primary の台の名(monitor の SQL の 1 列目)
  MonitorSays(names: List(String))
}

pub type Decision {
  Primary(name: String)
  /// notify:裁けない食い違いで、人が見るべきとき(#通知)
  NoPrimary(reason: String, notify: Bool)
}

fn out_of_recovery(observations: List(Observation)) -> List(Observation) {
  list.filter(observations, fn(o) {
    case o.state {
      Reachable(in_recovery: False, ..) -> True
      _ -> False
    }
  })
}

/// 2 台以上が recovery でないときだけ monitor を引く
pub fn needs_monitor(observations: List(Observation)) -> Bool {
  list.length(out_of_recovery(observations)) >= 2
}

pub fn decide(
  observations: List(Observation),
  monitor: MonitorAnswer,
) -> Decision {
  case out_of_recovery(observations) {
    [] -> NoPrimary("no node is out of recovery", False)
    [only] -> writable(only)
    candidates ->
      case monitor {
        NotAsked | MonitorUnreachable ->
          NoPrimary(
            "more than one node is out of recovery and the monitor is unreachable: "
              <> names(candidates),
            True,
          )
        MonitorSays(said) ->
          case list.filter(candidates, fn(o) { list.contains(said, o.name) }) {
            [chosen] -> writable(chosen)
            _ ->
              NoPrimary(
                "more than one node is out of recovery and the monitor named "
                  <> string.join(said, ",")
                  <> ": "
                  <> names(candidates),
                True,
              )
          }
      }
  }
}

fn writable(observation: Observation) -> Decision {
  case observation.state {
    Reachable(in_recovery: False, sync_names: sync) ->
      case string.trim(sync) {
        "" ->
          NoPrimary(
            "primary "
              <> observation.name
              <> " has no synchronous standby configured",
            False,
          )
        _ -> Primary(observation.name)
      }
    _ -> NoPrimary("node " <> observation.name <> " is not a primary", False)
  }
}

fn names(observations: List(Observation)) -> String {
  observations |> list.map(fn(o) { o.name }) |> string.join(",")
}
