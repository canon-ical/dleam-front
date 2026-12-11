// 便 C7(契約 2026-12-01_09、設計 D2 3.4):見張りの往復中の猶予 probe.stall_ms の既定と設定
import dleam/config

const base =
  "{\"listen\":{\"host\":\"127.0.0.1\",\"port\":1},\"self\":\"a\",\"nodes\":[],"

pub fn probe_stall_default_test() {
  let assert Ok(conf) = config.parse(base <> "\"probe\":{\"password\":\"p\"}}")
  assert conf.probe.stall_ms == 15_000
  assert conf.probe.interval_ms == 1000
}

pub fn probe_stall_set_test() {
  let assert Ok(conf) =
    config.parse(base <> "\"probe\":{\"password\":\"p\",\"stall_ms\":6000}}")
  assert conf.probe.stall_ms == 6000
}
