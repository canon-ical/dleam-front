# yumemi の Neon HTTP の transport(コピー)

yumemi 0.12.2(`876ce7d`、2026-10-13)の `src/yumemi/server/driver.mjs` と `read_retry.mjs` を手を加えずにコピーしたもの。
`drivers.mjs` がこれを driver の版ごとの置き場へコピーし、`@neondatabase/serverless` をその版に向けて import する。
yumemi を上げたら、ここもコピーし直す。
