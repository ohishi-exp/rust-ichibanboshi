# workers/kintai

勤怠 (kintai) の Worker `ichibanboshi-kintai` (Refs #322)。口は 5 系統:

- 社内 MariaDB (打刻・デジタコの生行) — 到達の確認 (PoC) の `POST /probe` と、直接読む GET の 10 本 (`/api/kintai/*` の 9 本と `/api/dtako/worktime`。オンプレ版から移した。下記)
- Supabase の勤怠スキーマ (`kintai.*`) — 読む `GET /api/kintai/*` の 7 本 (`unko-gaps` は auth-worker の RPC で alc の etags も読む) と、書く `POST /api/kintai/{timecard,wage-snapshot}` の 2 本 (Cloud Run 版から移した。下記)
- 社内 CakePHP (nginx) — 中継する `GET /api/kintai/{daily,pdf-json,ichiban-check}` と `POST /api/dtako/{autoload,autoload-pending,makecsv,cars}` (autoload は ③ resetby-unko-no を含む) (daily・pdf-json・autoload はオンプレ版から移した。下記)
- D1 (`KINTAI_RESTRAINT_DB`) — 拘束サマリの `PUT /api/restraint/summaries` と `GET /api/restraint/{wage-source,synced-months}` (オンプレ版の SQLite から移した。下記)
- fold (Supabase + auth-worker の RPC。社内 MariaDB は読まない) — `GET`/`POST /api/kintai/recalc`・`POST /api/kintai/timecard/window`・`GET /api/kintai/stale-months` の 4 本 (Cloud Run 版から移した。下記) と、診断の `GET /api/kintai/alc-events` (fold が読む 1 人ぶんの alc の行と勤務)・休息の開始の補正の `GET`/`PUT /api/kintai/rest-start-overrides` (theearth の管理表に合わせ、休息直前の運転を速度データの最後の動きで終える。migration 011)

## 到達の経路

Workers VPC (TCP 3306) → 既存の Tunnel → 社内 MariaDB。MySQL プロトコルを**自作のクライアント** (`mysql/` = `kintai-mysql`) で話す。

- **TLS なし** (平文で話す。CLIENT_SSL は立てない)。社内 LAN 区間の平文は一番星の TDS と同じ扱い
- 認証は **mysql_native_password** だけ。サーバーが Auth Switch Request で別のプラグインを求めたら `auth` 段の失敗 (`auth_plugin`)
- 文字コードは utf8mb4 (charset 45)
- 1 リクエスト = 1 接続。接続 → handshake → 認証 → `SET SESSION max_statement_time=60` (convoy 対策。オンプレ版と同じ) → クエリ → `COM_QUIT`。
  kosoku-daily・version は同じ 1 接続でクエリを続けて流す (遡り起点の 2 本 → 本体。worker の `open` → `query` × n → `Session::quit`)。
  クエリの打ち切り時間 (65 秒) は 1 本ごと
- 社内 MariaDB へは SELECT だけ
- **connect・handshake の段 (認証パケットを送る前) の失敗だけ、新しい接続で 2 回までやり直す** (200ms 空ける)。間を空けずに再接続を続けると
  handshake を読む前に閉じられることがある (`handshake:closed`、20 回連続で 2〜3 回)。認証以降・クエリ以降の失敗はやり直さない。
  判断は `mysql/src/retry.rs` (`should_retry`)。切断は成否によらず COM_QUIT を送ってから閉じる

Hyperdrive の MySQL は JS ドライバ専用で TLS が必須、wasm32 で動く既製の MySQL クライアントも無かった
(`mysql_common` は `default-features = false` で wasm32 の build が flate2 の backend 未選択で落ちる) ので自作した。

## `POST /probe`

接続して `SELECT 1, VERSION(), @@character_set_connection, CURRENT_USER()` を流す。

| 結果 | status | 本文 |
|---|---|---|
| 届いた | 200 | `{"ok":true,"version":"…","charset":"utf8mb4","user_matches":true,"elapsed_ms":…}` |
| 資格情報の secret が無い・読めない | 503 | `{"ok":false,"stage":"secret","kind":"missing"}` |
| MariaDB までの途中で失敗 | 502 | `{"ok":false,"stage":"connect\|handshake\|auth\|query","kind":"…"}` |
| 他の path / method 違い | 404 / 405 | `{"ok":false}` |

- `user_matches` は `CURRENT_USER()` の `@` より前が secret の `user` と一致するかの真偽だけ (DB のユーザー名そのものは返さない)
- `kind` は種別の名前だけ (`timeout`・`transport`・`closed`・`io:<ErrorKind>`・`truncated`・`malformed`・`capability`・`auth_plugin`・
  `server:<エラー番号>` 等)。パスワード・接続先・サーバーのエラー本文は応答にもログにも出さない

Service Binding を持つ Worker からだけ呼べる。実機の確認は `wrangler dev --remote` (下記)。

## `GET /api/kintai/*` (社内 MariaDB を直接読む 4 本)

オンプレ版 (root の `src/routes/kintai.rs`) が社内 MariaDB を直接読んで答えていた口を移した。**path・応答 (JSON のキー・null 扱い・
数値の型)・入力の検査の順・400 / 502 / 503 の条件は元と同じ** (呼び手の切替はまだ)。SQL 文と突合・引き当て・末尾検知の純粋ロジックは
共有 crate `kintai-kosoku` をオンプレ版と同じものを使う (写さない)。`/probe` と同じ接続・認証・`SET SESSION max_statement_time=60` の上で
1 本のクエリを流す (1 リクエスト 1 接続)。

| 口 | 引数 | 読む SQL (`kintai_kosoku::sql`) | 窓 | 応答 |
|---|---|---|---|---|
| `events` | `month` (`is_valid_month`)・`driver` **必須** | `EVENTS_SQL` | `month_range` = `[月初, 翌月 2 日)` | `{rows}` (7 キー) |
| `rest-diff` | `month`・`driver` 任意 | `REST_EVENTS_SQL` | `month_range` | `kintai_rest_diff::rest_diff` の結果 + `month`・`driver`・`from`・`to`・`max_items` |
| `reading-dates` | `month`・`driver` 任意。`date` (`YYYY-MM-DD`) があれば `month` の代わりにその 1 日だけ | `OPERATION_READING_DATES_SQL` | `month_range` (`date` なら `[その日 0:00, 翌日 0:00)`) | `kintai_reading_dates::reading_dates` の結果 + 同上 |
| `tail-gap-probe` | `month`・`driver` 任意 | `ALL_EVENTS_SQL` (乗務員の絞りは Rust 側) | `exact_month_range` = `[月初, 翌月初)` | `kintai_tail_gap_probe::tail_gap_probe` の結果。`expected` = min(月末, JST の今日 − 1 日)。今日は Worker が `Date.now()` から作って渡す |

| 結果 | status | 本文 (平文) |
|---|---|---|
| `month` が不正 (events は `is_valid_month`、他 3 本は窓が作れない) | 400 | `month は YYYY-MM で指定してください` |
| `driver` が不正 (events は省略も、他 3 本は `driver=` の空も) | 400 | `driver は乗務員CD (数字) で指定してください` |
| Query として読めない (同じ欄が 2 回等) | 400 | axum と同じ `Failed to deserialize query string: …` |
| `KINTAI_MARIADB` が無い・読めない・JSON 不正 | 503 | `MariaDB 接続設定が未設定` (元の `NotConfigured` と同じ) |
| 接続・handshake・認証・クエリ・行の読み取りの失敗 | 502 | `MariaDB query failed: <段>:<種別>` (`connect:timeout`・`query:server:1146`・`rows:int` 等。DB の message・接続先は出さない) |

検査の順は元の handler と同じ (`month` → `driver` → 資格情報 → DB)。

- **値の埋め込み**: 自作コーデックは COM_QUERY (テキストプロトコル) だけなので、SQL の名前付き引数 (`:from`・`:to`・`:driver`) を
  `kintai_mysql::bind::expand` がリテラルに展開する。受ける値は**整数 (`u64`)・日時 (`'YYYY-MM-DD HH:MM:SS'`)・NULL・数字だけの文字列
  (`Digits`。`^[0-9]{1,32}$` を満たさなければ作れない。`'…'` で囲む。autoload の ③ の材料を数える 23 桁の運行NO 用) の 4 種だけ**で、
  任意の文字列を受ける口は無い (`month` も `driver` も検査済みの値から作る)。引用符・バッククォートの中は飛ばし、未知の名前・使われない
  名前・コメントはエラー (502 `bind_*`)。4 本の SQL の名前の集合と渡す名前の集合の一致はテスト (`mysql/tests/bind.rs`・`logic/tests/mariadb.rs`) で固定
- **行 → JSON**: テキストプロトコルの各列 (バイト列か NULL) を、元の mysql_async のタプルと同じ型で読む。元で `String` の列の NULL・
  整数の列の読めない値・不正な UTF-8 は 502 (`rows:null`・`rows:int`・`rows:utf8`)。NULL は JSON の null (0 や空文字にしない)
- オンプレ版の同時実行キャップ (`KOSOKU_DB_PERMITS` の 4) は持たない (Worker はリクエストごとに独立)。`max_statement_time=60` は同じ

## `GET /api/kintai/day-events`・`GET /api/dtako/worktime` (社内 MariaDB を直接読む 2 本)

オンプレ版 (root の `src/routes/dtako_day.rs`・`src/routes/dtako_worktime.rs`) の口を移した。上の 4 本と同じ接続・資格情報・
400 / 502 / 503 の流儀 (`MariaDB 接続設定が未設定` / `MariaDB query failed: <段>:<種別>`) で、**path・応答・入力の検査の順・
400 の文言は元と同じ** (呼び手の切替はまだ)。日の窓・運行への畳み方・リンクの組み立て・層 A の秒数は共有 crate `kintai-dtako`
(`dtako/`) をオンプレ版と同じものを使う (写さない)。検査・SQL の引数・応答は `logic/src/dtako_reads.rs`。

| 口 | 引数 (検査の順) | 読む SQL (`kintai_kosoku::sql`) | 窓 | 応答 |
|---|---|---|---|---|
| `day-events` | `driver` **必須** → `date` **必須** (`YYYY-MM-DD`、実在する日) | `EVENTS_SQL` | `[date 00:00:00, 翌日 00:00:00)` | `{driver_cd, date, operations, events}` (`kintai_dtako::day`) |
| `dtako/worktime` | `month` (`exact_month_range` が作れること) → `driver` 任意 (`driver=` の空は 400) | `driver` あり `EVENTS_SQL` / なし `ALL_EVENTS_SQL` | `exact_month_range` = `[月初, 翌月初)` | `kintai_dtako::worktime::Aggregate::to_json` (`month`・`driver`・`from`・`to`・`layer_a_states`・`days`・捨てた行の数) |

| 結果 | status | 本文 (平文) |
|---|---|---|
| `driver` が無い・不正 | 400 | `driver は乗務員CD (数字) で指定してください` |
| `date` が無い・不正 (day-events) | 400 | `date は YYYY-MM-DD で指定してください` |
| `month` が不正 (worktime) | 400 | `month は YYYY-MM で指定してください` |
| Query として読めない (同じ欄が 2 回等) | 400 | axum と同じ `Failed to deserialize query string: …` |
| `KINTAI_MARIADB` が無い・読めない | 503 | `MariaDB 接続設定が未設定` |
| 接続・クエリ・行の読み取りの失敗 | 502 | `MariaDB query failed: <段>:<種別>` |

- **day-events のリンク**: base URL は `[vars]` の `KINTAI_RYOHI_BASE_URL` (社内 nginx) と `KINTAI_DTAKO_BASE_URL` (dtako-admin)。
  オンプレ版の `[dtako_day_links]` と同じ意味で、**空ならその項目を `null`** にする。wrangler.toml は空のまま (社内ホスト名を
  repo に書かない)、本番は deploy 時に同名の repo variable を `--var` で渡す。deploy は値が `http://` か `https://` で始まらなければ
  (空も) 値を出さずに止まる (本番ではリンクを必ず出す前提)
- **worktime の行は 1 本ずつ畳む**: テキストプロトコルの行を 1 本ずつ JSON にして `Aggregate::add_row` に足す (全乗務員の 1 か月 =
  約 10 万行の JSON を並べない)。結果セットの生の行 (バイト列) は `kintai-mysql` が全部読んでから渡すので、そこは 4 本と同じ
- オンプレ版の worktime の同時実行の絞り (`DTAKO_WORKTIME_PERMITS` の 2) は持たない (Worker はリクエストごとに独立)

## `GET /api/kintai/{kosoku-daily,version,timecard/drivers,timecard/events}` (社内 MariaDB を直接読む 4 本)

オンプレ版 (root の `src/routes/kintai.rs` の `kosoku_daily`・`src/routes/kintai_version.rs`・`src/routes/kintai_timecard.rs` の
`drivers`・`window_events`) の口を移した。**path・応答 (JSON のキー・null 扱い・数値の型)・入力の検査の順・400 / 502 / 503 の条件は
元と同じ** (呼び手の切替はまだ)。応答を組む部分 (日別の整形・view・乗務員ごとの組み立て・etag の畳み方・ページの切り方・月の検査) は
共有 crate `kintai-kosoku` (`kosoku_daily`・`kintai_version`・`kintai_timecard`) をオンプレ版と同じものを使う (写さない)。
検査・SQL の引数・応答は `logic/src/kosoku_reads.rs`。

| 口 | 引数 (検査の順) | 1 接続で流す SQL (`kintai_kosoku::sql`) | 応答 |
|---|---|---|---|
| `kosoku-daily` | `month` (`is_valid_month`) → `driver` 任意 (`driver=` の空は 400)・`view` (`compare`/`timecard`、他は全項目) | `HEAD_RUN_ENDS_SQL` → `HEAD_PUNCHES_SQL` (窓 `month_range`) → 単一版 `EVENTS_SQL` / 全員版 `ALL_EVENTS_SQL` (窓の始端は遡り起点、`read_window`) → `FERRY_SQL` (窓は月ちょうど、全員版の `driver` は NULL) | 単一版 `{month, driver, days, …}` / 全員版 `{drivers, month}` (`kosoku_daily` の形) |
| `version` | `month` (`is_valid_month`) | `HEAD_RUN_ENDS_SQL` → `HEAD_PUNCHES_SQL` → `VERSION_SQL` (範囲は `version_ranges`) | `{month, etag}` + 同じ値の `ETag` ヘッダ |
| `timecard/drivers` | `month` (`is_valid_month`)・`after_driver_cd`・`max_drivers` (既定 50、1〜100 に丸める) | `TIMECARD_DRIVERS_SQL` (窓は月ちょうど) | `{month, drivers, next_after_driver_cd, elapsed_ms}` |
| `timecard/events` | `months` (カンマ区切り、`parse_months`) | `TIMECARD_WINDOW_SQL` (窓は最初の月初〜最後の翌月初) | `{months, drivers, events, elapsed_ms}` |

| 結果 | status | 本文 (平文) |
|---|---|---|
| `month` が不正 (kosoku-daily・version・timecard/drivers) | 400 | `month は YYYY-MM で指定してください` |
| `driver` が不正 (kosoku-daily) | 400 | `driver は乗務員CD (数字) で指定してください` |
| `months` が空・不正 (timecard/events) | 400 | `months は YYYY-MM をカンマ区切りで指定してください` / `month は YYYY-MM です: <最初の不正な月>` |
| Query として読めない (同じ欄が 2 回・`max_drivers=x` 等) | 400 | axum と同じ `Failed to deserialize query string: …` |
| `KINTAI_MARIADB` が無い・読めない (kosoku-daily・version) | 503 | `MariaDB 接続設定が未設定` |
| 接続・クエリ・行の読み取りの失敗 (kosoku-daily・version) | 502 | `MariaDB query failed: <段>:<種別>` |
| `KINTAI_MARIADB` が無い・接続・クエリ・行の失敗 (timecard の 2 本) | **502** | `kintai events read failed: MariaDB 接続設定が未設定` / `kintai events read failed: MariaDB query failed: <段>:<種別>` (元の `map_diff_err` は読みの失敗を全部 502 にする。資格情報が無いときも) |
| kosoku-daily の全員版の本文が 32MB を超えた | 503 | `kosoku-daily の応答が上限を超えました` (オンプレ版には無い。途中まで書いた応答を返さない) |

- **フェリーの失敗は 502 にしない** (元と同じ): `FERRY_SQL` が落ちた・行が読めないときは控除 0 で続ける (`ferry_or_empty`)
- **全員版のメモリ**: 1 か月で生行 約 6.4 万行・応答 約 2.2MB (オンプレ版で 11 秒)。結果セットの生の行 (バイト列) を乗務員ごとに束ね、
  1 人ぶんずつ JSON にして `kintai_kosoku::kosoku_daily::for_each_driver` に渡し、1 人ぶんずつ直列化して本文のバイト列へ書く
  (応答全体の JSON の木も、全員の行の JSON も持たない)。書き出しは共有 crate の `write_all_drivers` (全行を一度に渡す版。オンプレ版の
  応答と同じバイト列) と同じバイト列になることを `logic/tests/kosoku.rs` で固定している。結果セットの生の行は `kintai-mysql` が全部
  読んでから渡すので、そこは他の口と同じ
- **CPU**: `[limits] cpu_ms = 120000` (既定 30000。理由は wrangler.toml のコメント)。合否は `wrangler dev --remote` で最大の月・full・全員を測って決める
- **`KosokuParams` は既定値** (オンプレ版も設定ファイルに `[kosoku]` 節が無く既定値で動いている)
- **version の etag の版は Worker の版**: `worker/build.rs` が `KINTAI_WORKER_OUTPUT_SHA` を焼く。対象は workers/kintai の
  `kosoku`・`logic`・`mysql`・`worker` の src の全 .rs (応答を組むコードが worker の src にもあるため worker も入れる。dtako は
  kosoku-daily と無関係なので入れない)。畳み方は repo ルートの build.rs の `KINTAI_OUTPUT_SHA` と同じ関数 (`output_sha.rs` を両方が
  `include!`。どちらの glob にも入らない場所に置く)。必ず拾うファイルの一覧 (`REQUIRED`) から 1 つでも欠けたらビルドが落ちる。
  **オンプレ版の etag とは値が違う** (対象のファイルが違う) — 呼び手を一斉に切り替えるので、切替時に relay のキャッシュが 1 回捨てられるだけ。
  応答の `code_sha` はこの値そのもの (記録用。勤怠の版 `logic_version` ではない)
- `max_drivers` は元が `usize` (64 bit) なので `u64` で受ける (wasm32 の `usize` は 32 bit で、そのまま受けると元が通す値を 400 にする)

### 持たないもの

- オンプレ版の同時実行の絞り (`KOSOKU_DB_PERMITS` の 4。kosoku-daily・events 系の DB 読みと畳みをまとめて 4 本に絞る) は持たない
  (Worker はリクエストごとに独立)。社内 MariaDB の convoy を防ぐ役目なので、呼び手の切替の段で扱う
- `POST /api/kintai/timecard/diff` (突き合わせ) は移していない (`POST /api/kintai/timecard/window` は fold の口として移した。下記)

### 後の段に残したもの

- `timecard/diff` (POST)

## 社内 CakePHP を中継する口 (`GET /api/kintai/{daily,pdf-json,ichiban-check}`・`POST /api/dtako/{autoload,autoload-pending,makecsv,cars}`)

オンプレ版 (root の `src/routes/kintai.rs` の `daily`・`pdf_json`、`src/routes/dtako_autoload.rs` の `autoload`) の口を移した。CakePHP へは
Workers VPC の VPC Service (HTTP、binding `KINTAI_CAKEPHP_VPC`) で直接届く (中継の持ち手がオンプレ版の rust から Worker に変わるだけで、
CakePHP は使い続ける)。URL・クエリ (`recalc=0` の固定)・multipart の本文・応答の型・autoload の段取りは `logic/` の `cakephp`・
`dtako_autoload` を**オンプレ版と同じものを使う** (写さない)。検査・応答・失敗の写像は `logic/src/cakephp_relay.rs`、fetch は
`worker/src/cakephp.rs`。

| 口 | 認可 | 入力の検査 (順) | CakePHP へ送るもの | 応答 |
|---|---|---|---|---|
| `GET /api/kintai/daily?month=` | なし | Query → `month` | `GET /time-card/daily-json?month=` | CakePHP の JSON + `source: "live"`・`synced_at` (オンプレ版の `with_source_meta` と同じ形) |
| `GET /api/kintai/pdf-json?month=[&driver=]` | なし | Query → `month` → `driver` (`driver=` の空は 400) | `GET /time-card/pdf-json?month=[&driver_id=]&recalc=0` | CakePHP の JSON をそのまま |
| `POST /api/dtako/autoload?unko_no=&file_name=&preview=&reset_timecard=` | **`X-Kintai-Write-Token`** (`preview=true` も) | 認可 → Query → 本文の上限 (20 MiB) → `unko_no` (12 桁以上の数字) → 本文が空 | ② `POST /dtako-events/autoload` (multipart: `api=1`・`file[]` (`application/x-zip-compressed` 固定))。② が 2xx で `reset_timecard=true` なら ① 社内 MariaDB で材料を数え、1 件以上なら ③ `POST /time-card-dtako/resetby-unko-no/<unko_no>` (`api=1`) | オンプレ版と同じ JSON (`http_status`・`location`・`response_excerpt`・`reset_*`・`dtako_events_count`) |
| `GET /api/kintai/ichiban-check?month=` | なし | Query → `month` | `GET /dtako-ichizip-kintai/dtako-ichiban-check-json?month=` (一番星×デジタコの突合。オンプレ版には無い口) | CakePHP の JSON をそのまま |
| `POST /api/dtako/makecsv` | **`X-Kintai-Write-Token`** | 認可 → 本文 `{"ids":[…]}` (`dtako_rows.id` = 12〜24 桁の数字、1〜500 件。`ids` 以外のキーは送らない) | `POST /dtako-rows/makecsv-json` (本文は JSON)。CakePHP が合わない運行の CSV を ichizip の取り込みフォルダへ書き出す (同じ id は同じファイルを上書き)。**CakePHP 側は認証も CSRF も免除で、担保は網 (VPC) とこの token だけ** | CakePHP の JSON (id ごとの結果) をそのまま |
| `POST /api/dtako/cars` | **`X-Kintai-Write-Token`** | 認可 → 本文 (theearth の車輌マスターの CSV。Shift_JIS のまま、1 バイト〜1 MiB) | `POST /dtako-cars/autoload` (本文は CSV のまま、`text/csv`)。CakePHP が車両マスタ `dtako_cars` を 1 つの transaction で入れ替える (失敗すれば何も変わらない)。**CakePHP 側は認証も CSRF も免除で、担保は網 (VPC) とこの token だけ** | CakePHP の JSON (`imported`・`added`・`removed`) をそのまま。CSV が不正なら CakePHP の 422 が 502 になり、理由が本文に載る |
| `POST /api/dtako/autoload-pending` | **`X-Kintai-Write-Token`** | 認可だけ (Query・本文は読まない) | ② `POST /dtako-events/autoload` を zip 無し (multipart: `api=1` だけ) で。CakePHP は取り込み口 (`files/dtako_csv/`) に残っている CSV を取り込む (オンプレ側が許容している動き)。**`unko_no` で 1 件を名指ししない一括の口** — 押せるのは relay の `KINTAI_COMP_ID` の会社の閲覧者 (dtako 管理画面のインタンクのボタン) | `status`・`body_excerpt`・`location` (CakePHP の応答をそのまま。成否の証明にはならない) |

| 結果 | status | 本文 (平文) | オンプレ版 |
|---|---|---|---|
| `month` が不正 | 400 | `month は YYYY-MM で指定してください` | 同じ |
| `driver` が不正 (pdf-json) | 400 | `driver は乗務員CD (数字) で指定してください` | 同じ |
| 本文が不正 (makecsv) | 400 | `ids は dtako_rows の id (12〜24 桁の数字) を 1〜500 件の配列で指定してください` | **無い** |
| **makecsv の応答待ちの打ち切り** | 502 | `CSV の書き出しの応答待ちを打ち切りました (timeout)。… 送り直してよい` (書き出しは上書きなので再送は安全) | **無い** |
| `unko_no` が無い・不正 / 本文が空 (autoload) | 400 | `unko_no は対象を1件、数字だけで指定してください (一括取り込みは不可)` / `body が空です。csvdata.zip の中身を送ってください` | 同じ |
| Query として読めない (`preview=1` 等) | 400 | axum と同じ `Failed to deserialize query string: …` | 同じ |
| 本文が 20 MiB を超えた (autoload) | 413 | `Failed to buffer the request body: length limit exceeded` | 同じ (axum の `DefaultBodyLimit`) |
| `X-Kintai-Write-Token` が無い・違う (autoload) | 403 | `書き込みの口には正しい X-Kintai-Write-Token が要ります` | **無い** (#362 と同じ部品) |
| `KINTAI_WRITE_TOKEN` が読めない (autoload) | 503 | `書き込みの認可の設定 (KINTAI_WRITE_TOKEN) が読めません` | **無い** |
| `KINTAI_CAKEPHP_VPC` が無い | 503 | `CakePHP の VPC binding (KINTAI_CAKEPHP_VPC) が無い` (autoload の `preview` は 200 で `configured: false`) | `CakePHP base_url が未設定` / `… (CAKEPHP_BASE_URL)` |
| CakePHP に届かない (daily・pdf-json・ichiban-check・makecsv) | 502 | `CakePHP fetch failed: fetch` / `… timeout` | `CakePHP fetch failed: <reqwest の文言>` |
| CakePHP が非 2xx (daily・pdf-json・ichiban-check・makecsv。**3xx を含む**) | 502 | `CakePHP returned <status>: <本文の先頭 500 文字>` | 同じ (ただしオンプレ版の GET は 3xx を追う) |
| CakePHP の JSON が読めない | 502 | `CakePHP response parse failed: <serde の文言>` | 同じ頭 (文言は reqwest の) |
| ② に届かない (autoload) | 502 | `nginx への接続に失敗: fetch` | `nginx への接続に失敗: <reqwest の文言>` |
| **② の応答待ちの打ち切り** (autoload) | 502 | `nginx の応答待ちを打ち切りました (timeout)。取り込みは応答より前に走るので、取り込まれたかどうかは不明です …` | `nginx への接続に失敗: <reqwest の timeout の文言>` |

- **★ CakePHP への fetch はすべて `redirect: manual`** (`RequestRedirect::Manual`)。Workers の fetch は既定で 3xx を追う。追うと
  `api` の無い分岐の先 (autoload は `/`、③ は最大 100 運行ぶんの書き込みが走る `TimeCardDtako::index()`) に入りうるうえ、307 の先が
  200 で返ってオンプレ版では止まる ③ が走る。オンプレ版も POST は 3xx を追わない client で送る。3xx は失敗ではない — ② の 307 は
  `http_ok: false` (③ は打たない) と `location` を返す (取り込みは redirect の判定より前に走っている)
- **待ちの上限**: daily・pdf-json と ③ は 30 秒 (オンプレ版の `[cakephp] timeout_secs` の既定)、ichiban-check は 90 秒 (CakePHP 側の計算が本番で 30〜38 秒かかる)、② と makecsv は 120 秒
  (`DTAKO_AUTOLOAD_TIMEOUT_SECS`、オンプレ版と同じ)。Worker は fetch を `Delay` との競争で打ち切る。Service Binding で呼ばれる
  Worker の実行時間 (wall clock) に上限は無く、待ちは CPU 時間に数えない。Workers VPC の HTTP 側に 120 秒より短い上限がある場合は
  そちらが先に来て `fetch` (502) になる — `wrangler dev --remote` で 120 秒近い取り込みを測って確かめる
- **② の打ち切りは「失敗」ではなく「不明」**: 取り込みは応答より前に走るので、打ち切ったときにはもう `dtako_events` が書き換わって
  いることがある (kintai-ops §4.7 の `uncertain` と同じ考え方)。**同じ zip をすぐ送り直さない。** 打ち切ったら ① ③ は打たない
  (`kintai_logic::dtako_autoload::run` が `Err` を返して段取りを止める。`logic/tests/dtako_autoload.rs` で固定)。③ の打ち切りは
  `reset_error: "CakePHP request failed: timeout"` (`reset_attempted: true`) で返る — ③ の成否はもともと応答からは分からない
- **daily はキャッシュを持たない** (ユーザー決定 2026-10-10。CakePHP 直で 0.4〜1.7 秒、オンプレ版の SQLite キャッシュの利用は 7 日で
  40 回だった)。`source` は常に `live`、`refresh=1` は受けて無視する。`synced_at` は Worker の時計の RFC 3339 (精度はミリ秒。
  オンプレ版はナノ秒)。応答のキーの並び (`rows` が先・残りは名前順) はオンプレ版と同じ
- **① の材料**: オンプレ版と同じ SQL (`dtako_autoload::RESET_MATERIAL_SQL`) を、他の MariaDB の口と同じ接続・資格情報で流す。
  運行NO の 2 パターン (先頭 22 桁 + `1`/`2`) は `Digits` で埋める。資格情報が無ければ `MariaDB 接続設定が未設定`・失敗は
  `MariaDB query failed: <段>:<種別>` を `dtako_events_count_error` / `reset_error` に入れ、③ は打たない (fail-closed)
- **URL は `http://localhost:120`** (`cakephp_relay::VPC_ORIGIN`)。宛先の host:port は VPC Service の側で決まるが、`Host` は CakePHP に届く。
  Host 名で CakePHP が応答を変えることがあり、`kintai-cakephp.internal` はエラー画面 (200 の text/html) になった。localhost にした
  (`localhost`・`127.0.0.1` 等は JSON を返すことをオンプレ機で確認済み)
- **呼び手の追従が要る**: 今の呼び手 (kyuyo-mcp → auth-worker → オンプレ版) は `X-Kintai-Write-Token` を送っていない。この Worker に
  切り替える段で、autoload を呼ぶ側 (kyuyo-mcp の `run_dtako_reimport` → relay / auth-worker) が token を付ける必要がある

## `GET /api/kintai/*` (Supabase を読む 7 本)

Cloud Run 版 (root の `src/routes/`) が Supabase を読むだけで答えていた口を移した。**応答 (JSON の形・キー・数値の型)・
入力の検査・400 / 502 / 503 の条件は元と同じ**にしてある (呼び手の relay は応答をそのまま返すため)。呼び手の切替はまだ。

| 口 | 引数 | 読む表 |
|---|---|---|
| `day-summaries` | `month` 必須・`driver` 任意 | `kintai.day_summaries` |
| `shift-overlaps` | `month` 必須 | `kintai.shifts` (自己結合) |
| `shift-days` | `month`・`driver` 必須 | `kintai.shifts` + `day_summaries` + `day_parts` |
| `change-log` | `from`・`to` 必須 (両端含む・400 日まで)・`driver` 任意 | `kintai.event_changes` |
| `wage-range` | `comp`・`from`・`to` 必須・`source` (既定 gcp)・任意の現行版 | `kintai.wage_snapshot` |
| `timecard/signatures` | `month`・`driver_cd` 必須 | `kintai.kintai_events` (日別の署名。下の書き込みの節) |
| `unko-gaps` | `month` 必須・`driver_cd` 任意 | `kintai.kintai_events` (運行の一覧) + alc の etags (auth-worker の RPC。下の節) |

| 結果 | status | 本文 |
|---|---|---|
| 成功 | 200 | 元と同じ JSON (`application/json`) |
| 入力不正 | 400 | 元と同じ文言 (平文)。Query として読めない (`change-log` の `driver=abc` 等) は axum と同じ `Failed to deserialize query string: …` |
| `KINTAI_HYPERDRIVE` が無い | 503 | `[KINTAI_HYPERDRIVE] が無効です (読み先がありません)` (元の `[kintai_push] が無効です` に当たる) |
| `KINTAI_TENANT_ID` が空・UUID でない・nil | 503 | `読み先のテナントが決まりません (KINTAI_TENANT_ID を設定してください)` |
| DB・接続の失敗 | 502 | 元の文言の頭 + `failed: <kind>` (`kind` は SQLSTATE か固定の語。DB の message・接続先は出さない) |

失敗の本文はすべて `text/plain; charset=utf-8`。検査の順は元の handler と同じ (入力 → binding → テナント → DB)。

- **テナントは既定が設定 pin (`KINTAI_TENANT_ID`)。`X-Tenant-ID` は読まない。** 呼び手が `X-Kintai-Tenant-Id` で名指ししたときの
  扱いは下の「テナント」の節。接続ロールは BYPASSRLS なので、SQL の
  `WHERE tenant_id = $1` (`$1` = 解決したテナントの UUID) が他テナントを見せない唯一の担保。`logic/tests/common.rs` が
  6 本の SQL 定数すべての `tenant_id = $1` と、各口の第 1 引数が `Type::UUID` の pin であることを確かめる
- DB へは `alc-worker-db` (ippoan/alc-worker-kit、rev は直下の `Cargo.toml` の 1 か所) の `PgClient::tenant_tx` の中で
  `query_typed` / `query_typed_one` だけを流す (名前付き prepared statement は Hyperdrive で接続が切れる)。全 `$n` に型を付ける。
  kit の `SET_TENANT` は `search_path = alc_api` にするが、5 本の SQL は全部 `kintai.` で修飾しているのでそのまま動く
- `stale-months` は window・recalc と一緒に fold の口として移した (下の「fold の 4 口」)

## `GET /api/kintai/unko-gaps` — 取り込み漏れ候補の運行NO (Supabase + alc の etags)

root (オンプレ版・Cloud Run 版) の `src/routes/unko_gaps.rs` の口を移した。**検査・判定の核 (`build_gaps`・上限 300 乗務員 / 200 運行NO)・
応答の組み立ては共有 crate `kintai-logic` の `unko_gaps`** で、root もそれを使う (写さない)。応答の JSON は root と同じキー・同じ並び
(serde_json はどちらも preserve_order 無し = 名前順)。**`elapsed_ms` だけは Worker が付けない** (root は付ける)。

| 段 (順) | オンプレ版 (root) | Worker |
|---|---|---|
| Query・`month` | 400 (`month は必須です (YYYY-MM)` / `month は YYYY-MM で指定してください`) | **同じ** (共有 crate の `check_month`) |
| 書き先の store / binding | `[kintai_push]` が無効なら 503 | `KINTAI_HYPERDRIVE` が無ければ 503 (他の Supabase の読みと同じ文言) |
| テナント | `X-Tenant-ID` → `[kintai_push]` の pin、どちらも無ければ 503 (alc へは `[kintai_events] tenant_id`) | Supabase は既定が `KINTAI_TENANT_ID` の pin (空・不正は 503)。alc へのテナントは既定なら auth-worker の `KintaiAlcEntrypoint` が固定 (Worker からは渡さない)。`X-Kintai-Tenant-Id` で既定以外を名指しされたときだけ第 2 引数 `tenantId` で渡す (下の「テナント」の節) |
| オンプレ側 | `MONTH_OPERATIONS_SQL` (sqlx)、失敗は 502 `kintai.kintai_events unko read failed: …` | 同じ SQL を `query_typed` (`$1` uuid・`$2`/`$3` timestamptz・`$4` text[])、失敗は 502 (文言の頭は同じ・後ろは kit の `kind`) |
| alc の etags | reqwest で `GET /api/dtako/events/etags?date_from=<月初>&date_to=<翌月初>` | auth-worker の勤怠 Worker 専用の `KintaiAlcEntrypoint.dtakoEtags(search[, tenantId])` (binding `KINTAI_ALC_RPC`)。渡すのは期間の query (`etags_search`) と、既定以外のテナントのときだけ `tenantId`。path・method (GET) は auth-worker 側で固定 |
| etags が 404 | `gcp_etags_available: false` (200) | **同じ** |
| etags が 404 以外の非 2xx・本文が読めない・通信断 | **warn だけで `gcp_etags_available: false` (200)** | **502** (`alc dtako-etags status <n>: <本文の先頭 200 字>` / `alc dtako-etags parse: …` / `alc dtako-etags request: rpc`)。auth-worker 自身の拒否 (tenant 未設定の 503 `kintai_alc_tenant_unset`・query 不正の 400) も同じ形で本文に error の語が載る |
| `KINTAI_ALC_RPC` が無い | (無い) | 503 `auth-worker の binding (KINTAI_ALC_RPC) が無い (alc の etags を読めません)` |

- **★ 呼び手を Worker に切り替えるときに 502 の扱いが要る**: オンプレ版が 200 + `gcp_etags_available: false` (判定不能) で返していた失敗を、
  Worker は 502 で返す (黙って判定不能にしない。親の判断 Refs #322)。呼び手 (relay・kyuyo-mcp) は 502 を「判定できない」として出す
- **汎用の `InternalEntrypoint` を使わない理由**: あちらの allowlist (auth-worker の `FORWARDABLE_PATHS`) には書き込みの path (`bulk-by-code` 等) も
  あり、検査は path だけ・method は見ない・tenant は呼び手が渡す値そのもの。勤怠 Worker 用の path をそこへ足すと、既存の呼び手
  (relay・timecard-cf-worker) まで同じ口で読めるようになる。そこで auth-worker に勤怠 Worker 専用の `KintaiAlcEntrypoint` を別 class で
  切り (smb-ingest の entrypoint と同型)、path・method・tenant を auth-worker 側で固定した。勤怠 Worker の引数は query 文字列だけ
- **deploy の順**: 勤怠 Worker のタグ deploy は、auth-worker の `KintaiAlcEntrypoint` が本番に出て tenant (KV) が入った後
  (それまでは binding の先に entrypoint が無いか、`kintai_alc_tenant_unset` の 502 になる)
- RPC は JS の値の await なので、`tenant_tx` (オンプレ側の SQL) の後に transaction の外で打つ。順は root と同じ (DB → alc)
- **ページ表示で叩く口ではない** (root の docs と同じ。alc への往復のコストを実測するまで on-demand 専用)

## Supabase に書く口 (`POST /api/kintai/timecard`・`POST /api/kintai/wage-snapshot`) と `GET /api/kintai/timecard/signatures`

Cloud Run 版 (root の `src/routes/kintai_timecard.rs` の `receive`・`signatures`、`src/routes/wage_snapshot.rs` の `put_wage_snapshot`) を
移した。**入力の検査・400 の条件と文言・応答の JSON・書く表の中身は元と同じ** (呼び手の切替はまだ)。

| 口 | 認可 | 入力の検査 (順) | 書く表 (1 transaction) | 応答 |
|---|---|---|---|---|
| `POST /api/kintai/timecard` | `X-Kintai-Write-Token` | 本文 (axum の `Json`: 415 / 413 / 400 / 422) → `month` (400) | 旧 events を読む → `kintai.event_changes` (変わった日の前後) → `kintai.kintai_events` の DELETE → INSERT (2000 行ごと) | `TimecardBatchResult` |
| `POST /api/kintai/wage-snapshot` | `X-Kintai-Write-Token` | 本文 (同上) → `validate_snapshot` (400) → `payroll_synced_at` (400) | 既存を読む → 同じなら書かない (`skipped_unchanged: true`) / 違えば `kintai.wage_snapshot` の DELETE → INSERT | `{saved, skipped_unchanged, …}` |
| `GET /api/kintai/timecard/signatures` | なし (読みの口) | Query (400) → `month` (400) → `driver_cd` (400) | (読むだけ) `STORED_SIGNATURES_SQL` | `{month, driver_cd, signatures}` |

| 結果 | status | 本文 (平文) |
|---|---|---|
| `X-Kintai-Write-Token` が無い・違う (書き込みの 2 本) | 403 | `書き込みの口には正しい X-Kintai-Write-Token が要ります` (固定。元には無い) |
| `KINTAI_WRITE_TOKEN` の binding が無い・読めない・空 (書き込みの 2 本) | 503 | `書き込みの認可の設定 (KINTAI_WRITE_TOKEN) が読めません` (元には無い) |
| 本文の Content-Type が JSON でない / 2MB 超 / JSON として読めない / 型に合わない | 415 / 413 / 400 / 422 | axum の `Json` と同じ文言 (`Expected request with …` / `Failed to buffer the request body: length limit exceeded` / `Failed to parse the request body as JSON: …` / `Failed to deserialize the JSON body into the target type: …`) |
| 入力不正 | 400 | 元と同じ文言 |
| `KINTAI_HYPERDRIVE` が無い | 503 | `[KINTAI_HYPERDRIVE] が無効です (書き先がありません)` (元の `[kintai_push] が無効です (書き先がありません)` に当たる。signatures も元が書き先の store を使っていたので同じ) |
| `KINTAI_TENANT_ID` が空・UUID でない・nil | 503 | `読み先のテナントが決まりません (KINTAI_TENANT_ID を設定してください)` |
| DB・接続の失敗 | 502 | `kintai push db failed: <kind>` (timecard・signatures) / `kintai.wage_snapshot access failed: <kind>` (wage-snapshot)。DB の message は出さない |

検査の順は **認可 → 入力 → binding → テナント → DB** (認可の前に本文を読んで 400 を返さない)。

- **テナントは既定が `KINTAI_TENANT_ID` の設定 pin。`X-Tenant-ID` は読まない。** 元の timecard・signatures は `X-Tenant-ID` を読み、設定の pin と
  食い違えば 403・どちらも無ければ 400 だった。Worker は pin (と `X-Kintai-Tenant-Id` で名指しされた許可リストの中) だけで決めるので、
  その 400 は無い (pin が無ければ 503、許可外の名指しは 403。下の「テナント」の節)
- 書き込みの部品は `pg/` (`kintai-pg`): kit の `PgClient::tenant_tx` の中で、共有 crate (`kintai_kosoku::kintai_push`・
  `kintai_logic::{change_log, wage_write}`) の SQL と Vec の束を `query_typed` / `execute_typed` に `Type::*_ARRAY` 付きで渡す。
  型なしの `ANY($5)` は SQL を書き換えず `Type::TEXT_ARRAY` を渡す。全 SQL の `$1` は pin の UUID (`tenant_id = $1`、
  `kosoku/tests/pg_write_snapshot.rs`・`logic/tests/pg_write_snapshot.rs` が全 SQL について確かめる)
- **`statement_timeout`**: 元は接続ごとに `SET statement_timeout = 300000`。Worker は transaction の頭で
  `set_config('statement_timeout', '300000', true)` (transaction の中だけ効く)。Hyperdrive 越しで効くかは CI では確かめられない
  (native の postgres では効く)。効かなくても Workers の CPU / 実行時間の上限の方が先に来る
- **値の確かめ方**: `pg/tests/root_parity.rs` が `kintai-pg` (`apply_timecard_batch`・`put_wage_snapshot`・`stored_day_signatures`) に
  固定の入力を与え、`kintai.kintai_events`・`event_changes`・`wage_snapshot` の中身と応答が**固定した期待値**になることを実 postgres
  で確かめる (worker-kintai.yml の `pg-parity` job)。期待値は root の sqlx の経路に同じ入力を与えて一致していた値。int8[]・
  timestamptz[]・text[]・jsonb[] (NULL 入り)・date[]・int2[]・int4[] (NULL 入り)・bool[] がここを通る。入力の検査の status・本文
  (axum の `Json` / `Query` の拒否文言を含む) の固定値は `pg/tests/axum_parity.rs` (DB 不要)。ファイル名の `*_parity` は、比較の相手
  (root) を外す前の名前を残している

### 元 (root の src/) と写し (logic/) の対応 — **撤去までは片方を直したらもう片方も直す**

純粋部分は root の crate から共有せず、`logic/` (`kintai-logic`) に写した (共有にすると root の crate を触り、
Cloud Run 版の勤怠の再 deploy と応答の比較が要るため)。**Cloud Run 版の勤怠はこの移行の最後の段 (呼び手を
切り替えた後) で撤去するので、二重管理はそれまでの期限付き。** それまでは、下の左を直したら右も、右を直したら左も直す。

| 元 (root) | 写し (`workers/kintai/logic/`) |
|---|---|
| `src/routes/kintai_day_summaries.rs` (SQL・Query・検査・行 → JSON) | `src/day_summaries.rs` |
| `src/routes/shift_overlaps.rs` | `src/shift_overlaps.rs` |
| `src/routes/shift_days.rs` | `src/shift_days.rs` |
| `src/routes/kintai.rs` の `parse_driver` | `src/common.rs` (`is_valid_month` は写しをやめ、共有 crate の `kintai_kosoku::window::is_valid_month` を再 export) |
| `src/routes/kintai.rs` の `map_cakephp_err` (503 の文言だけ「VPC の binding が無い」に読み替え) | `src/cakephp_relay.rs` の `map_cakephp_err` |
| `src/routes/kintai.rs` の `with_source_meta` | `src/cakephp_relay.rs` の `with_source_meta` (Worker は `live` だけ) |
| `src/routes/kintai.rs` の `DailyQuery`・`EventsQuery` と `daily`・`pdf_json` の検査の順・400 の文言 | `src/cakephp_relay.rs` の `DailyQuery`・`EventsQuery`・`CakephpRead::parse`・`MONTH_INVALID`・`DRIVER_INVALID` |
| 4 つの `read_tenant_of` / `tenant_of` (`[kintai_events]` → `[kintai_push]` の pin) | `src/common.rs` の `tenant_of` 1 つ (`KINTAI_TENANT_ID`) |
| `month_date_bounds` (DATE) と `month_bounds` (JST の TIMESTAMPTZ。`kintai_push::jst_day_bounds`) | `src/common.rs` の `month_bounds` + `jst_midnight` 1 つずつ |
| 4 つの `store` (`[kintai_push]` が無効なら 503) | `src/common.rs` の `no_db` (`KINTAI_HYPERDRIVE` が無ければ 503) |
| `src/routes/kintai.rs` の `events`・`rest_diff`・`reading_dates`・`tail_gap_probe` (検査・窓・応答の JSON) | `src/mariadb_reads.rs` |
| `src/routes/kintai.rs` の `map_repo_err` (`MariaDB 接続設定が未設定` / `MariaDB query failed: `) | `src/common.rs` の `mariadb_unconfigured`・`mariadb_fail` |
| `src/kintai_repo.rs` の `row_to_json` (`EVENTS_SQL` の 7 列) | `src/mariadb_rows.rs` の `event_row` |
| `src/kintai_repo.rs` の `all_row_to_json` (`ALL_EVENTS_SQL` の 5 列。`unko_no`・`vehicle` はキーごと出さない) | `src/mariadb_rows.rs` の `all_event_row` |
| `src/kintai_repo.rs` の `rest_row_to_json` (`REST_EVENTS_SQL` の 6 列。`vehicle` 無し) | `src/mariadb_rows.rs` の `rest_row` |
| `src/kintai_repo.rs` の `reading_date_row_to_json` (`OPERATION_READING_DATES_SQL` の 6 列) | `src/mariadb_rows.rs` の `reading_date_row` |
| `src/kintai_http_repo.rs` の `today_jst` | `src/mariadb_reads.rs` の `jst_today` (Worker が `Date.now()` を渡す) |
| `src/routes/dtako_day.rs` の `day_events` (検査の順・`day_range`・`build_operations` に base URL を渡す) | `src/dtako_reads.rs` の `DtakoRead::DayEvents` |
| `src/routes/dtako_worktime.rs` の `worktime` (検査の順・SQL の選び方・`aggregate`) | `src/dtako_reads.rs` の `DtakoRead::Worktime` |
| `src/routes/kintai.rs` の `kosoku_daily`・`kosoku_daily_all` (検査の順・起点 → 窓 → 生イベント → フェリーの順・フェリーの失敗を控除 0 にする) | `src/kosoku_reads.rs` の `parse_kosoku_daily`・`DailyRequest` |
| `src/routes/kintai_version.rs` の `version` と `src/kintai_version.rs` の `fetch_markers` (起点 → `VERSION_SQL`) | `src/kosoku_reads.rs` の `parse_version`・`version_sql`・`version_respond` |
| `src/routes/kintai_timecard.rs` の `drivers`・`src/kintai_diff.rs` の `drivers_page` (読みの部分) | `src/kosoku_reads.rs` の `parse_timecard_drivers`・`DriversRequest` |
| `src/routes/kintai_timecard.rs` の `window_events` | `src/kosoku_reads.rs` の `parse_timecard_events`・`WindowRequest` |
| `src/routes/kintai_timecard.rs` の `map_diff_err` (読みの失敗は全部 502、`kintai events read failed: `) | `src/kosoku_reads.rs` の `timecard_fail` |
| `src/kintai_repo.rs` の `mariadb_month_head_anchors` の運行の行 `(i64, String)` (`HEAD_RUN_ENDS_SQL` の 2 列) | `src/mariadb_rows.rs` の `head_run_end_row` |
| `src/kintai_repo.rs` の `HeadPunchRow` → `head_punch` (`HEAD_PUNCHES_SQL` の 4 列) | `src/mariadb_rows.rs` の `head_punch_row` |
| `src/kintai_repo.rs` の `FerryRow` → `ferry_row_to_json` (`FERRY_SQL` の 3 列) | `src/mariadb_rows.rs` の `ferry_row` |
| `src/kintai_version.rs` の `MarkerRow` (`VERSION_SQL` の 3 列、全部 CHAR) | `src/mariadb_rows.rs` の `version_row` |
| `src/kintai_repo.rs` の `fetch_timecard_driver_cds_between` の `u64` (`TIMECARD_DRIVERS_SQL` の 1 列) | `src/mariadb_rows.rs` の `timecard_driver_row` |
| `src/kintai_repo.rs` の `fetch_timecard_window` の行 (`TIMECARD_WINDOW_SQL` の 7 列 = `row_to_json`) | `src/mariadb_rows.rs` の `event_row` (events と共有) |

alc の etags の path・期間・応答の型 (`ETAGS_PATH`・`month_etags_bounds`・`UpstreamEtags`) は写しをやめ、共有 crate の
`kintai_kosoku::alc_events` を root と Worker が使う (Refs #322)。Worker に残るのは RPC の戻り (`{status, body}`) の読み方 (`read_etags`)
だけで、404 以外の失敗の扱いが root と違うのは上の unko-gaps の節のとおり。押し込み済みの運行一覧の SQL (`MONTH_OPERATIONS_SQL`)・`PUSHED_SOURCES`・`unsplit` の型 (`UnsplitOperation`) は共有 crate
(`kintai_kosoku`) に移し、root と Worker が同じものを使う (Refs #322、fold の I/O の流れを共有 crate に寄せた段)。unko-gaps の
判定の核・検査・応答 (`src/unko_gaps.rs` の残り) も写しではなく共有 (root の `src/routes/unko_gaps.rs` は axum・sqlx・alc の etags の読みと
`elapsed_ms` だけを持つ)。

**root の `src/routes/kintai.rs` (version の etag の glob の中) は動かせない**ので、daily・pdf-json の上の 3 行はオンプレ版の撤去までの
期限付きの写し。CakePHP への URL・multipart・応答の型 (`src/cakephp.rs`) と autoload の段取り・材料の SQL
(`src/dtako_autoload.rs`) は写しではなく共有 (root の `src/cakephp.rs`・`src/routes/dtako_autoload.rs`・`src/dtako_reset_material.rs`
は reqwest・axum・mysql_async の送受信だけを持つ)。移す前とオンプレ版が CakePHP へ送るリクエスト・autoload の応答が同じことは、
root の `tests/fixtures/` の snapshot (基点 dd2b9c4 の実物) が縛る。

**写しをやめて共有にしたもの** (Refs #322、Supabase への書き込みの部品の段): `change_log` (読みの SQL・期間の検査と、
書きの `build_changes`・SQL・bind の束)・`wage_range` (SQL・検査・詰め直し・応答)・`wage_snapshot` (丸ごと)・`wage_write`
(保存の SQL・検査・「前回と同じなら書かない」の判定・応答・bind の束) は `kintai-logic` が正本で、root (`src/change_log.rs`・
`src/routes/change_log.rs`・`src/wage_snapshot.rs`・`src/routes/wage_snapshot.rs`) は path 依存でそれを使う (sqlx の bind と
handler だけを持つ)。打刻と畳んだ 3 表の書き込みの純粋部分 (生行の写し・重複・署名・差分の計画・SQL・bind の束) は
`kintai-kosoku` の `kintai_push`・`kintai_fold` (root の `src/kintai_push.rs`・`src/kintai_fold.rs` は再 export と I/O だけ)。
移す前と SQL の文字列・bind の束が同じことは `kosoku/tests/pg_write_snapshot.rs`・`logic/tests/pg_write_snapshot.rs` が
基点 (a06a4d0) の sha256 で縛る。Worker の書き込みの口はこの部品の上に載る (上の節)。

fold の I/O を含む流れ (月ゲート・運行の突合・畳み・保存済みとの突き合わせ = `recalc_month`・`recalc_drivers`・`month_gate_report`・
`fold_month`) も `kintai-kosoku` の `fold_flow` (突合の計算は `unko_diff`) が正本で、I/O は 2 つの trait で受け取る:
生イベントの読み 3 本の `FoldEventsIo` (root は `dyn KintaiEventsApi`) と Supabase の読み書きの `FoldStoreIo` (root は
`KintaiPgStore` の sqlx)。形は `dtako_autoload` の `AutoloadIo` と同じ (`async fn` を直に書く。Send は要らない)。warnings・`unsplit`・
運行の突合は task_local ではなく呼び出し側の束 (`FoldSink`) に値で積む。時計は `FoldClock` で渡す (wasm32 では `Instant` も `Utc::now` も
使えない)。Worker 側の 2 つの trait の実装は kintai-logic の `fold_events` (読み。alc の RPC と、送った写しの読み `PushedEventsRead` を
`pg/src/fold_store.rs` の `FoldStore` が impl) と `pg/src/fold_store.rs` (書き)、口は下の「fold の 4 口」。

口の段取り (`/api/kintai/recalc` の 1 ページ = 遡り起点 → 月ゲート → 1 回読み → 母集団の 1 ページ → 畳み → stale → 封の 5 条件 →
応答の 23 キー、窓の受け口の畳み直し `fold_into`・`fold_window`・`merge_fold`、打刻の置き換え `apply_timecard_window`) は
`kintai-kosoku` の `route_flow` が正本 (root の `src/routes/kintai_recalc.rs`・`kintai_timecard.rs` は月の 400・書き先とテナントの解決・
エラーの status だけの殻)。打刻の置き換えの I/O は `TimecardWindowIo` (root は `KintaiPgStore`、Worker は kintai-pg の `FoldStore`)。
テストは `kosoku/tests/route_flow.rs` (fake の I/O。`fold_flow.rs` と `tests/common/` を共有)。

day-events・worktime の純粋部分そのもの (日の窓・畳み方・リンク・層 A の秒数) は写しではなく、オンプレ版と Worker が同じ
共有 crate `kintai-dtako` を使う。上の 2 行は handler の部分 (検査の順・どの SQL を読むか) だけの対応。
kosoku-daily・version・timecard の 2 本も同じで、応答を組む部分は共有 crate `kintai-kosoku` (オンプレ版と同じもの)、
上の `kosoku_reads.rs` の行は handler の部分だけの対応。

テストは `logic/tests/` (DB 不要)。元の単体テストのうちテナント・月の境界・store の写しは `tests/common.rs` に畳み、
handler を叩いていたものは同じ入力を `parse` に通す形に書き直した。DB を要する元の `tests/*_pg_test.rs` は写していない。

## fold の 4 口 (`GET`/`POST /api/kintai/recalc`・`POST /api/kintai/timecard/window`・`GET /api/kintai/stale-months`)

Cloud Run 版 (root の `src/routes/kintai_recalc.rs`・`kintai_timecard.rs` の `receive_window`・`stale_months.rs`) を移した。**段取り
(遡り起点 → 月ゲート → 1 回読み → 母集団の 1 ページ → 畳み → stale → 封、打刻の置き換え、窓の畳み直し) は共有 crate の
`kintai_kosoku::route_flow` を root と同じく呼ぶだけ** (写さない)。stale-months の範囲・SQL・応答は `kintai_logic::stale_months` (root も同じ)。
Worker に在るのは I/O の配線と HTTP の入出力だけ:

| 部品 | root (Cloud Run 版) | Worker |
|---|---|---|
| 読み (`FoldEventsIo`) | `HttpKintaiEventsRepo` (alc を reqwest + fallback の `PgKintaiEventsRepo` = relay が送った写し `kintai.kintai_events`。本番の設定は `http+pg`) | kintai-logic の `fold_events::WorkerFoldEvents` (alc は auth-worker の `KintaiAlcEntrypoint.dtakoEvents`・`dtakoEtags`、打刻と遡り起点は同じ写しを kintai-pg の `FoldStore` (`PushedEventsRead`) で。SQL と行の形は共有 crate の `kintai_kosoku::pushed_events`。**社内 MariaDB は読まない**) |
| 書き (`FoldStoreIo`・`TimecardWindowIo`) | `KintaiPgStore` (sqlx の pool) | kintai-pg の `FoldStore` (Hyperdrive の 1 接続を 1 リクエストで 1 回開き、window は置き換えと畳み直しを同じ接続で回す) |
| 時計 (`FoldClock`) | `SystemClock` (`Utc::now`・`Instant`) | `worker/src/fold.rs` の `WorkerClock` (`Date.now()` のミリ秒。`now_jst` は +09:00) |
| `KosokuParams` | 設定ファイル (`[kosoku]` 節が無く既定値) | 既定値 (`kintai_logic::fold_routes::params`)。`logic_version` は本番と同じ `6b683df00ffe6f18` (`logic/tests/fold_routes.rs`) |
| `code_sha` (応答の記録用) | root の `KINTAI_OUTPUT_SHA` | Worker の `KINTAI_WORKER_OUTPUT_SHA` (値は違う。版・指紋には入らない) |
| 経路・検査・失敗の写し | axum の handler | `kintai_logic::fold_routes` (100% gate) と `worker/src/fold.rs`・`reads.rs` の `stale_months` |

### 4 口の対照

| 口 | 認可 | 入力の検査 (順) | 400 | 403 | 503 | 502 | 応答 (200) |
|---|---|---|---|---|---|---|---|
| `GET /api/kintai/recalc` (preview。**書かない**) | なし | Query → `month` (`is_valid_month`) | `month は YYYY-MM で指定してください` / Query が読めない (`Failed to deserialize query string: …`) | — | binding 無し `[KINTAI_HYPERDRIVE] が無効です (書き先がありません)` / テナント / 段取りの月 (`bad month: …`) | `kintai events read failed: <種別>` (alc・写し) / `kintai push db failed: <SQLSTATE か固定の語>` | `recalc_page` の 23 キー (`month`・`apply`・`drivers`・`next_after_driver_cd`・`fold`・`stale`・`elapsed_ms`・`unsplit`・`unsplit_total`・`unko_diff*` 16 キー) |
| `POST /api/kintai/recalc` | **`X-Kintai-Write-Token`** | 認可 → 本文 (axum の `Json` と同じ 415 / 413 / 400 / 422) → `month` | 同上 (本文は `Failed to parse the request body as JSON: …` 等) | 固定文言 | 同上 + `KINTAI_WRITE_TOKEN` が読めない | 同上 | 同上 (`apply: true` で初めて書く) |
| `POST /api/kintai/timecard/window` | **`X-Kintai-Write-Token`** | 認可 → 本文 (同上) → `months` が空 → 最初の不正な月 | `months が空です` / `month は YYYY-MM です: <月>` | 固定文言 | 同上 | 置き換え (署名読み・置き換え) の DB の失敗 = `kintai push db failed: <種別>` | `TimecardWindowResult` (`drivers`・`drivers_written`・`drivers_changed`・`days_written`・`days_deleted`・`events_written`・`deduped`・`rejected`・`unknown_states`・`misplaced`・`dry_run`・`elapsed_ms`) + `fold` なら `fold` か `fold_error`・`fold_error_status`、と `stale` か `stale_error` |
| `GET /api/kintai/stale-months` | なし | Query → `from`・`to` (`resolve_range`) | `to は YYYY-MM で指定してください` / `from は …` / `from は to 以前にしてください` / `月範囲 上限36` / Query が読めない | — | binding 無し (同上) / テナント | `kintai.day_summaries stale read failed: <種別>` | `{logic_version, from, to, default_window_months, months: [{month, stale_drivers, total_drivers}]}` |
| `GET /api/kintai/alc-events` (診断。**書かない**) | なし | Query → `driver`・`from`・`to` (JST の `YYYY-MM-DD`、`to` の日を含む。62 日まで) | `from は YYYY-MM-DD で指定してください` / `to は …` / `from は to 以前にしてください` / `期間は 62 日までにしてください` / Query が読めない | — | binding 無し (同上) / テナント | `kintai events read failed: <種別>` (alc・写し) | fold と同じ読み (alc + 写しの借りる行) の 1 人ぶん: `{driver, from, to, alc_only, shifts: [{start, end, minutes}], operations: [{unko_no, vehicle, first, last, events, states}], events, borrowed, warnings}`。`shifts` は渡した期間の行だけで組むので、端の勤務は fold (月の読み窓) と違いうる |
| `GET /api/kintai/rest-start-overrides` (**書かない**) | なし | Query → `from`・`to` (JST の `YYYY-MM-DD`、`to` の日を含む) | `from は YYYY-MM-DD で指定してください` / `to は …` / `from は to 以前にしてください` / Query が読めない | — | binding 無し (同上) / テナント | `kintai.rest_start_overrides: <種別>` | 休息の開始がその範囲の補正: `{from, to, overrides: [{driver_cd, rest_start_at, last_move_at, unko_no}]}` |
| `PUT /api/kintai/rest-start-overrides` | `X-Kintai-Write-Token` | Json → `items` (1〜200 件) → 1 件ずつ (`driver_cd` > 0・`rest_start_at`/`last_move_at` は JST の `YYYY-MM-DD HH:MM:SS`・`last_move_at` は `rest_start_at` より前の 1 時間以内・`unko_no` は 22 桁) | `items は 1〜200 件にしてください` / `driver_cd が不正です: …` / `… は YYYY-MM-DD HH:MM:SS で指定してください: …` / `last_move_at は rest_start_at より前の 1 時間以内にしてください: …` / `unko_no は 22 桁の数字です: …` | — | binding 無し (同上) / テナント | `kintai.rest_start_overrides: <種別>` | `{written}`。同じ (乗務員, 休息の開始) は置き換える。補正の月と前の月の月ゲート (`kintai.fold_gate`) を消す (補正は alc の指紋を変えないので、消さないと recalc が読み直さない)。**畳み直さない** — 呼び手が続けて `POST /api/kintai/recalc` を叩く。fold は alc の `休息` の行のうち乗務員と開始 (秒まで) が一致するものの開始を `last_move_at` に差し替える |

- **同じ path で method が違う**: `GET /api/kintai/recalc` は読みの口 (認可なし・`apply` を持たないので書けない)、`POST` は書き込みの口。他の method は 405。
  判定は `kintai_logic::fold_routes::FoldRoute::from_request` (経路の表で最初に見る)
- **window の畳み直しの失敗は 200** (root と同じ): 打刻は書けているので、`fold_error` (本文)・`fold_error_status` (status) と、独立に試した
  `stale` / `stale_error` を応答に足す (`route_flow::fold_into`)
- **502 の本文と `fold_error`・`stale_error` は種別だけ**: DB は kit の `kind` (SQLSTATE か固定の語)、上流 (alc の RPC) は
  `fold_routes::kind_only` (最初の `": "` より前の固定の頭と、空白・`.`・`/`・引用符を含まない 64 文字以内の種別の語だけ) で削る。
  上流の本文の抜粋・serde の文言・接続先は出さない (`logic/tests/fold_routes.rs`・`pg/tests/window_parity.rs`)
- 503 の段取りの月 (`bad month: …` / `months が空です`) は口が先に月を検査するので通常は起きない (root の `NotConfigured` と同じ 503・同じ文言)

### root との違い

| | root (Cloud Run 版) | Worker |
|---|---|---|
| 認可 | edge の CF Access だけ | POST の 2 本は `X-Kintai-Write-Token` (書き込みの口と同じ。無い・違う = 403、binding が読めない = 503)。GET の 2 本はなし |
| テナント | 書き先は `X-Tenant-ID` (pin と食い違えば 403・どちらも無ければ 400)、読み先との不一致は 403 (`assert_same_tenant`)。stale-months は `[kintai_events]` → `[kintai_push]` の pin | 既定は `KINTAI_TENANT_ID` の pin (空・不正は 503 `読み先のテナントが決まりません (KINTAI_TENANT_ID を設定してください)`)。`X-Kintai-Tenant-Id` で既定以外を名指しされたら Supabase も alc (`tenantId`) も同じテナントで読み書きする (読み先と書き先が食い違わないので不一致の 403 は無い。許可外の名指しは 403) |
| 503 (書き先が無い) | `[kintai_push] が無効です (書き先がありません)` | `[KINTAI_HYPERDRIVE] が無効です (書き先がありません)` |
| 502 の本文 | `kintai events read failed: <上流の文言そのまま>` / `kintai push db failed: <sqlx の文言>` / `kintai.day_summaries stale read failed: <sqlx の文言>` | 同じ頭 + **種別だけ** |
| 読みの binding が無い (`KINTAI_ALC_RPC`) | 読みの失敗として 502 | 同じく 502 (`kintai events read failed: …`。root の `map_push_err` に合わせる)。写しは書きと同じ `KINTAI_HYPERDRIVE` なので、無ければ先に 503 |
| `max_drivers` | `usize` (64 bit) | 同じ型だが wasm32 の `usize` は 32 bit。`4294967295` を超える値は Query なら 400・本文なら 422 (root は 150 に丸める)。上限 150 なので実害は無い |
| `code_sha` | root の版 | Worker の版 (上の表) |

### 比べ方

- 経路・認可の振り分け・400 の文言・失敗の写し・`logic_version`・時計: `logic/tests/fold_routes.rs` (DB 不要、100% gate)
- 打刻の置き換え: `pg/tests/window_parity.rs` が Worker の `FoldStore` に固定の窓を流し、応答 (`elapsed_ms` を除く)・
  `kintai.kintai_events`・`event_changes`・`stored_window_signatures` の戻りが固定した期待値 (root の `apply_timecard_window` (sqlx)
  と一致していた値) になることを実 postgres で確かめる。
  上流の失敗が `fold_error` に種別だけで載ること、DB の失敗が `kintai push db failed: <SQLSTATE>` だけになることも同じファイル
- fold の書き (`FoldStoreIo`): `pg/tests/fold_store_parity.rs` (Worker で書いた行を Worker の読みで読み戻して一致すること (往復) と
  件数。月ゲートの材料・運行一覧・`stale_state`・`recalc_driver_page` は固定値)、読み (`FoldEventsIo`):
  `pg/tests/fold_events_parity.rs` (固定の写し・固定の alc の応答に対する `all_events_between`・`month_head_anchors`・
  `dtako_month_read_since` の要求の並びと戻り値。期待値は root の `HttpKintaiEventsRepo` + `PgKintaiEventsRepo` = 本番の Cloud Run 版
  の構成と一致していた値。`PUSHED_SOURCES` 外の source・窓の外・別テナントの行が入らないこと)。
  写しの SQL 3 本が root から移す前と同じことは `kosoku/tests/pushed_events_snapshot.rs` (sha256)
- 実機 (Hyperdrive・RPC・VPC の経路) は CI では通せない — `wrangler dev --remote` で 1 か月の preview (`GET /api/kintai/recalc?month=`) を叩く

## 拘束サマリ (restraint) の 3 口 — D1 (`KINTAI_RESTRAINT_DB`)

オンプレ版 (root の `src/routes/restraint.rs`・`src/restraint_store.rs`) が SQLite (`restraint_local.sqlite`) に持っていた拘束サマリの写しを
**D1** に移した。書くのは relay (nuxt-dtako-admin の dtako-scraper-relay)、読むのは relay の wage-report と月タブ。
**path・検査の順・400 の文言・応答の JSON (キーの順まで)・書く表の中身はオンプレ版と同じ** (呼び手の切替はまだ)。
検査・SQL の文字列・bind の並び・応答の組み立ては共有 crate `kintai-logic` の `restraint` をオンプレ版と**同じものを使う** (写さない)。
D1 だけの部分 (1 回の `batch` に流す文の束・結果の行の読み取り・D1 だけの失敗) は `restraint_d1`。

| 口 | 認可 | 入力の検査 (順) | D1 への往復 | 応答 |
|---|---|---|---|---|
| `PUT /api/restraint/summaries` | `X-Kintai-Write-Token` | 本文 (axum の `Json` と同じ 415 / 413 / 400 / 422) → `comp_id` → `source` → `month` → entries (`driver_cd` 空・no_data でないのに summary 無し) → entries の数 (500 まで) | 1 回の `batch` (= 1 transaction): 載った乗務員ごとに `restraint_summary` を upsert → `restraint_sync_state` を upsert (`row_count` は同じ batch の中の副問い合わせで数える) | `{saved, synced_at}` |
| `GET /api/restraint/wage-source` | なし | Query → `comp` → `month` | 1 回の `batch` で 8 文 (当月・前月 × theearth・timecard の `synced_at` と行) | `{comp_id, month, prev_month, current_theearth, current_timecard, prev_theearth, prev_timecard}` |
| `GET /api/restraint/synced-months` | なし | Query → `comp` | 1 文 (`scope LIKE 'comp:%'`、接頭辞で別 comp を落とす) | `{entries: [{source, month, synced_at, row_count}]}` (scope 昇順) |

### オンプレ版との対照

| | オンプレ版 (SQLite) | Worker (D1) |
|---|---|---|
| 認可 | edge の CF Access だけ (Worker ではない) | PUT は `X-Kintai-Write-Token` を Secrets Store の `KINTAI_WRITE_TOKEN` と照合 (書き込みの 2 本と同じ。無い・違う = 403、binding が無い = 503)。GET は認可なし |
| 400 (検査) | `{"error": "comp_id が不正です"}` 等 | **同じ** (共有 crate の文言) |
| 400 (entries が 500 件超) | 無い | `{"error": "entries は 1 回の PUT で 500 件までです (分けて PUT してください)"}` |
| 本文・Query が読めない | axum の拒否 (平文) | **同じ** (`common::parse_json`・`parse_query`) |
| 403 | 無い (edge) | `{"error": "書き込みの口には正しい X-Kintai-Write-Token が要ります"}` |
| 503 | store が無効 (`sqlite_path` 空・open 失敗): `拘束サマリ store が利用できません ([restraint] sqlite_path を確認してください)` | **条件は同じ** (書き先が無い = `KINTAI_RESTRAINT_DB` の binding が無い)、**文言は Worker 用**: `拘束サマリの D1 (KINTAI_RESTRAINT_DB) の binding がありません`。PUT の書き込みの認可の設定が読めないのも 503 |
| 500 / 502 | store の読み書きの失敗は 500 `拘束サマリ store の読み書きに失敗しました` | 502 `拘束サマリの D1 の読み書きに失敗しました: <種別>` (`bind`・`batch`・`query`・`rows`。D1 の message は出さない) |
| 書く表 | `restraint_summary`・`restraint_sync_state` (同じ定義) | 同じ 2 表 (`migrations/0001_restraint.sql`) |
| `synced_at` | `format_synced_at(Utc::now())` (RFC3339・ナノ秒 9 桁・`+00:00`) | 同じ書式 (`Date.now()` のミリ秒から。小数部の下 6 桁は 0) |
| 壊れた summary_json の行 | 行単位で落として warn | 同じ (行単位で落として `console_error`) |

**確かめ方**: `pg/tests/restraint_d1_parity.rs` が、D1 と同じ文の束を native の SQLite で 1 transaction ずつ流した経路 (表は
`SCHEMA_SQL`、行は D1 と同じ「列名をキーにした object・数は浮動小数」で受ける) に固定の要求の列 (成功・400・本文 / Query の拒否・
部分上書き・年跨ぎ・`LIKE` の `_` で別 comp が混ざらないこと) を与え、status と本文のバイト列 (`synced_at` の値だけ伏せる) が
固定した期待値 (オンプレ版の axum の handler + rusqlite の store と一致していた値) になることを確かめる。wasm 専用の部分 (binding・JsValue への写し) は `wrangler dev --local` で
確かめた (下の「ローカル検証」)。

### 1 回の PUT の entries の上限 — 500

D1 の `batch` は文ごとに 1 クエリと数え、Workers Paid の 1 invocation の上限は 1000 クエリ。PUT は entries + 1 文なので、その半分の 500 に
した。今の量は 1 か月あたり約 70 名 (2,091 行・最大 9.3KB の summary_json、2026-10-10 の実測)。本文の上限 (2MB、axum と同じ) の方が先に
効くことが多い。どちらも超えるなら relay が分けて PUT する (載った乗務員だけを upsert するので冪等)。1 文の bind は 8 個 (D1 の上限は 100)。

### binding と migration

- `[[d1_databases]]` の `KINTAI_RESTRAINT_DB` (database `ichibanboshi-kintai-restraint`、`migrations_dir = "migrations"`) を**トップレベルにだけ**置く
- 表の定義の正本は `worker/migrations/0001_restraint.sql`。共有 crate (`restraint::SCHEMA_SQL`) が `include_str!` で読み、オンプレ版は open の
  たびにこれを流す (`IF NOT EXISTS`。`PRAGMA user_version` はオンプレ版の init だけが持つ)。**適用済みの migration は変えない** (表を変えるなら
  `0002_*.sql` を足す)
- **本番 D1 への適用は人が 1 回だけ手で打つ**: `cd workers/kintai/worker && npx wrangler d1 migrations apply KINTAI_RESTRAINT_DB --remote`。
  CI の deploy は当てない (org の token に D1:Edit が無いとタグ deploy が全部止まるため)。deploy job は `wrangler d1 migrations list --remote` で
  **未適用が 0 件であることだけ**を確かめ、残っていれば deploy しない。PR の job は runner の中の local D1 に当てて、当たることを確かめる

### 既存データは移さない — relay の resummarize で作る

SQLite の中身は relay が push した写しで、relay の resummarize (全月) で作り直せる。だから D1 へは**コピーしない**。

### 切り替えの順序 (この順でないと月タブが全部「未同期」になる)

1. **relay の書き先に Worker を足す** (オンプレ版と Worker の両方に PUT する。Worker へは `X-Kintai-Write-Token` を載せる)
2. **D1 へ resummarize (全月)** を回す (`synced-months` が全月そろうまで)
3. **relay の読み先を Worker に切る** (`wage-source`・`synced-months`)

先に 3 をやると、D1 が空のうちは `synced-months` が空になり、月タブが全部「未同期」と出る。`wage-source` は `synced_at = null` なら
relay が R2 にフォールバックするので値の正しさは保たれる (遅くなるだけ)。

## テナント (既定と `X-Kintai-Tenant-Id`)

dtako の会社ごとに Supabase / alc のテナントが違う。呼び手 (relay) は会社から引いたテナントを `X-Kintai-Tenant-Id` で付けて呼ぶ。
**解決は kintai-logic の `common::resolve_tenant` 1 つ**で、Supabase を開く全経路 (`reads::open_db` の `preflight` / `write_preflight`。
読み・書き・fold が全部ここを通る) と alc の RPC がこれを使う。

| 入力 | 結果 |
|---|---|
| ヘッダ無し | 既定 (`KINTAI_TENANT_ID`)。今までと完全に同じ (空・UUID でない・nil は 503、口ごとの検査の順も同じ) |
| ヘッダが既定と同じ UUID | 既定 (どの口も通る。alc に `tenantId` は渡さない) |
| ヘッダが `KINTAI_TENANT_IDS` (カンマ区切り) に入っている | 既定以外として採用 |
| ヘッダが UUID でない・nil・空・どちらにも入っていない | **403** `X-Kintai-Tenant-Id のテナントは許可されていません` |

**既定以外のテナントで通す口は許可の列挙** (`worker/src/probe.rs` の `Route::reach`)。関門は fetch の入口
(`common::tenant_gate`) で、口を走らせる前に 403 を返す:

| 口 | 読み書きする先 | 既定以外のテナント |
|---|---|---|
| `GET /api/kintai/{day-summaries,shift-overlaps,shift-days,change-log,wage-range,timecard/signatures}` | Supabase | 通す |
| `GET /api/kintai/unko-gaps` | Supabase + alc (etags、`tenantId` 付き) | 通す |
| `GET`/`POST /api/kintai/recalc`・`POST /api/kintai/timecard/window`・`GET /api/kintai/stale-months` (fold) | Supabase + alc (`tenantId` 付き) | 通す |
| `POST /api/kintai/{timecard,wage-snapshot}` | Supabase | 通す |
| `POST /api/dtako/autoload` | 社内 CakePHP | **403** |
| `POST /api/dtako/autoload-pending` | 社内 CakePHP | **403** |
| `GET /api/kintai/{daily,pdf-json,ichiban-check}` | 社内 CakePHP | **403** |
| `POST /api/dtako/makecsv` | 社内 CakePHP | **403** |
| `POST /api/dtako/cars` | 社内 CakePHP | **403** |
| `GET /api/kintai/{events,rest-diff,reading-dates,tail-gap-probe,day-events}`・`GET /api/dtako/worktime` | 社内 MariaDB | **403** |
| `GET /api/kintai/{kosoku-daily,version,timecard/drivers,timecard/events}` | 社内 MariaDB | **403** |
| `PUT /api/restraint/summaries`・`GET /api/restraint/{wage-source,synced-months}` | D1 | **403** |
| `POST /probe` | 社内 MariaDB | **403** |

403 の本文は `このテナントでは使えません (社内の勤怠データは既定テナントにしかありません)`。404・405 は関門を通さない。

- alc (`KINTAI_ALC_RPC`) へは、解決したテナントが既定以外のときだけ `dtakoEtags(search, tenantId)` / `dtakoEvents(search, tenantId)` で渡す。
  既定なら 1 引数のまま (auth-worker 側が未対応でも今と同じ動作)。auth-worker は許可リスト外の `tenantId` を 403、許可リスト未設定を 503 で返す
- 打刻 (`kintai.kintai_events`) の無いテナントでは、fold の入力は alc の運行データだけ (打刻の無い乗務員は `ShiftSource::Rest` で畳まれる)
- `Route::reach` (worker crate) は native のテストを持たない。判定の本体 (`resolve_tenant`・`tenant_gate`) は `logic/tests/common.rs`
- **deploy の順**: auth-worker (`tenantId` を受ける版) → この Worker (タグ `worker-kintai-v*`) → relay (ヘッダを付ける版)。
  この Worker が先に出ても、ヘッダが来ないうちは今と同じ

## 到達面と認可

Service Binding 専用 (route・workers.dev・preview 無し)。資格情報は Secrets Store の binding で読み、呼び手の cookie・Authorization は受け取らない。

- **読みの口 (GET 全部。`timecard/signatures`・`recalc` の preview・`stale-months` を含む) は認可なし** (ユーザー決定 2026-10-10、一番星と同じ)。関門は呼び手の側
  (relay の共有 secret、kyuyo-mcp の OAuth)
- **書き込みの口 (`POST /api/kintai/timecard`・`POST /api/kintai/wage-snapshot`・`POST /api/kintai/recalc`・`POST /api/kintai/timecard/window`・`POST /api/dtako/autoload`・`POST /api/dtako/autoload-pending`・`POST /api/dtako/makecsv`・`PUT /api/restraint/summaries`) は Worker が共有 secret を照合する** (ユーザー決定
  2026-10-10。autoload は CakePHP を通して `dtako_events`・`time_card_dtako` を書き換えるので書き込みの口として扱い、`preview=true` も照合する)。読みのために binding を持つ呼び手が POST を転送しても書けないようにするため。ヘッダー `X-Kintai-Write-Token` を
  Secrets Store の `KINTAI_WRITE_TOKEN` と照合し (両方を sha256 にして 32 バイトを定数時間で比べる。`logic/src/write_auth.rs`)、
  無い・違う = 403 (固定文言)、binding が無い・読めない・空 = 503。値は repo に書かない (GCP の Secret Manager が正本)

## binding (`worker/wrangler.toml`)

- `KINTAI_MARIADB_VPC` — Workers VPC の VPC Service (TCP 3306)。宛先 host:port は Service 側で固定。`service_id` は VPC Service `ichibanboshi-kintai-mariadb` の id
- `KINTAI_CAKEPHP_VPC` — Workers VPC の VPC Service (HTTP)。宛先 host:port は Service 側で固定。`service_id` は VPC Service `ichibanboshi-kintai-cakephp` の id。
  無ければ CakePHP の 3 本は 503 (autoload の `preview` は `configured: false`)。**トップレベルにだけ置く** (check-exposure の (i))
- `KINTAI_MARIADB` — Secrets Store の secret。JSON `{"user":…,"password":…,"database":…}` (どれも空でない文字列)。未投入なら `/probe` と MariaDB の口は 503
  (timecard の 2 本だけは元と同じく 502)
- `KINTAI_WRITE_TOKEN` — Secrets Store の secret (書き込みの口の共有 secret。store は `KINTAI_MARIADB` と同じ)。無ければ書き込みの口 (Supabase の 2 本・fold の POST 2 本・autoload・拘束サマリの PUT) は 503
- `KINTAI_RESTRAINT_DB` — 拘束サマリの D1 (`[[d1_databases]]`、`migrations_dir = "migrations"`)。**トップレベルにだけ置く**。無ければ restraint の 3 口は 503
- `KINTAI_HYPERDRIVE` — Supabase への Hyperdrive (分割 worker と共有の実行用ロールの設定)。**トップレベルにだけ置く**。無ければ Supabase の口 (読み 7 本・書き 2 本・fold の 4 本) は 503
- `KINTAI_ALC_RPC` — auth-worker の勤怠 Worker 専用の `KintaiAlcEntrypoint` への Service Binding (`[[services]]`、`service = "auth-worker"`・`entrypoint = "KintaiAlcEntrypoint"`)。
  unko-gaps が `dtakoEtags(search)` で alc の etags を、fold の読み (`FoldEventsIo`。recalc・timecard/window の口) が `dtakoEtags(search)` と
  `dtakoEvents(search)` で etags と全乗務員の生イベントを読むのに使う (渡すのは query の鍵だけで、path・method・既定の tenant は auth-worker 側で
  固定。既定以外のテナントのときだけ第 2 引数 `tenantId` を足す — 下の「テナント」の節)。**トップレベルにだけ置く** (check-exposure の (k))。無ければ unko-gaps は 503・fold の読みは 502 (`kintai events read failed: …`)
- `KINTAI_RYOHI_BASE_URL`・`KINTAI_DTAKO_BASE_URL` (`[vars]`) — day-events のリンクの base URL。空 = そのリンクを省く。本番は deploy 時に同名の repo variable を `--var` で渡す (社内ホスト名を repo に書かない)
- `KINTAI_TENANT_ID` (`[vars]`) — 既定のテナントの UUID。本番は deploy 時に repo variable `KINTAI_EVENTS_TENANT_ID` (Cloud Run 版と同じ) を `--var` で渡す (git 履歴に UUID を焼かない)。ここは空のままで、空の間は `GET /api/kintai/*` は 503
- `KINTAI_TENANT_IDS` (`[vars]`) — 既定のほかに `X-Kintai-Tenant-Id` で選べるテナント (カンマ区切りの UUID)。空なら既定だけ。本番は deploy 時に repo variable `KINTAI_EVENTS_TENANT_IDS` を `--var` で渡す (未設定・空なら渡さない = 既定だけ。UUID を git に焼かない)
- `CF_VERSION_METADATA` — 版の元
- `[limits] cpu_ms = 120000` — kosoku-daily の全員版のため (上記)
- 外から届かない: `workers_dev = false` / `preview_urls = false` / route・env なし / `LOCAL_*` の var なし /
  hyperdrive・secrets_store_secrets・vpc_services・d1_databases・services はトップレベル以外に無い / `KINTAI_CAKEPHP_VPC` がトップレベルにある /
  services の `KINTAI_ALC_RPC` が 1 つだけあり auth-worker の `KintaiAlcEntrypoint` を指す / 書き込みの口 (`worker/src` の `Route::Write`・`Route::Restraint`・`Route::Fold`) があるなら
  `KINTAI_WRITE_TOKEN` の binding がある / 拘束サマリの口 (`Route::Restraint`) があるなら `KINTAI_RESTRAINT_DB` (database 名・`migrations_dir`) がある。`scripts/check-exposure.sh` が CI で検査し、`check-exposure-test.sh` が陰性対照

## 構成

- `mysql/` (`kintai-mysql`): I/O を持たない純粋なコーデック。`packet.rs` (枠・length-encoded の値) / `handshake.rs` (Initial Handshake v10・
  HandshakeResponse41・mysql_native_password・Auth Switch) / `response.rs` (OK / ERR / EOF・COM_QUERY・テキストの結果セット) /
  `bind.rs` (名前付き引数を整数・日時・NULL・数字だけの文字列のリテラルに展開) / `retry.rs` (接続のやり直しの判断)。
  CLIENT_DEPRECATE_EOF は立てない (結果セットは EOF で区切られる形に固定)。テストは `mysql/tests/codec.rs`、100% 行カバレッジ gate は `coverage_100.toml`
- `kosoku/` (`kintai-kosoku`): 拘束・休息の純粋ロジックと fold (**勤怠の版 `logic_version` = `sha256(LOGIC_BASE | KosokuParams)` の先頭 16 桁**)。
  **計算結果を変えたら `src/kintai_fold.rs` の `LOGIC_BASE` を手で上げ**、`KINTAI_GOLDEN_APPEND=1 cargo test -p kintai-kosoku --test logic_golden`
  で `tests/golden/logic_outputs.tsv` に行を足す (追記のみ。上げ忘れは golden が落とす)。コメント・移設では上げない (= 畳み直し不要)。
  残る穴: 固定入力 `tests/golden/fold_input.json` が通らない分岐だけを変えた変更は golden で検知できない
- `dtako/` (`kintai-dtako`): day-events と dtako/worktime の純粋部分 (`day.rs`・`worktime.rs`)。**repo ルートの package も path 依存で使う共有 crate**
  (root の 2 つの route は handler だけ)。依存は serde_json・chrono・kintai-kosoku だけ。root の `build.rs` の `KINTAI_OUTPUT_SHA` (version の etag) の glob の外
  (元の route と同じ分類。`kintai-kosoku` に入れると etag が変わり、`kintai-logic` に入れると postgres-types 等が root に入るので別 crate)。100% 行カバレッジ gate は `coverage_100.toml`
- `logic/` (`kintai-logic`): Supabase を読む 6 本と社内 MariaDB を読む 10 本の口の純粋部分 (上の対応表)、Supabase への書き込みの
  部品 (変更履歴 `change_log`・賃金スナップショット `wage_write`・timecard の検査 `timecard_write`・認可 `write_auth`、本文の読み方
  `common::parse_json`)、社内 CakePHP への中継 (`cakephp`・`dtako_autoload`・`cakephp_relay`)、拘束サマリの 3 口 (`restraint` = オンプレ版と共有の検査・SQL・応答、
  `restraint_d1` = D1 の文の束・行の読み取り)、取り込み漏れ候補の `unko_gaps` (root と共有の判定の核・検査・応答と、写しの alc の etags の読み方)、fold の 4 口の殻の `fold_routes` (経路・入力の検査・失敗の写し・時計・`KosokuParams`)。**repo ルートの package も path 依存で使う** (書き込みの部品と
  `change_log`・`wage_range`・`wage_snapshot`・`cakephp`・`dtako_autoload`・`restraint`。root の build.rs の version の etag の glob の外)。100% 行カバレッジ gate は `coverage_100.toml`
- `worker/` (`kintai-worker`): `lib.rs` (fetch・段ごとの打ち切り時間・MariaDB の 10 本の往復。1 接続を開く `open` とクエリ 1 本の `query`) /
  `build.rs` (version の etag の版 `KINTAI_WORKER_OUTPUT_SHA`) / `conn.rs` (socket とコーデックの間) / `probe.rs` (経路・段・応答・資格情報の検証) /
  `reads.rs` (Hyperdrive への接続・テナント・`tenant_tx` の中の `query_typed`・行の詰め直し) / `writes.rs` (書き込みの口: 認可 → 本文 → `kintai-pg`。autoload は認可の後 `cakephp.rs`) /
  `cakephp.rs` (CakePHP への fetch (`redirect: manual`・打ち切り) と autoload の ① ② ③ の送受信) /
  `restraint.rs` (拘束サマリの 3 口: 認可 → 本文・Query → D1 の `batch`) / `alc.rs` (auth-worker の RPC `KintaiAlcEntrypoint.dtakoEtags`・`dtakoEvents` で alc の etags と生イベントを読む) /
  `fold.rs` (fold の 4 口: 認可 → 入力 → `FoldStore` と読みを配線して `route_flow` を呼ぶ・`WorkerClock`。stale-months の DB の往復は `reads.rs`) / `migrations/` (D1 の migration。表の定義の正本) /
  `transport.rs` (socket) / `tcp.rs` (VPC の `connect()` extern)。`tcp.rs`・`transport.rs` は `workers/ichiban` から写した (共有 crate に畳むのは本実装の段で)

- `pg/` (`kintai-pg`): Supabase への書き込み (`stored_day_signatures`・`replace_window`・`apply_timecard_batch`・`put_wage_snapshot`)。
  fold の書き込み側 `FoldStoreIo` (9 メソッド。`stale_state`・`recalc_driver_page` を含む) は `src/fold_store.rs` の `FoldStore` (1 接続を mutex で持ち、メソッドごとに `tenant_tx` 1 回)。同じ `FoldStore` に fold の読みのうち送った写しの 3 本 `PushedEventsRead` (kintai-logic の trait。SQL は `kintai_kosoku::pushed_events`) と、打刻の置き換え `TimecardWindowIo` (`stored_window_signatures`・
  既存の `replace_window` を同じ接続で) も impl する。失敗の写しは `FoldStoreError::into_fail` (502 は種別だけ)。
  書いた行・読み戻しの固定は `tests/fold_store_parity.rs`・`tests/window_parity.rs` (実 DB)。
  kit の `tenant_tx` の中の `query_typed` / `execute_typed` だけで、native でも動く (Worker は Hyperdrive の接続を、テストは native の
  tokio-postgres の接続を渡す)。実 DB が要るので 100% gate には入れず、`pg-parity` job が固定の期待値と突き合わせる (repo ルートの package への
  dev-dependency は持たない)。拘束サマリの D1 の経路の SQLite のテスト (`tests/restraint_d1_parity.rs`、DB 不要) もここに置く

- `output_sha.rs`: ソースのハッシュの畳み方 (`fold_output_sha`。version の etag と記録用の `code_sha`)。repo ルートの build.rs と `worker/build.rs` が `include!` する (crate の src の外 = どちらの glob にも入らない)

独立した workspace (repo ルートの package・`workers/ichiban`・`workers/kyuyo` からは参照されない)。
ただし repo ルートの package は `kintai-logic`・`kintai-kosoku`・`kintai-dtako` に path 依存するので、**これらの crate の依存を変えたら root の `Cargo.lock` も同じ PR で更新する** (`cargo metadata --format-version 1`。忘れると main の GCP image が `--locked` で落ちる。`worker-kintai.yml` が PR で検査する)。

## ローカル検証

`cargo test -p kintai-mysql -p kintai-logic -p kintai-kosoku -p kintai-dtako` (DB 不要)。`kintai-pg` は
`KINTAI_TEST_DATABASE_URL` (使い捨ての postgres) を渡して `cargo test -p kintai-pg` (無ければ `root_parity` は失敗する)。Worker は `cargo build --target wasm32-unknown-unknown` と clippy まで。
ローカルで VPC や Secrets Store を迂回する var は持たないので、実接続は VPC Service と `KINTAI_MARIADB` を用意してから
`wrangler dev --remote` で `POST /probe` と MariaDB の 10 本 (day-events のリンクを出すなら `--var "KINTAI_RYOHI_BASE_URL:…"` 等)。Supabase の 5 本も同じく `wrangler dev --remote` (Hyperdrive の経路は CI では通せない)。
`--var "KINTAI_TENANT_ID:<UUID>"` を渡すと Supabase の口が 503 ではなく答える。書き込みの 2 本は `KINTAI_WRITE_TOKEN` の値を
`X-Kintai-Write-Token` に載せて叩く (Supabase に書くので、書いてよい月・乗務員で)。CakePHP の daily・pdf-json はそのまま叩ける。
**autoload は社内の取り込みを実際に走らせる** (preview 以外) — 対象の運行を選んでから 1 回だけ。

拘束サマリの 3 口は local の D1 で回せる (本番の D1 にも token にも触らない)。`worker-build --release` の後、
`npx wrangler d1 migrations apply KINTAI_RESTRAINT_DB --local --persist-to <dir>` → `npx wrangler secrets-store secret create <store_id>
--name KINTAI_WRITE_TOKEN --value <任意> --scopes workers --persist-to <dir>` → `npx wrangler dev --local --persist-to <dir>` で叩く
(`vpc_services`・`hyperdrive` は local で起動できないので、`d1_databases` と `secrets_store_secrets` の `KINTAI_WRITE_TOKEN` だけを書いた
使い捨ての設定ファイルを `-c` で渡す)。dev の D1 に PUT してよいのは local と dev の D1 だけ。

## 本番 deploy

タグ `worker-kintai-v*` の push で `.github/workflows/worker-kintai.yml` の deploy job が `wrangler deploy --tag <タグ> --message <git SHA>`
を打つ (org の secret `CLOUDFLARE_API_TOKEN`)。main への merge では本番に出ない。
既定のテナントは repo variable `KINTAI_EVENTS_TENANT_ID`、既定のほかに選べるテナントは `KINTAI_EVENTS_TENANT_IDS` (カンマ区切り。
未設定・空なら `--var` を付けない = 既定だけ。要素は 1 つずつ小文字 hex の UUID (nil 以外) か検査する) を `--var` で渡す。
