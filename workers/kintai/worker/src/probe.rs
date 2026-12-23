//! 経路判定・失敗の段と応答の写像(純粋ロジック。資格情報 JSON の検証は vpc-mysql)。
//! workers/ichiban の `worker/src/probe_logic.rs` の形を写している。

use kintai_logic::cakephp_relay::CakephpRead;
use kintai_logic::common::Reach;
use kintai_logic::dtako_reads::DtakoRead;
use kintai_logic::fold_routes::FoldRoute;
use kintai_logic::kosoku_reads::KosokuRead;
use kintai_logic::mariadb_reads::MariadbRead;
use kintai_mysql::retry::Phase;

use crate::restraint::Restraint;
use serde::Serialize;

/// 経路判定の結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    /// `POST /probe` — 繋いで `SELECT 1, VERSION(), …` を流す
    Probe,
    /// `GET /api/kintai/*` — Supabase (Hyperdrive) を読む 7 本 (`timecard/signatures` と、alc の etags も読む `unko-gaps` を含む)
    Read(Read),
    /// `POST /api/kintai/{timecard,wage-snapshot}` — Supabase に書く 2 本、`POST /api/dtako/autoload` — 社内 CakePHP の
    /// 取り込み口への中継 (どれも共有 secret の照合あり)
    Write(Write),
    /// `GET /api/kintai/{daily,pdf-json,ichiban-check}` — 社内 CakePHP (Workers VPC の HTTP) を中継する 3 本
    Cakephp(CakephpRead),
    /// `GET /api/kintai/{events,rest-diff,reading-dates,tail-gap-probe}` — 社内 MariaDB を直接読む 4 本
    Mariadb(MariadbRead),
    /// `GET /api/kintai/day-events`・`GET /api/dtako/worktime` — 社内 MariaDB を直接読む 2 本
    Dtako(DtakoRead),
    /// `GET /api/kintai/{kosoku-daily,version,timecard/drivers,timecard/events}` — 社内 MariaDB を直接読む 4 本
    /// (1 接続で SQL を何本か流す)
    Kosoku(KosokuRead),
    /// `PUT /api/restraint/summaries`・`GET /api/restraint/{wage-source,synced-months}` — 拘束サマリの D1 (PUT は共有 secret の照合あり)
    Restraint(Restraint),
    /// `GET`/`POST /api/kintai/recalc`・`POST /api/kintai/timecard/window`・`GET /api/kintai/stale-months`・`GET /api/kintai/alc-events`・`GET`/`PUT /api/kintai/rest-start-overrides` — fold の 7 口
    /// (POST の 2 本は共有 secret の照合あり。同じ path で method が違う分岐は kintai-logic の `FoldRoute`)
    Fold(FoldRoute),
    NotFound,
    MethodNotAllowed,
}

impl Route {
    /// 既定以外のテナント (`X-Kintai-Tenant-Id`) で通すか。**許可の列挙**: Supabase と alc だけを読み書きする口
    /// (Read の 7 本・fold の 5 本・Write のうち timecard・wage-snapshot) だけを [`Reach::AnyAllowed`] にし、
    /// 社内 MariaDB・CakePHP (autoload を含む)・D1・probe は [`Reach::DefaultOnly`]。404・405 は関門を通さない (`None`)。
    pub(crate) fn reach(self) -> Option<Reach> {
        Some(match self {
            Route::Read(_) | Route::Fold(_) => Reach::AnyAllowed,
            Route::Write(Write::Timecard | Write::WageSnapshot) => Reach::AnyAllowed,
            Route::Write(
                Write::DtakoAutoload
                | Write::DtakoAutoloadPending
                | Write::DtakoMakecsv
                | Write::DtakoCars,
            )
            | Route::Probe
            | Route::Cakephp(_)
            | Route::Mariadb(_)
            | Route::Dtako(_)
            | Route::Kosoku(_)
            | Route::Restraint(_) => Reach::DefaultOnly,
            Route::NotFound | Route::MethodNotAllowed => return None,
        })
    }
}

/// Supabase の勤怠スキーマを読む口 (純粋部分は kintai-logic)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Read {
    DaySummaries,
    ShiftOverlaps,
    ShiftDays,
    ChangeLog,
    WageRange,
    Signatures,
    /// 取り込み漏れ候補の運行NO (オンプレ側は Supabase、GCP 側は auth-worker の RPC で alc の etags)
    UnkoGaps,
}

impl Read {
    /// 口の path。元 (Cloud Run 版) と同じ。
    pub(crate) fn from_path(path: &str) -> Option<Self> {
        Some(match path {
            "/api/kintai/day-summaries" => Read::DaySummaries,
            "/api/kintai/shift-overlaps" => Read::ShiftOverlaps,
            "/api/kintai/shift-days" => Read::ShiftDays,
            "/api/kintai/change-log" => Read::ChangeLog,
            "/api/kintai/wage-range" => Read::WageRange,
            "/api/kintai/timecard/signatures" => Read::Signatures,
            "/api/kintai/unko-gaps" => Read::UnkoGaps,
            _ => return None,
        })
    }

    /// ログに出す名前。
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Read::DaySummaries => "day-summaries",
            Read::ShiftOverlaps => "shift-overlaps",
            Read::ShiftDays => "shift-days",
            Read::ChangeLog => "change-log",
            Read::WageRange => "wage-range",
            Read::Signatures => "timecard/signatures",
            Read::UnkoGaps => "unko-gaps",
        }
    }
}

/// 書き込みの口。Supabase の勤怠スキーマに書く 2 本 (純粋部分は kintai-logic、DB との往復は kintai-pg) と、
/// 社内 CakePHP の取り込み口 (`dtako_events`・③ で `time_card_dtako` を書き換える) への中継。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Write {
    Timecard,
    WageSnapshot,
    DtakoAutoload,
    /// zip を付けない autoload (取り込み口に残っている CSV を取り込む。dtako 管理画面のインタンクのボタン)
    DtakoAutoloadPending,
    /// 合わない運行の CSV を社内 CakePHP に ichizip へ書き出させる (dtako 管理画面の一番星突合)
    DtakoMakecsv,
    /// 車両マスタ (`dtako_cars`) を theearth の CSV で入れ替えさせる (dtako 管理画面のインタンクのボタン)
    DtakoCars,
}

impl Write {
    /// 口の path。元 (Cloud Run 版) と同じ。
    pub(crate) fn from_path(path: &str) -> Option<Self> {
        Some(match path {
            "/api/kintai/timecard" => Write::Timecard,
            "/api/kintai/wage-snapshot" => Write::WageSnapshot,
            "/api/dtako/autoload" => Write::DtakoAutoload,
            "/api/dtako/autoload-pending" => Write::DtakoAutoloadPending,
            "/api/dtako/makecsv" => Write::DtakoMakecsv,
            "/api/dtako/cars" => Write::DtakoCars,
            _ => return None,
        })
    }

    /// ログに出す名前。
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Write::Timecard => "timecard",
            Write::WageSnapshot => "wage-snapshot",
            Write::DtakoAutoload => "dtako/autoload",
            Write::DtakoAutoloadPending => "dtako/autoload-pending",
            Write::DtakoMakecsv => "dtako/makecsv",
            Write::DtakoCars => "dtako/cars",
        }
    }
}

/// 口は `POST /probe`・GET の 19 本 (Supabase 7 本・MariaDB 4 本 + day-events・dtako/worktime +
/// kosoku-daily・version・timecard/drivers・timecard/events・CakePHP の daily・pdf-json)・POST の 3 本 (Supabase に書く
/// timecard・wage-snapshot と CakePHP への autoload)・拘束サマリの 3 本・fold の 7 本 (GET/POST recalc・POST timecard/window・GET alc-events・
/// GET stale-months・GET/PUT rest-start-overrides)。
/// path が合って method が違えば 405、それ以外の path は 404。
pub(crate) fn route(method: &str, path: &str) -> Route {
    // fold の口は同じ path で method が違う 2 本を含むので、method 込みで先に決める
    if let Some(fold) = FoldRoute::from_request(method, path) {
        return fold.map_or(Route::MethodNotAllowed, Route::Fold);
    }
    if let Some(r) = Restraint::from_path(path) {
        return if method == r.method() {
            Route::Restraint(r)
        } else {
            Route::MethodNotAllowed
        };
    }
    if let Some(write) = Write::from_path(path) {
        return if method == "POST" {
            Route::Write(write)
        } else {
            Route::MethodNotAllowed
        };
    }
    if let Some(read) = CakephpRead::from_path(path) {
        return if method == "GET" {
            Route::Cakephp(read)
        } else {
            Route::MethodNotAllowed
        };
    }
    if let Some(read) = KosokuRead::from_path(path) {
        return if method == "GET" {
            Route::Kosoku(read)
        } else {
            Route::MethodNotAllowed
        };
    }
    if let Some(read) = DtakoRead::from_path(path) {
        return if method == "GET" {
            Route::Dtako(read)
        } else {
            Route::MethodNotAllowed
        };
    }
    if let Some(read) = MariadbRead::from_path(path) {
        return if method == "GET" {
            Route::Mariadb(read)
        } else {
            Route::MethodNotAllowed
        };
    }
    if let Some(read) = Read::from_path(path) {
        return if method == "GET" {
            Route::Read(read)
        } else {
            Route::MethodNotAllowed
        };
    }
    match (path, method) {
        ("/probe", "POST") => Route::Probe,
        ("/probe", _) => Route::MethodNotAllowed,
        _ => Route::NotFound,
    }
}

/// どこで失敗したか。応答とログに出すのはこの名前だけ。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// 資格情報の secret が無い・読めない・キー欠け・空 (503)
    Secret,
    /// TCP が開けない・時間切れ
    Connect,
    /// Initial Handshake が読めない
    Handshake,
    /// 認証が通らない
    Auth,
    /// クエリが失敗した・時間切れ・結果が想定と違う
    Query,
}

impl Stage {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Stage::Secret => "secret",
            Stage::Connect => "connect",
            Stage::Handshake => "handshake",
            Stage::Auth => "auth",
            Stage::Query => "query",
        }
    }

    /// やり直しの判断 (`kintai_mysql::retry`) に渡す段。資格情報の段は接続の外なので `None`。
    pub(crate) fn phase(self) -> Option<Phase> {
        match self {
            Stage::Secret => None,
            Stage::Connect => Some(Phase::Connect),
            Stage::Handshake => Some(Phase::Handshake),
            Stage::Auth => Some(Phase::Auth),
            Stage::Query => Some(Phase::Query),
        }
    }
}

/// 失敗 (段と種別の名前だけ。サーバーの文言・宛先・ユーザー名は持たない)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Failure {
    pub(crate) stage: Stage,
    pub(crate) kind: String,
}

impl Failure {
    pub(crate) fn new(stage: Stage, kind: impl Into<String>) -> Self {
        Self {
            stage,
            kind: kind.into(),
        }
    }
}

/// 応答の status と JSON 本文。
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) body: String,
}

/// 経路判定で弾いた行き先の応答。口に当たったら `None` (先へ進む)。
pub(crate) fn reply_for_route(route: Route) -> Option<Reply> {
    let status = match route {
        Route::NotFound => 404,
        Route::MethodNotAllowed => 405,
        Route::Probe
        | Route::Read(_)
        | Route::Write(_)
        | Route::Cakephp(_)
        | Route::Mariadb(_)
        | Route::Dtako(_)
        | Route::Kosoku(_)
        | Route::Restraint(_)
        | Route::Fold(_) => return None,
    };
    Some(Reply {
        status,
        body: r#"{"ok":false}"#.to_string(),
    })
}

/// `CURRENT_USER()` (`user@host`) の `@` より前が資格情報の user と一致するか。
pub(crate) fn user_matches(current_user: &str, user: &str) -> bool {
    current_user
        .split_once('@')
        .map_or(current_user, |(u, _)| u)
        == user
}

/// `POST /probe` の成功の本文。DB のユーザー名そのものは返さない (一致したかの真偽だけ)。
#[derive(Debug, Serialize, PartialEq, Eq)]
pub(crate) struct ProbeOk {
    pub(crate) ok: bool,
    pub(crate) version: String,
    pub(crate) charset: String,
    pub(crate) user_matches: bool,
    pub(crate) elapsed_ms: u64,
}

/// probe の結果の応答。成功は 200、資格情報が無いのは 503、MariaDB までの失敗は 502 `{"ok":false,"stage":…,"kind":…}`。
pub(crate) fn reply_for(outcome: Result<ProbeOk, Failure>) -> Reply {
    match outcome {
        Ok(ok) => Reply {
            status: 200,
            body: serde_json::to_string(&ok).unwrap_or_default(),
        },
        Err(f) => Reply {
            status: if f.stage == Stage::Secret { 503 } else { 502 },
            body: serde_json::json!({"ok": false, "stage": f.stage.as_str(), "kind": f.kind})
                .to_string(),
        },
    }
}

/// 失敗ログの 1 行 (段・種別・所要ミリ秒だけ)。
pub(crate) fn log_line(f: &Failure, elapsed_ms: u64) -> String {
    let (stage, kind) = (f.stage.as_str(), &f.kind);
    format!("kintai probe: failed at {stage} ({elapsed_ms} ms) kind={kind}")
}
