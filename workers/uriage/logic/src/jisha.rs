//! 自社の車の運行 (`POST /api/uriage/jisha`)。「売上日計表」の「売上・日計」= 社内の売上表 (CakePHP の `uriageindex`) の
//! 合計を、車番ごとに出すための明細。担当者別の集計 (recalc) とは別の口で、D1 には書かない。
//!
//! 数える行は売上表と同じ: 配車K が 1 (傭車) でない・得意先 000002 (休み) でない・請求K 0、請求K 1 で備考2 が空、
//! 請求K 2 で備考2 が「売上…」で始まる行。どの車をどの課に入れるかは読む側が決める。

use serde::{Deserialize, Serialize};

use crate::period::month_to_range;
use crate::sqlserver::Cells;

/// @P1 = 月初・@P2 = 月末 (運行年月日)。
pub const JISHA_SQL: &str = "\
SELECT CONCAT(CONVERT(varchar(8), t.[管理年月日], 112), '-', t.[管理C]), \
 CONVERT(varchar(10), t.[運行年月日], 23), \
 CONCAT(t.[車輌C], t.[車輌H]), \
 ISNULL(t.[受注部門], ''), \
 ISNULL(t.[稼動部門], ''), \
 ISNULL(TRY_CAST(t.[請求K] AS INT), 0), \
 ISNULL(t.[金額], 0), ISNULL(t.[値引], 0), ISNULL(t.[割増], 0), ISNULL(t.[実費], 0), \
 ISNULL((SELECT TOP 1 y.[車種N] FROM [車種ﾏｽﾀ] y WHERE y.[車種C] = c.[車種C]), ''), \
 CONCAT(c.[大分類1], '-', c.[中分類1], '-', c.[小分類1]), \
 CONCAT(c.[大分類2], '-', c.[中分類2], '-', c.[小分類2]), \
 ISNULL((SELECT TOP 1 k.[得意先N] FROM [得意先ﾏｽﾀ] k WHERE k.[得意先C] = t.[得意先C] AND k.[得意先H] = t.[得意先H]), ''), \
 ISNULL(t.[品名N], ''), ISNULL(t.[発地N], ''), ISNULL(t.[着地N], ''), \
 ISNULL((SELECT TOP 1 e.[社員N] FROM [社員ﾏｽﾀ] e WHERE e.[社員C] = t.[運転手C]), ''), \
 ISNULL((SELECT TOP 1 e.[社員R] FROM [社員ﾏｽﾀ] e WHERE e.[社員C] = t.[入力担当C]), ''), \
 ISNULL(t.[備考], '') \
 FROM [運転日報明細] t \
 LEFT JOIN [車輌ﾏｽﾀ] c ON c.[車輌C] = t.[車輌C] AND c.[車輌H] = t.[車輌H] \
 WHERE t.[運行年月日] >= @P1 AND t.[運行年月日] <= @P2 \
 AND t.[配車K] <> '1' AND t.[得意先C] <> '000002' \
 AND (t.[請求K] = '0' \
 OR (t.[請求K] = '1' AND ISNULL(t.[備考2], '') = '') \
 OR (t.[請求K] = '2' AND t.[備考2] LIKE '売上%')) \
 ORDER BY t.[運行年月日], t.[管理年月日], t.[管理C]";

#[derive(Debug, Default, Deserialize)]
pub struct JishaQuery {
    /// `YYYY-MM`
    pub month: String,
}

impl JishaQuery {
    /// (月初, 月末)。形式が不正なら `None` (400)。
    pub fn range(&self) -> Option<(String, String)> {
        month_to_range(&self.month).map(|(from, to, _)| (from, to))
    }

    /// R2 の key (`jisha/{month}.ndjson.gz`)。
    pub fn key(&self) -> String {
        format!("jisha/{}.ndjson.gz", self.month)
    }
}

/// 明細の 1 行。件数が多いので名前は短くする。
#[derive(Debug, PartialEq, Serialize)]
pub struct JishaRow {
    /// 行の番号 (管理年月日-管理C)
    pub id: String,
    /// 運行年月日
    pub d: String,
    /// 車輌C + 車輌H (6 桁)
    pub v: String,
    /// 受注部門・稼動部門 (違えば営業所間)
    pub t: String,
    pub w: String,
    /// 請求K
    pub k: i32,
    /// 運賃 (金額 - 値引 + 割増。実費は入れない)・実費
    pub a: i64,
    pub j: i64,
    /// 車輌ﾏｽﾀ の車種の名前と、車輌分類 1・2 (大-中-小)
    pub s: String,
    pub b1: String,
    pub b2: String,
    /// 得意先・品名・発地・着地・乗務員・入力した人・備考 (どの課にも入らない売上の中身を見せるため)
    pub cn: String,
    pub i: String,
    pub f: String,
    pub g: String,
    pub p: String,
    pub u: String,
    pub b: String,
}

/// 結果の 1 行 ([`JISHA_SQL`] の SELECT の並び) → [`JishaRow`]。
pub fn jisha_row(r: &impl Cells) -> JishaRow {
    JishaRow {
        id: r.text(0),
        d: r.text(1),
        v: r.text(2),
        t: r.text(3),
        w: r.text(4),
        k: r.int(5),
        a: r.money(6) - r.money(7) + r.money(8),
        j: r.money(9),
        s: r.text(10),
        b1: r.text(11),
        b2: r.text(12),
        cn: r.text(13),
        i: r.text(14),
        f: r.text(15),
        g: r.text(16),
        p: r.text(17),
        u: r.text(18),
        b: r.text(19),
    }
}

/// 1 行 1 JSON。
pub fn jisha_ndjson(rows: &[JishaRow]) -> Vec<u8> {
    let mut out = Vec::new();
    for r in rows {
        // 文字列と整数だけなので失敗しない
        let _ = serde_json::to_writer(&mut out, r);
        out.push(b'\n');
    }
    out
}

/// 200 の本文。
pub fn jisha_response(q: &JishaQuery, rows: usize) -> String {
    serde_json::json!({ "month": q.month, "rows": rows }).to_string()
}
