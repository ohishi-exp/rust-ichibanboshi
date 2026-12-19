//! 「傭車 台数・売上」の表 (nuxt-ichibanboshi の `/yosha`) が読む明細。recalc のたびに raw と並べて R2 に置く。
//!
//! 担当者別の集計 (cal = true) に積んだ行だけを、担当者を決めた後の形で 1 行ずつ残す。倉庫料・二重計上を外す設定は
//! 画面側が読むときに当てはめる (設定を変えても再計算は要らない)。

use std::collections::HashMap;

use serde::Serialize;

use crate::compute::{compute_person_sum, UriageRow};

/// R2 の key (`yosha/{month}/eigyosho-{id}.ndjson.gz`)。
pub fn detail_key(month: &str, eigyosho_id: i64) -> String {
    format!("yosha/{month}/eigyosho-{eigyosho_id}.ndjson.gz")
}

/// 明細の 1 行。件数が多いので名前は短くする。
#[derive(Serialize)]
struct DetailRow<'a> {
    /// 行の番号 (管理年月日-管理C)
    id: &'a str,
    /// 運行年月日
    d: &'a str,
    /// 担当者
    p: &'a str,
    /// 得意先の複合キーと名前
    c: &'a str,
    cn: &'a str,
    /// 傭車先の複合キーと名前
    y: &'a str,
    yn: &'a str,
    /// 品名
    i: &'a str,
    /// 備考2
    b: &'a str,
    /// 入力した人
    u: &'a str,
    /// 請求K
    k: i32,
    /// 金額・そのうちの実費・支払 (集計に積んだ値)
    a: i64,
    j: i64,
    s: i64,
    /// 1 = 別の営業所が稼動した行 (内営業所間)
    o: u8,
}

/// 期間 1 つぶんの明細を `out` に足す (1 行 1 JSON)。
pub fn push_detail(
    out: &mut Vec<u8>,
    rows: &[UriageRow],
    persons: &HashMap<i32, String>,
    other: &HashMap<String, String>,
) {
    let decisions = compute_person_sum(rows, persons, other, true).rows;
    for (r, x) in rows.iter().zip(&decisions).filter(|(_, x)| x.aggregated) {
        let row = DetailRow {
            id: &r.row_id,
            d: &r.unko_date,
            p: &x.tanto,
            c: &r.tokuisaki_key,
            cn: &r.tokuisaki_n,
            y: &r.yoshasaki_key,
            yn: &r.yoshasaki_n,
            i: &r.item_n,
            b: &r.biko2,
            u: &r.shain_r,
            k: r.seikyu_k,
            a: x.kingaku_sum,
            j: r.jippi,
            s: x.yosha_sum,
            o: u8::from(other.contains_key(&r.kado_bumon)),
        };
        // 文字列と整数だけなので失敗しない
        let _ = serde_json::to_writer(&mut *out, &row);
        out.push(b'\n');
    }
}
