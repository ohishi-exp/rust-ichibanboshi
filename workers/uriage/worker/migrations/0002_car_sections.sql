-- 車がどの部署 (第１運行課など) に、いつからいつまで居たか。社内の売上表 (CakePHP の uriage_orders) は今の一覧しか持たないので、
-- 毎朝の一覧を前に見た一覧と比べ、変わった車だけを残す (uriage-logic の car_sections.rs)。

-- from_date = '' は記録を始める前から。to_date はその部署に居た最後の日で、NULL は今も居る。
-- updated_by が NULL の行は自動、入っている行は人が足した・直した行
CREATE TABLE IF NOT EXISTS car_sections (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    car         TEXT    NOT NULL,
    section     INTEGER NOT NULL,
    show_only   INTEGER NOT NULL,
    from_date   TEXT    NOT NULL,
    to_date     TEXT,
    updated_by  TEXT,
    updated_at  TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cs_car
    ON car_sections (car, from_date);

-- 前に見た一覧。人が car_sections を直しても、次の朝に元へ戻さないために別に持つ
CREATE TABLE IF NOT EXISTS car_section_seen (
    car         TEXT    NOT NULL,
    section     INTEGER NOT NULL,
    show_only   INTEGER NOT NULL,
    PRIMARY KEY (car, section)
);

-- 部署の名前と並び
CREATE TABLE IF NOT EXISTS car_section_names (
    id          INTEGER PRIMARY KEY,
    name        TEXT    NOT NULL,
    ord         INTEGER NOT NULL
);

-- 1 行だけ: 記録を始めた日と、最後に一覧を見た時刻
CREATE TABLE IF NOT EXISTS car_section_state (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    since       TEXT    NOT NULL,
    checked_at  TEXT    NOT NULL
);
