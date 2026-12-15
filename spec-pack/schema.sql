-- Agri-Wire MVP Silver 層資料表（PostgreSQL 14+）
-- 這是 MVP 的簡化版：用自然鍵當主鍵，方便 CSV 直接載入。
-- 正式 repo 建好後，要改由 Alembic migration 管理，並對照 SRS 06–08 的 BIGINT id 設計。

CREATE SCHEMA IF NOT EXISTS silver;
SET search_path TO silver;

-- ---------- Bronze 紀錄 ----------
CREATE TABLE IF NOT EXISTS source_documents (
    source_document_id  VARCHAR(48)  PRIMARY KEY,      -- <來源>-<run_id>-<流水號>
    source_key          VARCHAR(16)  NOT NULL,         -- DS01 / DS02 / DS05 / DS06 / DS07 / DS09 / GA30
    run_id              VARCHAR(40)  NOT NULL,
    url                 TEXT         NOT NULL,         -- 金鑰已遮成 ***
    file_path           TEXT         NOT NULL,
    content_hash        CHAR(64)     NOT NULL,
    bytes               INTEGER      NOT NULL,
    retrieved_at        TIMESTAMPTZ  NOT NULL,
    published_at        TIMESTAMPTZ,                   -- 官方沒給就是 NULL（DQ-12）
    parser_version      VARCHAR(32)  NOT NULL,
    data_mode           VARCHAR(20)  NOT NULL CHECK (data_mode IN
                        ('verified_live','manual_verified','historical_replay','synthetic_demo'))
                        -- SRS 02：API 抓的 verified_live，人工匯入的 manual_verified
);

CREATE TABLE IF NOT EXISTS etl_runs (
    run_id           VARCHAR(40)  NOT NULL,
    source_key       VARCHAR(16)  NOT NULL,
    step             VARCHAR(16)  NOT NULL,            -- extract / transform / register / build
    started_at       TIMESTAMPTZ  NOT NULL,
    ended_at         TIMESTAMPTZ  NOT NULL,
    status           VARCHAR(16)  NOT NULL CHECK (status IN ('SUCCESS','PARTIAL','FAILED','BLOCKED')),
    rows_in          INTEGER      NOT NULL,
    rows_out         INTEGER      NOT NULL,
    rows_quarantine  INTEGER      NOT NULL,
    error_summary    TEXT,
    operator         VARCHAR(64),
    PRIMARY KEY (run_id, source_key, step, started_at)
);

-- ---------- 主資料（B 組） ----------
CREATE TABLE IF NOT EXISTS products (
    product_id  VARCHAR(32)  PRIMARY KEY,
    name_zh     VARCHAR(64)  NOT NULL,
    category    VARCHAR(16)  NOT NULL CHECK (category IN ('vegetable','fruit'))
);

CREATE TABLE IF NOT EXISTS markets (
    market_code     VARCHAR(3)   PRIMARY KEY,
    market_name     VARCHAR(16)  NOT NULL,
    name_in_source  VARCHAR(16)  NOT NULL
);

CREATE TABLE IF NOT EXISTS product_code_maps (
    map_id             INTEGER      PRIMARY KEY,
    product_id         VARCHAR(32)  NOT NULL REFERENCES products,
    code_system        VARCHAR(16)  NOT NULL CHECK (code_system IN ('MOA_MARKET','CCC','MOA_SEEDLING')),
    external_code      VARCHAR(16)  NOT NULL,
    code_name          VARCHAR(128),
    origin             VARCHAR(8)   NOT NULL CHECK (origin IN ('domestic','import')),
    series_role        VARCHAR(16)  NOT NULL,
    in_domestic_total  BOOLEAN      NOT NULL,
    is_benchmark       BOOLEAN      NOT NULL,
    valid_from         DATE,
    valid_to           DATE,
    mapping_status     VARCHAR(16)  NOT NULL,
    decision_note      TEXT,
    UNIQUE (code_system, external_code, valid_from)
);

-- ---------- 行情（A 組） ----------
CREATE TABLE IF NOT EXISTS market_prices (
    trade_date          DATE           NOT NULL,
    roc_date            VARCHAR(10)    NOT NULL,
    market_code         VARCHAR(3)     NOT NULL REFERENCES markets,
    market_name         VARCHAR(16)    NOT NULL,
    product_id          VARCHAR(32)    NOT NULL REFERENCES products,
    crop_code           VARCHAR(8)     NOT NULL,
    crop_name           VARCHAR(64)    NOT NULL,
    tc_type             VARCHAR(8),
    origin              VARCHAR(8)     NOT NULL,
    series_role         VARCHAR(16)    NOT NULL,
    in_domestic_total   BOOLEAN        NOT NULL,
    is_benchmark        BOOLEAN        NOT NULL,
    upper_price         NUMERIC(12,4)  NOT NULL CHECK (upper_price >= 0),
    middle_price        NUMERIC(12,4)  NOT NULL CHECK (middle_price >= 0),
    lower_price         NUMERIC(12,4)  NOT NULL CHECK (lower_price >= 0),
    avg_price           NUMERIC(12,4)  NOT NULL CHECK (avg_price >= 0),
    volume_kg           NUMERIC(16,3)  NOT NULL CHECK (volume_kg >= 0),
    revision_no         SMALLINT       NOT NULL DEFAULT 1,
    source_document_id  VARCHAR(48)    NOT NULL REFERENCES source_documents,
    parser_version      VARCHAR(32)    NOT NULL,
    ingested_at         TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (trade_date, market_code, crop_code, revision_no),
    CHECK (upper_price >= middle_price AND middle_price >= lower_price)
);
CREATE INDEX IF NOT EXISTS ix_market_prices_product_date ON market_prices (product_id, trade_date);

-- ---------- 供苗（B 組） ----------
-- ---------- 休市日（A 組，DS09；2026-12-15 加入 MVP） ----------
CREATE TABLE IF NOT EXISTS market_closures (
    closure_date        DATE          NOT NULL,
    roc_date            VARCHAR(10)   NOT NULL,
    market_code         VARCHAR(3)    NOT NULL REFERENCES markets(market_code),
    market_name         VARCHAR(16)   NOT NULL,
    source_market_name  VARCHAR(32)   NOT NULL,          -- 臺北市果菜批發市場（同時適用臺北一、臺北二）
    source_document_id  VARCHAR(48)   NOT NULL REFERENCES source_documents(source_document_id),
    parser_version      VARCHAR(32)   NOT NULL,
    ingested_at         TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (closure_date, market_code)
);

CREATE TABLE IF NOT EXISTS seedling_reports (
    product_id            VARCHAR(32)    NOT NULL REFERENCES products,
    unit_id               VARCHAR(16)    NOT NULL,
    roc_year              SMALLINT       NOT NULL,
    report_month          SMALLINT       NOT NULL CHECK (report_month BETWEEN 1 AND 12),
    season                VARCHAR(4)     NOT NULL CHECK (season IN ('上旬','中旬','下旬')),
    period_start          DATE           NOT NULL,
    period_end            DATE           NOT NULL,
    harvest_text          VARCHAR(8)     NOT NULL,
    harvest_start         DATE           NOT NULL,
    harvest_end           DATE           NOT NULL,
    seedling_count        BIGINT         NOT NULL CHECK (seedling_count >= 0),   -- 株
    seedling_count_k_raw  NUMERIC(12,1)  NOT NULL,                               -- 原值，千株
    avg_3yr_count         BIGINT,                                                -- 株；無基準為 NULL
    comparison_pct        NUMERIC(7,2),                                          -- 官方原值；-15 代表 -15%
    comparison_pct_calc   NUMERIC(9,2),                                          -- 自算 (出苗-平均)/平均×100
    warning_level         VARCHAR(8)     NOT NULL CHECK (warning_level IN ('green','yellow','red','purple')),
    dq_flag               VARCHAR(40),                                           -- DQ-07 percent_mismatch＝官方百分比有誤；儀表板仍顯示官方值，但要標示「官方資訊有誤」
    revision_no           SMALLINT       NOT NULL DEFAULT 1,
    source_document_id    VARCHAR(48)    NOT NULL REFERENCES source_documents,
    parser_version        VARCHAR(32)    NOT NULL,
    ingested_at           TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (product_id, roc_year, report_month, season, revision_no)
);

-- ---------- 貿易（C 組） ----------
CREATE TABLE IF NOT EXISTS countries (
    country_name_zh  VARCHAR(64)  PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS monthly_imports (
    trade_month         DATE           NOT NULL,        -- 該月 1 日
    roc_month           VARCHAR(12)    NOT NULL,        -- 原值「113年1月」
    flow                VARCHAR(8)     NOT NULL CHECK (flow = 'IMPORT'),
    commodity_code      CHAR(11)       NOT NULL,
    product_id          VARCHAR(32)    NOT NULL REFERENCES products,
    commodity_name_zh   VARCHAR(128)   NOT NULL,
    country_name_zh     VARCHAR(64)    NOT NULL REFERENCES countries,
    net_weight_kg       NUMERIC(16,3)  NOT NULL CHECK (net_weight_kg >= 0),
    value_usd           NUMERIC(18,2)  NOT NULL CHECK (value_usd >= 0),     -- 元（已 ×1000）
    value_twd           NUMERIC(18,2)  NOT NULL CHECK (value_twd >= 0),     -- 元（已 ×1000）
    value_usd_k_raw     NUMERIC(16,3)  NOT NULL,                            -- 原值，千美元
    value_twd_k_raw     NUMERIC(16,3)  NOT NULL,                            -- 原值，千元新臺幣
    revision_status     VARCHAR(16),                                        -- 匯出檔沒有，NULL
    revision_no         SMALLINT       NOT NULL DEFAULT 1,
    source_document_id  VARCHAR(48)    NOT NULL REFERENCES source_documents,
    parser_version      VARCHAR(32)    NOT NULL,
    ingested_at         TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (trade_month, commodity_code, country_name_zh, revision_no)
);

-- ---------- 氣象測站（B 組主資料，使用者 12-15 確認 7 站） ----------
CREATE TABLE IF NOT EXISTS weather_stations (
    station_id     VARCHAR(8)    PRIMARY KEY,                -- 例 C0U720
    station_name   VARCHAR(32)   NOT NULL,
    station_type   VARCHAR(8)    NOT NULL CHECK (station_type IN ('cwb','auto','agr')),
    county         VARCHAR(8)    NOT NULL,
    township       VARCHAR(8)    NOT NULL,
    station_role   VARCHAR(16)   NOT NULL CHECK (station_role IN ('market','production')),
    purpose        TEXT          NOT NULL,
    gap_note       TEXT                                      -- 缺口備註（芳苑用埔鹽代表）
);

CREATE TABLE IF NOT EXISTS weather_station_products (
    station_id            VARCHAR(8)    NOT NULL REFERENCES weather_stations,
    product_id            VARCHAR(32)   NOT NULL REFERENCES products,
    production_rank_113   SMALLINT      NOT NULL,            -- 113 年鄉鎮產量排名（農情報告資源網）
    production_kg_113     BIGINT,
    production_share_pct  NUMERIC(5,2),
    township_note         TEXT,
    gap_note              TEXT,                              -- 缺口備註（臺中和平無測站、芳苑用埔鹽）
    PRIMARY KEY (station_id, product_id)
);

-- ---------- 歷史氣象 DS07（B 組，CODiS 逐日） ----------
CREATE TABLE IF NOT EXISTS weather_daily (
    station_id          VARCHAR(8)    NOT NULL REFERENCES weather_stations,
    obs_date            DATE          NOT NULL,
    temp_mean_c         NUMERIC(4,1),                        -- 特殊符號時為 NULL（DQ-15，不補零）
    temp_max_c          NUMERIC(4,1),
    temp_min_c          NUMERIC(4,1),
    wind_speed_ms       NUMERIC(4,1),
    gust_ms             NUMERIC(4,1),
    precip_mm           NUMERIC(6,1),
    temp_mean_c_code    VARCHAR(10),                         -- T / x / & / V / / / -- / NO_COLUMN
    temp_max_c_code     VARCHAR(10),
    temp_min_c_code     VARCHAR(10),
    wind_speed_ms_code  VARCHAR(10),
    gust_ms_code        VARCHAR(10),
    precip_mm_code      VARCHAR(10),                         -- T＝微量雨（<0.5 mm）
    source_document_id  VARCHAR(48)   NOT NULL REFERENCES source_documents,
    parser_version      VARCHAR(32)   NOT NULL,
    ingested_at         TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (station_id, obs_date),
    CHECK (temp_min_c IS NULL OR temp_max_c IS NULL OR temp_min_c <= temp_max_c)
);

-- ---------- 歷史颱風事件 DS05（C 組，人工抄錄＋人工核准） ----------
CREATE TABLE IF NOT EXISTS typhoon_events (
    typhoon_id              CHAR(6)       PRIMARY KEY,       -- YYYYNN，例 202418
    name_zh                 VARCHAR(16)   NOT NULL,
    name_en                 VARCHAR(32)   NOT NULL,
    path_class              SMALLINT      CHECK (path_class BETWEEN 1 AND 9),  -- 頁面「---」為 NULL
    event_type              VARCHAR(16)   NOT NULL CHECK (event_type IN ('SEA_ONLY','SEA_AND_LAND')),
    sea_warning_issued_at   TIMESTAMPTZ   NOT NULL,
    land_warning_issued_at  TIMESTAMPTZ,
    land_warning_lifted_at  TIMESTAMPTZ,
    sea_warning_lifted_at   TIMESTAMPTZ   NOT NULL,
    d0_date                 DATE,                            -- 陸上警報發布日；只有海警為 NULL
    in_event_analysis       BOOLEAN       NOT NULL,          -- 只有海警＝false，不納入颱風事件分析
    analysis_note           TEXT,                            -- 不納入的原因備註
    report_count            SMALLINT      NOT NULL CHECK (report_count > 0),
    detail_url              TEXT          NOT NULL,
    transcribed_by          VARCHAR(32)   NOT NULL,
    transcribed_at          DATE          NOT NULL,
    review_status           VARCHAR(16)   NOT NULL CHECK (review_status IN ('PENDING_REVIEW','APPROVED','REJECTED')),
    reviewed_by             VARCHAR(32),
    reviewed_at             DATE,
    note                    TEXT,
    source_document_id      VARCHAR(48)   NOT NULL REFERENCES source_documents,
    parser_version          VARCHAR(32)   NOT NULL,
    ingested_at             TIMESTAMPTZ   NOT NULL,
    CHECK (in_event_analysis = (d0_date IS NOT NULL))
);

-- ---------- 颱風警報快照 DS06（C 組，只代表抓取當下） ----------
CREATE TABLE IF NOT EXISTS typhoon_warning_snapshots (
    source_document_id  VARCHAR(48)   NOT NULL REFERENCES source_documents,
    info_seq            SMALLINT      NOT NULL,
    snapshot_at         TIMESTAMPTZ   NOT NULL,              -- 抓取時間
    event               VARCHAR(32),
    category            VARCHAR(32),
    urgency             VARCHAR(16),
    severity            VARCHAR(16),
    certainty           VARCHAR(16),
    event_code          VARCHAR(32),
    effective           TIMESTAMPTZ,
    onset               TIMESTAMPTZ,
    expires             TIMESTAMPTZ,
    sender_name         VARCHAR(64),
    headline            TEXT,
    typhoon_name        VARCHAR(32),
    description_text    TEXT,
    parser_version      VARCHAR(32)   NOT NULL,
    ingested_at         TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (source_document_id, info_seq)
);
