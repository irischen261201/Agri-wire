"""B 組 步驟 B5（有空再做的下載完成後）：把 CODiS 人工下載的逐日月報表 CSV 登記進 Bronze。

CODiS 沒有可公開使用的批次 API（SRS 不准猜內部端點），所以每個「測站×月份」都要在網頁上人工下載：
  https://codis.cwa.gov.tw/StationData → 選測站 → 「全項逐日月報表」→ 選月份 → 下載 CSV
檔名保持 CODiS 預設的「<測站代碼>-YYYY-MM.csv」（例如 C0U720-2024-01.csv），不要改名，
Transform 靠檔名判斷測站與月份。下載後放到 data/inbox/codis/，再跑：

  python -m pkg_b_seedling_master.register_codis
"""
from common.bronze import DATA_DIR, register_inbox

if __name__ == "__main__":
    register_inbox("DS07", DATA_DIR / "inbox" / "codis",
                   url="https://codis.cwa.gov.tw/StationData", parser_version="codis-register-1.0")
    print("下一步：python -m pkg_b_seedling_master.transform_weather")
