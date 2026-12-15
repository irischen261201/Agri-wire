"""C 組 步驟 C2：把人工下載的 GA30 CSV 登記進 Bronze。

GA30 查詢要輸入圖形驗證碼，只能人工下載（步驟 C1 見說明文件）。
下載後把檔案放到 data/inbox/ga30/，再跑這支：
  - 原檔原封不動複製到 data/bronze/GA30/<run_id>/
  - 計算 SHA-256，登記到 meta/source_documents_GA30.csv
  - retrieved_at 用檔案的修改時間（＝下載時間）；published_at 官方沒給，留空
  - 檔名與內容都相同（同 hash）且已登記過的檔會跳過

執行：python -m pkg_c_trade.register_ga30
"""
from __future__ import annotations

from common.bronze import DATA_DIR, register_inbox


def main() -> None:
    register_inbox("GA30", DATA_DIR / "inbox" / "ga30",
                   url="https://portal.sw.nat.gov.tw/APGA/GA30", parser_version="ga30-register-1.0")
    print("下一步：python -m pkg_c_trade.transform_trade")


if __name__ == "__main__":
    main()
