"""C 組 步驟 C5：把人工抄錄的 DS05 颱風事件表登記進 Bronze。

DS05（氣象署颱風資料庫 https://rdc28.cwa.gov.tw/TDB/public/warning_typhoon_list/）沒有 CSV 下載，
公開頁面只能人工抄錄（步驟 C4 見說明文件）。抄好的檔
（複製 config/typhoon_events_manual_template.csv，存成 UTF-8 CSV）放到 data/inbox/ds05/，再跑：

  python -m pkg_c_trade.register_ds05

之後修正或核准（改 review_status）時，存成「新檔名」再登記一次，例如 typhoon_events_20261216.csv；
Transform 會以最後登記的檔為準（同一個颱風編號取最新一列）。
"""
from common.bronze import DATA_DIR, register_inbox

if __name__ == "__main__":
    register_inbox("DS05", DATA_DIR / "inbox" / "ds05",
                   url="https://rdc28.cwa.gov.tw/TDB/public/warning_typhoon_list/",
                   parser_version="ds05-register-1.0")
    print("下一步：python -m pkg_c_trade.transform_typhoon")
