# 回放時鐘與交易面板縮放（2026-11-16）

基準：code(20261116-141628).zip。增量更新，解壓到 Invest/code，覆蓋同名檔案。關閉 Dashboard 後安裝，重啟並 Ctrl+F5。不需 migration 或安裝套件。

- 播放器新增「目前 K 棒」（最後已知 K 棒的起始時間，精確到分鐘）與「回放時間（台北）」（引擎歷史游標，精確到秒）。暫停、跳轉、單步、重置及恢復回放時共用 updateClock 更新；不受滑鼠十字線影響。載入前顯示 —。夜盤使用 Asia/Taipei 真實日曆日期。
- 浮動交易面板左右下角可拖曳縮放，亦可聚焦角落後使用方向鍵每次調整 20px。通常寬 340–900px、高 300–1000px，受視窗剩餘空間限制；極小視窗以可用空間優先。內容可捲動。若面板靠近邊緣，先拖曳標題列移至較空的位置再放大。尺寸及位置儲存於 localStorage。縮小及停駐不套用自訂高度；展開／返回浮動恢復尺寸。
- 移除關閉按鈕，保留縮小、展開與回到頁面。舊版 hidden 設定於初始化時自動重設；圖表上方「交易面板」可展開或捲動到停駐面板。
- 不修改交易服務、下單暫停開關、交易 API、資料庫、K 線算法或其他頁面。

驗證：node tests/test_replay_engine.js、node tests/test_replay_storage.js、python -m pytest -q tests/test_replay_service.py（5 passed）、python tests/browser_replay_trade_panel.py（Chromium，模擬 API／行情）。瀏覽器測試覆蓋拖曳、雙角縮放、停駐、最小化、舊隱藏狀態恢復、尺寸持久化、窄視窗邊界及原有交易模式。未連線使用者本機 PostgreSQL 或真實圖表 CDN。
