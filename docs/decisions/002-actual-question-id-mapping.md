# 題目結果以實際識別碼對應試算表欄位

日期：2026-12-09。狀態：已實作，與新版學生端及後端共同部署。此決策更新 001 中普通同步的識別碼與順序替代對應行為。

## 決策

分數同步須提供完整 `--config`。依 `sections[].puzzles[]` 順序建立「實際識別碼 → 題號群組」對照，結果鍵精確比對。`Q2`、`Q999` 或數字字串都只指設定檔中同名的題目。移除從結果鍵推測順序題號、零起算位置與陣列位置的路徑。

Google 試算表繼續使用題號及子題表頭，保留 `--question-map` 明確覆寫欄位的功能。建表與同步使用同一份設定，題目重排、子題或配分改變時重建試算表，或明確設定欄位對應並核對公式。

## 寫入保護

- 無效 JSON、錯誤根結構、未知識別碼、子題數不符及版面不符在寫入前停止。所有資料列完成驗證後才產生批次寫入。
- 正常答錯沿用原規則清除舊通過旗標，只更新有變化的格子。`status` 與 `statusCode` 採同一通過判定。
- 系統錯誤及 `__engine_error__` 保留該學生該題所有既有格子，其他題目照常更新，警告使用實際識別碼及具體原因。
- dry run 使用與正式同步相同的預計更新值，完成一輪後退出，所有模式均保持零寫入。Google Drive 授權與獨立備份各自使用原本設定。

## 驗證

程式修正提交為 `e23a0a8`，共同契約補測為 `d21e4c6`。測試使用合成資料，與學生端及後端保存相同的成績契約檔。實際設定檔 `../exam-config.json` 有 11 題，已用合成成績核對 51 個儲存格預計值，dry run 與假外部邊界的正式寫入逐格一致。

後續依使用者授權，以現有資料庫快照暫時啟動後端，成功讀取 94 筆線上成績。原表 A1 為 `zaaaa`，原樣 dry run 明確回報缺少「學號」欄並停止。

僅在讀取資料的記憶體副本中將 A1 視為「學號」，同一 CLI 流程成功完成 dry run，列出 1109 格預計變更與 1 筆學生不在目標名冊的警告。寫入攔截確認零次試算表寫入，重新讀取 A1 仍為 `zaaaa`。每次後端均已關閉，3000／3001 連接埠釋放，原資料庫雜湊不變；快照已清理。

版面驗證另以 `b3ffa3c` 修正為只比較實際寫入範圍，範圍內未知欄位仍會拒絕，缺學號先顯示具體原因。使用者修正表頭後，已再次暫時啟動快照後端，直接對原表重跑未覆寫表頭的預覽：狀態 0、1109 格預計變更、1 筆名冊警告、零次試算表寫入。後端已關閉，原資料庫雜湊不變。

從同步程式根目錄執行。

PowerShell：

```powershell
uv run python main.py --config "../exam-config.json" --dry-run
uv run python -m coverage run --branch -m pytest tests -q
uv run python -m coverage json -o coverage.json
uv run python scripts/check_coverage.py coverage.json
```

Bash：

```bash
uv run python main.py --config "../exam-config.json" --dry-run
uv run python -m coverage run --branch -m pytest tests -q
uv run python -m coverage json -o coverage.json
uv run python scripts/check_coverage.py coverage.json
```

完整套件 260 項測試通過，所有正式 Python 程式的 100% 敘述及分支覆蓋率檢查通過。既有的題號推測測試在新的行為測試通過後移除，其餘上傳、錯誤處理、排程、備份與工作表樣式回歸持續保留。
