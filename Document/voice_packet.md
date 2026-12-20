# Radio 語音封包格式

[協定與情境索引](voice_protocol.md) · [D2 型別圖](voice_packet.d2)

目前確認三種 UDP 封包及 G.711 A-law 的音訊格式。以下是**候選二進位配置**。Offset 從 0 開始，單位為 byte，包含共同標頭，不含 UDP、IP、加密或對齊填充。各表的列序即建議傳輸順序。

| 封包 | 候選長度 | 用途 |
|---|---:|---|
| ANNOUNCE | 83 | 申請、回覆及週期宣告 |
| AUDIO | 172 | 傳送 20 ms 的 G.711 A-law |
| END | 8 | 結束指定串流 |

## CommonHeader

| Offset | 欄位 | 型別 | 說明 |
|---:|---|---|---|
| 0 | version | uint8 | 協定版本 |
| 1 | packetType | uint8 | ANNOUNCE、AUDIO 或 END |
| 2 | streamId | uint32 | 由 Server 分配，有效期間全域唯一。0 僅用於申請或拒絕 |

## ANNOUNCE

| Offset | 欄位 | 型別 | 說明 |
|---:|---|---|---|
| 6 | requestId | uint32 | 候選欄位，用來關聯同一次 PTT 申請、重試與回覆 |
| 10 | source | Address | 原始發話來源 |
| 46 | target | Address | 本次宣告的接收目標，派接時依接收群組改寫 |
| 82 | codecType | uint8 | 第一階段支援 G711_ALAW，保留後續擴充空間 |

### Address（36 bytes）

| 相對 Offset | Source Offset | Target Offset | 欄位 | 型別 |
|---:|---:|---:|---|---|
| 0 | 10 | 46 | groupId | UUID（16 bytes） |
| 16 | 26 | 62 | nodeId | UUID（16 bytes） |
| 32 | 42 | 78 | radioId | uint32 |

groupId 表示群組，nodeId 表示端點。類比頻道內的 radioId 在同一次發話期間固定。封包不攜帶 patchId 或呼叫號碼。未使用欄位的表示方式待定。

## AUDIO

| Offset | 欄位 | 型別 | 說明 |
|---:|---|---|---|
| 6 | sequence | uint16 | 音訊封包序號，建議僅 AUDIO 遞增 |
| 8 | timestamp | uint32 | 本次發話的相對毫秒 |
| 12 | payload | 160 bytes | 8 kHz 單聲道，每個取樣 1 byte，共 160 個取樣 |

接收端從有效 ANNOUNCE 取得來源、目標與編碼資訊。以候選配置計算，IPv4 標頭 20 bytes、UDP 標頭 8 bytes、AUDIO 172 bytes，每秒 50 包合計 80 kbps，未計宣告、結束通知及鏈路層開銷。

## END

| Offset | 欄位 | 型別 | 說明 |
|---:|---|---|---|
| 6 | lastSequence | uint16 | 候選欄位，指出最後送出的 AUDIO 序號 |

## 定版前檢查

- 確認 version、packetType 與 codecType 的線上數值、整數位元組順序、UUID 編碼及 radioId 的格式。
- 確認是否保留 requestId 和 lastSequence，以及尚未發送 AUDIO 就結束時的表示方式。移除欄位時需重新計算後續 Offset 與總長。
- 確認各版本與 Codec 的合法長度、未知類型及截斷封包處理。172 bytes 僅適用於本頁的 G.711 配置。

