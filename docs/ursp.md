# URSP：AMF 端的 UE Policy Association

這份文件說明 AMF 在 URSP 流程裡做的事：向 PCF 建立／刪除 UE Policy Association（Npcf_UEPolicyControl，TS 29.525 V17.11.0），接收 PCF 的 callback，以及轉送 PCF 用 Namf_Communication N1N2MessageTransfer 送來的 UE policy container（UE policy delivery service，TS 24.501 V17.15.0 Annex D）。

## 1. 設定

```yaml
configuration:
  ursp:
    enabled: true   # 預設關閉
```

- `ursp` 是選填欄位（`pkg/factory/config.go` 的 `Ursp *Ursp`，`omitempty`）。沒有 `ursp` 或 `enabled: false` 時 `GetUrspEnabled()` 回傳 false，AMF 不建立 UE policy coordinator，也不掛 registration observer，註冊流程裡的 UE policy hook 都不做事。
- 不受這個開關影響的行為：N1N2MessageTransfer 若帶 UPDP 類別的 N1 message，而 UE 不是 Registered（或 N2 正在釋放），也沒有進行中的 Registration／N2 Handover，AMF 回 504 `UE_NOT_REACHABLE`（`internal/sbi/processor/n1n2message.go`）。有進行中的 Registration／N2 Handover 時，照原本的 409 規則處理。
- Callback root 取自 AMF 自己公告的 namf-comm API root，再加上 `/namf-callback/v1`。每次 Create 都會產生新的 binding，Create request 的 `notificationUri` 是 `{callback root}/ue-policy/{binding}`。PCF 依 TS 29.525 V17.11.0 §4.2.4.2／§4.2.4.3 呼叫 `{notificationUri}/update` 與 `{notificationUri}/terminate`，AMF 的對應路由是 `/namf-callback/v1/ue-policy/:binding/update`、`/terminate`。

Create request 的欄位（TS 29.525 V17.11.0 §4.2.2.1）：`supi`、`notificationUri`、`suppFeat`（`"0"`）、`servingNfId`（AMF NF instance ID）、`guami`、`servingPlmn`、`accessType`；如果 UE 在 Registration Request 帶了 UE policy container，會再加上 `uePolReq`。`guami` 用的是 UE 的 5G-GUTI 所屬的 served GUAMI（TS 23.003 V17.11.0 §2.10.1：`<5G-GUTI> = <GUAMI><5G-TMSI>`）；找不到時改用 `ServedGuamiList[0]`。

## 2. Create 和 Delete 的時機

### 2.1 和 TS 23.502 step 21b 的差異

TS 23.502 V17.11.0 §4.2.2.2.2（General Registration）的順序是：

| step | 內容 |
|---|---|
| 21 | New AMF → UE：Registration Accept |
| 21b | [Optional] New AMF 做 UE Policy Association Establishment（§4.16.11），PCF 接著觸發 UE Configuration Update（§4.2.4.3） |
| 22 | [Conditional] UE → new AMF：Registration Complete |

這個實作**不在 step 21b 送 Create**：

1. 送 Registration Accept 時，AMF 只記下要送的 Create request，還不送出。
2. UE 進入 ready 之後才送 Create。ready 要同時滿足：
   - 收到完整性驗證過的 Registration Complete（或完整性驗證過的 Service Request／UL NAS Transport）；
   - GMM 狀態是 Registered，`OnGoing` 是 Nothing；
   - 安全上下文有效；
   - 3GPP access。

為什麼要等到 Registration Complete：PCF 收到 Create 後會立刻用 N1N2MessageTransfer 送 UE policy。如果在 step 21b 送 Create，這時 AMF 的 `OnGoing` 還是 Registration，依 TS 29.518 V17.18.0 §5.2.2.3.1.2，AMF 回 409 `TEMPORARY_REJECT_REGISTRATION_ONGOING`；本實作的回應不帶 `retryAfter`。舊版 reference PCF `AllenHung123/pcf` 84be849 收到這個回應後不會重試，第一次 URSP 下發會掉。Demo 版 PCF `7167654`（與 `AllenHung123/pcf` 2679f86 程式碼相同）行為不同：收到暫時性拒絕時，重試的優先順序是：有有效的 `retryAfter` 就按指定時間排程重試；否則若已協商 connectivity trigger，就等待 `CON_STATE_CH CONNECTED` 事件；兩者都沒有時，按本地設定的間隔排程重試，預設 2 秒。排程仍須符合條件及次數限制，最多 5 次嘗試（含第一次）。等 registration 完成再 Create 可以避免這個競態及額外的 409，減少 PTI 消耗和 PCF `delivery_total{result="failed"}` 計數。是否移回 step 21b，仍須端到端驗證重試窗口是否足夠。

代價：

- 時序偏離 step 21b，UE 拿到 URSP 的時間比標準流程晚，要等 Registration Complete 之後。
- TS 29.525 V17.11.0 §4.2.2.1 只寫了 UE 註冊時，在 UE 還沒有 UE policy association 的情況下要建立一個，並沒有規定要在 Registration Complete 之前或之後（推論：step 21b 本身標為 [Optional]，所以這個順序調整不違反 Create 的語意，但和 23.502 的流程圖不一致）。

Mobility／periodic registration update 不會重新 Create，會沿用既有的 association。

### 2.2 Delete

UE 在所有 access 上都不再註冊時，AMF 刪除 association。觸發情況包括 UE 發起的 deregistration、UE context 被移除，或同一個 SUPI 換成新的 UE context。對應 TS 23.502 V17.11.0 §4.2.2.3.2 step 6a／§4.16.13.1。

去註冊時如果 SMF、PCF 或 UDM 的操作失敗，去註冊流程會繼續往下走。log 會印出失敗原因，對方回了錯誤就印 ProblemDetails，沒有回應就印 transport error，例如：

```text
Deregistration AM policy association delete failed Problem[&{... Status:404 ... Cause:CONTEXT_NOT_FOUND ...}]
Deregistration SDM unsubscribe failed Error[dial tcp ...: connection refused]
```

## 3. Go 版本

- `go.mod` 是 `go 1.26.2`，請用 **Go 1.26.2** build（free5gc-compose 的 `base/Dockerfile` 也是 `golang:1.26.2-trixie`）。
- **Go 1.27.x**：`golang.org/x/net` v0.55.0 在 `go1.27 && !http2legacy` 這個 build tag 下改用包裝 `net/http.Transport` 的 HTTP/2 實作（`http2/transport_wrap.go`）。UE policy consumer 原本自己建立零值的 `http2.Transport`，在這個實作下會 panic：第一次 Create 就會 nil pointer dereference，位置在 `net/http.(*Transport).NewClientConn`。處理方式二選一：
  - 套用 `ursp/go127-http2-transport` 的修正：改用 `http2.ConfigureTransports(&http.Transport{})` 建立 transport，並讓 coordinator worker `recover`。
  - 沒有這個修正時，用 `go build -tags http2legacy` 切回舊的 HTTP/2 實作。
- UE policy 的 SBI 連線使用 h2c prior knowledge（RFC 9113 §3.3），TS 29.500 V17.16.0 §5.2.1 規定 SBI 用 HTTP/2。

## 4. 已知限制

| # | 限制 | 說明 | 狀態 |
|---|---|---|---|
| 1 | Create 時機偏離 step 21b | 見 §2.1 | 刻意設計 |
| 2 | 409 `ASSOCIATION_EXISTS` 沒有 Location | TS 29.525 V17.11.0 沒有定義 POST `/policies` 回 409：Table 5.3.2.3.1-3 只列 201、400，Table 5.7.3-1 也沒有這個 cause。reference PCF 對同一個 SUPI 收到不同的 request 時回 409，但不告訴 AMF 既有 association 在哪裡 | 5bcaf97：這個 SUPI 之後都不會再 Create，直到 AMF 重啟。`ursp/supi-recovery`：有限次重試；同 SUPI 的新 Create 收到帶 `ASSOCIATION_EXISTS` cause 的 409 時，`reviveSameSupiLocked` 可喚醒記憶體中符合條件的 exhausted 舊 owner，見限制 3、4。AMF 若不知道舊 association 的位置，仍無法直接刪除 |
| 3 | Create 結果不確定（timeout、5xx、201 格式錯誤） | TS 29.525 V17.11.0 Table 5.3.1-1 只能用 polAssoId 查 association，沒有用 SUPI 查的方法 | 5bcaf97：停在 CreateUnknown，擋住同一個 SUPI。`ursp/supi-recovery`：在 backoff 之後重送**完全相同**的 POST。這依賴 reference PCF「相同 request 回既有 association」的行為，不是 TS 29.525 規定的；換成別的 PCF，重送可能建出第二個 association（推論）。用完重試後，若保有原 request，同 SUPI 的新 Create 收到 409 `ASSOCIATION_EXISTS` 可喚醒它再重送；結果仍可能不確定 |
| 4 | Delete 失敗 | 未確認的 Delete 會留在 DeletePending | 5bcaf97：不會自動重試，而且擋住同一個 SUPI 的新 UE context。`ursp/supi-recovery`：依 1s／2s／4s 重試，用完次數後標 exhausted 並記 log，不再擋住這個 SUPI。同 SUPI 的新 Create 收到 409 `ASSOCIATION_EXISTS` 可喚醒這筆舊紀錄再送 Delete；喚醒後舊 owner 會再次擋住新 Create。若 Delete 成功，清理完成後新 Create 才能繼續；若 Delete 再次失敗而舊 owner 又標為 exhausted，它就不再阻擋，新 owner 在自身重試次數及其他條件允許時仍可再次 Create，可能再次收到 409。不能直接移除 exhausted 紀錄，否則會失去這條恢復途徑 |
| 5 | 沒有持久化 | association 狀態只放在記憶體。AMF 重啟後舊 owner 紀錄消失，PCF 上可能留下 AMF 無法定位及刪除的 association；此時 409 也無法喚醒已消失的紀錄 | 未處理。5bcaf97 在 shutdown 時如果還有未完成的紀錄，會跳過 NRF deregistration；`ursp/supi-recovery` 改成一律 deregister，並逐筆記錄未完成的紀錄 |
| 6 | 只有 3GPP access 會觸發 Create | ready 的條件限定 3GPP access | 未處理 |
| 7 | NF profile 沒有 `apiPrefix` | `InitNFService` 只填 FQDN／IP endpoint。和 free5gc v4.3.0 SMF 混用時，SMF 找不到 Namf 的 base path，要對 NRF 上的 AMF profile 做 apiPrefix PATCH（推論，未實測） | 未處理 |
| 8 | Go 1.27 panic | 見 §3 | `ursp/go127-http2-transport` |

## 5. 規格對照

| 行為 | 規格 |
|---|---|
| 註冊時建立 UE policy association；request 欄位 | TS 29.525 V17.11.0 §4.2.2.1 |
| PCF 的 update／terminate callback | TS 29.525 V17.11.0 §4.2.4.2、§4.2.4.3 |
| Create 在 Registration Accept 與 Complete 之間（本實作移到 Complete 之後） | TS 23.502 V17.11.0 §4.2.2.2.2 step 21b、22 |
| 去註冊時刪除 association | TS 23.502 V17.11.0 §4.2.2.3.2 step 6a、§4.16.13.1 |
| registration 進行中時，N1N2MessageTransfer 回 409 | TS 29.518 V17.18.0 §5.2.2.3.1.2 |
| PCF 可用 GUAMI 訂閱 AMF status change | TS 29.525 V17.11.0 §4.2.2.1、TS 29.518 V17.18.0 §5.2.2.5.1 |
| 5G-GUTI 與 GUAMI 的結構 | TS 23.003 V17.11.0 §2.10.1 |
| SBI 使用 HTTP/2，重試次數必須有限 | TS 29.500 V17.16.0 §5.2.1、§5.2.8 |
| UE policy delivery（UPDP） | TS 24.501 V17.15.0 Annex D |
