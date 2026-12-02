# v2.0への移行

SigBus 2.0.0へ更新します。Python 3.13以上が必要です。
WorkerとModuleをSigBus本体に統合し、配布パッケージはsigbusひとつにします。
旧sigbus-workerの追加インストールやPYTHONPATH設定は不要です。

## StreamSpecと保存形式

すべてのStreamSpecに正の有限値の`rate_hz`（Frame/秒）を指定します。
例：`StreamSpec("signal", (1024,), "f4", rate_hz=100)`。
StateSpecにはrate_hzを指定しません。同じStreamへの接続ではrate_hzも一致させます。

File/SharedMemoryの保存形式はversion 8です。旧形式の自動移行はありません。
既存アプリケーションを停止し、新しいdirectory/namespaceを使って起動してください。
旧データの削除は不要になったことを確認してから行ってください。

## WorkerとModule

Workerは抽象基底クラスです。RealtimeWorkerまたはSimulationWorkerを使い、
構築時にstart=0, stop=...（データ時間の秒）を指定します。
Stage(name, modules, plan=Periodic(rate_hz), condition=None)へ変更します。
同一Stageは同周期で登録順、Stage間は別スレッドです。計画は構築時に固定します。

RunResultは削除しました。APのon_run_once()は戻り値なしで実装し、計画した回数で終了します。
処理不能はStepNotProcessed、起動猶予切れはActivationDeadlineExceeded、
明示停止はExecutionStopped、それ以外の例外は全体の異常停止です。
Pollingは引数なしの判定関数を直接受け取ります。
Polling(module.ready)などをStageのconditionへ渡します。Event()もconditionに渡します。

Moduleはon_run_once()の引数を変えずself.contextを参照できます。
run_once(context=None)は単体実行も可能です。Moduleのon_run_onceは必須実装です。
BusへのSpec登録、inputs / outputsの接続、詳細なフック契約は[Module](module.md)を参照してください。
共有Transportは全Stage終了後に所有者がcloseします。

## Node、手動取得、終了処理

単独endpointの既存`with acquire()`も利用できます。
Nodeでは登録endpointの資源所有権をNodeへ移管します。
複数周期で領域を保持する場合は`reserve()`→`checkout()`、
出力の確定は`commit()`、入力の返却は`complete()`、取消は`abort()`を使用します。
借用ビューをcomplete/abort後に利用しないでください。

Nodeと手動APIのcommitは非同期送信への引き渡しです。公開完了ではありません。
有限生成の完了通知前には`drain()`がTrueを返すことを確認します。
確定済みバッチの端数も公開します。停止・期限切れではFalseを返し、未送信分を保持します。
`close()`がFalseを返した場合も資源は保持されます。再試行または明示的なdiscardが必要です。
Moduleは正常終了時にclose(flush_partial=False)、停止時にdiscardを行います。
端数が必要なら計画内で明示的にdrainし、後段の処理回数も対応させてください。

NodeのFrame取得はStream間のrate_hz一致、Batch取得はbatch_size/rate_hz一致を要求します。
Stateはこの比較から除外します。Batch書き込みには全Frameのtimestampsを明示します。
この検証は時刻同期や欠落補充を行うものではありません。

具体例は[Worker README](worker.md)と
[ビーム形成の実行例](../examples/beamforming/README.md)を参照してください。

## 削除した補助・互換API

- UpdateTracker：世代の比較が必要ならAPで保持・比較します。
- StreamReady：PollingにはSubscriber.has_frameを直接渡します。
- Periodic.every(seconds)：Periodic(rate_hz=1 / seconds)を使います。
- Bus.node()：Node(...)を直接生成します。
- ReadCompletePolicy：同期配信はSyncPolicyを使います。Syncの途中参加者は次の公開から参加します。
- close(drain=False)：discard()を使います。close()は通常終了、discard()は破棄終了です。
- InProcessAdapter / FileAdapter / SharedMemoryAdapter：各Transport名へ統一します。

Node.flush()はPublisherと共通の端数公開操作として残します。drainでは猶予期間も指定できます。
