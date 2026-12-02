# データ時間に基づくWorker

Workerはデータ時間上の実行計画に従ってModuleを呼びます。
Stageごとに1本の非daemonスレッドを持ち、Stage内は登録順に逐次実行します。
異なる周期は別Stageに配置します。CPU計算の並列性や実時間の期限を保証するものではありません。

## 実行計画と実行方式

| クラス | 動作 |
|---|---|
| Worker | 抽象基底クラス。計画、ライフサイクル、停止、レポートを管理 |
| RealtimeWorker | 予定時刻まで待ち、1周期分の起動・取得猶予を与える |
| SimulationWorker | 周期待ちをせず、必要な入力は期限なしで待つ。実時間の遅れでスキップしない |

Stage(name, modules, plan=Periodic(rate_hz), condition=None)で構成します。
Workerの構築時にstart=0, stop=...を指定します。単位はデータ時間の秒です。
範囲は開始を含み終了を含みません。stopは必須で、startと同値なら空の計画です。
全Stage初期化後の単調時計の基準時刻を、データ時間startに対応付けます。

例えばfs=1024の信号を1回256サンプル処理するAPなら、4 Hzの計画で50秒分は200回です。
WorkerはSpecやサンプル数からこの対応を推測しません。構成側がデータ契約に合わせます。
データ時間はFractionで表現し、整数の起動番号から計算します。
deadlineはtime.monotonic()と比較する実時間の秒数で、データ時刻とは異なります。

使用例：

    from sigbus import Module
    from sigbus.worker import ModuleSpec, Stage, Periodic, SimulationWorker

    class Counter(Module):
        def on_initialize(self):
            self.count = 0

        def on_run_once(self):
            self.count += 1
            print(self.context.target_time)  # 不要なら参照しなくてよい

    app = Counter()
    worker = SimulationWorker([
        Stage("count", [ModuleSpec("counter", app)], plan=Periodic(4)),
    ], start=0, stop=50)
    reports = worker.run()

同じStage構成をRealtimeWorkerに渡すと実時間に合わせて動きます。
再実行には新しいModuleとWorkerを構築します。

## 計画の差し替え口

ExecutionPlanはsteps(start=..., stop=...)でExecutionStepを順番に返します。
ExecutionStep(index, target_time, activation_window)は不変です。

- index：非負の増加する起動番号。
- target_time：指定範囲内の、厳密に増加するデータ時刻。
- activation_window：正のデータ時間幅。Periodicでは1周期。

Periodic(rate_hz, phase=0)の位相はデータ時刻0秒を基準とします。
計画はデータ取得や待機を行わず、実行中の処理結果にも依存しません。
Workerは構築時に全予定を検証・固定します。カスタム計画の後からの変更も反映しません。
明示的な時刻列なども同じ契約で渡せます。
現在は予定数に比例するメモリを使用します。無限計画・実行中の変更は対象外です。

## Moduleとコンテキスト

基本契約はinitialize / run_once / finalizeです。RunResultは削除しました。
Workerは戻り値を解釈せず、正常returnをその回の正常完了として記録します。
計画した回数でStageが終了します。上流が終了しても下流は自分の計画を継続します。

SigBusのModuleはrun_once(context=None)でコンテキストを受け、
APは引数なしのon_run_once()と読み取り専用のself.contextを使います。

| context | 内容 |
|---|---|
| target_time | 今回の対象データ時刻（秒、Fraction） |
| deadline | 単調時計での取得期限。模擬ではNone |
| stop_requested | 明示的な停止要求 |

コンテキストは呼び出し中だけ有効で、例外時も解除します。
コンテキストなしでrun_once()を呼べますが、その場合のself.context参照はRuntimeErrorです。
APが参照しなくても、管理下のNodeとendpointには取得期限・停止が伝わります。
単独endpointのwith取得も、コンテキストがある場合はその条件で待ちます。
単体実行では従来のwait policyを使います。
明示的なNode timeoutはコンテキストの期限を延長しません。

Workerは具象Moduleをimportしません。context引数を受けない一般のオブジェクトも実行できますが、
独自の待機への期限・停止の接続は実装側の責任です。
同じModuleの複数登録は禁止です。APが作る別スレッドへコンテキストは自動伝播しません。

## 起動条件

起動条件は計画と分けます。

    Stage("analysis", [ModuleSpec("analysis", analysis)],
          plan=Periodic(1), condition=Polling(analysis.ready))

Polling(predicate, interval=0.001)は引数なしの判定関数を初期化完了後に呼びます。
条件factoryは不要です。readyは任意のメソッドで、必須契約には含めません。
未成立なら同じ予定で待ちます。判定は入力を消費・予約しません。

Event()はworker.wake(stage_name)まで待ちます。複数通知はまとめられ、
1通知で1予定を許可します。開始前・実行中の通知も保持します。
引数なしwake()は全Stageへ通知します。公開による自動通知はありません。
実時間では条件待機にも期限を適用し、模擬では停止まで待ちます。
wakeはPeriodicの予定時刻を早めません。

## 例外

| 結果 | Workerの動作 |
|---|---|
| 正常return | 今回の正常完了として記録 |
| StepNotProcessed | 未処理として記録し、後続Moduleと次の予定を実行 |
| ActivationDeadlineExceeded | 上記の派生型。実時間の起動・取得猶予切れ |
| ExecutionStopped | Worker停止に伴う場合は中断 |
| その他の例外 | 全体を停止し、後始末後にWorkerErrorとして報告 |

APで毎回try/exceptは不要です。AP固有の処理不能はStepNotProcessedをraiseします。
予期しない例外を一律にこの型へ変換しません。
明示的な短いtimeoutのTimeoutErrorも自動変換しません。
停止要求のないExecutionStoppedや任意のInterruptedErrorは異常です。
KeyboardInterrupt等は呼び出し元へ再送出します。

起動前に期限を超えた予定はAPを呼ばず、各Moduleの未処理として記録します。
処理開始後のCPU計算を期限で強制中断しません。
処理本体を自動再試行せず、公開済みの副作用も取り消しません。
手動checkoutの未完了予約は従来どおり保持され、APが再利用またはabortします。
with node.acquire()は取得失敗時にabortします。

模擬では入力不足を時間経過から判断しません。入力が来なければ永久待機し、
明示的なstop()で解除します。デッドロック検出や入力終端による自動終了は行いません。

## データ契約との境界

Workerは対象時刻を提供しますが、入力timestampの選択、Stateの適用時刻、
履歴・間引き・収集・集約を決めません。Nodeも自動の時間整列は行いません。
現在値Stateの参照だけでは、実時間と模擬の結果一致は保証されません。

0.2 HzのFは0、5、10…秒に起動します。スナップショットか集約済み入力かはデータ契約です。
A→B→C→Dの別Stageは独立して待てます。同じStage内で後続Moduleの処理を待つ構成や、
循環依存、容量不足は構成側で扱います。

## 終了と資源

initialize / run_once / finalizeはStageの同じスレッドで実行します。
全Stage初期化後に実行し、全Stageのループ終了後に資源を解放します。
Stage内の初期化は登録順、終了処理は逆順です。部分初期化の失敗にも後始末します。
Stage間の初期化・終了順序は保証しません。

Moduleは未完了の手動取得をabortし、正常時は完全な公開単位の送信を待ってcloseします。
端数は自動flushせず破棄します。端数を後段で処理するなら、計画内でAPが明示的にdrainし、
下流の処理回数も対応させます。Node.close()自体の既定は従来どおり端数をflushしますが、
Moduleはclose(flush_partial=False)を使います。停止・異常時はdiscardします。
共有Bus/TransportはModuleが閉じません。

stop()は将来の呼び出しと管理下の待機を止めます。任意の計算・OS I/Oを強制終了しません。
run()は全スレッドの終了を同期的に待ちます。プロセス生成やasyncioは使用しません。

## レポート

worker.reports[stage_name]と、そのmodules[module_name]で参照します。

- executions：実際の呼び出し回数。例外・中断した呼び出しを含む。
- completed：正常に戻った回数。
- not_processed：処理不能または起動前に期限切れとなった予定数。
- interrupted：停止に伴う中断回数。
- processing_seconds / max_processing_seconds：処理時間合計・最大。
- failures：対象データ時刻と処理不能例外。
- errors：異常時のtraceback。

Stageのcompletedは全Moduleを正常に呼び終えた回数です。
AP固有の処理件数やサンプル数は推測しません。
実行中のレポートは厳密に同期したスナップショットではありません。
