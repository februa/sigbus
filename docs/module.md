# 再利用可能なModule

APは`from sigbus import Module`を継承し、通常のPythonファイルとして定義します。
Busが通信データ一覧を保持し、構成側がAP内の入出力名を通信データ名に対応付けます。
通信データ一覧の書き方は[Spec定義パターン](specs.md)を参照してください。

```python
from sigbus import Bus, InProcessTransport, Module, StateSpec

class Constant(Module):
    def __init__(self, bus=None, *, outputs=None, value=1):
        super().__init__(bus, outputs=outputs)
        self.value = value

    def on_validate(self):
        if self.outputs['output'].shape != ():
            raise ValueError('output must be scalar')

    def on_initialize(self):
        self.out = self.publisher('output')
        self.node = self.make_node(publishers=(self.out,))

    def on_run_once(self):
        with self.node.acquire(timestamp=0) as frames:
            frames[self.out].payload[...] = self.value

transport = InProcessTransport()
bus = Bus(transport, specs={'constant': StateSpec('constant', (), 'f8')})
ap = Constant(bus, outputs={'output': 'constant'}, value=3)
try:
    ap.initialize()
    ap.run_once()
    ap.drain()
finally:
    ap.finalize()
    transport.close()
```

## 公開範囲と実装必須条件

| API | 公開範囲 | 上書き |
|---|---|---|
| initialize / run_once / drain / finalize / bind_stop_event | public・実行側向け | 不可（typing.final） |
| context | public・AP向け、呼び出し中のみ読み取り専用 | 不可 |
| inputs / outputs | public・AP向け、読み取り専用 | 不可 |
| publisher / subscriber / make_node | public・AP向け | 不可（typing.final） |
| on_validate / on_initialize / on_finalize | public・APフック | 任意 |
| on_run_once | public・APフック | 必須（abstractmethod） |
| `_`から始まるメンバー | 内部・非公開 | 利用しない |

abstractmethodの未実装はインスタンス生成時にTypeErrorになります。
finalは静的型検査の契約であり、実行時の上書きを強制禁止する仕組みではありません。

## 接続

`Bus(transport, specs=...)`は辞書をコピーして読み取り専用の`bus.specs`を公開します。
キーはSpecのnameと一致させます。登録だけでは通信資源を生成しません。
従来の`bus.publisher(spec)` / `bus.subscriber(spec)`もそのまま利用できます。

`Module(bus=None, *, inputs=None, outputs=None, interval=0.001)`は接続対応をコピーします。
inputs / outputsの省略は空です。入出力がある場合だけBusが必須で、欠落時は生成時にValueErrorです。
Busの後付けや実行中の接続変更はサポートしません。

initializeは全接続を解決してからon_validateを呼びます。
存在しない通信データ名はKeyErrorです。
解決後のinputs / outputsはAP内の名前からSpecへの読み取り専用マッピングです。
APはon_validateで必要なポート、種別、shape、dtypeなどの条件を検証します。
endpointやNodeの生成はon_initialize以降に行います。
publisherはoutputs、subscriberはinputsを参照します。

make_nodeはNodeを生成・管理し、登録endpointの資源所有を移管します。
APは複数のNodeや単独endpointを利用できます。自動取得・自動commitはしません。

## ライフサイクル

initialize → run_once（必要回数）→ finalizeを呼びます。
初期化前・失敗後・終了後の実行、初期化の再実行はRuntimeErrorです。
1インスタンスへの呼び出しは直列に行い、再実行には新しいインスタンスを作ります。
finalizeは繰り返し呼べますが、終了フックと後始末は1回だけ行います。

on_finalizeはon_initializeに入った場合のみ、資源解放前に呼びます。
初期化途中の失敗にも対応してください。検証以前の失敗では呼びません。
終了フックが例外を出しても資源の後始末を続け、追加の後始末エラーは元の例外のnoteに残します。

終了時の通信動作は既存契約を維持します。保持中の未完了取得はabortし、
停止Eventが設定されていればdiscard、通常はclose(flush_partial=False)で完全な公開単位の送信を完了し、端数は破棄します。
端数を後段で処理する場合は、実行計画内で明示的にdrainしてください。
手動実行の例外を理由とする自動的な破棄は追加していません。
Moduleは共有BusやTransport自体をcloseしません。
入出力のないModuleではdrainはTrueを返し、通信資源の後始末は不要です。

## Workerとの関係

ModuleはWorkerをimportしません。Workerはrun_onceの戻り値を解釈しません。
on_run_onceは引数なし・戻り値なしで実装できます。
run_once(context=None)は呼び出し中だけ読み取り専用のself.contextを提供します。
target_timeはデータ時間の秒、deadlineは単調時計での期限（模擬ではNone）、
stop_requestedは停止要求です。未提供・呼び出し外の参照はRuntimeErrorです。
例外時も解除します。コンテキストを使わないAPは単体で実行できます。
管理下のNodeとendpointにも期限・停止を伝えます。
AP固有の処理不能はStepNotProcessed、予期しない失敗は通常の例外をraiseします。
詳細は[Worker](worker.md)を参照してください。

旧Moduleからは、`Module(bus, specs)`をBusのspecs登録とinputs / outputs指定へ移し、
APのinitialize / run_once / finalizeをon_initialize / on_run_once / on_finalizeへ変更します。
終了フックからsuper().finalize()を呼ぶ必要はありません。
