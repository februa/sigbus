# 通信データのSpec定義パターン

Specは通信するデータの種別・形状・型・容量を定義します。
`StreamSpec`は順次生成するFrame、`StateSpec`は繰り返し参照する現在値に使います。
Specを生成しただけでは通信資源は確保されません。endpointの生成時に接続します。

## フィールド一覧

| 項目 | StreamSpec | StateSpec | 意味 |
|---|---|---|---|
| name | 必須 | 必須 | 通信データ名 |
| shape | 必須 | 必須 | 1 Frameの配列形状。スカラーは `()` |
| dtype | 必須 | 必須 | NumPyの固定サイズ型 |
| rate_hz | 必須・キーワード指定 | なし | 1秒あたりのFrame数 |
| layout | `"row_major"` | `"row_major"` | 現在はこの配置のみ |
| batch_size | 既定1 | 指定不可 | 1 slotにまとめるFrame数 |
| slots | 既定None | 既定2 | 保持領域数。StreamのNoneはTransport設定を使用 |

shapeの各次元は正の整数です。空のtuple `()` は0要素ではなくスカラーを表します。
rate_hzは正の有限値、batch_sizeと明示するslotsは正の整数です。
StateSpecもslots=1を指定できますが、書き込み可能性は取得中のリースとPolicyに依存します。

## 単一の現在値

```python
from sigbus import StateSpec

sound_speed = StateSpec('sound_speed', shape=(), dtype='f8')
```

1 Frameのpayloadは0次元ndarrayです。書き込みは `frame.payload[...] = 1500.0`、
Pythonの値として読む場合は `frame.payload.item()` を使います。
Stateは参照のたびに消費されず、現在値を繰り返し取得します。更新周期はSpecに含めません。

## ベクトルと行列

```python
from sigbus import StateSpec

channels = 4
position = StateSpec('position', shape=(channels, 3), dtype='f8')
gains = StateSpec('gains', shape=(channels,), dtype='f4')
covariance = StateSpec('covariance', shape=(channels, channels), dtype='c16')
```

`(channels,)`は1次元、`(channels, 1)`は2次元です。
軸が「チャネル」「座標」などを意味することは、現在のSpecには記録されません。
軸順・単位・値の意味は通信データ定義のコメントやドキュメントで共有します。

## サンプルをブロックとして流す

```python
from sigbus import StreamSpec

sample_rate_hz = 48_000
samples_per_frame = 480
channels = 2
signal = StreamSpec(
    'signal',
    shape=(samples_per_frame, channels),  # 軸順: sample, channel
    dtype='f4',
    rate_hz=sample_rate_hz / samples_per_frame,  # 100 Frames/秒
    slots=5,
)
```

`rate_hz`はサンプルレートではありません。この例では1 Frameが10 ms分のサンプルを含みます。
サンプルレート自体を保持するフィールドはなく、APの設定や定義時の変数で管理します。
また、rate_hzを指定してもWorkerの実行周期やtimestampは自動設定されません。
実際の時刻生成・ペーシングはAPと実行側が担当します。

## 複素数の周波数データ

```python
from sigbus import StreamSpec

spectrum = StreamSpec(
    'spectrum',
    shape=(257, 4),  # frequency bin, channel
    dtype='c8',
    rate_hz=100,
)
```

dtypeは `'f4'`（float32）、`'f8'`（float64）、`'c8'`（complex64）、
`'c16'`（complex128）、`'i8'`（int64）などを指定できます。
`np.float32`や`np.dtype('float32')`も使え、Spec内部ではnp.dtypeへ正規化されます。

## 複数項目を1つのデータにまとめる

構造化dtypeで、異なる型や固定長配列のフィールドをまとめられます。

```python
import numpy as np
from sigbus import StateSpec

status = StateSpec(
    'status',
    shape=(),
    dtype=np.dtype([
        ('samples', 'i8'),
        ('power', 'f8', (6,)),
        ('valid', '?'),
    ]),
)
```

これは「samples・power・validを持つ1つのレコード」です。
取得したFrameへは、同じリース内で次のように書き込みます。

```python
frame.payload['samples'] = 20
frame.payload['power'] = [1, 2, 3, 4, 5, 6]
frame.payload['valid'] = True
```

shapeを `(10,)` にすると、そのレコード10個の配列になります。
フィールド内の固定長配列は利用できますが、dtypeの最上位をsubarray型にすることはできません。
例えば `np.dtype(('f4', (3,)))` をdtypeに渡す代わりに、`shape=(3,), dtype='f4'`とします。
objectや可変長Pythonオブジェクトを含む型、サイズ0の型は利用できません。
File/SharedMemoryでは、保存形式に表現できるdtypeである必要もあります。

## バッチと保持容量

```python
from sigbus import StreamSpec

signal_batch = StreamSpec(
    'signal_batch', shape=(480, 2), dtype='f4',
    rate_hz=100, batch_size=4, slots=5,
)
```

1 Frameは引き続き `(480, 2)` です。4 Frameを1 slotとして公開し、
全量のBatch取得ではpayloadが `(4, 480, 2)` になります。
1バッチの宣言上の時間幅は `batch_size / rate_hz = 0.04` 秒です。
slotsはFrame数ではなく、バッチを保持する領域数です。

通常のFrame書き込みで4件に満たない確定済み端数は、flushまたはdrainで公開します。
Batchの有効件数は `len(batch.timestamps)` で確認します。
バッチ書き込みのtimestamp列はAPが明示し、rate_hzから自動生成はしません。

## バスごとの一覧を別ファイルに定義する

パラメータがある場合は、通常のPython関数で一覧を生成できます。
専用の定義言語や継承は不要です。

```python
# communication.py
from sigbus import StateSpec, StreamSpec


def make_specs(*, channels=2, samples=480, sample_rate_hz=48_000):
    return {
        'signal': StreamSpec(
            'signal', shape=(samples, channels), dtype='f4',
            rate_hz=sample_rate_hz / samples, slots=5,
        ),
        'gain': StateSpec('gain', shape=(channels,), dtype='f4'),
    }
```

```python
# 構成側
from sigbus import Bus, InProcessTransport
from communication import make_specs

transport = InProcessTransport()
bus = Bus(transport, specs=make_specs(channels=4))
```

現行APIでは辞書キーとSpec.nameを一致させます。
Busは一覧をコピーして読み取り専用の `bus.specs` として公開します。
複数プロセスから同じ通信データへ接続する場合も、同じ定義関数と設定値を共有できます。
Busオブジェクトそのものがプロセス間で共有されるわけではありません。

## Moduleのローカル名へ接続する

以下のGenerator・Analyzerはアプリケーションで定義したModuleクラスとします。

```python
generator = Generator(bus, outputs={'output': 'signal'})
analyzer = Analyzer(bus, inputs={'input': 'signal', 'gain': 'gain'})
```

APは実ストリーム名を固定せず、解決済みのSpecを参照します。

```python
def on_validate(self):
    spec = self.inputs['input']
    if len(spec.shape) != 2:
        raise ValueError('input must have shape (samples, channels)')


def on_initialize(self):
    self.source = self.subscriber('input')
```

接続先のSpecを複製してAPごとに定義する必要はありません。
APが必要とする形状や型などの条件はon_validateで確認します。
詳細は[Module](module.md)を参照してください。

## Specと他の設定の境界

- FIFO・Latest・待機・overflowなどの通信規約は、endpoint生成時のPolicyで指定します。
- Workerの実行周期はStageのスケジュールで指定します。
- 単位、軸名、信号の周波数、FFTの窓関数などは、現在のSpecのフィールドではありません。
- Nodeは同時取得するStream間のFrameレート、またはBatch時間幅の整合性を検証します。
  timestampの整列や欠落補充は行いません。

同じ実ストリームへ接続するendpoint間では、種別・shape・dtype・layout・実効slot数、
Streamの場合はさらにrate_hz・batch_sizeを一致させる必要があります。
名前だけを揃えて異なる形状のデータへ接続することはできません。
