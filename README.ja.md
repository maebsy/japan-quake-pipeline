# japan-quake-pipeline

[English](README.md) | 日本語

USGS（米国地質調査所）が公開している日本周辺の地震データを、毎日差分で取り込むバッチパイプラインです。Python、DuckDB、Parquet で構築しました。小さなデータ量で、次の点をすべて実装し、計測しています。

- 日次の差分取り込み
- ロード時のデータ品質チェック
- SQL による分析レイヤー
- 再実行・バックフィルの冪等性
- 実行メタデータの記録

設計の詳細は [docs/design.md](docs/design.md)、テーブルと列の定義は [docs/data-dictionary.md](docs/data-dictionary.md) にまとめています（いずれも英語）。

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/daily-activity-dark.png">
  <img alt="2025年の日本周辺の地震数を日本時間の日ごとに示した棒グラフ。多くの日は0〜10件。最多は11月9日の53件（最大M6.8）、最大の地震は12月8日のM7.6。" src="docs/img/daily-activity-light.png">
</picture>

## 構成

```
USGS FDSN API ─▶ raw/（UTC日ごとの JSON）─▶ 品質チェック ─▶ lake/（日ごとの Parquet）─▶ DuckDB
                                              └──▶ quarantine/（除外行と理由）          │
                                                                          sql/*.sql のモデル
                                                                                       ▼
                                          fct_events, agg_* ─▶ モデルテスト ─▶ marts/*.parquet
```

## 主な特徴

- **日次の差分取り込み**：処理の単位は UTC の1日です。`quake run` は直近7日分に加えて、100日前と180日前の日も再処理します。USGS の確定版レビューは数か月後に反映されるためです（根拠は下記の計測結果）。
- **冪等性**：1日分のデータを1トランザクション内の delete-insert で丸ごと置き換えます。書き込みはすべて順序を固定しています。同じ入力なら出力のハッシュも一致し、`quake fingerprint` で確認できます。
- **バックフィルと再生**：`quake backfill --start --end` は日次処理と同じコードを使います。`quake rebuild` は保存済みの raw ファイルから、ネットワークを使わずに全テーブルを再構築します。
- **ロード時の品質チェック**：スキーマ契約、キー列の NULL、値の範囲、ID の重複、除外行の割合を検査します。不正な行は理由付きで `quarantine/` に隔離します。チェックに失敗した日は直前の正常なデータを保持し、終了コードは非ゼロになります。
- **モデルテスト**：SQL モデルの構築後、6つの SQL アサーション（一意性、NULL、許容値、レイヤー間の件数照合）を実行します。1つでも失敗すると marts を出力せず、前回の出力をそのまま残します。
- **変更の追跡**：1日分を置き換える前に、保存済みのデータと比較します。新規、変更（USGS の `updated` 時刻が更新されたもの）、上流で削除されたイベントの件数を、日ごと・実行ごとに記録します。
- **実行メタデータ**：`pipeline_runs`、`partition_loads`、`model_test_results` に、件数・処理時間・チェック結果・テスト結果を記録します。一覧は `quake runs` で表示できます。
- **自動化**：push と pull request のたびに、CI で ruff、mypy（`disallow_untyped_defs`）、pytest を実行します。pytest にはブランチカバレッジ90%以上の条件を設けています。日次実行のワークフローも用意していますが、スケジュールはコメントアウトしたままで、有効化していません。

## データソースとライセンス

- [USGS Earthquake Catalog（ComCat）](https://earthquake.usgs.gov/fdsnws/event/1/) を、緯度24〜46度・経度122〜150度の範囲で取得しています。
- USGS が作成したデータは米国のパブリックドメインです。利用時にはクレジットの表記が求められています（[USGS Copyrights and Credits](https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits)）。カタログには協力機関の観測網によるイベントも含まれるため、各イベントの提供元を `network` 列に保持しています。
- このデータは USGS から見た日本周辺の地震であり、気象庁の震源カタログではありません。小さい規模の地震は網羅されていません。
- データファイルはリポジトリに含めていません。すべて API から再生成できます。
- コードのライセンスは MIT です（[LICENSE](LICENSE)）。

## 使い方

[uv](https://docs.astral.sh/uv/) と Python 3.11 以上が必要です。

```bash
uv sync
uv run pytest                                              # ネットワーク不要（合成データ）
uv run quake backfill --start 2025-01-01 --end 2025-01-31  # USGS API を呼び出します
uv run quake runs
uv run quake fingerprint --files
```

| コマンド | 内容 |
|---|---|
| `quake run [--date D] [--lookback N] [--revisit A,B]` | 定期実行：D−N+1〜D の各日と、A日前・B日前の日を再処理（既定値は前日、7、`100,180`） |
| `quake backfill --start S --end E [--from-raw]` | 指定期間を処理（API から、または保存済み raw から） |
| `quake rebuild` | 派生データを削除し、保存済み raw からオフラインで再構築 |
| `quake fingerprint [--files]` | 全出力テーブルの件数とハッシュ（`--files` で Parquet ファイルのハッシュも表示） |
| `quake runs [--limit N] [--markdown]` | 最近の実行メタデータ |

## 計測結果

RESULTS_JA

## 制約と今後の改善点

- 2025年の実データでは、除外された行もチェックの警告もありませんでした。隔離と失敗時の動作は、テスト内の合成データでのみ確認しています。
- 1日あたり4件程度のため、日ごとの Parquet ファイルは raw の JSON より小さくなりません。日単位のファイルにしたのは置き換えを冪等にするためで、圧縮率のためではありません。
- 日次ワークフローは GitHub 上でまだ実行していません。状態の保存に使う Actions のキャッシュは恒久的なストレージではないため、本番運用では `data/` をオブジェクトストレージ（S3 など）に置く必要があります。
