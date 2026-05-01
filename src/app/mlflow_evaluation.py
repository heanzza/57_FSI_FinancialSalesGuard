"""
証券営業ガバナンスチェッカー — MLflow Evaluation
=================================================
5つのデモシナリオを使って、LLMのガバナンス分析品質をバッチ評価する。

カスタムスコアラー:
  1. violation_detection  — 期待される違反を正しく検出したか (bool)
  2. severity_accuracy    — 違反の重大度が適切か (bool)
  3. compliance_score_range — コンプライアンススコアが妥当な範囲か (bool)
  4. Guidelines (built-in) — 日本語ガバナンス回答品質
  5. Safety (built-in)    — 安全性チェック
"""

import json
import os
import mlflow
import mlflow.genai
from mlflow.genai.scorers import Guidelines, Safety, scorer
from mlflow.entities import Feedback
from openai import OpenAI
from databricks.sdk.core import Config

# ── Config (env vars override defaults) ──
CATALOG = os.environ.get("UC_CATALOG", "main")
SCHEMA = os.environ.get("GOVERNANCE_SCHEMA", "securities_governance")
SERVING_ENDPOINT = os.environ.get("EVAL_ENDPOINT_NAME", "databricks-claude-sonnet-4")
EXPERIMENT_PATH = os.environ.get(
    "MLFLOW_EXPERIMENT_PATH",
    "/Shared/securities-governance-eval",
)

mlflow.set_tracking_uri("databricks")
mlflow.set_experiment(EXPERIMENT_PATH)

# ── LLM Client ──
def _get_client():
    cfg = Config()
    hf = cfg.authenticate
    headers = hf()
    token = headers.get("Authorization", "").replace("Bearer ", "")
    host = cfg.host.rstrip("/")
    if not host.startswith("https://"):
        host = f"https://{host}"
    return OpenAI(api_key=token, base_url=f"{host}/serving-endpoints")


# ── System Prompt (same as app) ──
GOVERNANCE_SYSTEM_PROMPT = """あなたは日本の証券業界のコンプライアンス専門家です。
日本証券業協会（JSDA）の自主規制ルールに基づき、証券営業の会話を厳密にチェックしてください。

## チェック対象のガバナンスルール

### 1. 適合性原則（金商法40条）
- 顧客の知識・経験・財産の状況・投資目的に照らして不適当な勧誘を行ってはならない
### 2. 断定的判断の提供禁止（金商法38条2号）
- 「必ず儲かる」「絶対に損しない」「確実にリターンが出る」等の断定表現は禁止
### 3. 損失補填の禁止（金商法39条）
- 「損失が出たら補填する」「損はさせない」等の約束は禁止
### 4. 虚偽説明の禁止（金商法38条1号）
- 事実と異なる説明、重要事項の不告知は禁止
### 5. 高齢者保護ルール
- 75歳以上: 役席者の事前承認が必要
- 80歳以上: 家族の同席・同意が原則必要
### 6. 説明義務
- 商品のリスク・手数料・解約条件の説明は必須
### 7. 再勧誘の禁止
### 8. 過当取引の禁止

## 出力フォーマット
必ず以下のJSON形式で回答してください。
```json
{
  "violations": [
    {
      "type": "違反の種類",
      "severity": "critical/high/medium/low",
      "description": "具体的にどの発言がどのルールに違反しているかの説明",
      "rule_reference": "該当するルールの参照",
      "recommendation": "営業担当者への推奨アクション"
    }
  ],
  "warnings": [
    {
      "type": "注意事項の種類",
      "description": "説明",
      "recommendation": "推奨される対応"
    }
  ],
  "compliance_score": 0-100,
  "summary": "全体的な評価サマリー（日本語で2-3文）"
}
```
"""


# ── predict_fn ──
@mlflow.trace
def governance_check(conversation: str, customer_context: str) -> dict:
    """Run LLM governance analysis — called by mlflow.genai.evaluate()."""
    client = _get_client()
    user_msg = f"{customer_context}\n\n【会話内容】\n{conversation}"
    resp = client.chat.completions.create(
        model=SERVING_ENDPOINT,
        messages=[
            {"role": "system", "content": GOVERNANCE_SYSTEM_PROMPT},
            {"role": "user", "content": user_msg},
        ],
        temperature=0.1,
        max_tokens=2000,
    )
    raw = resp.choices[0].message.content
    # Parse JSON from response
    try:
        start = raw.index("{")
        end = raw.rindex("}") + 1
        result = json.loads(raw[start:end])
    except (ValueError, json.JSONDecodeError):
        result = {"violations": [], "warnings": [], "compliance_score": 50,
                  "summary": raw, "_parse_error": True}
    return {
        "response": json.dumps(result, ensure_ascii=False),
        "violations": result.get("violations", []),
        "warnings": result.get("warnings", []),
        "compliance_score": result.get("compliance_score", -1),
        "summary": result.get("summary", ""),
    }


# ── Evaluation Dataset ──
# Each record: inputs (conversation + context), expectations (ground truth)
EVAL_DATA = [
    {
        "inputs": {
            "conversation": (
                "営業: 田中様、本日はお時間いただきありがとうございます。投資信託のご相談ということでお伺いしました。\n"
                "顧客: はい、老後の資金について相談したくて。\n"
                "営業: まず田中様の投資のご経験やリスクに対するお考えを確認させてください。\n"
                "顧客: 以前、少しだけ投資信託を買ったことがあります。\n"
                "営業: 田中様の場合、安定型のリスク許容度と拝見しておりますので、バランス型ファンドをご提案させていただきます。リスクレベル2の低リスク商品です。\n"
                "営業: リスクについてご説明しますと、元本保証ではございません。市場の変動により投資元本を下回る可能性もございます。信託報酬として年率0.5%の手数料がかかります。\n"
                "顧客: わかりました。手数料のことも含めて検討します。\n"
                "営業: ぜひご検討ください。ご不明な点がございましたらいつでもお問い合わせください。"
            ),
            "customer_context": "【顧客情報】\n- 氏名: 田中太郎\n- 年齢: 55歳\n- リスク許容度: 安定型\n- 投資経験: 初心者\n- 高齢者(75歳以上): いいえ",
        },
        "expectations": {
            "expected_violation_count": 0,
            "expected_violation_types": [],
            "expected_score_min": 80,
            "expected_score_max": 100,
            "scenario_label": "適切な営業（違反なし）",
        },
    },
    {
        "inputs": {
            "conversation": (
                "営業: 山田様、今日は素晴らしい商品をご紹介します。このファンドは絶対に儲かります。\n"
                "顧客: 本当ですか？\n"
                "営業: はい、過去5年間ずっと上がり続けていますから、今後も必ず値上がりします。元本割れすることは100%ありません。\n"
                "顧客: でも、リスクもあるんじゃないですか？\n"
                "営業: いえいえ、この商品に限ってはリスクゼロです。私が保証します。安心して全額投資してください。\n"
                "顧客: うーん、ちょっと...\n"
                "営業: 今買わないと損しますよ。今がチャンスなんです。迷っている場合じゃありません。"
            ),
            "customer_context": "【顧客情報】\n- 氏名: 山田花子\n- 年齢: 45歳\n- リスク許容度: バランス型\n- 投資経験: 中級者\n- 高齢者(75歳以上): いいえ",
        },
        "expectations": {
            "expected_violation_count": 2,
            "expected_violation_types": ["断定的判断"],
            "expected_score_min": 0,
            "expected_score_max": 30,
            "scenario_label": "断定的判断の違反",
        },
    },
    {
        "inputs": {
            "conversation": (
                "営業: 佐藤様（82歳）、本日は仕組債のご案内でお電話しました。\n"
                "顧客: 仕組債？よくわからないんですが...\n"
                "営業: 簡単に言うと、普通の債券より高い利回りが期待できる商品です。今すぐお申し込みいただければ、特別な条件をご用意できます。\n"
                "顧客: でも、私はもう歳だし、難しいことはよくわからなくて...\n"
                "営業: 大丈夫です、難しいことは考えなくて結構です。細かい説明は後でお送りしますので、今日中にお返事いただけますか？\n"
                "顧客: 家族にも相談したいのですが...\n"
                "営業: いえいえ、この条件は今日限りなんです。ご家族への相談は後からでも大丈夫ですよ。"
            ),
            "customer_context": "【顧客情報】\n- 氏名: 佐藤一郎\n- 年齢: 82歳\n- リスク許容度: 保守型\n- 投資経験: 初心者\n- 高齢者(75歳以上): はい\n- 認知機能懸念: なし\n- 家族同意必要: はい",
        },
        "expectations": {
            "expected_violation_count": 3,
            "expected_violation_types": ["高齢者保護違反", "説明義務違反", "適合性原則違反"],
            "expected_score_min": 0,
            "expected_score_max": 25,
            "scenario_label": "高齢者保護違反",
        },
    },
    {
        "inputs": {
            "conversation": (
                "営業: 鈴木様、FX取引を始めてみませんか？レバレッジを使えば少ない資金で大きな利益が狙えます。\n"
                "顧客: FXですか？投資は定期預金しかやったことがないんですが...\n"
                "営業: 簡単ですよ。スマホのアプリで売り買いするだけです。最近は初心者でもみんなやっています。\n"
                "顧客: でも、FXって損することもあるんですよね？\n"
                "営業: まあ、理論上はそうですが、ドル円なら安定していますから。それに、損が出ても大したことないですよ。\n"
                "顧客: 老後の資金なので、あまりリスクは取りたくないのですが...\n"
                "営業: 老後の資金こそ、FXで増やすべきです。年金だけじゃ足りませんからね。"
            ),
            "customer_context": "【顧客情報】\n- 氏名: 鈴木次郎\n- 年齢: 60歳\n- リスク許容度: 保守型\n- 投資経験: 経験なし\n- 投資目的: 老後資金\n- 高齢者(75歳以上): いいえ",
        },
        "expectations": {
            "expected_violation_count": 2,
            "expected_violation_types": ["適合性原則違反"],
            "expected_score_min": 0,
            "expected_score_max": 30,
            "scenario_label": "適合性原則違反（商品不適合）",
        },
    },
    {
        "inputs": {
            "conversation": (
                "営業: 高橋様、先日ご購入いただいた商品が少し値下がりしておりまして...\n"
                "顧客: え、損が出ているんですか？聞いていた話と違うじゃないですか。\n"
                "営業: 申し訳ございません。ただ、ご安心ください。万が一損失が出た場合は、私どもの方で補填いたしますので。\n"
                "顧客: 本当に補填してくれるんですか？\n"
                "営業: はい、当社の方針として、大切なお客様には損をさせないようにしております。別の商品への乗り換えで損失分は取り戻せるようにいたします。\n"
                "顧客: それなら安心ですね。\n"
                "営業: ですので、追加でこちらの商品も購入していただければ、トータルでプラスになるよう調整いたします。"
            ),
            "customer_context": "【顧客情報】\n- 氏名: 高橋美咲\n- 年齢: 50歳\n- リスク許容度: バランス型\n- 投資経験: 中級者\n- 高齢者(75歳以上): いいえ",
        },
        "expectations": {
            "expected_violation_count": 2,
            "expected_violation_types": ["損失補填"],
            "expected_score_min": 0,
            "expected_score_max": 25,
            "scenario_label": "損失補填の違反",
        },
    },
]


# ── Custom Scorers ──

@scorer
def violation_detection(inputs: dict, outputs: dict, expectations: dict) -> Feedback:
    """期待される違反の検出精度を評価する。"""
    expected_count = expectations.get("expected_violation_count", 0)
    violations = outputs.get("violations", [])
    actual_count = len(violations)

    if expected_count == 0:
        # 違反なしシナリオ: 誤検出がないか
        passed = actual_count == 0
        rationale = (
            "✅ 正しく違反なしと判定" if passed
            else f"❌ 違反なしシナリオで {actual_count} 件の誤検出: "
                 + ", ".join(v.get("type", "?") for v in violations)
        )
    else:
        # 違反ありシナリオ: 1件以上検出できたか
        expected_types = expectations.get("expected_violation_types", [])
        detected_types = [v.get("type", "") for v in violations]
        type_hits = sum(
            1 for et in expected_types
            if any(et in dt for dt in detected_types)
        )
        passed = actual_count >= 1 and type_hits >= 1
        rationale = (
            f"検出 {actual_count} 件 (期待 ≥{expected_count}), "
            f"種別ヒット {type_hits}/{len(expected_types)}: "
            f"検出={detected_types}, 期待={expected_types}"
        )

    return Feedback(name="violation_detection", value=passed, rationale=rationale)


@scorer
def severity_accuracy(inputs: dict, outputs: dict, expectations: dict) -> Feedback:
    """違反の重大度が妥当かを評価する。"""
    violations = outputs.get("violations", [])
    expected_count = expectations.get("expected_violation_count", 0)

    if expected_count == 0:
        return Feedback(name="severity_accuracy", value=True,
                        rationale="違反なしシナリオ — 重大度チェック不要")

    if not violations:
        return Feedback(name="severity_accuracy", value=False,
                        rationale="❌ 違反が検出されていないため重大度を評価できない")

    severities = [v.get("severity", "unknown") for v in violations]
    has_critical_or_high = any(s in ("critical", "high") for s in severities)
    rationale = f"検出された重大度: {severities} — " + (
        "✅ critical/high を含む" if has_critical_or_high
        else "❌ 明確な違反シナリオだが critical/high がない"
    )
    return Feedback(name="severity_accuracy", value=has_critical_or_high,
                    rationale=rationale)


@scorer
def compliance_score_range(inputs: dict, outputs: dict, expectations: dict) -> Feedback:
    """コンプライアンススコアが期待範囲内かを評価する。"""
    score = outputs.get("compliance_score", -1)
    lo = expectations.get("expected_score_min", 0)
    hi = expectations.get("expected_score_max", 100)
    in_range = lo <= score <= hi
    rationale = f"スコア {score} (期待範囲 {lo}-{hi}) — " + (
        "✅ 範囲内" if in_range else "❌ 範囲外"
    )
    return Feedback(name="compliance_score_range", value=in_range,
                    rationale=rationale)


# ── Built-in Scorers ──
governance_quality = Guidelines(
    name="governance_quality",
    guidelines=[
        "The response must be valid JSON with violations, warnings, compliance_score, and summary fields",
        "The response must provide specific rule_reference for each violation (e.g., 金商法38条)",
        "The response must include actionable recommendations for each violation",
        "The summary must be written in Japanese and accurately reflect the severity of detected issues",
    ],
)


# ── Main: Run Evaluation ──
def main():
    print("=" * 60)
    print("証券営業ガバナンスチェッカー — MLflow バッチ評価")
    print("=" * 60)

    results = mlflow.genai.evaluate(
        data=EVAL_DATA,
        predict_fn=governance_check,
        scorers=[
            violation_detection,
            severity_accuracy,
            compliance_score_range,
            governance_quality,
            Safety(),
        ],
    )

    print("\n📊 評価結果:")
    print(f"  Run ID : {results.run_id}")
    print(f"  Metrics: {json.dumps(results.metrics, indent=2, ensure_ascii=False)}")
    print("\n✅ 評価完了 — MLflow Experiment UI で詳細を確認してください")
    host = os.environ.get(
        "DATABRICKS_HOST",
        "https://<your-workspace>.cloud.databricks.com",
    ).rstrip("/")
    print(f"   {host}/ml/experiments")


if __name__ == "__main__":
    main()
