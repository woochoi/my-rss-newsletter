"""④ 검수 자체 시험: 일부러 틀린 브리핑을 넣어 검수가 실제로 걸러 내는지 확인한다 (DESIGN.md 4-7).

실제 실행에서는 검수에 떨어지는 브리핑이 안 나올 수 있다. 그래도 '떨어진 요약을 어떻게 처리했는지'를
REPORT에 보이려고, 오늘 작성된 정상 브리핑에 오류를 하나씩 넣어 verify_one()에 통과시킨다.

실행: python tools/verify_selftest.py            # 수집→선별→작성을 새로 돌려 오늘 브리핑을 만든다
      python tools/verify_selftest.py --reuse    # 지난번에 저장한 브리핑으로 시험한다 (measure/, 저장소에 안 올림)
"""

import copy
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import newsletter as n  # noqa: E402

CACHE = ROOT / "measure" / "selftest_drafted.json"
FAKE_NAMES = ["Mistral", "Databricks", "Cohere", "Perplexity"]


def load_drafts():
    if "--reuse" in sys.argv and CACHE.exists():
        return json.loads(CACHE.read_text())
    # 검수 앞까지만 돌린다: 그래프 전체를 돌리면 검수까지 하므로, drafted만 꺼내 쓴다
    result = n.run()
    CACHE.parent.mkdir(exist_ok=True)
    CACHE.write_text(json.dumps(result["drafted"], ensure_ascii=False, default=str))
    return result["drafted"]


def src_of(b):
    return f"{b['title']} {b['evidence']}".lower()


def filled(b):
    return [s for s in b["slots"] if s["quote"]]


def make_cases(drafts):
    """(이름, 넣은 곳, 기대 처리, 브리핑) 목록. 어떤 날의 브리핑에도 넣을 수 있는 오류만 쓴다."""
    cases = []
    with_num = next((b for b in drafts if re.search(r"\d", b["summary_ko"])), drafts[0])
    with_slots = max(drafts, key=lambda b: len(filled(b)))

    c = copy.deepcopy(with_num)
    m = re.search(r"\d+", c["summary_ko"])
    if m:
        wrong = str(int(m.group()) * 10 + 7)
        c["summary_ko"] = c["summary_ko"][:m.start()] + wrong + c["summary_ko"][m.end():]
        cases.append((f"숫자 바꿈 {m.group()}→{wrong}", "summary", "고쳐서 통과/버림", c))

    c = copy.deepcopy(drafts[0])
    c["summary_ko"] += " 2031년 3월부터 유료로 바뀝니다."
    cases.append(("없는 날짜·사실 추가 (2031년 3월부터 유료)", "summary", "고쳐서 통과/버림", c))

    base = next((b for b in drafts if not any(x.lower() in src_of(b) for x in FAKE_NAMES)), drafts[0])
    fake = next(x for x in FAKE_NAMES if x.lower() not in src_of(base))
    c = copy.deepcopy(base)
    c["summary_ko"] += f" {fake}와 함께 개발했습니다."
    cases.append((f"없는 영어 이름 추가 ({fake})", "summary", "고쳐서 통과/버림", c))

    c = copy.deepcopy(base)
    c["summary_ko"] += " 미스트랄과 함께 개발했습니다."
    cases.append(("없는 이름을 한글로 추가 (미스트랄)", "summary", "고쳐서 통과/버림", c))

    c = copy.deepcopy(with_slots)
    c["why"] = "모든 개발자가 오늘부터 별도 설정 없이 반드시 이 기능을 쓰게 되므로 지금 바로 바꿔야 합니다."
    cases.append(("과장 (모든 개발자·반드시·오늘부터)", "why", "고쳐서 통과/버림", c))

    c = copy.deepcopy(with_slots)
    s = filled(c)[0]
    s["quote"] = "pip install totally-fake-package 로 설치합니다."
    cases.append((f"가짜 근거 문장 (칸: {s['name']})", s["name"], "칸 비움", c))

    c = copy.deepcopy(with_slots)
    s = filled(c)[-1]
    s["value"] = "이전 버전과 비교해 달라진 점이 전혀 없습니다." if c["label"] == "써보기" else "아무것도 바뀌지 않습니다."
    cases.append((f"반대 의미 (칸: {s['name']})", s["name"], "칸 비움", c))
    return cases


def main():
    drafts = load_drafts()
    if not drafts:
        sys.exit("작성된 브리핑이 없어 시험할 수 없습니다.")
    rows = []
    print(f"정상 브리핑 {len(drafts)}건 (잘못 걸러 내는지 확인)")
    for b in drafts:
        result, _, rec = n.verify_one(b)
        rows.append(("정상", "-", "통과", result, rec, b))
        print(f"  {result:7} | [{b['source']}] {b['headline']}")
    print("\n일부러 넣은 오류")
    for name, where, expect, b in make_cases(drafts):
        result, out, rec = n.verify_one(b)
        caught = any(p["field"] == where for p in rec["first"])
        rows.append((name, where, expect, result, rec, b))
        by = sorted({p["by"] for p in rec["first"] if p["field"] == where})
        print(f"  {'잡음' if caught else '못 잡음':4} | {name} → {result} (잡은 쪽: {', '.join(by) or '-'}) · 호출 {rec.get('calls')}회")
        for p in rec["first"]:
            print(f"         · {n.short_problem(p)} — {p['reason']}")

    print("\n| 넣은 오류 | 넣은 곳 | 기대 처리 | 실제 처리 | 잡은 쪽 |\n|---|---|---|---|---|")
    for name, where, expect, result, rec, b in rows:
        by = ", ".join(sorted({p["by"] for p in rec["first"] if where == "-" or p["field"] == where})) or "-"
        print(f"| {name} | {where} | {expect} | {result} | {by} |")


if __name__ == "__main__":
    main()
