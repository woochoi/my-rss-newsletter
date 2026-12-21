"""평일 게시량 재측정 도구 (뉴스레터 본체와 별개)

피드는 최근 N건만 담기 때문에(GeekNews 20건, GitHub Changelog 10건) 한 번 받아서는 하루 게시량을 셀 수 없다.
그래서 일정 간격으로 스냅샷을 쌓아 두고, 모은 글을 주소로 합쳐 날짜별로 센다.

  python tools/measure_feeds.py snapshot          # 지금 피드를 받아 measure/snapshots.jsonl에 덧붙인다
  python tools/measure_feeds.py report 2026-12-22 # 그날(KST) 하루 게시량과, 07:30 한 번 수집 시 잡힌 건수를 센다
"""

import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import newsletter as nl  # 소스 목록과 피드 읽기 함수를 그대로 쓴다

OUT = Path(__file__).resolve().parent.parent / "measure" / "snapshots.jsonl"
KST = nl.KST


def snapshot():
    now = datetime.now(timezone.utc)
    OUT.parent.mkdir(exist_ok=True)
    rows = []
    for src in nl.SOURCES:
        try:
            entries = nl.load_feed(src["url"])
        except Exception as e:
            rows.append({"fetched": now.isoformat(), "source": src["name"], "error": type(e).__name__})
            continue
        for e in entries:
            at = nl.published_at(e)
            rows.append({"fetched": now.isoformat(), "source": src["name"], "feed_size": len(entries),
                         "url": nl.link_key(e.get("link", "")), "title": nl.clean_text(e.get("title", ""))[:120],
                         "at": at.isoformat() if at else None})
    with OUT.open("a", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    errs = [r["source"] for r in rows if "error" in r]
    print(f"{now.astimezone(KST):%m-%d %H:%M} 스냅샷 {len(rows)}행" + (f" · 실패 {errs}" if errs else ""))


def report(day):
    start = datetime.fromisoformat(day).replace(tzinfo=KST)
    end = start + timedelta(days=1)
    once = start + timedelta(hours=7, minutes=30)      # 하루 1회 실행 시각을 흉내 낸다

    rows = [json.loads(l) for l in OUT.read_text(encoding="utf-8").splitlines() if l.strip()]
    rows = [r for r in rows if "error" not in r and r.get("at")]
    snaps = sorted({r["fetched"] for r in rows})
    print(f"스냅샷 {len(snaps)}회: {datetime.fromisoformat(snaps[0]).astimezone(KST):%m-%d %H:%M}"
          f" ~ {datetime.fromisoformat(snaps[-1]).astimezone(KST):%m-%d %H:%M} (KST)")
    # 컴퓨터가 잠들어 간격이 길어지면 GeekNews처럼 빨리 차는 피드는 덜 세어진다
    times = [datetime.fromisoformat(s) for s in snaps]
    gaps = [(b - a) for a, b in zip(times, times[1:])]
    if gaps:
        print(f"스냅샷 최대 간격 {max(gaps).total_seconds() / 3600:.1f}시간"
              + (" ⚠ 3시간 넘음 → GeekNews는 실제보다 적게 셀 수 있음" if max(gaps) > timedelta(hours=3) else ""))

    # 1) 그날 실제로 올라온 글: 모든 스냅샷을 주소로 합친다
    seen = defaultdict(dict)
    for r in rows:
        at = datetime.fromisoformat(r["at"])
        if start <= at < end:
            seen[r["source"]][r["url"]] = r

    # 2) 하루 1회(07:30) 수집이었다면: 07:30 직후 첫 스냅샷에서 '직전 24시간' 글이 몇 건 잡히나
    after = [s for s in snaps if datetime.fromisoformat(s) >= once]
    caught = defaultdict(int)
    real_window = defaultdict(set)
    if after:
        snap = after[0]
        lo = datetime.fromisoformat(snap) - timedelta(hours=24)
        hi = datetime.fromisoformat(snap)
        for r in rows:
            at = datetime.fromisoformat(r["at"])
            if lo <= at < hi:
                real_window[r["source"]].add(r["url"])
                if r["fetched"] == snap:
                    caught[r["source"]] += 1
        print(f"하루 1회 수집 비교 기준 스냅샷: {datetime.fromisoformat(snap).astimezone(KST):%m-%d %H:%M} KST")

    print(f"\n{day} (KST) 하루 게시량")
    print(f"{'소스':<18}{'실제 게시':>8}{'1회 수집 시 잡힘':>18}{'직전 24h 실제':>14}")
    for src in nl.SOURCES:
        n = src["name"]
        print(f"{n:<18}{len(seen[n]):>8}{caught[n]:>18}{len(real_window[n]):>14}")


if __name__ == "__main__":
    if sys.argv[1:2] == ["snapshot"]:
        snapshot()
    elif sys.argv[1:2] == ["report"]:
        report(sys.argv[2])
    else:
        print(__doc__)
