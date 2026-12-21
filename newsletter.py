"""AI 개발 도구 뉴스레터 에이전트: 수집 → 선별 → 작성 → 검수 → 발행

독자: AI 코딩 도구와 LLM API를 업무에 쓰는 한국 개발자.
      새로 써 볼 도구를 고르거나, 지금 쓰는 도구의 변경(가격·정책·지원 종료)에 대응할 수 있게 한다.
소스 결정과 이유는 SOURCES.md에 있다.

구조는 이전 실습 프로젝트(my-newsletter)를 바탕으로 한다. 설계 메모는 DESIGN.md에 있다.
① 수집 → ② 선별 → ③ 작성 → ④ 검수 → ⑤ 발행(Discord)까지 한 번에 실행한다.

환경 변수 (로컬에서는 같은 폴더의 .env에서 읽는다. .env는 저장소에 올리지 않는다)
- OPENAI_API_KEY       (필수) 선별, 작성, 검수에 쓰는 OpenAI 키
- DISCORD_WEBHOOK_URL  (선택) 브리핑을 보낼 Discord 웹훅 주소. 없으면 보내지 않고 보낼 화면(JSON)만 출력한다
- DRY_RUN              (선택) "0"일 때만 실제로 보낸다. 없거나 다른 값이면 보내지 않는다

실행: python newsletter.py            # 최근 24시간
      python newsletter.py 48         # 최근 48시간
"""

import html
import json
import operator
import os
import re
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Literal, TypedDict
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

import feedparser
import requests
import trafilatura
from dotenv import load_dotenv
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from openai import OpenAI
from pydantic import BaseModel, Field

load_dotenv(Path(__file__).with_name(".env"))   # .env가 없으면 아무것도 하지 않는다

# ════════════════════════════════════════════════════════════════
# 설정
# ════════════════════════════════════════════════════════════════

# 누가 요청하는지 알리는 이름표. 없으면 요청을 거절하는 사이트가 있다
UA_NAME = "newsletter-agent-course"
UA = {"User-Agent": f"Mozilla/5.0 ({UA_NAME})"}
KST = timezone(timedelta(hours=9))
TIMEOUT = 20

SUMMARY_MAX = 2000      # 1차 근거 길이. 선별과 1차 작성에 쓴다 (PyTorch KR 본문, HN 원문이 길다)
BODY_MAX = 12000        # 보충 근거 길이. 작성 단계에서 필수 칸이 비면 이만큼 더 보여 준다 (DESIGN.md 3-3, 3-10)
                        # PyTorch KR 본문은 중앙값 약 1.3만 자. 12,000자면 설치 정보가 모든 글에서 범위에 들어온다
MIN_ARTICLE = 200       # HN 원문에서 뽑은 본문이 이보다 짧으면 근거로 쓰지 않는다

# 소스 다섯 곳. 수집 방법과 이유는 SOURCES.md 참고
#   kind="rss"      : 피드가 준 요약을 그대로 근거로 쓴다
#   kind="hn"       : 피드에는 링크·점수뿐이라 원문을 가져와 근거로 쓴다
#   exclude_tags    : 이 카테고리가 붙은 글은 뺀다
SOURCES = [
    {"name": "GeekNews",         "url": "https://feeds.feedburner.com/geeknews-feed",          "kind": "rss"},
    {"name": "PyTorch KR",       "url": "https://discuss.pytorch.kr/latest.rss",               "kind": "rss",
     "exclude_tags": ["행사&이벤트 홍보"]},
    {"name": "Hacker News",      "url": "https://hnrss.org/frontpage?points=100",              "kind": "hn"},
    {"name": "Simon Willison",   "url": "https://simonwillison.net/atom/everything/",          "kind": "rss"},
    {"name": "GitHub Changelog", "url": "https://github.blog/changelog/feed/",                 "kind": "rss"},
]

HN_WORKERS = 6          # HN 원문을 동시에 가져올 개수

# 선별 (DESIGN.md 2장)
BATCH = 40              # 예선에서 한 번에 판정할 글 수
SNIPPET = 300           # 예선·본선에 보여 줄 요약 앞부분 글자 수
FINAL_POOL = 8          # 본선에서 일단 고를 건수. 중복·소스 한도로 빠져도 5건이 남도록 여유를 둔다
TARGET = 5              # 최종 건수 (가이드: 3~5건)
MIN_TARGET = 3          # 이보다 적으면 로그에 '기준 통과 부족'을 남긴다 (억지로 채우지는 않는다)
MAX_PER_SOURCE = 2      # 소스 한 곳에서 고를 수 있는 최대 건수

# 무엇을 고를지 정하는 기준. 독자 문장(SOURCES.md 0장)에서 가져왔다. 예선과 본선이 같은 기준을 쓴다
CRITERIA = (
    "독자는 AI 코딩 도구와 LLM API를 업무에 쓰는 한국 개발자입니다.\n"
    "독자가 이 소식을 보고 아래 둘 중 하나를 할 수 있으면 고릅니다.\n"
    "- 써보기: 새로 써 볼 수 있는 AI 개발 도구·모델·라이브러리·기능이 나왔다 (지금 받거나 켤 수 있어야 함)\n"
    "- 대응: 독자가 쓰는 AI 개발 도구·API의 가격·한도·정책·지원 종료·보안 문제가 실제로 바뀌었다\n"
    "버릴 것:\n"
    "- 독자가 할 행동이 없는 소식 (업계 흐름, 연구 실험, 의견·논쟁, 투자·인사·소송)\n"
    "- AI 개발과 관계없는 일반 개발·하드웨어·제품 소식\n"
    "- 발표 예정이나 로드맵만 있는 소식, 행사·교육 홍보")

# ════════════════════════════════════════════════════════════════
# OpenAI 클라이언트: 키는 환경 변수(.env)에서만 읽는다
# ════════════════════════════════════════════════════════════════

MODEL = "gpt-4.1-mini"         # 선별, 작성, 검수에 함께 쓰는 모델
_client = None


def get_client():
    """처음 쓸 때 한 번만 만든다. 키가 없으면 무엇이 빠졌는지 알려 주고 멈춘다."""
    global _client
    if _client is None:
        if not os.environ.get("OPENAI_API_KEY"):
            sys.exit("환경 변수 OPENAI_API_KEY가 없습니다. .env에 넣거나 환경 변수로 설정한 뒤 다시 실행하세요.")
        _client = OpenAI()     # 환경 변수 OPENAI_API_KEY를 자동으로 읽는다
    return _client


# ════════════════════════════════════════════════════════════════
# State와 LLM 응답 형식
# ════════════════════════════════════════════════════════════════

# Annotated[list, operator.add]가 붙은 칸은 새 값이 오면 덮어쓰지 않고 뒤에 이어 붙인다
class Brief(TypedDict):
    hours:     int                              # 최근 몇 시간의 기사를 모을지
    collected: list                             # ① 수집한 기사 (title·url·source·at·summary + extra)
    picked:    list                             # ② 선별한 기사 (+ label·pick_reason·event)
    drafted:   Annotated[list, operator.add]    # ③ 작성한 브리핑 (기사마다 동시에 쓰고 이어 붙인다)
    verified:  list                             # ④ 검수를 통과한 브리핑 (+ checks: 검수 기록). 발행은 이것만 쓴다
    excluded:  Annotated[list, operator.add]    # 단계마다 뺀 글과 이유 (REPORT의 근거 기록)
    log:       Annotated[list, operator.add]    # 노드마다 남기는 기록


# 예선 판정은 두 질문으로 나눠 받고, 최종 라벨은 코드가 정한다 (LLM이 이유와 다른 라벨을 붙이는 문제 방지)
# 칸 순서대로 답을 쓰므로 이유를 먼저 쓰게 한다
class Judge(BaseModel):
    index:      int = Field(description="목록에서의 번호")
    title_head: str = Field(description="그 번호 글 제목의 앞 15자를 그대로")
    reason:     str = Field(description="판단 근거 한국어 한 문장")
    ai_dev:     bool = Field(description="AI 코딩 도구, LLM, LLM API, AI 모델, 또는 이를 쓰는 개발 라이브러리에 관한 글이면 true")
    action:     Literal["써보기", "대응", "없음"] = Field(description="독자가 이 글을 보고 지금 할 수 있는 행동")


class Prelim(BaseModel):
    judges: list[Judge]


class Pick(BaseModel):
    index:      int = Field(description="목록에서의 번호")
    title_head: str = Field(description="그 번호 글 제목의 앞 15자를 그대로")
    reason:     str = Field(description="왜 이 순서로 골랐는지 한국어 한 문장")
    event:      str = Field(description="이 글이 다루는 사건을 짧은 이름으로. 같은 사건이면 반드시 같은 이름")


class Drop(BaseModel):
    index:      int = Field(description="목록에서의 번호")
    title_head: str = Field(description="그 번호 글 제목의 앞 15자를 그대로")
    reason:     str = Field(description="고르지 않은 이유 한국어 한 문장")
    event:      str = Field(description="이 글이 다루는 사건을 짧은 이름으로. picks의 글과 같은 사건이면 반드시 같은 이름")


class Final(BaseModel):
    picks:   list[Pick] = Field(description="중요한 순서대로")
    dropped: list[Drop] = Field(description="picks에 넣지 않은 나머지 모든 글")


# 작성: 칸 순서대로 답을 쓰므로 근거(slots)를 먼저 찾고 그다음 요약을 쓰게 한다
# 빈 칸 여부는 found(참/거짓)로 따로 받고 코드가 판단한다. LLM은 '근거 없음'이라고 쓰기보다 비슷한 내용으로 채우려 한다
class Slot(BaseModel):
    name:  str = Field(description="필수 칸 이름. 주어진 이름을 그대로")
    quote: str = Field(description="이 칸이 묻는 내용이 직접 적힌 문장 하나를 근거 자료에서 글자 그대로 복사. "
                                   "생략 부호(...)로 잇지 말 것. 없으면 빈 문자열")
    found: bool = Field(description="이 칸이 묻는 내용이 근거에 직접 적혀 있으면 true. 다른 칸의 내용으로 대신할 수 있을 뿐이면 false")
    value: str = Field(description="found가 true이면 quote의 내용을 한국어로 짧게. false이면 '근거 없음'")


class Draft(BaseModel):
    slots:    list[Slot] = Field(description="주어진 필수 칸 4개를 순서대로")
    headline: str = Field(description="25자 안팎의 한국어 헤드라인")
    summary:  str = Field(description="한국어 2~3문장, ~합니다체. slots에 있는 사실만 담고 과장 없이 건조하게")
    why:      str = Field(description="독자에게 어떤 의미인지 한국어 한 문장. 해석은 되지만 근거에 없는 사실은 안 됨")


# report 하나가 받는 입력. 전체 State가 아니라 기사 한 건만 받는다
class ReportIn(TypedDict):
    item: dict


# ════════════════════════════════════════════════════════════════
# ① 수집
# ════════════════════════════════════════════════════════════════

def clean_text(s):
    """HTML 태그를 지우고 &amp; 같은 문자를 되돌린 뒤 공백을 하나로 줄인다."""
    s = re.sub(r"<[^>]+>", " ", s or "")
    return re.sub(r"\s+", " ", html.unescape(s)).strip()


def published_at(entry):
    """글이 올라온 시각(UTC). feedparser는 시간대가 있는 날짜를 UTC로 바꿔 준다. 날짜가 없으면 None."""
    t = entry.get("published_parsed") or entry.get("updated_parsed")
    return datetime(*t[:6], tzinfo=timezone.utc) if t else None


def intro_text(entry):
    """피드 글 한 건의 소개 글. content 칸이 있으면 그 칸을, 없으면 summary 칸을 쓴다."""
    content = clean_text(entry["content"][0]["value"]) if entry.get("content") else ""
    return content or clean_text(entry.get("summary", ""))


def load_feed(url):
    """피드를 내려받아 글 목록을 돌려준다."""
    r = requests.get(url, headers=UA, timeout=TIMEOUT)
    r.raise_for_status()
    return feedparser.parse(r.content).entries


def link_key(url):
    """같은 글인지 비교할 때 쓸 주소. utm_ 꼬리표만 뗀다."""
    return re.sub(r"utm_\w+=[^&]*&?", "", url).rstrip("?&/")


def drop_duplicates(items):
    """주소가 같은 글은 처음 나온 하나만 남긴다. (남은 글, 뺀 글)"""
    first, dropped = {}, []
    for it in items:
        key = link_key(it["url"])
        if key in first:
            dropped.append(it)
        else:
            first[key] = it
    return list(first.values()), dropped


def tags_of(entry):
    return [t.get("term", "") for t in entry.get("tags", [])]


# ── Hacker News: 원문 가져오기 ─────────────────────────────────

def hn_meta(entry):
    """hnrss 요약 칸에 든 점수·댓글 수·토론 주소를 꺼낸다."""
    text = clean_text(entry.get("summary", ""))
    points = re.search(r"Points:\s*(\d+)", text)
    comments = re.search(r"#\s*Comments:\s*(\d+)", text)
    discuss = re.search(r"Comments URL:\s*(\S+)", text)
    return {"points": int(points.group(1)) if points else None,
            "comments": int(comments.group(1)) if comments else None,
            "discuss_url": discuss.group(1) if discuss else None}


_robots = {}


def robots_allows(url):
    """그 사이트의 robots.txt가 우리 이름표의 요청을 허용하는지 본다. robots.txt를 못 읽으면 허용으로 본다."""
    parts = urlsplit(url)
    base = f"{parts.scheme}://{parts.netloc}"
    if base not in _robots:
        rp = RobotFileParser()
        try:
            r = requests.get(base + "/robots.txt", headers=UA, timeout=10)
            rp.parse(r.text.splitlines() if r.status_code == 200 else [])
        except Exception:
            rp.parse([])
        _robots[base] = rp
    return _robots[base].can_fetch(UA_NAME, url)


GITHUB_REPO = re.compile(r"^https://github\.com/([\w.-]+)/([\w.-]+)/?$")


def github_readme(owner, repo):
    """GitHub 저장소 페이지는 본문 추출이 메뉴 글자를 뽑기 쉬워서, API로 README 원문을 받는다."""
    r = requests.get(f"https://api.github.com/repos/{owner}/{repo}/readme", timeout=TIMEOUT,
                     headers={**UA, "Accept": "application/vnd.github.raw"})
    r.raise_for_status()
    return r.text


def fetch_article(url):
    """원문 본문을 뽑는다. 돌려주는 값: (본문, 실패 이유). 성공하면 실패 이유는 None."""
    if not robots_allows(url):
        return "", "robots.txt 불허"
    try:
        m = GITHUB_REPO.match(url)
        if m:
            text = github_readme(*m.groups())
        else:
            r = requests.get(url, headers=UA, timeout=TIMEOUT)
            r.raise_for_status()
            if "html" not in r.headers.get("Content-Type", ""):
                return "", f"HTML 아님 ({r.headers.get('Content-Type', '?').split(';')[0]})"
            # 글자 인코딩은 trafilatura가 페이지에서 직접 판단하도록 바이트로 넘긴다
            text = trafilatura.extract(r.content, url=url, include_comments=False, include_tables=False)
    except Exception as e:
        return "", f"요청 실패 ({type(e).__name__})"
    text = re.sub(r"\s+", " ", text or "").strip()
    if len(text) < MIN_ARTICLE:
        return "", f"본문 부족 ({len(text)}자, 기준 {MIN_ARTICLE}자)"
    return text, None


def with_article(item):
    """HN 기사 한 건에 원문을 붙인다. 실패하면 summary가 빈 채로 이유를 적어 돌려준다."""
    text, why = fetch_article(item["url"])
    return {**item, "summary": text[:SUMMARY_MAX], "body": text[:BODY_MAX], "fail": why}


# ── 소스 한 곳 수집 ────────────────────────────────────────────

def from_source(src, cutoff):
    """소스 한 곳에서 최근 글을 모은다. 돌려주는 값: (기사, 뺀 글, 로그 한 줄)"""
    entries = load_feed(src["url"])
    items, excluded = [], []
    dated = [published_at(e) for e in entries]

    for e, at in zip(entries, dated):
        if not at or at < cutoff:
            continue
        item = {"title": clean_text(e.get("title", "")), "url": e.get("link", ""),
                "source": src["name"], "at": at}

        bad = [t for t in tags_of(e) if t in src.get("exclude_tags", [])]
        if bad:
            excluded.append({**item, "stage": "수집", "reason": f"카테고리 제외 ({bad[0]})"})
            continue

        if src["kind"] == "hn":
            item.update(hn_meta(e))
        else:
            text = intro_text(e)
            item["summary"] = text[:SUMMARY_MAX]
            item["body"] = text[:BODY_MAX]      # GeekNews처럼 피드 요약이 짧으면 summary와 같다
        items.append(item)

    # HN은 원문을 동시에 가져오고, 본문을 못 뽑은 글은 뺀다
    fetch_note = ""
    if src["kind"] == "hn" and items:
        with ThreadPoolExecutor(HN_WORKERS) as pool:
            done = list(pool.map(with_article, items))
        items = []
        for d in done:
            why = d.pop("fail")
            if why:
                excluded.append({**d, "stage": "수집", "reason": f"원문 {why}"})
            else:
                items.append(d)
        fetch_note = f" · 원문 성공 {len(items)}/{len(done)}"

    # 피드에 담긴 글이 모두 기간 안이면, 피드 한도 때문에 더 오래된 글이 잘렸을 수 있다
    in_window = [d for d in dated if d and d >= cutoff]
    clipped = entries and len(in_window) == len(entries)
    clip_note = f" · ⚠ 피드 {len(entries)}건이 모두 기간 안 → 일부 누락 가능" if clipped else ""

    tag_drop = sum(1 for x in excluded if x["reason"].startswith("카테고리"))
    tag_note = f" · 카테고리 제외 {tag_drop}" if tag_drop else ""

    line = f"   {src['name']:<16} {len(items):>3}건 (피드 {len(entries)}){tag_note}{fetch_note}{clip_note}"
    return items, excluded, line


def collect(s: dict) -> dict:
    cutoff = datetime.now(timezone.utc) - timedelta(hours=s["hours"])
    items, excluded, lines, dead = [], [], [], []

    for src in SOURCES:
        try:
            got, out, line = from_source(src, cutoff)
        except Exception as e:
            dead.append(src["name"])            # 한 곳이 실패해도 멈추지 않고, 이름을 적어 둔다
            lines.append(f"   {src['name']:<16} 응답 없음 ({type(e).__name__})")
            continue
        items += got
        excluded += out
        lines.append(line)

    items, dups = drop_duplicates(items)
    excluded += [{**d, "stage": "수집", "reason": "주소 중복"} for d in dups]
    items.sort(key=lambda x: x["at"], reverse=True)

    head = f"① 수집   최근 {s['hours']}시간 · {len(items)}건 · 제외 {len(excluded)}건"
    if dead:
        head += f" · 응답 없음 {dead}"
    return {"collected": items, "excluded": excluded, "log": [head] + lines}


# ════════════════════════════════════════════════════════════════
# ② 선별: 예선(한 건씩 판정) → 본선(서로 비교) → 코드로 정리(중복 사건 · 소스 한도 · 5건)
# ════════════════════════════════════════════════════════════════

def listing(items, labels=None):
    """LLM에게 보여 줄 목록. 제목만으로는 판단이 어려운 글이 많아 요약 앞부분도 함께 보여 준다."""
    lines = []
    for i, it in enumerate(items):
        tag = f" ({labels[i]})" if labels else ""
        lines.append(f"{i}. [{it['source']}]{tag} {it['title']}\n   {it['summary'][:SNIPPET]}")
    return "\n".join(lines)


def ask(system, user, schema):
    return get_client().chat.completions.parse(
        model=MODEL, temperature=0,
        messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
        response_format=schema).choices[0].message.parsed


PRELIM_MSG = (
    "아래 글을 하나씩 따로 판정하세요. 다른 글과 비교하지 말고 기준에만 비추어 보세요.\n"
    "모든 번호에 대해 빠짐없이 judges를 하나씩 쓰세요.\n"
    "판단 예시:\n"
    "- AI와 관계없는 도구(일반 검색 엔진, 파일 시스템, 브라우저, 프로그래밍 언어 새 버전) → ai_dev=false\n"
    "- 의견·후기·논쟁(구독 해지 후기, 회사 비판, 커뮤니티 반발), 통계·동향, 연구 실험 → action=없음\n"
    "- 독자가 쓰는 AI 도구에 실제로 바뀐 동작·정책·가격이 있고 설정이나 사용법을 바꿔야 함 → action=대응\n"
    "- 지금 설치하거나 켜서 써 볼 수 있는 AI 개발 도구·모델·라이브러리·기법 → action=써보기")


def norm(s):
    return re.sub(r"[\W_]+", "", s or "").lower()


def resolve(index, title_head, items):
    """LLM이 답한 번호가 정말 그 글인지 제목 앞부분으로 확인한다.
    번호와 제목이 어긋나면 제목으로 글을 다시 찾고, 그래도 못 찾으면 None."""
    # 목록에 붙인 '[소스]', '(라벨)' 태그까지 따라 적는 경우가 있어 앞에서 떼고 비교한다
    title_head = re.sub(r"^\s*(?:\[[^\]]*\]\s*|\((?:써보기|대응)\)\s*)+", "", title_head or "")
    head = norm(title_head)[:8]
    if not head:
        return index if 0 <= index < len(items) else None
    if 0 <= index < len(items) and head in norm(items[index]["title"]):
        return index
    found = [i for i, it in enumerate(items) if head in norm(it["title"])]
    return found[0] if len(found) == 1 else None


def judge_batch(items):
    """묶음 하나를 판정한다. 돌려주는 값: ({번호: Judge}, 번호·제목이 어긋나 바로잡은 건수).
    빠진 번호는 한 번만 다시 묻는다."""
    got, fixed = {}, 0

    def take(judges, pool, mapping):
        nonlocal fixed
        for j in judges:
            i = resolve(j.index, j.title_head, pool)
            if i is None:
                continue
            fixed += i != j.index
            if mapping[i] not in got:          # 같은 글을 두 번 답하면 처음 것만
                got[mapping[i]] = j

    out = ask(f"{CRITERIA}\n\n{PRELIM_MSG}", listing(items), Prelim)
    take(out.judges, items, list(range(len(items))))

    missing = [i for i in range(len(items)) if i not in got]
    if missing:
        sub = [items[i] for i in missing]
        again = ask(f"{CRITERIA}\n\n{PRELIM_MSG}", listing(sub), Prelim)
        take(again.judges, sub, missing)
    return got, fixed


def label_of(j):
    """두 답을 조합해 최종 라벨을 코드로 정한다. 돌려주는 값: (라벨, 탈락이면 탈락 종류)"""
    if not j.ai_dev:
        return "탈락", "AI 개발 무관"
    if j.action == "없음":
        return "탈락", "할 행동 없음"
    return j.action, None


def prelim(items):
    """예선. 돌려주는 값: (통과한 (기사, 라벨, 이유) 목록, 뺀 글 목록, 바로잡은 건수)"""
    passed, out, fixed = [], [], 0
    for start in range(0, len(items), BATCH):
        batch = items[start:start + BATCH]
        got, f = judge_batch(batch)
        fixed += f
        for i, it in enumerate(batch):
            j = got.get(i)
            if j is None:
                out.append({**it, "stage": "선별", "reason": "예선 판정 누락"})
                continue
            label, kind = label_of(j)
            if kind:
                out.append({**it, "stage": "선별", "reason": f"예선 탈락 ({kind}) · {j.reason}"})
            else:
                passed.append((it, label, j.reason))
    return passed, out, fixed


FINAL_MSG = ("아래는 기준을 통과한 글입니다. 괄호 안은 예선 라벨입니다.\n"
             "서로 비교해 독자에게 더 급하고 영향이 큰 순서대로 최대 {n}건을 picks에 고르세요.\n"
             "같은 사건을 다룬 글은 event에 반드시 똑같은 이름을 쓰세요.\n"
             "같은 사건의 글이 여러 개면 모두 picks에 넣으세요. 중복을 이유로 빼지 마세요. "
             "어느 글을 남길지는 코드가 근거 길이를 비교해 정합니다.\n"
             "picks에 넣지 않은 글은 모두 dropped에 이유와 함께 쓰세요.")


def final(passed):
    """본선. 돌려주는 값: (순서대로 (기사, 라벨, 이유, event) 목록, 뺀 글 목록)"""
    items = [p[0] for p in passed]
    out = ask(f"{CRITERIA}\n\n{FINAL_MSG.format(n=FINAL_POOL)}",
              listing(items, [p[1] for p in passed]), Final)

    # FINAL_POOL은 '사건' 수로 센다. 같은 사건의 글 여러 개가 자리를 나눠 먹지 않게 한다
    ranked, used, events = [], set(), set()
    for p in out.picks:
        i = resolve(p.index, p.title_head, items)      # 번호와 제목이 맞는지 확인
        if i is None or i in used:
            continue
        k = event_key(p.event)
        if k not in events and len(events) >= FINAL_POOL:
            continue
        events.add(k)
        used.add(i)
        it, label, _ = passed[i]
        ranked.append((it, label, p.reason, p.event))

    # LLM이 지시를 어기고 '이미 고른 사건과 같아서' 뺀 글은 다시 넣는다.
    # 중복 정리는 코드(tidy)가 근거 길이로 하므로, 여기서 빠지면 더 긴 근거를 잃는다 (REPORT 6장)
    why, back = {}, 0
    for d in out.dropped:
        i = resolve(d.index, d.title_head, items)
        if i is None or i in used:
            continue
        if event_key(d.event) in events:
            used.add(i)
            it, label, _ = passed[i]
            ranked.append((it, label, f"같은 사건 [{d.event}]의 다른 글 (본선 탈락에서 되살림)", d.event))
            back += 1
            continue
        why.setdefault(i, d.reason)
    dropped = [{**passed[i][0], "stage": "선별",
                "reason": f"본선 탈락 · {why[i]}" if i in why else "본선 판정 누락"}
               for i in range(len(items)) if i not in used]
    return ranked, dropped, back


def event_key(name):
    """사건 이름 비교용 키. 공백·기호·대소문자 차이는 같은 이름으로 본다."""
    return re.sub(r"[\W_]+", "", name).lower()


def evidence_len(it):
    """작성 단계에서 쓸 수 있는 근거 길이 (보충 본문까지)."""
    return max(len(it.get("summary", "")), len(it.get("body", "")))


def group_events(ranked):
    """같은 사건의 글을 그 사건이 처음 나온 순위 자리에 모으고, 근거가 긴 글을 앞에 둔다.
    같은 소식이라도 GeekNews 요약(약 300자)보다 PyTorch KR 본문(1만 자 이상)으로 쓰면 칸이 훨씬 잘 채워진다.
    앞의 글이 소스 한도에 걸리면 다음 글(근거가 짧은 쪽)이 자리를 이어받는다."""
    groups, order = {}, []
    for r in ranked:
        k = event_key(r[3])
        if k not in groups:
            groups[k] = []
            order.append(k)
        groups[k].append(r)
    return [r for k in order for r in sorted(groups[k], key=lambda r: -evidence_len(r[0]))]


def tidy(ranked):
    """본선 순서를 지키며 코드로 정리한다: 같은 사건 하나만(근거가 긴 글 우선) → 소스당 MAX_PER_SOURCE건 → TARGET건.
    '대응' 글은 소스 한도를 받지 않는다. 독자가 놓치면 안 되는 변경이고, 하루 1~2건이라 쏠림 위험이 작다 (REPORT 6장).
    대응 글도 소스 건수에는 들어가므로, 같은 소스의 '써보기' 글은 그만큼 한도에 먼저 걸린다.
    소스 한도는 쏠림을 막기 위한 것이라, 다른 후보가 모자라 TARGET건이 안 되면 한도로 뺀 글을 순서대로 다시 채운다."""
    # 중복 판정은 '실제로 남긴 글'(seen) 기준이다. 한도로 보류된 글은 seen에 넣지 않아서,
    # 그 자리를 다른 소스의 같은 소식이 이어받을 수 있다
    kept, out, seen, per_source, over = [], [], {}, {}, []

    def dup(it, event):
        s = seen[event_key(event)]
        return {**it, "stage": "선별", "reason": f"중복 · [{event}] 남긴 글: [{s['source']}] {s['title'][:40]} "
                                                 f"(근거 {evidence_len(s):,}자, 이 글 {evidence_len(it):,}자)"}

    def keep(pick):
        seen[event_key(pick["event"])] = pick
        per_source[pick["source"]] = per_source.get(pick["source"], 0) + 1
        kept.append(pick)

    ranked = group_events(ranked)          # 같은 사건은 한자리에, 근거가 긴 글을 앞에
    # '대응' 사건을 '써보기'보다 먼저 판정한다. 메시지의 일이 "오늘 손댈 것이 있나"이므로(DESIGN.md 6-1)
    # 놓치면 손해가 나는 변경을 먼저 싣는다. 같은 라벨 안에서는 본선 순서를 지킨다 (안정 정렬)
    lead = {}
    for r in ranked:
        lead.setdefault(event_key(r[3]), r[1])     # 사건의 라벨 = 그 사건 첫 글의 라벨
    ranked.sort(key=lambda r: lead[event_key(r[3])] != "대응")
    # 같은 사건이 여러 소스에 있으면 근거가 가장 긴 글은 소스 한도보다 우선한다.
    # 한도로 보류하면 짧은 요약(GeekNews 약 300자)으로 쓰게 되어 칸이 비거나 모호해진다 (REPORT 6장)
    count = {}
    for r in ranked:
        count[event_key(r[3])] = count.get(event_key(r[3]), 0) + 1
    leaders, met = set(), set()
    for r in ranked:
        k = event_key(r[3])
        if count[k] > 1 and k not in met:
            leaders.add(r[0]["url"])
        met.add(k)
    for it, label, reason, event in ranked:
        if event_key(event) in seen:
            out.append(dup(it, event))
            continue
        pick = {**it, "label": label, "pick_reason": reason, "event": event}
        full = per_source.get(it["source"], 0) >= MAX_PER_SOURCE
        if len(kept) >= TARGET:
            # 자리가 다 찬 뒤의 글은 소스와 관계없이 순위 밖이다 (한도로 보류해도 다시 채울 자리가 없다)
            out.append({**it, "stage": "선별", "reason": f"본선 순위 밖 · 상위 {TARGET}건 이후"})
        elif full and label == "대응":
            keep({**pick, "action_first": True})    # 로그에 '대응 우선'으로 표시
        elif full and it["url"] in leaders:
            keep({**pick, "evidence_first": True})  # 로그에 '근거 우선'으로 표시
        elif full:
            over.append(pick)                       # 일단 보류: 자리가 남으면 다시 채운다
        else:
            keep(pick)

    for pick in over:
        base = {k: v for k, v in pick.items() if k not in ("label", "pick_reason", "event")}
        if event_key(pick["event"]) in seen:
            out.append(dup(base, pick["event"]))
        elif len(kept) < TARGET:
            keep({**pick, "refill": True})          # 로그에 '한도 완화'로 표시
        else:
            out.append({**base, "stage": "선별",
                        "reason": f"소스 한도 · {pick['source']} {MAX_PER_SOURCE}건 초과"})
    # 다시 채운 글이 있으면 본선 순서대로 다시 정렬한다
    rank = {r[0]["url"]: n for n, r in enumerate(ranked)}
    kept.sort(key=lambda p: rank[p["url"]])
    return kept, out


def select(s: dict) -> dict:
    items = s["collected"]
    if not items:                      # 모은 글이 없으면 LLM을 부르지 않는다
        return {"picked": [], "log": ["② 선별 0건 (수집 0건)"]}

    passed, out1, fixed = prelim(items)
    labels = [p[1] for p in passed]
    head = (f"② 선별 {len(items)} → 예선 통과 {len(passed)} "
            f"(써보기 {labels.count('써보기')} · 대응 {labels.count('대응')})")
    if fixed:
        head += f" [번호 어긋남 {fixed}건 제목으로 바로잡음]"
    if not passed:                     # 기준을 통과한 글이 없으면 본선을 부르지 않는다
        return {"picked": [], "excluded": out1, "log": [head + " → 0건"]}

    ranked, out2, back = final(passed)
    picked, out3 = tidy(ranked)

    count = lambda prefix: sum(1 for x in out3 if x["reason"].startswith(prefix))
    refill = sum(1 for p in picked if p.get("refill"))
    first = sum(1 for p in picked if p.get("evidence_first"))
    action = sum(1 for p in picked if p.get("action_first"))
    head += (f" → 본선 {len(ranked)}" + (f" (같은 사건 되살림 {back})" if back else "") + f" → 중복 {count('중복')} · 소스 한도 {count('소스 한도')}"
             + (f" (한도 완화로 채움 {refill})" if refill else "")
             + (f" · 근거 우선 {first}" if first else "")
             + (f" · 대응 우선 {action}" if action else "") + f" → {len(picked)}건")
    if len(picked) < MIN_TARGET:
        head += f" · ⚠ 기준 통과 부족 ({MIN_TARGET}건 미만)"

    lines = [head] + [f"   {i}. [{p['label']}] [{p['source']}] {p['title'][:50]}"
                      + (" (한도 완화)" if p.get("refill") else "")
                      + (" (근거 우선)" if p.get("evidence_first") else "")
                      + (" (대응 우선)" if p.get("action_first") else "")
                      for i, p in enumerate(picked, 1)]
    return {"picked": picked, "excluded": out1 + out2 + out3, "log": lines}


# ════════════════════════════════════════════════════════════════
# ③ 작성: 고른 기사마다 Send로 report를 동시에 띄운다 (DESIGN.md 3장)
#   1차는 summary(2,000자)로 쓰고, 필수 칸이 비면 body(8,000자)로 한 번만 다시 쓴다.
#   그래도 빈 칸은 지어내지 않고 '원문에서 확인 필요'로 둔다. 한국어가 아니면 한 번만 다시 요청한다.
# ════════════════════════════════════════════════════════════════

MIN_SUMMARY = 60        # 근거가 이보다 짧으면 작성하지 않고 뺀다
MAX_EXPAND = 1          # 근거를 보충해 다시 쓰는 최대 횟수
MAX_RETRY = 1           # 한국어가 아닐 때 다시 요청하는 최대 횟수
MIN_HANGUL_RATIO = 0.3  # 글자 중 한글 비율이 이보다 낮으면 '한글이 거의 없다'고 본다
HEADLINE_MAX = 35       # 헤드라인 최대 글자 수 (프롬프트는 25자 안팎을 요청하고, 코드는 35자에서 자른다)
SUMMARY_SENTENCES = 3   # 요약 최대 문장 수
NO_EVIDENCE = "근거 없음"
NEED_CHECK = "원문에서 확인 필요"

# 라벨마다 독자가 판단하는 데 꼭 필요한 칸과, 그 칸이 묻는 것 (DESIGN.md 3-1)
SLOT_DEFS = {
    "써보기": {
        "무엇인가":     "도구·모델·라이브러리·기능이 무엇인지",
        "써 보는 방법": "설치 명령, 받는 곳, 제공 형태(오픈소스·API·앱·확장 기능)처럼 독자가 직접 해 볼 수 있는 수단",
        "조건":         "가격·무료 여부, 라이선스, 필요한 환경·버전",
        "나아진 점":    "이전이나 다른 도구보다 나아진 점. 수치가 있으면 수치",
    },
    "대응": {
        "무엇이 바뀌나": "가격·한도·정책·동작·지원 여부 중 실제로 바뀐 것",
        "언제부터":      "시행·종료 날짜나 적용되는 버전",
        "누가 해당되나": "근거에 적힌 영향 대상 (근거에 없으면 지어내지 말 것)",
        "해야 할 일":    "근거에 적힌 독자의 조치",
    },
}
SLOTS = {label: list(defs) for label, defs in SLOT_DEFS.items()}

# 형식이 정해진 칸은 근거 문장에 그 형식이 실제로 있어야 채워진 것으로 본다.
# LLM은 found=false를 잘 답하지 않고 다른 칸 내용으로 채우기 때문에 코드로 확인한다
SLOT_PATTERNS = {
    "써 보는 방법": re.compile(r"pip |npm |brew |cargo |docker|uv |install|설치|다운로드|내려받|https?://|github|"
                              r"API|MCP|플러그인|확장|앱스토어|Play|허깅페이스|Hugging Face Hub|무료로 (쓸|사용)", re.I),
    "언제부터":     re.compile(r"\d|부터|즉시|오늘|이번 주|다음 (주|달|버전|모델)", re.I),
}

WHY_GUIDE = {
    "써보기": "why에는 독자의 지금 작업에서 무엇이 나아지는지, 어떤 경우에 써 볼 만한지를 쓰세요.",
    "대응":   "why에는 독자가 대응하지 않으면 어떤 문제가 생기는지를 쓰세요.",
}

WRITER = ("당신은 AI 코딩 도구와 LLM API를 업무에 쓰는 한국 개발자를 위한 뉴스레터 기자입니다.\n"
          "주어진 [근거]만 읽고 쓰세요. 근거에 없는 숫자, 이름, 날짜, 사실은 쓰지 마세요.\n"
          "먼저 필수 칸(slots)마다 그 칸이 묻는 내용이 직접 적힌 문장을 근거에서 찾아 quote에 글자 그대로 복사하고, "
          "찾았는지를 found에 답한 뒤 value를 쓰세요.\n"
          "칸이 묻는 내용이 근거에 없으면 found=false로 두세요. 빈 칸은 정상이며, 다른 칸의 내용으로 채우지 마세요.\n"
          "근거에 나오지 않는 독자 집단이나 사용 사례를 지어내지 마세요.\n"
          "그다음 slots에 있는 사실만으로 headline, summary, why를 쓰세요.\n"
          "summary와 why는 모든 문장을 '~습니다', '~합니다'로 끝내세요. why는 한 문장입니다.\n"
          "'주목된다', '기대를 모은다' 같은 기자체 표현은 쓰지 마세요.")

RETRY_MSG = ("다음 문제가 있습니다: {problems}. 같은 내용으로 고쳐 다시 쓰세요. "
             "회사·제품·모델 이름 같은 고유명사는 원문 표기를 그대로 써도 됩니다. "
             "slots의 quote는 근거 문장 그대로 두세요. 내용을 더하거나 빼지 마세요.")

HANGUL = re.compile(r"[가-힣]")
LATIN_WORD = re.compile(r"[A-Za-z][A-Za-z0-9.\-]*")


def latin_words(text):
    """글 속 영어 낱말을 소문자로 모은다. 원문에 나온 영어 낱말은 고유명사로 보고 한글 비율에서 뺀다."""
    return {w.lower().rstrip(".-") for w in LATIN_WORD.findall(text)}


def hangul_ratio(text, ignore=frozenset()):
    """(한글 글자 수) / (한글 + 영어 글자 수). 원문에 있던 영어 낱말(고유명사)은 세지 않는다."""
    h = len(HANGUL.findall(text))
    latin = sum(len(w) for w in LATIN_WORD.findall(text) if w.lower().rstrip(".-") not in ignore)
    return h / (h + latin) if h + latin else 0.0


def sentences(text):
    return [s for s in re.split(r"(?<=[.!?])\s+", text.strip()) if s]


def style_problems(d, ignore):
    """코드로 검사할 수 있는 형식 문제를 모은다. 빈 목록이면 통과."""
    problems = []
    if not all(hangul_ratio(getattr(d, f), ignore) >= MIN_HANGUL_RATIO for f in ("headline", "summary")):
        problems.append("headline과 summary가 한국어로 쓰이지 않았음")
    plain = [s for s in sentences(d.summary) + sentences(d.why) if not re.search(r"니다[.!?]?$", s)]
    if plain:
        problems.append(f"'~습니다/~합니다'로 끝나지 않는 문장이 있음 (예: '{plain[0][-15:]}')")
    if len(sentences(d.why)) > 1:
        problems.append("why가 한 문장이 아님")
    english = [s.name for s in d.slots if s.found and s.value and hangul_ratio(s.value, ignore) < MIN_HANGUL_RATIO]
    if english:      # 근거가 영어인 글(HN)에서 칸 값을 영어로 옮기는 일이 있다
        problems.append(f"칸 값이 영어로 쓰였음 {english} (칸 값도 한국어로, 고유명사와 명령어만 원문 표기)")
    if len(d.headline) > HEADLINE_MAX:
        problems.append(f"headline이 {len(d.headline)}자로 김 ({HEADLINE_MAX}자 이하로, 원제목을 옮기지 말고 새로)")
    if len(sentences(d.summary)) > SUMMARY_SENTENCES:
        problems.append(f"summary가 {len(sentences(d.summary))}문장임 ({SUMMARY_SENTENCES}문장 이하로)")
    return problems


def empty_slots(d, names):
    """필수 칸 중 비어 있는 칸 이름. found=false, 근거 문장 없음, 답에 칸이 아예 없는 경우 모두 빈 칸으로 본다."""
    got = {s.name.strip(): s for s in d.slots}

    def empty(n):
        s = got.get(n)
        if s is None or not s.found or not s.quote.strip() or NO_EVIDENCE in s.value:
            return True
        pat = SLOT_PATTERNS.get(n)
        return bool(pat) and not pat.search(s.quote)     # 형식이 정해진 칸인데 근거 문장에 그 형식이 없음
    return [n for n in names if empty(n)]


def shared_quote_slots(d, names):
    """같은 근거 문장을 두 칸 이상이 쓰고 있으면 그 칸들. 서로 다른 질문의 답이 한 문장에서 나왔다면
    근거가 모자라 다른 칸 내용으로 채웠을 가능성이 크다 (LLM은 found=false를 잘 답하지 않는다)."""
    by_quote = {}
    for s in d.slots:
        if s.name.strip() in names and s.quote.strip():
            by_quote.setdefault(norm(s.quote)[:40], []).append(s.name.strip())
    return [n for group in by_quote.values() if len(group) > 1 for n in group]


def write_once(it, label, evidence, feedback=None):
    """근거 하나로 브리핑을 쓰고, 형식(한국어·문체·why 한 문장)이 틀리면 MAX_RETRY번까지만 다시 요청한다.
    feedback: 4단계 검수가 찾은 문제 목록. 다시 쓸 때 같은 실수를 하지 않도록 함께 보여 준다.
    돌려주는 값: (Draft, 호출 횟수, 남은 형식 문제 목록)"""
    slot_lines = "\n".join(f"- {n}: {q}" for n, q in SLOT_DEFS[label].items())
    ignore = latin_words(f"{it['title']} {evidence}")
    note = ""
    if feedback:
        note = ("\n\n[이전에 쓴 브리핑에서 검수가 찾은 문제. 같은 실수를 하지 마세요]\n"
                + "\n".join(f"- {p['field']}: {p['kind']} · \"{p['text']}\" · {p['reason']}" for p in feedback))
    messages = [{"role": "system", "content": f"{WRITER}\n{WHY_GUIDE[label]}"},
                {"role": "user", "content": f"[라벨] {label}\n[필수 칸 (이름: 묻는 것)]\n{slot_lines}\n\n"
                                            f"[제목] {it['title']}\n\n[근거]\n{evidence}{note}"}]
    for attempt in range(1 + MAX_RETRY):
        d = get_client().chat.completions.parse(
            model=MODEL, temperature=0, messages=messages,
            response_format=Draft).choices[0].message.parsed
        problems = style_problems(d, ignore)
        if not problems:
            return d, attempt + 1, []
        messages += [{"role": "assistant", "content": d.model_dump_json()},
                     {"role": "user", "content": RETRY_MSG.format(problems=", ".join(problems))}]
    return d, 1 + MAX_RETRY, problems


def slots_of(d, names):
    """LLM 답에서 필수 칸 목록을 만든다. 빈 칸은 지어내지 않고 '원문에서 확인 필요'로 표시한다 (DESIGN.md 3-9 A안).
    돌려주는 값: (칸 목록, 빈 칸 이름 목록)"""
    empty = empty_slots(d, names)
    got = {s.name.strip(): s for s in d.slots}
    slots = [{"name": n,
              "value": NEED_CHECK if n in empty else got[n].value,
              "quote": "" if n in empty else got[n].quote} for n in names]
    return slots, empty


def fan_report(s: dict):
    """select가 끝난 뒤 어디로 갈지 정한다. 고른 기사가 없으면 작성을 건너뛰고 검수로 간다 (검수는 빈 목록을 그대로 넘긴다)."""
    if not s["picked"]:
        return "verify"
    return [Send("report", {"item": it}) for it in s["picked"]]


def report(s: ReportIn) -> dict:
    it = s["item"]
    label, names = it["label"], SLOTS[it["label"]]
    short = it["title"][:40]
    tag = f"③ 작성 [{label}] {it['source']}"

    if len(it["summary"]) < MIN_SUMMARY:
        return {"excluded": [{**it, "stage": "작성", "reason": f"근거 부족 ({len(it['summary'])}자)"}],
                "log": [f"{tag} · 제외 (근거 {len(it['summary'])}자) · {short}"]}
    try:
        evidence, calls, expanded = it["summary"], 0, False
        d, c, problems = write_once(it, label, evidence)
        calls += c
        # 필수 칸이 비었거나 근거가 약하고(같은 문장을 여러 칸이 씀) 더 긴 본문이 있으면, 그 본문으로 한 번만 다시 쓴다
        for _ in range(MAX_EXPAND):
            weak = empty_slots(d, names) + shared_quote_slots(d, names)
            if not weak or len(it.get("body", "")) <= len(evidence):
                break
            evidence, expanded = it["body"], True
            d, c, problems = write_once(it, label, evidence)
            calls += c
    except Exception as e:                 # 한 건이 실패해도 나머지 기사는 계속 쓴다
        return {"excluded": [{**it, "stage": "작성", "reason": f"작성 실패 ({type(e).__name__})"}],
                "log": [f"{tag} · 제외 (작성 실패 {type(e).__name__}) · {short}"]}

    # 한국어가 아니면 독자가 읽을 수 없으므로 뺀다. 문체 문제만 남았으면 표시만 하고 쓴다
    if any("한국어" in p for p in problems):
        return {"excluded": [{**it, "stage": "작성", "reason": f"재요청 후에도 한글 부족 (호출 {calls}회)"}],
                "log": [f"{tag} · 제외 (한글 부족, 호출 {calls}회) · {short}"]}
    style_note = f" · ⚠ 형식 {problems}" if problems else ""
    shared = shared_quote_slots(d, names)
    if shared:
        style_note += f" · 근거 문장 겹침 {shared}"

    slots, empty = slots_of(d, names)
    can_expand = len(it.get("body", "")) > len(it["summary"])
    basis = (f"근거 {len(it['summary'])}→{len(evidence)}자(보충)" if expanded
             else f"근거 {len(evidence)}자" + ("" if can_expand else "(보충 불가)"))
    line = f"{tag} · {basis} · 빈 칸 {len(empty)} · 호출 {calls}회{style_note} · {short}"
    # evidence: 실제로 근거로 쓴 글. 4단계 검수는 이 글과 대조한다
    return {"drafted": [{**it, "evidence": evidence, "used_body": expanded, "slots": slots,
                         "headline": d.headline, "summary_ko": d.summary, "why": d.why}],
            "log": [line]}


# ════════════════════════════════════════════════════════════════
# ④ 검수 (DESIGN.md 4장)
#   값(숫자·영어 이름·근거 문장)은 코드로, 뜻(과장·반대 의미·한글 이름)은 LLM으로 근거와 대조한다
#   칸 값만 틀리면 그 칸만 비우고, 헤드라인·요약·why가 틀리면 1회 다시 쓰고, 그래도 틀리면 버린다
# ════════════════════════════════════════════════════════════════

MAX_REWRITE = 1         # 검수에서 떨어졌을 때 다시 쓰는 최대 횟수
NAME_MIN_LEN = 3        # 대조할 영어 낱말의 최소 길이 (AI, ML 같은 짧은 낱말은 대조하지 않는다)
VERIFY_WORKERS = 5      # 브리핑을 동시에 검수할 개수
MAIN_FIELDS = ("headline", "summary", "why")   # 독자가 먼저 읽는 부분. 틀리면 비울 수 없어 다시 쓴다
# 근거에 없어도 되는 일반 낱말 (제품 이름이 아니라 분야 용어)
COMMON_WORDS = {"api", "llm", "llms", "gpu", "cpu", "sdk", "cli", "url", "json", "http", "https", "ide", "mcp",
                "oss", "rag", "beta", "the", "and"}

MONTHS = {m: i for i, m in enumerate("january february march april may june july august september "
                                     "october november december".split(), 1)}
NUM_WORDS = {w: i for i, w in enumerate("zero one two three four five six seven eight nine ten eleven twelve".split())}
NUMBER = re.compile(r"\d+(?:\.\d+)?")
NAME = re.compile(r"[A-Za-z][A-Za-z0-9.\-+]*[A-Za-z0-9+]")


def numbers_in(text):
    """글 속 숫자를 모은다. 1,234 → 1234. 영어 달 이름과 수 낱말(December, three)도 숫자로 바꿔 넣는다."""
    t = text.replace(",", "")
    low = t.lower()
    found = set(NUMBER.findall(t))
    found |= {str(v) for k, v in MONTHS.items() if k in low}
    found |= {str(v) for k, v in NUM_WORDS.items() if re.search(rf"\b{k}\b", low)}
    return found


class Problem(BaseModel):
    field:  str = Field(description="문제가 있는 부분: headline, summary, why 중 하나 또는 칸 이름 그대로")
    kind:   Literal["근거 없음", "과장", "축소", "반대 의미", "칸과 근거 불일치"]
    text:   str = Field(description="문제가 된 부분을 브리핑에서 그대로 옮김")
    reason: str = Field(description="근거와 어떻게 다른지 한국어 한 문장")


# 통과 여부를 따로 묻지 않는다. 문제 목록이 비었는지로 코드가 정한다 (이유와 결론이 어긋나는 문제 방지)
class Verdict(BaseModel):
    problems: list[Problem] = Field(description="확실한 문제만. 없으면 빈 목록")


CHECKER = ("당신은 AI 개발 도구 뉴스레터의 검수자입니다. [근거]와 [브리핑]을 비교해, 브리핑의 각 부분이 근거로 뒷받침되는지 확인하세요.\n"
           "다음을 문제로 보고하세요.\n"
           "- 근거 없음: 근거에 없는 사실(숫자, 날짜, 회사·제품 이름, 기능, 출시·지원 여부, 영향 대상)을 주장함\n"
           "- 과장: 근거보다 강하거나 넓게 말함 (권장→필수, 일부→모두, 계획→출시, 가능→보장)\n"
           "- 축소: 근거에 있는 제한이나 조건을 빼서, 독자가 그대로 따르면 잘못 행동하게 됨\n"
           "- 반대 의미: 근거와 반대되는 내용\n"
           "- 칸과 근거 불일치: 칸 값이 그 칸의 근거 문장과 다른 내용\n"
           "문제가 아닌 것: 번역과 의역, 요약을 위한 생략, 표기 차이(예: 22억 개 = 2.2B), "
           "근거에서 이끌어 낸 의견(why의 '~할 때 써 볼 만합니다' 같은 해석).\n"
           "확실한 문제만 보고하세요. 문제가 없으면 problems를 빈 목록으로 두세요.")


def code_problems(b):
    """코드로 대조할 수 있는 문제: 근거 문장 실재, 숫자, 영어 이름. LLM 호출 없이 늘 같은 결과를 낸다."""
    src = f"{b['title']} {b['evidence']}"
    src_nums, src_norm, src_low = numbers_in(src), norm(src), src.lower()
    found = []
    # 근거 문장은 문장 단위로 대조한다. LLM이 떨어진 문장 몇 개를 이어 붙여 옮기는 일이 있는데,
    # 문장마다 근거에 있으면 지어낸 것이 아니다
    for s in b["slots"]:
        missing = [x for x in sentences(s["quote"]) if norm(x) not in src_norm] if s["quote"] else []
        if missing:
            found.append({"field": s["name"], "kind": "근거 없음", "text": missing[0][:80],
                          "reason": "근거 문장이 근거 자료에 그대로 있지 않음", "by": "코드"})
    fields = {"headline": b["headline"], "summary": b["summary_ko"], "why": b["why"],
              **{s["name"]: s["value"] for s in b["slots"] if s["quote"]}}
    for f, text in fields.items():
        nums = sorted(x for x in numbers_in(text) if x not in src_nums)
        if nums:
            found.append({"field": f, "kind": "근거 없음", "text": ", ".join(nums),
                          "reason": "근거에 없는 숫자", "by": "코드"})
        # 대문자나 숫자가 든 낱말만 이름으로 본다 (Mistral, GPT-6.3). 'use', 'faster' 같은 일반 영어 낱말은 이름이 아니다
        names = sorted({w for w in NAME.findall(text)
                        if len(w) >= NAME_MIN_LEN and re.search(r"[A-Z0-9]", w)
                        and w.lower() not in COMMON_WORDS and w.lower() not in src_low})
        if names:
            found.append({"field": f, "kind": "근거 없음", "text": ", ".join(names),
                          "reason": "근거에 없는 영어 이름", "by": "코드"})
    return found


def llm_problems(b):
    """뜻을 대조한다: 과장, 축소, 반대 의미, 한글로 쓴 이름처럼 낱말 대조로는 못 잡는 문제."""
    slot_lines = "\n".join(f"[칸: {s['name']}] {s['value']}\n    (근거 문장: {s['quote']})"
                           for s in b["slots"] if s["quote"])
    brief = f"[headline] {b['headline']}\n[summary] {b['summary_ko']}\n[why] {b['why']}\n{slot_lines}"
    v = ask(CHECKER, f"[제목] {b['title']}\n\n[근거]\n{b['evidence']}\n\n[브리핑]\n{brief}", Verdict)
    names = {s["name"] for s in b["slots"]}
    found = []
    for p in v.problems:
        f = p.field.strip().strip("[]").replace("칸:", "").strip()
        if f not in names and f not in MAIN_FIELDS:
            f = "summary"            # 어느 부분인지 알 수 없으면 비울 수 없는 쪽으로 본다
        found.append({"field": f, "kind": p.kind, "text": p.text[:80], "reason": p.reason, "by": "LLM"})
    return found


def check(b):
    """두 검사를 모두 돌려 문제를 합친다. 코드 검사에서 떨어져도 LLM 검사를 건너뛰지 않는다 (다시 쓸 때 한 번에 알려 주려고)."""
    return code_problems(b) + llm_problems(b), 1


def blank_slots(b, problems):
    """칸 값에만 있는 문제는 그 칸만 '원문에서 확인 필요'로 비운다. 비운 칸 이름을 돌려준다."""
    bad = {p["field"] for p in problems if p["field"] not in MAIN_FIELDS}
    for s in b["slots"]:
        if s["name"] in bad and s["quote"]:
            s["value"], s["quote"] = NEED_CHECK, ""
    return sorted(bad)


def rewrite(b, problems):
    """헤드라인·요약·why 문제를 알려 주고 같은 근거로 다시 쓴다."""
    d, calls, _ = write_once(b, b["label"], b["evidence"], feedback=problems)
    slots, _ = slots_of(d, SLOTS[b["label"]])
    return {**b, "slots": slots, "headline": d.headline, "summary_ko": d.summary, "why": d.why}, calls


def verify_one(b):
    """브리핑 한 건을 검수한다. 돌려주는 값: (결과, 브리핑 또는 None, 기록)
    결과는 '통과', '칸 비움', '고쳐서 통과', '버림' 중 하나."""
    b = {**b, "slots": [dict(s) for s in b["slots"]]}
    problems, calls = check(b)
    record = {"first": problems, "blanked": [], "rewrites": 0, "left": []}
    record["blanked"] += blank_slots(b, problems)
    main = [p for p in problems if p["field"] in MAIN_FIELDS]

    for _ in range(MAX_REWRITE):
        if not main:
            break
        b, c = rewrite(b, main)
        record["rewrites"] += 1
        problems, c2 = check(b)
        calls += c + c2
        record["blanked"] += blank_slots(b, problems)
        main = [p for p in problems if p["field"] in MAIN_FIELDS]

    record["calls"] = calls
    if main:
        record["left"] = main
        return "버림", None, record
    result = "고쳐서 통과" if record["rewrites"] else ("칸 비움" if record["blanked"] else "통과")
    return result, {**b, "checks": record}, record


def short_problem(p):
    return f"{p['field']}: {p['kind']} (\"{p['text'][:30]}\", {p['by']})"


def verify(s: dict) -> dict:
    # 작성은 기사마다 동시에 끝나므로 순서가 섞인다. 선별 순위대로 되돌린다
    rank = {p["url"]: i for i, p in enumerate(s["picked"])}
    drafted = sorted(s["drafted"], key=lambda b: rank.get(b["url"], len(rank)))
    with ThreadPoolExecutor(VERIFY_WORKERS) as pool:
        def safe(b):
            try:
                return verify_one(b)
            except Exception as e:          # 검수를 못 했으면 확인 안 된 글을 내보내지 않는다
                return "버림", None, {"first": [], "left": [], "error": type(e).__name__}
        results = list(pool.map(safe, drafted))

    verified, excluded, lines = [], [], []
    count = {k: 0 for k in ("통과", "칸 비움", "고쳐서 통과", "버림")}
    for b, (result, out, rec) in zip(drafted, results):
        count[result] += 1
        name = f"[{b['source']}] {b['title'][:30]}"
        if out:
            verified.append(out)
        if result == "칸 비움":
            lines.append(f"   ◐ 칸 비움 {name} · {', '.join(rec['blanked'])} ← "
                         + "; ".join(short_problem(p) for p in rec["first"] if p["field"] in rec["blanked"]))
        elif result == "고쳐서 통과":
            lines.append(f"   🔁 고쳐서 통과 {name} · 처음 지적: "
                         + "; ".join(short_problem(p) for p in rec["first"] if p["field"] in MAIN_FIELDS)
                         + (f" · 칸 비움 {rec['blanked']}" if rec["blanked"] else ""))
        elif result == "버림":
            why = (f"검수 실패 ({rec['error']})" if rec.get("error")
                   else "다시 써도 남은 문제: " + "; ".join(short_problem(p) for p in rec["left"]))
            excluded.append({**b, "stage": "검수", "reason": why, "checks": rec})
            lines.append(f"   ✗ 버림 {name} · {why}")

    head = (f"④ 검수 {len(drafted)} → 바로 통과 {count['통과']} · 칸 비움 {count['칸 비움']} · "
            f"고쳐서 통과 {count['고쳐서 통과']} · 버림 {count['버림']} → {len(verified)}건")
    if len(verified) < MIN_TARGET:
        head += f"  ⚠ 검수 통과 부족 ({MIN_TARGET}건 미만)"
    return {"verified": verified, "excluded": excluded, "log": [head] + lines}


# ════════════════════════════════════════════════════════════════
# ⑤ 발행: Discord 웹훅으로 보낸다 (DESIGN.md 5장, 화면은 6장)
#   기본은 Components V2의 변경 로그형 화면. V2가 형식 오류(4xx)로 거절되면 예전 카드(embeds)로 한 번 대신 보낸다
#   DRY_RUN이 "0"일 때만 실제로 보낸다. 기본은 보내지 않고 보낼 내용만 출력한다
# ════════════════════════════════════════════════════════════════

TITLE_MAX, DESC_MAX, FIELD_MAX, FOOTER_MAX = 256, 4096, 1024, 2048   # Discord 카드 칸별 한도
EMBED_MAX = 10          # 한 메시지에 실을 수 있는 카드 수
TOTAL_MAX = 5800        # 한 메시지 전체 글자 한도. 실제 한도 6,000자에서 여유를 둔다
SEND_RETRY = 1          # 전송에 실패했을 때 다시 보내는 횟수
SENDER = "AI 개발 도구 브리핑"
COLORS = {"대응": 0xD85A30, "써보기": 0x378ADD, "머리말": 0x878787}   # 대응은 주황(빨리 봐야 함), 써보기는 파랑
LABEL_HELP = {"대응": "🟠 대응: 지금 쓰는 도구의 변경 (가격·정책·지원 종료)",
              "써보기": "🔵 써보기: 새로 써 볼 만한 도구·모델"}
WEEKDAYS = "월화수목금토일"
BLANK = "\u200b"        # 보이지 않는 글자. 칸을 2열로 놓으려고 빈 칸 자리에 쓴다


def card_size(embeds):
    """Discord가 세는 방식대로 카드 전체 글자 수를 센다 (제목, 본문, 칸 이름·값, 꼬리말)."""
    return sum(len(e.get("title", "")) + len(e.get("description", "")) + len(e.get("footer", {}).get("text", ""))
               + sum(len(f["name"]) + len(f["value"]) for f in e.get("fields", []))
               for e in embeds)


def article_card(i, b):
    """브리핑 한 건 → 카드 한 장. 칸 4개를 2열로 놓는다 (Discord는 한 줄에 3개까지 놓으므로 둘째 뒤에 빈 자리를 넣는다).
    근거 문장(quote)은 원문을 그대로 옮긴 것이라 싣지 않는다. 원문은 제목 링크로만 연결한다."""
    fields = []
    for k, s in enumerate(b["slots"]):
        fields.append({"name": s["name"][:TITLE_MAX], "value": s["value"][:FIELD_MAX] or NEED_CHECK, "inline": True})
        if k % 2 == 1:
            fields.append({"name": BLANK, "value": BLANK, "inline": True})
    when = b["at"].astimezone(KST).strftime("%m-%d %H:%M") if isinstance(b.get("at"), datetime) else ""
    basis = "본문 보충" if b.get("used_body") else "받은 요약"
    return {"title": f"{i}. [{b['label']}] {b['headline']}"[:TITLE_MAX],
            "url": b["url"],
            "description": f"{b['summary_ko']}\n\n💡 **{b['why']}**"[:DESC_MAX],
            "color": COLORS.get(b["label"], COLORS["머리말"]),
            "fields": fields[:-1] if fields and fields[-1]["name"] == BLANK else fields,
            "footer": {"text": f"{b['source']} · {when} · 근거: {basis}"[:FOOTER_MAX]}}


def header_card(day, shown, total):
    """머리말 카드. shown = 실제로 실린 브리핑, total = 검수를 통과한 브리핑 수. 목록과 실린 카드가 늘 일치한다."""
    count = {lab: sum(b["label"] == lab for b in shown) for lab in ("대응", "써보기")}
    desc = f"오늘은 {len(shown)}건: " + " · ".join(f"{k} {v}" for k, v in count.items() if v)
    # 처음 보는 독자를 위해 오늘 실린 라벨의 뜻을 한 줄로 적는다 (점 색은 카드 왼쪽 띠 색과 같다)
    desc += "\n" + " · ".join(LABEL_HELP[k] for k, v in count.items() if v)
    if len(shown) < total:
        desc += f"\n(글자 수 한도 때문에 {total - len(shown)}건은 싣지 못했습니다)"
    desc += "\n\n" + "\n".join(f"{i}. [{b['label']}] {b['headline']}" for i, b in enumerate(shown, 1))
    return {"title": f"🗞️ {day} · AI 개발 도구 브리핑"[:TITLE_MAX], "description": desc[:DESC_MAX],
            "color": COLORS["머리말"]}


def empty_card(day, reason):
    """보낼 소식이 없는 날에도 한 장은 보낸다. 아무것도 안 가면 독자는 고장과 '소식 없음'을 구별할 수 없다."""
    return {"title": f"🗞️ {day} · AI 개발 도구 브리핑", "color": COLORS["머리말"],
            "description": f"오늘은 새 소식이 없습니다.\n({reason})"}


def build_embeds(day, briefs, empty_reason=""):
    """브리핑 목록 → 카드 목록. 한도(카드 10장, 전체 5,800자)를 넘으면 뒤 순위부터 빼고 머리말을 다시 만든다."""
    if not briefs:
        return [empty_card(day, empty_reason)]
    shown = list(briefs)
    while True:
        embeds = [header_card(day, shown, len(briefs))] + [article_card(i, b) for i, b in enumerate(shown, 1)]
        if (len(embeds) <= EMBED_MAX and card_size(embeds) <= TOTAL_MAX) or len(shown) == 1:
            return embeds
        shown.pop()


# ── Components V2: 변경 로그형 화면 (DESIGN.md 6장) ──
V2_FLAG = 1 << 15        # IS_COMPONENTS_V2. 이 표시가 있으면 content·embeds를 쓸 수 없다
V2_TEXT_MAX = 3900       # 글 부품(Text Display) 글자 합계 한도 4,000자에서 여유를 둔다
V2_PARTS_MAX = 40        # 메시지 하나의 부품 수 한도
CONTAINER, TEXT, SEPARATOR = 17, 10, 14   # Discord 부품 종류 번호
# 묶음: 라벨 → (묶음 제목, 왼쪽 띠 색). 기호와 색은 git diff에서 왔다: ~ 변경(주황), + 추가(초록)
GROUPS = {"대응": ("### ~ 대응 · 지금 쓰는 도구가 바뀌었습니다", 0xD29922),
          "써보기": ("### + 써보기 · 새로 써 볼 도구", 0x3FB950)}
HERO = {"대응": "해야 할 일", "써보기": "써 보는 방법"}   # 항목마다 가장 먼저 보여 줄 칸
# 칸 이름 앞의 색 표시. Discord 글 부품은 글자색을 바꿀 수 없어서 색 이모지로 칸을 구분한다 (휴대폰에서도 보임).
# 색은 뜻을 따른다: 노랑 = 제약, 초록 = 이득, 파랑 = 방법, 주황 = 바뀌는 것, 빨강 = 기한, 보라 = 대상
SLOT_MARK = {"조건": "🟡", "나아진 점": "🟢", "써 보는 방법": "🔵",
             "무엇이 바뀌나": "🟠", "언제부터": "🔴", "누가 해당되나": "🟣"}


def slot_line(name, value):
    return f"{SLOT_MARK.get(name, '▪️')} **{name}:** {value}"
COMMAND = re.compile(r"\b(?:pip3?|uv|npm|npx|pnpm|yarn|brew|cargo|go|gem|docker|ollama|curl)\s+"
                     r"[-A-Za-z0-9@./=:_\[\]+]+(?:\s+[-A-Za-z0-9@./=:_\[\]+]+)*")


def v2_text(content):
    return {"type": TEXT, "content": content}


def first_command(value):
    """칸 값에서 복사해서 바로 칠 수 있는 명령 하나를 찾는다. 칸 값은 이미 검수를 통과했으므로 명령도 근거에 있다."""
    m = COMMAND.search(value or "")
    return m.group(0).strip() if m and len(m.group(0).split()) >= 2 else ""


def v2_item(b):
    """브리핑 한 건 → 글 부품 한 개.
    순서: 제목(원문 링크) → 주인공 줄(대응은 해야 할 일, 써보기는 첫 명령) → 나머지 칸 → 인사이트 → 출처와 시각.
    요약 문단은 칸과 같은 사실을 되풀이하므로 화면에는 싣지 않는다 (실행 기록에는 남는다).
    빈 칸은 '원문에서 확인' 링크로 안내한다."""
    slots = {s["name"]: s["value"] for s in b["slots"]}
    check = f"[원문에서 확인]({b['url']})"
    hero_name = HERO[b["label"]]
    hero = slots.get(hero_name, "")
    lines = [f"**[{b['headline']}]({b['url']})**"]
    if b["label"] == "대응":
        lines.append(f"> **{hero or '할 일은 ' + check}**")
    else:
        what = slots.get("무엇인가", "")
        if what:
            lines.append(what)
        cmd = first_command(hero)
        if cmd:
            lines.append(f"```\n{cmd}\n```")
        else:
            lines.append(slot_line(hero_name, hero or check))
    for name, value in slots.items():
        if name in (hero_name, "무엇인가"):
            continue
        lines.append(slot_line(name, value or check))
    lines.append(b["why"])
    basis = ", 본문까지 읽고 정리" if b.get("used_body") else ""
    when = f", <t:{int(b['at'].timestamp())}:R>" if isinstance(b.get("at"), datetime) else ""
    lines.append(f"-# {b['source']} 원문{basis}{when}")
    return v2_text("\n".join(lines))


def v2_header(day, shown, total):
    n = Counter(b["label"] for b in shown)
    if n["대응"]:
        line = f"오늘 손볼 변경 {n['대응']}건" + (f", 써 볼 도구 {n['써보기']}건입니다." if n["써보기"] else "입니다.")
    else:
        line = f"오늘 손볼 변경은 없고, 써 볼 도구 {n['써보기']}건입니다."
    rest = total[len(shown):]      # shown은 늘 선별 순위의 앞부분이다
    if rest:   # 글자 한도로 못 실은 글도 제목과 링크는 남긴다
        line += "\n-# 글자 수 한도로 제목만 싣는 글: " + ", ".join(f"[{b['headline']}]({b['url']})" for b in rest)
    return v2_text(f"## {day} AI 개발 도구 브리핑\n{line}")


def v2_size(parts):
    """글 부품의 글자 합계 (컨테이너 안쪽까지)."""
    return sum(len(p["content"]) if p["type"] == TEXT else v2_size(p.get("components", [])) for p in parts)


def v2_count(parts):
    return sum(1 + v2_count(p.get("components", [])) for p in parts)


def build_v2(day, briefs, empty_reason=""):
    """브리핑 목록 → V2 부품 목록. 대응 묶음을 먼저, 묶음 안에서는 선별 순위대로.
    글자 한도(3,900자)를 넘으면 뒤 순위부터 본문을 빼고 머리말에 제목 링크만 남긴다."""
    if not briefs:
        return [v2_text(f"## {day} AI 개발 도구 브리핑\n오늘은 새 소식이 없습니다.\n-# {empty_reason}")]
    shown = list(briefs)
    while True:
        parts = [v2_header(day, shown, briefs)]
        for label in GROUPS:
            group = [b for b in shown if b["label"] == label]
            if not group:
                continue
            title, color = GROUPS[label]
            inner = [v2_text(title)]
            for k, b in enumerate(group):
                if k:
                    inner.append({"type": SEPARATOR, "divider": True, "spacing": 1})
                inner.append(v2_item(b))
            parts.append({"type": CONTAINER, "accent_color": color, "components": inner})
        if (v2_size(parts) <= V2_TEXT_MAX and v2_count(parts) <= V2_PARTS_MAX) or len(shown) == 1:
            return parts
        shown.pop()


def v2_shown(parts):
    """실제로 실린 브리핑 수 (항목 하나 = 컨테이너 안의 글 부품 하나, 묶음 제목은 뺀다)."""
    return sum(sum(c["type"] == TEXT for c in p["components"]) - 1 for p in parts if p["type"] == CONTAINER)


class SendError(RuntimeError):
    def __init__(self, message, status=0):
        super().__init__(message)
        self.status = status


def post(webhook, payload, params=None):
    """웹훅으로 보낸다. 실패하면 SEND_RETRY번만 다시 보낸다 (429면 Discord가 알려 준 시간만큼 기다린다).
    돌려주는 값: 메시지 ID. 끝내 실패하면 RuntimeError.
    웹훅 주소가 오류 문구에 섞이지 않도록 예외 문구 대신 상태 코드나 예외 이름만 남긴다."""
    problem, status = "", 0
    for attempt in range(1 + SEND_RETRY):
        try:
            r = requests.post(webhook, params={"wait": "true", **(params or {})}, timeout=TIMEOUT,
                              json={"username": SENDER, "allowed_mentions": {"parse": []}, **payload})
        except requests.RequestException as e:
            problem = type(e).__name__
            time.sleep(2)
            continue
        if r.ok:
            return r.json().get("id", "")
        problem, status = f"상태 코드 {r.status_code}", r.status_code
        if r.status_code == 429:
            try:
                time.sleep(min(float(r.json().get("retry_after", 2)), 30))
            except ValueError:
                time.sleep(2)
        elif 400 <= r.status_code < 500:
            break                 # 잘못된 요청(카드 형식, 지워진 웹훅)은 다시 보내도 같다
    raise SendError(f"발행 실패 ({problem}, {attempt + 1}회 시도)", status) from None


def empty_reason(s):
    if not s["collected"]:
        return "모든 소스에서 기간 안에 올라온 글이 없었습니다"
    if not s["picked"]:
        return f"수집한 {len(s['collected'])}건 중 기준을 통과한 글이 없었습니다"
    return f"고른 {len(s['picked'])}건이 모두 작성·검수에서 빠졌습니다"


def send(webhook, parts, embeds):
    """V2로 보낸다. 형식 오류(4xx, 429 제외)로 거절되면 예전 카드로 한 번 대신 보낸다.
    돌려주는 값: (메시지 ID, 실제로 쓴 화면)."""
    try:
        return post(webhook, {"flags": V2_FLAG, "components": parts}, {"with_components": "true"}), "V2"
    except SendError as e:
        if not (400 <= e.status < 500 and e.status != 429):
            raise
        print(f"   V2 발행 거절 ({e}) → 카드로 대신 보냄")
        return post(webhook, {"embeds": embeds}), f"카드 대체 (V2 {e.status})"


def publish(s: dict) -> dict:
    briefs = s["verified"]
    now = datetime.now(KST)
    day = f"{now.month}월 {now.day}일 ({WEEKDAYS[now.weekday()]})"
    reason = "" if briefs else empty_reason(s)
    parts = build_v2(day, briefs, reason)
    embeds = build_embeds(day, briefs, reason)       # V2가 거절될 때 쓸 예비 카드
    shown = v2_shown(parts)

    webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    dry_run = os.environ.get("DRY_RUN", "1") != "0"
    if dry_run or not webhook:
        print("\n── 보낼 화면 (dry-run: 보내지 않음, Components V2) ──")
        print(json.dumps(parts, ensure_ascii=False, indent=2))
        how = "dry-run" + ("" if webhook else " (웹훅 주소 없음)")
    else:
        mid, used = send(webhook, parts, embeds)
        how = f"보냄 · {used} (메시지 ID {mid})"

    if briefs:
        count = Counter(b["label"] for b in briefs[:shown])
        what = f"{shown}건 ({' · '.join(f'{k} {v}' for k, v in count.items())})"
        if shown < len(briefs):
            what += f" · 한도로 {len(briefs) - shown}건은 제목만"
    else:
        what = f"새 소식 없음 ({reason})"
    return {"log": [f"⑤ 발행   {what} · 부품 {v2_count(parts)}개 · 글자 {v2_size(parts):,}자 · {how}"]}


# ════════════════════════════════════════════════════════════════
# 그래프 (수집 → 선별 → 작성 → 검수 → 발행)
# ════════════════════════════════════════════════════════════════

def build():
    g = StateGraph(Brief)
    g.add_node("collect", collect)
    g.add_node("select", select)
    g.add_node("report", report)
    g.add_node("verify", verify)
    g.add_node("publish", publish)
    g.add_edge(START, "collect")
    g.add_edge("collect", "select")
    g.add_conditional_edges("select", fan_report, ["report", "verify"])
    g.add_edge("report", "verify")
    g.add_edge("verify", "publish")
    g.add_edge("publish", END)
    return g


INIT = {"hours": 24, "collected": [], "picked": [], "drafted": [], "verified": [], "excluded": [], "log": []}


def run(**changes):
    """run(hours=48)처럼 부르면 그 값만 바꿔서 실행한다."""
    return build().compile().invoke({**INIT, **changes})


def print_record(result):
    """선별 기록을 눈으로 확인하기 위한 출력. 탈락 목록을 읽어 보고 아까운 글이 있으면 CRITERIA를 고친다."""
    print("\n── 고른 글 ──")
    for i, p in enumerate(result["picked"], 1):
        print(f"{i}. [{p['label']}] [{p['source']}] {p['title'][:70]}")
        print(f"   이유: {p['pick_reason']}  (사건: {p['event']})")
    if result.get("verified"):
        print("\n── 검수를 통과한 브리핑 ──")
        for d in result["verified"]:
            print(f"\n■ [{d['label']}] {d['headline']}  ({d['source']})")
            print(f"  {d['summary_ko']}")
            for s in d["slots"]:
                print(f"  · {s['name']}: {s['value']}")
            print(f"  💡 {d['why']}")
            print(f"  근거 {'본문 보충' if d['used_body'] else '받은 요약'} {len(d['evidence'])}자 · {d['url'][:70]}")
            c = d["checks"]
            print(f"  검수: 처음 문제 {len(c['first'])}건 · 비운 칸 {c['blanked'] or '없음'} · 다시 쓰기 {c['rewrites']}회")
    if result["excluded"]:
        print("\n── 뺀 글 ──")
        for it in result["excluded"]:
            print(f"[{it['stage']}] [{it['source']}] {it['title'][:50]}\n      └ {it['reason']}")


if __name__ == "__main__":
    get_client()                       # 키가 없으면 수집을 시작하기 전에 멈춘다
    hours = int(sys.argv[1]) if len(sys.argv) > 1 else 24
    result = run(hours=hours)
    print()
    for line in result["log"]:
        print(line)
    print_record(result)
