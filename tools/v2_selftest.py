"""⑤ 발행(Components V2) 단위 시험. 실제 실행 기록(measure/runs)의 브리핑으로 화면을 만들고,
가짜 웹훅 서버로 성공·형식 오류(카드 대체)·서버 오류를 시험한다. Discord에는 보내지 않는다."""
import json, re, sys, threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import newsletter as nl

RUN = Path(sys.argv[1] if len(sys.argv) > 1 else "measure/runs/run_20261221_1541.txt")


def briefs_from_run(path):
    t = path.read_text()
    blk = t[t.index("── 검수를 통과한 브리핑"):t.index("── 뺀 글")]
    out = []
    for raw in blk.split("\n■ ")[1:]:
        lines = raw.splitlines()
        m = re.match(r"\[(.+?)\] (.+)  \((.+)\)", lines[0])
        b = {"label": m[1], "headline": m[2], "source": m[3], "slots": [], "at": datetime.now(nl.KST)}
        for ln in lines[1:]:
            s = ln.strip()
            if s.startswith("· "):
                name, value = s[2:].split(": ", 1)
                b["slots"].append({"name": name, "value": "" if value == nl.NEED_CHECK else value})
            elif s.startswith("💡 "):
                b["why"] = s[2:]
            elif s.startswith("근거 "):
                b["used_body"] = "본문 보충" in s
                b["url"] = s.split(" · ")[-1]
            elif s and not s.startswith("검수") and "summary_ko" not in b:
                b["summary_ko"] = s
        out.append(b)
    return out


briefs = briefs_from_run(RUN)
day = "12월 22일 (월)"
parts = nl.build_v2(day, briefs)
print(f"[화면] 브리핑 {len(briefs)}건 → 실림 {nl.v2_shown(parts)}건 · 부품 {nl.v2_count(parts)}개 · 글자 {nl.v2_size(parts):,}자")
Path("measure/v2_preview.json").write_text(json.dumps(parts, ensure_ascii=False, indent=2))
for p in parts:
    if p["type"] == nl.TEXT:
        print(p["content"])
    else:
        print(f"┃ (띠 #{p['accent_color']:06X})")
        for c in p["components"]:
            print("┃ ──────" if c["type"] == nl.SEPARATOR else "\n".join("┃ " + x for x in c["content"].splitlines()))
    print()

# 한도 시험: 같은 브리핑을 부풀려 4,000자를 넘기기
big = [{**b, "why": b["why"] * 3} for b in briefs] * 2
p2 = nl.build_v2(day, big)
print(f"[한도] {len(big)}건 → 실림 {nl.v2_shown(p2)}건 · 글자 {nl.v2_size(p2):,}자 · 부품 {nl.v2_count(p2)}개")
assert nl.v2_size(p2) <= nl.V2_TEXT_MAX and "제목만 싣는 글" in p2[0]["content"]
p3 = nl.build_v2(day, [], "모든 소스에서 기간 안에 올라온 글이 없었습니다")
print("[빈 날]", p3[0]["content"].replace("\n", " / "))
only_try = [b for b in briefs if b["label"] == "써보기"]
print("[대응 없음]", nl.build_v2(day, only_try)[0]["content"].splitlines()[1])

# 발송 시험: 가짜 서버
class H(BaseHTTPRequestHandler):
    plan, got = [], []
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        H.got.append(("V2" if "components" in body else "카드", self.path))
        code = H.plan.pop(0)
        self.send_response(code); self.send_header("Content-Type", "application/json"); self.end_headers()
        self.wfile.write(json.dumps({"id": "123"} if code == 200 else {"message": "x", "retry_after": 0.1}).encode())
    def log_message(self, *a): pass

srv = HTTPServer(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
url = f"http://127.0.0.1:{srv.server_port}/hook"
embeds = nl.build_embeds(day, briefs)
nl.time.sleep = lambda s: None
for plan in ([200], [400, 200], [429, 200], [500, 500], [400, 400]):
    H.plan, H.got = list(plan), []
    try:
        res = nl.send(url, parts, embeds)
    except nl.SendError as e:
        res = f"실패: {e}"
    print(f"[발송] 서버 응답 {plan} → {res} · 보낸 순서 {[g[0] for g in H.got]} · V2 주소에 with_components={'with_components=true' in H.got[0][1]}")
srv.shutdown()
