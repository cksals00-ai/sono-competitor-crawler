"""
소노 경쟁사 OTA 가격 크롤러 v2
- 야놀자 (nol.yanolja.com): requests + Next.js RSC JSON 파싱
- 여기어때 (yeogi.com): Selenium headless Chrome
- Booking.com: Selenium headless Chrome
"""

import os
import re
import json
import time
import logging
from datetime import datetime, timedelta, date as _date
from dataclasses import dataclass, field

import requests
from bs4 import BeautifulSoup
import pandas as pd
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": "https://nol.yanolja.com/",
}

# Selenium 드라이버 싱글톤 (재사용)
_driver = None

# 소노 자사 홈페이지 세션 싱글톤
_sono_session: requests.Session = None
_sono_mem_no: str = ""         # 로그인 후 회원번호
_sono_user_ind_cd: str = ""    # 로그인 후 memInd (예: "70")

# 네이버 호텔 세션 싱글톤
_naver_session: requests.Session = None

NAVER_GRAPHQL_URL = "https://hermes-hotel-svc-api.naver.com/graphql"

# OTA 코드 → 표시명 매핑 (hotels.naver.com JS 번들에서 추출)
NAVER_OTA_NAMES: dict = {
    "NAGD": "Agoda",
    "NBDC": "Booking.com",
    "KYK":  "HotelsCombined",
    "NTTP": "네이버비밀특가",
    "NBOK": "네이버예약",
    "PKG":  "호텔패키지",
    "TBZ":  "TripBToz",
    "CTE":  "Trip.com",
    "NGDC": "여기어때",
    "NCTE": "Trip.com",
    "NYNJ": "야놀자",
    "HNJ":  "호텔엔조이",
    "IAN":  "Hotels.com",
    "HPA":  "HotelPass",
}

SONO_BASE_URL      = "https://www.sonohotelsresorts.com"
SONO_LOGIN_URL     = f"{SONO_BASE_URL}/api/hms/user/management/auth/login"
SONO_ROOM_LIST_URL = f"{SONO_BASE_URL}/api/hms/user/memberReservation/room/list/pc"

# Trip.com 도시 페이지 캐시: (city_id, checkin, checkout) → {hotel_id: price}
_tripcom_city_cache: dict = {}

# 공휴일 API 캐시: year → frozenset of _date objects
_holiday_cache: dict = {}

# 네이버 이름 검색 캐시(한 번 실행 동안): 검색어 → (hotel_id, 네이버 표시명)
_naver_id_cache: dict = {}


# ---------------------------------------------------------------------------
# 채널 차단 감지 — 같은 채널에서 요청 실패가 연달아 나오면 그 실행의 남은 요청을 생략
# ---------------------------------------------------------------------------
# 요청 실패 = HTTP 오류(403/429/5xx 등)·타임아웃·연결 오류. '객실 없음'·'검색 결과 없음'은
# 서버가 정상 응답한 것이라 실패로 세지 않는다.
#  · 정상인 밤(2026-11-25~12-09)의 네이버 요청 실패는 0건 → 연속 20회면 장애나 차단으로 본다.
#  · 2026-12-10 밤: 네이버가 모든 요청에 500(요청마다 약 10초)을 돌려줘 1,568건이 전부 실패하며
#    5시간 17분을 썼고, 단계가 자정을 넘겨 결과가 다음 날 CSV로 갈라졌다.
#  · 야놀자는 2026-11월부터 모든 요청이 403 → 매일 밤 약 55분을 오류에만 썼다.
# 생략한 칸도 오류 행(error="skipped: …")으로 남겨, 어느 사업장·날짜가 빠졌는지 CSV에서 보이게 한다.
BLOCK_STREAK_LIMIT = int(os.environ.get("CRAWL_BLOCK_STREAK_LIMIT", "20"))
_fail_streak: dict = {}   # 채널 → 연속 요청 실패 수
_blocked: dict = {}       # 채널 → 생략 사유


def _note_request(label: str, failed: bool, reason: str = "") -> None:
    """요청 결과를 기록한다. 연속 실패가 한도에 닿으면 그 채널을 이번 실행에서 막는다."""
    if not failed:
        _fail_streak[label] = 0
        return
    n = _fail_streak.get(label, 0) + 1
    _fail_streak[label] = n
    if n >= BLOCK_STREAK_LIMIT and label not in _blocked:
        _blocked[label] = f"연속 {n}회 요청 실패({reason[:60]})"
        logger.error(
            f"[{label}] 연속 {n}회 요청 실패 — 이번 실행의 남은 {label} 요청은 보내지 않고 "
            f"오류 행만 남깁니다. 마지막 오류: {reason[:120]}"
        )


def reset_block_state() -> None:
    """새 실행을 시작할 때 차단 기록과 이름 검색 캐시를 비운다."""
    _fail_streak.clear()
    _blocked.clear()
    _naver_id_cache.clear()


# ---------------------------------------------------------------------------
# 객실 카테고리 매칭 — 3채널(야놀자/네이버/Trip.com) 공통
# ---------------------------------------------------------------------------

# (카테고리명, 정규식 패턴)  — 더 구체적인 것을 앞에 배치
_ROOM_CATEGORY_RULES: list = [
    ("스위트",    r"스위트|suite"),
    ("패밀리",    r"패밀리|family"),
    ("프리미어",  r"프리미어|프리미엄|premier|premium"),
    ("디럭스",    r"디럭스|deluxe|dlx"),
    ("슈페리어",  r"슈페리어|superior"),
    ("스탠다드",  r"스탠다드|standard|std"),
    ("클래식",    r"클래식|classic"),
    ("빌라",      r"빌라|villa|코티지|cottage"),
    ("온돌",      r"온돌|ondol"),
]


def _categorize_room(room_type: str) -> str:
    """room_type 문자열 → 표준 카테고리명. 매칭 안 되면 '' 반환."""
    if not room_type or room_type in ("최저가", "최저가(참고)"):
        return ""
    for category, pattern in _ROOM_CATEGORY_RULES:
        if re.search(pattern, room_type, re.IGNORECASE):
            return category
    return ""


@dataclass
class PriceRecord:
    crawled_at: str
    property_name: str
    property_id: str
    competitor_name: str
    ota: str
    checkin_date: str
    checkout_date: str
    room_type: str = ""
    room_category: str = ""  # 자동 분류 카테고리 (스탠다드/디럭스/스위트 등)
    price: int = 0
    currency: str = "KRW"
    availability: str = "unknown"
    url: str = ""
    error: str = ""
    is_own: bool = False    # True = 소노 자사 가격
    is_promo: bool = False  # True = 프로모션/특가 진행중
    review_score: float = 0.0  # OTA 별점 (0 = 미수집, 1.0~10.0 범위)
    review_count: int = 0      # 리뷰 수

    def __post_init__(self):
        if not self.room_category and self.room_type:
            self.room_category = _categorize_room(self.room_type)


# ---------------------------------------------------------------------------
# 설정 로드
# ---------------------------------------------------------------------------

def load_config(path: str = "config.yaml") -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


_DAYUSE_KEYWORDS = ("대실", "day use", "데이유즈", "dayuse")

# "3시간 이용", "4시간 대실" 등 명확한 시간제 대실 패턴만 매칭.
# "1시간 레이트 체크아웃"처럼 숙박 혜택으로 붙는 경우는 제외하기 위해
# 이용/대실/룸/체류/패키지 단어가 뒤따르는 경우로 한정.
_DAYUSE_HOUR_RE = re.compile(r'\d+\s*시간\s*(?:이용|대실|룸|체류|패키지)')

def _is_dayuse(name: str) -> bool:
    """객실명에 대실/day use 키워드 또는 시간제 대실 패턴 포함 여부 확인."""
    lower = name.lower()
    if any(kw in lower for kw in _DAYUSE_KEYWORDS):
        return True
    if _DAYUSE_HOUR_RE.search(name):
        return True
    return False


# ---------------------------------------------------------------------------
# 야놀자 크롤러 (requests + Next.js RSC JSON 파싱)
# ---------------------------------------------------------------------------

def crawl_yanolja(competitor: dict, checkin: str, checkout: str, cfg: dict) -> list:
    base_url = competitor.get("yanolja_url", "")
    if not base_url:
        return []

    url = f"{base_url}?checkInDate={checkin}&checkOutDate={checkout}"
    records = []

    try:
        session = requests.Session()
        session.headers.update(HEADERS)
        resp = session.get(url, timeout=cfg["crawl"]["timeout"])
        resp.raise_for_status()
        _note_request("야놀자", failed=False)
        html = resp.text

        rooms = _parse_yanolja_rooms(html)
        review_score, review_count = _parse_yanolja_review(html)

        if not rooms:
            logger.warning(f"[야놀자] {competitor['name']} ({checkin}): 객실 데이터 없음")
            records.append(_make_record(competitor, "야놀자", checkin, checkout, url, error="no_room_data"))
            return records

        for room in rooms:
            if _is_dayuse(room.get("name", "")):
                continue
            records.append(PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=competitor["name"],
                ota="야놀자",
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=room.get("name", ""),
                price=room.get("price", 0),
                availability=room.get("availability", "unknown"),
                url=url,
                review_score=review_score,
                review_count=review_count,
            ))

    except requests.RequestException as e:
        logger.error(f"[야놀자] {competitor['name']} 요청 실패: {e}")
        _note_request("야놀자", failed=True, reason=str(e))
        records.append(_make_record(competitor, "야놀자", checkin, checkout, url, error=str(e)[:100]))

    return records


def _parse_yanolja_rooms(html: str) -> list:
    """
    야놀자 Next.js App Router RSC 페이로드에서 객실/가격 데이터 추출.
    구조: self.__next_f.push([1, "..."]) 청크 → json.loads() 디코딩
          → bestPrice 섹션에서 totalRate 추출
          → 역방향 탐색으로 가장 가까운 roomTypeName 연결
    """
    chunks = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', html)

    # 가장 큰 청크(메인 데이터)에서 파싱
    for raw_chunk in sorted(chunks, key=len, reverse=True):
        try:
            decoded = json.loads(f'"{raw_chunk}"')
        except Exception:
            continue

        if '"bestPrice"' not in decoded:
            continue

        rooms = _extract_rooms_from_decoded_chunk(decoded)
        if rooms:
            logger.debug(f"[야놀자] RSC 청크 파싱 성공 ({len(rooms)}개 객실)")
            return rooms

    return []


def _extract_rooms_from_decoded_chunk(decoded: str) -> list:
    """
    디코딩된 RSC 청크에서 bestPrice 섹션을 찾고
    역방향으로 roomTypeName을 연결하여 객실 리스트 반환.

    대실(DayUse) 필터링:
      priceInfos 배열 안의 useType 필드를 확인 — "DayUse"이면 스킵.
      (야놀자 RSC 구조: "bestPrice":{"priceInfos":[null,{"useType":"DayUse"|"숙박",...}]})
    """
    rooms = []
    seen_names = set()

    for bp_m in re.finditer(r'"bestPrice"\s*:\s*\{', decoded):
        bp_start = bp_m.start()
        region = decoded[bp_start: bp_start + 600]

        # ── useType 확인: DayUse이면 대실 → 스킵 ──────────────────────────
        usetype_m = re.search(r'"useType"\s*:\s*"([^"]+)"', region)
        if usetype_m and usetype_m.group(1) == "DayUse":
            continue

        # bestPrice 안의 totalRate 추출
        rate_m = re.search(r'"totalRate"\s*:\s*"(\d[\d,]+)"', region)

        # closed: null=판매가능, true=품절, "예약마감"/기타 문자열=품절
        closed_m = re.search(r'"closed"\s*:\s*(true|null|"[^"]*")', region)
        is_closed = False
        if closed_m:
            cv = closed_m.group(1)
            if cv == "true" or (cv.startswith('"') and cv != '"null"'):
                is_closed = True

        # totalRate가 없으면 품절로 처리 (예약마감 등)
        if not rate_m:
            if not is_closed:
                continue  # 가격도 없고 품절도 아니면 스킵
            price = 0
        else:
            price = _parse_price_str(rate_m.group(1))

        # 역방향으로 가장 가까운 roomTypeName 탐색
        lookback = decoded[max(0, bp_start - 8000): bp_start]
        name_matches = list(re.finditer(r'"roomTypeName"\s*:\s*"([^"]+)"', lookback))
        if not name_matches:
            continue

        room_name = name_matches[-1].group(1)
        if room_name in seen_names:
            continue
        seen_names.add(room_name)

        rooms.append({
            "name": room_name,
            "price": price if not is_closed else 0,
            "availability": "sold_out" if is_closed else "available",
        })

    return rooms


def _parse_yanolja_review(html: str) -> tuple:
    """
    야놀자 RSC 청크에서 별점과 리뷰 수를 추출한다.
    반환: (review_score: float, review_count: int)
    야놀자는 10점 만점 기준 (예: 9.5).
    """
    chunks = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', html)
    for raw_chunk in sorted(chunks, key=len, reverse=True):
        try:
            decoded = json.loads(f'"{raw_chunk}"')
        except Exception:
            continue

        # 별점 키워드 탐색
        score_m = re.search(
            r'"(?:avgRating|averageRating|reviewScore|ratingScore|rating|score)"'
            r'\s*:\s*([0-9]+(?:\.[0-9]+)?)',
            decoded,
        )
        count_m = re.search(
            r'"(?:reviewCount|totalReviewCount|ratingCount|reviewCnt)"'
            r'\s*:\s*(\d+)',
            decoded,
        )

        if score_m:
            score = float(score_m.group(1))
            # 야놀자는 10점 만점이지만 가끔 100점 만점 형태로 오는 경우 정규화
            if score > 10:
                score = round(score / 10, 1)
            count = int(count_m.group(1)) if count_m else 0
            return score, count

    return 0.0, 0


def _parse_price_str(s: str) -> int:
    """'130,000원', '98100', '\\u20a9 120,000' 등에서 숫자 추출"""
    digits = re.sub(r"[^\d]", "", s)
    if digits and 4 <= len(digits) <= 7:  # 1000 ~ 9999999 원 범위
        return int(digits)
    return 0


# ---------------------------------------------------------------------------
# 여기어때 크롤러 (Selenium)
# ---------------------------------------------------------------------------

def crawl_yeogiuh(competitor: dict, checkin: str, checkout: str, cfg: dict) -> list:
    base_url = competitor.get("yeogiuh_url", "")
    if not base_url:
        return []

    url = f"{base_url}?checkIn={checkin}&checkOut={checkout}&personal=2"
    records = []

    # 여기어때는 Cloudflare가 재사용 드라이버를 봇으로 탐지하여 두 번째 요청부터 차단함.
    # 요청마다 새 드라이버를 생성해서 각 방문이 "새 브라우저 세션"처럼 보이게 함.
    yeogi_driver = None
    try:
        yeogi_driver = _make_fresh_driver()
        yeogi_driver.get(url)
        time.sleep(7)

        html = yeogi_driver.page_source
        soup = BeautifulSoup(html, "html.parser")

        # Cloudflare 차단 감지
        title_el = soup.find("title")
        if title_el and "Cloudflare" in title_el.get_text():
            logger.warning(f"[여기어때] {competitor['name']}: Cloudflare 차단 감지")
            records.append(_make_record(competitor, "여기어때", checkin, checkout, url, error="cloudflare_blocked"))
            return records

        rooms = _parse_yeogi_rooms(soup)
        review_score, review_count = _parse_yeogi_review(soup)

        if not rooms:
            logger.warning(f"[여기어때] {competitor['name']} ({checkin}): 객실 데이터 없음")
            records.append(_make_record(competitor, "여기어때", checkin, checkout, url, error="no_room_data"))
            return records

        for room in rooms:
            if _is_dayuse(room.get("name", "")):
                continue
            records.append(PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=competitor["name"],
                ota="여기어때",
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=room.get("name", ""),
                price=room.get("price", 0),
                availability=room.get("availability", "unknown"),
                url=url,
                is_promo=room.get("is_promo", False),
                review_score=review_score,
                review_count=review_count,
            ))

    except Exception as e:
        logger.error(f"[여기어때] {competitor['name']} 실패: {e}")
        records.append(_make_record(competitor, "여기어때", checkin, checkout, url, error=str(e)[:100]))

    finally:
        if yeogi_driver:
            try:
                yeogi_driver.quit()
            except Exception:
                pass

    return records


def _parse_yeogi_rooms(soup: BeautifulSoup) -> list:
    """
    여기어때 숙소 상세 페이지에서 객실/가격 추출.
    __NEXT_DATA__ → props.pageProps.accommodationInfo.rooms 배열에서 파싱.
    구조: room.stay.price.discountPrice (쿠폰 적용가) / salePrice (정가)
         room.additional.status ("OPEN"/"CLOSED"), isDayUse
    패키지 상품 필터링: 객실명이 "["로 시작하는 항목 제외 (패키지 add-on)
    """
    rooms = []
    next_data_tag = soup.find("script", id="__NEXT_DATA__")
    if not next_data_tag:
        return rooms

    try:
        data = json.loads(next_data_tag.string)
        raw_rooms = (
            data.get("props", {})
                .get("pageProps", {})
                .get("accommodationInfo", {})
                .get("rooms", [])
        )
    except Exception:
        return rooms

    seen_names = set()
    for room in raw_rooms:
        additional = room.get("additional") or {}
        stay = room.get("stay") or {}
        prices = stay.get("price") or {}

        # 필터: 대실 제외, 패키지 add-on 제외, CLOSED 제외
        if additional.get("isDayUse"):
            continue
        if additional.get("status") == "CLOSED":
            continue

        name = room.get("name", "")
        if name in seen_names:
            continue
        seen_names.add(name)

        # 가격: discountPrice(쿠폰 최종가) → salePrice(정상 판매가) 순서
        discount_price = prices.get("discountPrice") or 0
        sale_price     = prices.get("salePrice") or 0
        price_val      = discount_price or sale_price or 0

        # 할인율 10% 이상이면 프로모션으로 판단
        is_promo_yeogi = (
            discount_price > 0
            and sale_price > 0
            and discount_price < sale_price * 0.90
        )

        # stockCount 0 이거나 status CLOSED → sold_out
        stock = stay.get("stockCount", 1)
        is_sold = (stock == 0)

        rooms.append({
            "name":     name,
            "price":    int(price_val) if not is_sold else 0,
            "availability": "sold_out" if is_sold else "available",
            "is_promo": is_promo_yeogi,
        })

    return rooms


def _parse_yeogi_review(soup: BeautifulSoup) -> tuple:
    """
    여기어때 __NEXT_DATA__에서 별점과 리뷰 수를 추출한다.
    반환: (review_score: float, review_count: int)
    여기어때는 10점 만점 기준.
    """
    next_data_tag = soup.find("script", id="__NEXT_DATA__")
    if not next_data_tag:
        return 0.0, 0
    try:
        data = json.loads(next_data_tag.string)
        info = (
            data.get("props", {})
                .get("pageProps", {})
                .get("accommodationInfo", {})
        )
        # 여기어때 별점 필드 탐색 (ratingAvg, ratingScore, avgRating 등)
        score = (
            info.get("ratingAvg")
            or info.get("ratingScore")
            or info.get("avgRating")
            or info.get("rating")
            or 0
        )
        count = (
            info.get("reviewCount")
            or info.get("totalReviewCount")
            or info.get("ratingCount")
            or 0
        )
        return float(score), int(count)
    except Exception:
        return 0.0, 0


# ---------------------------------------------------------------------------
# Agoda 크롤러 (Selenium)
# ---------------------------------------------------------------------------

def crawl_agoda(competitor: dict, checkin: str, checkout: str, cfg: dict) -> list:
    """
    Agoda 숙소 상세 페이지에서 객실/가격 수집.
    - 싱글톤 드라이버를 버리고 매 요청 신규 드라이버 사용 (세션 누적 Bot 탐지 방지)
    - 로드 대기 15s + 스크롤 다운 → 레이지 로딩 트리거
    - 팝업/오버레이 닫기 시도
    - 기존 CSS 셀렉터 3단계 + 추가 JSON API 파싱
    """
    base_url = competitor.get("agoda_url", "")
    if not base_url:
        return []

    url = (
        f"{base_url}?checkIn={checkin}&checkOut={checkout}"
        "&adults=2&rooms=1&children=0&isVR=false"
    )
    records = []
    agoda_driver = None

    try:
        agoda_driver = _make_fresh_driver()
        agoda_driver.get("about:blank")
        time.sleep(0.5)
        agoda_driver.get(url)

        # 1차 대기 (초기 렌더링)
        time.sleep(10)

        # 팝업/모달 닫기 시도 (쿠키 동의, 언어 선택 등)
        _agoda_close_popups(agoda_driver)

        # 스크롤 다운 → 레이지 로딩 트리거
        try:
            agoda_driver.execute_script("window.scrollTo(0, document.body.scrollHeight / 2);")
            time.sleep(3)
            agoda_driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
            time.sleep(3)
        except Exception:
            pass

        html = agoda_driver.page_source
        soup = BeautifulSoup(html, "html.parser")

        # 접근 차단 감지
        title_el = soup.find("title")
        title_text = title_el.get_text(strip=True) if title_el else ""
        if any(kw in title_text for kw in ["Access Denied", "Just a moment", "Cloudflare", "Error"]):
            logger.warning(f"[Agoda] {competitor['name']}: 접근 차단 감지")
            records.append(_make_record(competitor, "Agoda", checkin, checkout, url, error="access_denied"))
            return records

        rooms = _parse_agoda_rooms(soup)

        # 1차 파싱 실패 시 추가 대기 후 재시도
        if not rooms:
            time.sleep(8)
            html = agoda_driver.page_source
            soup = BeautifulSoup(html, "html.parser")
            rooms = _parse_agoda_rooms(soup)

        if not rooms:
            logger.warning(f"[Agoda] {competitor['name']} ({checkin}): 객실 데이터 없음")
            records.append(_make_record(competitor, "Agoda", checkin, checkout, url, error="no_room_data"))
            return records

        review_score, review_count = _parse_agoda_review(soup)

        for room in rooms:
            if _is_dayuse(room.get("name", "")):
                continue
            records.append(PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=competitor["name"],
                ota="Agoda",
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=room.get("name", ""),
                price=room.get("price", 0),
                availability=room.get("availability", "unknown"),
                url=url,
                is_promo=room.get("is_promo", False),
                review_score=review_score,
                review_count=review_count,
            ))

    except Exception as e:
        logger.error(f"[Agoda] {competitor['name']} 실패: {e}")
        records.append(_make_record(competitor, "Agoda", checkin, checkout, url, error=str(e)[:100]))

    finally:
        if agoda_driver:
            try:
                agoda_driver.quit()
            except Exception:
                pass

    return records


def _agoda_close_popups(driver) -> None:
    """
    Agoda 공통 팝업/오버레이 닫기 시도.
    존재하지 않아도 오류 없이 넘어간다.
    """
    popup_selectors = [
        # 쿠키 동의 버튼
        "[data-element-name='cookie-accept']",
        "[id*='cookie'] button",
        # 언어/지역 선택 닫기
        "[data-selenium='close-btn']",
        "[data-element-name='close-button']",
        # 일반 모달 닫기
        "button[aria-label='Close']",
        ".Modal__closeButton",
        "[class*='closeButton']",
        "[class*='modal-close']",
    ]
    for sel in popup_selectors:
        try:
            els = driver.find_elements("css selector", sel)
            for el in els[:2]:
                if el.is_displayed():
                    el.click()
                    time.sleep(0.5)
        except Exception:
            pass


def _parse_agoda_rooms(soup: BeautifulSoup) -> list:
    """
    Agoda 숙소 페이지에서 객실/가격 추출 (다중 셀렉터 fallback).

    방법 1: data-selenium / data-element-name 속성 기반 (구 레이아웃)
    방법 2: 2024+ 리뉴얼 레이아웃 — MasterRoom, RoomGrid 클래스
    방법 3: __NEXT_DATA__ JSON (Next.js 기반 페이지)
    방법 4: 인라인 JSON 스크립트 (window.__AGODA_DATA__ 등)
    방법 5: 가격 숫자 텍스트 fallback
    """
    rooms = []
    seen  = set()

    # ── 방법 1: data-selenium 속성 기반 ──────────────────────────────────────
    row_selectors = [
        "[data-selenium='room-grid-row']",
        ".RoomCellContainer",
        ".MasterRoom",
        "[data-element-name='room-cell']",
        "[class*='RoomRow']",
        # 2024+ 레이아웃
        "[data-element-name='MasterRoom']",
        "[class*='masterRoom']",
        "[class*='PropertyRoomTypeRow']",
        "[class*='room-type-row']",
    ]
    for sel in row_selectors:
        row_els = soup.select(sel)
        if not row_els:
            continue
        for row in row_els:
            name_el = row.select_one(
                "[data-selenium='room-type-feature-name'], "
                ".RoomCell-info-RoomName, [data-element-name='room-type-name'], "
                ".RoomName, [class*='roomTypeName'], [class*='room-name'], "
                "[class*='RoomTypeFeatureName'], [class*='masterRoomName'], "
                "h3, h4"
            )
            price_el = row.select_one(
                "[data-selenium='display-price'], "
                ".priceValue, .Price__value, .price-exclusive-display, "
                "[data-element-name='price'], .totalPrice, "
                "[class*='pricePerRoom'], [class*='displayPrice'], "
                "[class*='perRoomPerNight'], [class*='price-info'], "
                "[class*='PaymentDetails'] [class*='price']"
            )
            name       = name_el.get_text(strip=True) if name_el else ""
            price_text = price_el.get_text(strip=True) if price_el else ""
            price      = _parse_price_str(price_text)
            if name and name not in seen:
                seen.add(name)
                promo = any(kw in row.get_text() for kw in
                            ["Special Deal", "Limited-time", "Genius", "할인", "특가"])
                rooms.append({
                    "name":         name,
                    "price":        price,
                    "availability": "available" if price > 0 else "sold_out",
                    "is_promo":     promo,
                })
        if rooms:
            return rooms

    # ── 방법 2: __NEXT_DATA__ JSON ───────────────────────────────────────────
    next_data_tag = soup.find("script", id="__NEXT_DATA__")
    if next_data_tag:
        try:
            data = json.loads(next_data_tag.string)
            rooms_json = _extract_agoda_json_rooms(data)
            if rooms_json:
                return rooms_json
        except Exception:
            pass

    # ── 방법 3: 인라인 JSON 스크립트 (window.__AGODA__ 등) ───────────────────
    for script_tag in soup.find_all("script", type="application/json"):
        try:
            data = json.loads(script_tag.string or "")
            rooms_json = _extract_agoda_json_rooms(data)
            if rooms_json:
                return rooms_json
        except Exception:
            pass

    # ── 방법 4: 텍스트 파싱 — data-ppapi-room-type-id 등 ─────────────────────
    room_type_els = soup.select(
        "[data-ppapi-room-type-id], [data-room-type-id], [data-hotel-product-id]"
    )
    for el in room_type_els:
        name = el.get("data-room-type-name") or el.get("data-room-name", "")
        price_text = el.get("data-price") or el.get("data-display-price", "")
        price = _parse_price_str(price_text) if price_text else 0
        if not price:
            # 하위 가격 요소 탐색
            sub = el.select_one("[class*='price'], [class*='Price']")
            if sub:
                price = _parse_price_str(sub.get_text(strip=True))
        if name and name not in seen:
            seen.add(name)
            rooms.append({"name": name, "price": price,
                          "availability": "available" if price > 0 else "sold_out",
                          "is_promo": False})
    if rooms:
        return rooms

    # ── 방법 5: 숫자 가격이 있는 큰 텍스트 요소에서 추출 (최후 수단) ──────────
    for el in soup.select("[class*='price'], [class*='Price']")[:30]:
        price = _parse_price_str(el.get_text(strip=True))
        if price > 10000 and "fallback" not in seen:
            seen.add("fallback")
            rooms.append({"name": "객실", "price": price,
                          "availability": "available", "is_promo": False})
            break

    return rooms


def _extract_agoda_json_rooms(data: dict) -> list:
    """__NEXT_DATA__ JSON 트리에서 객실/가격 재귀 탐색"""
    rooms = []

    def _walk(obj, depth=0):
        if depth > 10 or len(rooms) >= 10:
            return
        if isinstance(obj, list):
            for item in obj[:20]:
                _walk(item, depth + 1)
        elif isinstance(obj, dict):
            name  = obj.get("roomName") or obj.get("roomTypeName") or obj.get("name", "")
            price = (obj.get("perNightPrice") or obj.get("totalPrice")
                     or obj.get("price") or obj.get("displayPrice") or 0)
            if name and isinstance(price, (int, float)) and price > 1000:
                rooms.append({
                    "name":         str(name),
                    "price":        int(price),
                    "availability": "available",
                    "is_promo":     False,
                })
                return
            for v in obj.values():
                _walk(v, depth + 1)

    _walk(data)
    return rooms


def _parse_agoda_review(soup: BeautifulSoup) -> tuple:
    """
    Agoda 페이지에서 별점과 리뷰 수 추출.
    반환: (review_score: float, review_count: int)
    Agoda는 10점 만점 기준.
    """
    # 방법 1: data-selenium 속성
    score_el = soup.select_one(
        "[data-selenium='hotel-overall-score'], "
        "[data-element-name='review-score'], "
        "[class*='reviewScore'], [class*='review-score'], "
        "[class*='RatingScore']"
    )
    count_el = soup.select_one(
        "[data-selenium='review-count'], "
        "[class*='reviewCount'], [class*='review-count']"
    )
    if score_el:
        try:
            score = float(re.sub(r"[^\d.]", "", score_el.get_text(strip=True)))
            count = int(re.sub(r"[^\d]", "", count_el.get_text(strip=True))) if count_el else 0
            if 0 < score <= 10:
                return score, count
        except Exception:
            pass

    # 방법 2: __NEXT_DATA__ JSON
    next_data_tag = soup.find("script", id="__NEXT_DATA__")
    if next_data_tag:
        try:
            data = json.loads(next_data_tag.string)
            score_val = _deep_get(data, ["reviewScore", "avgRating", "score", "rating"])
            count_val = _deep_get(data, ["reviewCount", "totalReviews", "ratingCount"])
            if score_val:
                s = float(score_val)
                if s > 10:
                    s = round(s / 10, 1)
                return s, int(count_val or 0)
        except Exception:
            pass

    return 0.0, 0


def _deep_get(data, keys: list):
    """딕셔너리/리스트를 재귀 탐색하여 첫 번째로 발견되는 키의 값을 반환."""
    if not isinstance(data, (dict, list)):
        return None
    if isinstance(data, dict):
        for key in keys:
            if key in data and data[key]:
                return data[key]
        for v in data.values():
            result = _deep_get(v, keys)
            if result:
                return result
    elif isinstance(data, list):
        for item in data[:10]:
            result = _deep_get(item, keys)
            if result:
                return result
    return None


# ---------------------------------------------------------------------------
# 네이버 호텔 크롤러 (requests + GraphQL)
# ---------------------------------------------------------------------------

# GraphQL 쿼리 상수 — impArea 는 서버 스키마 제약으로 변수가 아닌 인라인 enum 필수
_NAVER_RATES_QUERY = """
query domesticHotelRates(
  $adultCnt: Int!
  $checkIn: String!
  $checkOut: String!
  $id: String!
  $includeTax: Boolean!
  $childrenAges: [Int]
) {
  domesticHotelRates(
    adultCnt: $adultCnt
    checkIn: $checkIn
    checkOut: $checkOut
    id: $id
    includeTax: $includeTax
    childrenAges: $childrenAges
    impArea: renewalSingle
  ) {
    nHotelId
    totalCount
    rates {
      roomId
      roomName
      ota { code isOfficialSite }
      productFeatures {
        roomUsageType
        isFreeCancel
        isSecretDeal
        freeCancelDeadline
      }
      rate { userRate original }
      roomFeatures { roomType }
    }
  }
}
""".strip()

_NAVER_SEARCH_QUERY = """
query domesticHotelList(
  $from: Int!
  $query: String!
  $size: Int!
  $sort: DomesticHotelSortOrder!
  $deviceType: DeviceType!
) {
  domesticHotelList(
    from: $from
    query: $query
    size: $size
    sort: $sort
    deviceType: $deviceType
  ) {
    itemList { id title }
  }
}
""".strip()


def _get_naver_session(cfg: dict) -> requests.Session:
    """
    네이버 호텔 GraphQL 세션 싱글톤 반환.
    hotels.naver.com 방문으로 sessionId 쿠키를 취득한다.
    """
    global _naver_session
    if _naver_session is not None:
        return _naver_session

    sess = requests.Session()
    sess.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept-Language":        "ko-KR,ko;q=0.9",
        "Accept":                 "application/json, */*",
        "Content-Type":           "application/json",
        "Origin":                 "https://hotels.naver.com",
        "Referer":                "https://hotels.naver.com/",
        "GraphQL-Client-Name":    "gaza-next-hotel",
        "GraphQL-Client-Version": "1.0.0",
    })

    try:
        sess.get("https://hotels.naver.com/", timeout=15, allow_redirects=True)
    except Exception as e:
        logger.warning(f"[네이버호텔] 세션 초기화 경고: {e}")

    _naver_session = sess
    return sess


def _naver_find_hotel_id(sess: requests.Session, name: str, cfg: dict) -> tuple:
    """
    호텔 이름으로 domesticHotelList 검색 후 (hotel_id, hotel_title) 반환.
    미발견 시 ("", "").
    """
    payload = {
        "operationName": "domesticHotelList",
        "query": _NAVER_SEARCH_QUERY,
        "variables": {
            "from": 0,
            "query": name,
            "size": 5,
            "sort": "POPULAR_DESC",
            "deviceType": "PC",
        },
    }
    resp = sess.post(NAVER_GRAPHQL_URL, json=payload, timeout=cfg["crawl"]["timeout"])
    resp.raise_for_status()
    data = resp.json()
    items = (
        (data.get("data") or {})
        .get("domesticHotelList", {})
        .get("itemList", [])
    )
    if not items:
        return "", ""
    return items[0]["id"], items[0]["title"]


def _naver_title_matches(query: str, title: str) -> bool:
    """검색어의 낱말이 모두 네이버 표시명에 들어 있으면 True (띄어쓰기·기호 무시)."""
    def norm(s: str) -> str:
        return re.sub(r"[\s&·()\[\]\-_/.,]", "", s or "").lower()
    t = norm(title)
    words = [norm(w) for w in (query or "").split()]
    return bool(t) and all(w in t for w in words if w)


def crawl_naver(competitor: dict, checkin: str, checkout: str, cfg: dict) -> list:
    """
    네이버 호텔(hotels.naver.com) 경쟁사 가격 크롤링.
    requests + hermes-hotel-svc-api.naver.com GraphQL API 사용.

    competitor dict 선택 키:
      naver_id    — 네이버 내부 ID (지정 시 검색 생략, 미지정 시 이름으로 검색)
      naver_query — 이름 검색에 쓸 검색어 (없으면 name). 표시 이름은 그대로 두고
                    검색만 네이버 표기에 맞출 때 쓴다.

    반환: PriceRecord 리스트
      - roomUsageType == "stay" 인 건만 포함 (대실 제외)
      - ota 필드: "네이버호텔/{OTA명}" 형식
      - 동일 (otaCode, roomName) 중복 제거
    """
    global _naver_session

    hotel_id   = competitor.get("naver_id", "")
    hotel_name = competitor.get("name", "")
    query      = (competitor.get("naver_query") or hotel_name).strip()
    naver_url  = "https://hotels.naver.com/"
    records: list = []

    try:
        sess = _get_naver_session(cfg)

        # ── 호텔 ID 조회 (config에 없으면 이름 검색, 한 실행 동안 한 번만) ──
        if not hotel_id:
            if query in _naver_id_cache:
                hotel_id, found_title = _naver_id_cache[query]
            else:
                hotel_id, found_title = _naver_find_hotel_id(sess, query, cfg)
                _naver_id_cache[query] = (hotel_id, found_title)
                # 검색 결과 첫 번째를 쓰므로, 맞는 호텔인지 로그로 확인할 수 있게 남긴다
                logger.info(f"[네이버호텔] 이름 검색 '{query}' → {hotel_id or '없음'} {found_title}")
                if hotel_id and not _naver_title_matches(query, found_title):
                    logger.warning(
                        f"[네이버호텔] 이름 검색 결과가 검색어와 다를 수 있음: '{query}' → "
                        f"'{found_title}' ({hotel_id}) — 맞지 않으면 config 에 naver_id 나 naver_query 를 넣으세요"
                    )
            if not hotel_id:
                _note_request("네이버호텔", failed=False)
                logger.warning(f"[네이버호텔] {hotel_name}: 검색 결과 없음 (검색어 '{query}')")
                records.append(_make_record(
                    competitor, "네이버호텔", checkin, checkout,
                    naver_url, error="hotel_not_found",
                ))
                return records

        # ── 객실 요금 조회 ──────────────────────────────────────────────────
        payload = {
            "operationName": "domesticHotelRates",
            "query": _NAVER_RATES_QUERY,
            "variables": {
                "id":           hotel_id,
                "checkIn":      checkin,
                "checkOut":     checkout,
                "adultCnt":     2,
                "includeTax":   True,
                "childrenAges": [],
            },
        }
        resp = sess.post(NAVER_GRAPHQL_URL, json=payload, timeout=cfg["crawl"]["timeout"])
        resp.raise_for_status()
        data = resp.json()

        if "errors" in data:
            err_msg = (data["errors"][0] or {}).get("message", "unknown")
            logger.error(f"[네이버호텔] {hotel_name} GraphQL 오류: {err_msg}")
            _note_request("네이버호텔", failed=True, reason=f"GraphQL 오류: {err_msg}")
            # 세션 만료 가능성 → 초기화 후 재시도 없이 기록만
            if err_msg in ("UNAUTHORIZED", "UNAUTHENTICATED"):
                _naver_session = None
            records.append(_make_record(
                competitor, "네이버호텔", checkin, checkout,
                naver_url, error=f"gql:{err_msg[:50]}",
            ))
            return records

        _note_request("네이버호텔", failed=False)
        result   = (data.get("data") or {}).get("domesticHotelRates") or {}
        rates    = result.get("rates") or []
        n_hotel_id = result.get("nHotelId") or hotel_id
        naver_url  = f"https://hotels.naver.com/{n_hotel_id}/booking"

        # 호텔 별점 (GraphQL이 지원하는 경우; 미지원 시 0)
        try:
            hotel_score = float(result.get("reviewScore") or 0)
        except (TypeError, ValueError):
            hotel_score = 0.0
        try:
            hotel_count = int(result.get("reviewCount") or 0)
        except (TypeError, ValueError):
            hotel_count = 0

        if not rates:
            logger.warning(f"[네이버호텔] {hotel_name} ({checkin}): 객실 데이터 없음")
            records.append(_make_record(
                competitor, "네이버호텔", checkin, checkout,
                naver_url, error="no_room_data",
            ))
            return records

        # ── PriceRecord 변환 (stay 타입만, OTA×객실명 중복 제거) ──────────
        seen: set = set()
        for rate in rates:
            features  = rate.get("productFeatures") or {}
            usage_type = features.get("roomUsageType", "")
            if usage_type != "stay":
                continue

            ota_code  = (rate.get("ota") or {}).get("code", "")
            room_name = (rate.get("roomName") or "").strip()
            key       = (ota_code, room_name)
            if key in seen:
                continue
            seen.add(key)

            try:
                price = int((rate.get("rate") or {}).get("userRate") or 0)
            except (TypeError, ValueError):
                price = 0

            ota_display = "네이버호텔/" + NAVER_OTA_NAMES.get(ota_code, ota_code)

            records.append(PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=hotel_name,
                ota=ota_display,
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=room_name,
                price=price,
                currency="KRW",
                availability="available" if price > 0 else "unknown",
                url=naver_url,
                is_promo=bool(features.get("isSecretDeal")),
                review_score=hotel_score,
                review_count=hotel_count,
            ))

        logger.info(f"[네이버호텔] {hotel_name} ({checkin}): {len(records)}건 수집")

    except requests.RequestException as e:
        logger.error(f"[네이버호텔] {hotel_name} 요청 실패: {e}")
        _note_request("네이버호텔", failed=True, reason=str(e))
        records.append(_make_record(
            competitor, "네이버호텔", checkin, checkout,
            naver_url, error=str(e)[:100],
        ))

    return records


# ---------------------------------------------------------------------------
# Booking.com 크롤러 (Selenium)
# ---------------------------------------------------------------------------

def crawl_booking(competitor: dict, checkin: str, checkout: str, cfg: dict) -> list:
    base_url = competitor.get("booking_url", "")
    if not base_url:
        return []

    url = (
        f"{base_url}?checkin={checkin}&checkout={checkout}"
        "&group_adults=2&no_rooms=1&lang=ko"
    )
    records = []

    try:
        driver = _get_driver()
        driver.get("about:blank")
        time.sleep(0.5)
        driver.get(url)
        time.sleep(7)  # JS 렌더링 대기

        html = driver.page_source
        soup = BeautifulSoup(html, "html.parser")

        rooms = _parse_booking_rooms(soup)
        review_score, review_count = _parse_booking_review(soup)

        if not rooms:
            logger.warning(f"[Booking.com] {competitor['name']} ({checkin}): 객실 데이터 없음")
            records.append(_make_record(competitor, "Booking.com", checkin, checkout, url, error="no_room_data"))
            return records

        for room in rooms:
            records.append(PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=competitor["name"],
                ota="Booking.com",
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=room.get("name", ""),
                price=room.get("price", 0),
                availability=room.get("availability", "unknown"),
                url=url,
                review_score=review_score,
                review_count=review_count,
            ))

    except Exception as e:
        logger.error(f"[Booking.com] {competitor['name']} 실패: {e}")
        records.append(_make_record(competitor, "Booking.com", checkin, checkout, url, error=str(e)[:100]))

    return records


def _parse_booking_rooms(soup: BeautifulSoup) -> list:
    """Booking.com 숙소 상세 페이지 #hprt-table 에서 객실/가격 추출"""
    rooms = []

    # 방법 1: 객실 테이블 (#hprt-table)
    room_rows = soup.select("tr.js-rt-block-row, tr[data-block-id]")
    for row in room_rows:
        # 객실명
        name_el = row.select_one(
            "span.hprt-roomtype-icon-link, .hprt-roomtype-link, [data-testid='roomtype-title']"
        )
        room_name = name_el.get_text(strip=True) if name_el else ""

        # 가격
        price_el = row.select_one(
            ".bui-price-display__value, .prco-valign-middle-helper, "
            "[data-testid='price-and-discounted-price'], .bp-price"
        )
        price_text = price_el.get_text(strip=True) if price_el else ""
        price_val = _parse_price_str(price_text)

        # 판매 불가
        sold_el = row.select_one(".soldout_overlay, .sold-out, [class*='soldout']")
        no_avail_text = any(kw in row.get_text() for kw in ["이용 불가", "No availability", "매진"])
        is_sold = sold_el is not None or no_avail_text

        if room_name or price_val:
            rooms.append({
                "name": room_name or "객실",
                "price": price_val if not is_sold else 0,
                "availability": "sold_out" if is_sold else "available",
            })

    if rooms:
        return rooms

    # 방법 2: data-testid 기반 (검색결과 혼용 레이아웃)
    price_els = soup.select("[data-testid='price-and-discounted-price']")
    name_els = soup.select("[data-testid='roomtype-title'], [data-testid='title']")
    for i, price_el in enumerate(price_els):
        price_val = _parse_price_str(price_el.get_text(strip=True))
        name = name_els[i].get_text(strip=True) if i < len(name_els) else f"객실_{i+1}"
        if price_val:
            rooms.append({"name": name, "price": price_val, "availability": "available"})

    return rooms


def _parse_booking_review(soup: BeautifulSoup) -> tuple:
    """
    Booking.com 페이지에서 별점과 리뷰 수 추출.
    반환: (review_score: float, review_count: int)
    Booking.com은 10점 만점 기준.
    """
    # 방법 1: data-testid 셀렉터
    score_el = soup.select_one(
        "[data-testid='review-score-badge'], "
        "[data-testid='review-score'], "
        ".bui-review-score__badge, "
        "[class*='review-score-badge'], "
        ".b5cd34be2d"  # Booking.com 인라인 클래스 (버전에 따라 다름)
    )
    count_el = soup.select_one(
        "[data-testid='review-count'], "
        ".bui-review-score__text, "
        "[class*='review-count']"
    )

    if score_el:
        try:
            score_text = score_el.get_text(strip=True)
            # "9.5" 또는 "Excellent 9.5" 형식 처리
            score_match = re.search(r"([0-9]+(?:[.,][0-9]+)?)", score_text)
            if score_match:
                score = float(score_match.group(1).replace(",", "."))
                if 0 < score <= 10:
                    count_text = count_el.get_text(strip=True) if count_el else ""
                    count_match = re.search(r"[\d,]+", count_text.replace(",", ""))
                    count = int(count_match.group().replace(",", "")) if count_match else 0
                    return score, count
        except Exception:
            pass

    # 방법 2: JSON-LD schema.org (리뷰 점수가 있는 경우)
    for script_tag in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(script_tag.string or "")
            if isinstance(data, dict):
                agg = data.get("aggregateRating") or {}
                score = agg.get("ratingValue") or agg.get("bestRating")
                count = agg.get("reviewCount") or agg.get("ratingCount")
                if score:
                    s = float(score)
                    if s > 10:
                        s = round(s / 10, 1)
                    return s, int(count or 0)
        except Exception:
            pass

    return 0.0, 0


# ---------------------------------------------------------------------------
# 소노 자사 홈페이지 크롤러 (requests + REST API)
# ---------------------------------------------------------------------------

def _sono_login(cfg: dict) -> bool:
    """
    소노 홈페이지 로그인.
    자격증명 우선순위: 환경변수 SONO_USER_ID / SONO_PASSWORD > config.yaml sono_homepage
    성공 시 True 반환, _sono_session / _sono_mem_no / _sono_user_ind_cd 갱신.
    """
    global _sono_session, _sono_mem_no, _sono_user_ind_cd

    hp_cfg  = cfg.get("sono_homepage", {})
    user_id = os.environ.get("SONO_USER_ID") or hp_cfg.get("user_id", "")
    password = os.environ.get("SONO_PASSWORD") or hp_cfg.get("password", "")

    if not user_id or not password:
        logger.warning(
            "[자사홈] 로그인 정보 없음 — "
            "환경변수 SONO_USER_ID / SONO_PASSWORD 또는 config.yaml sono_homepage 설정 필요"
        )
        return False

    sess = requests.Session()
    sess.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept":          "application/json, text/plain, */*",
        "Accept-Language": "ko-KR,ko;q=0.9",
        "Content-Type":    "application/json",
        "Origin":          SONO_BASE_URL,
        "Referer":         f"{SONO_BASE_URL}/",
    })

    try:
        # 홈페이지 방문 → 세션 쿠키 초기화
        sess.get(SONO_BASE_URL, timeout=10)

        resp = sess.post(
            SONO_LOGIN_URL,
            json={"userId": user_id, "password": password},
            timeout=15,
        )
        data = resp.json() if resp.content else {}

        fail_type = data.get("failMsgType") or data.get("resultCode")
        if resp.status_code == 200 and not fail_type:
            # 회원번호 / 회원유형코드 파싱
            user_info = (
                data.get("body", {}).get("userInfo")
                or data.get("userInfo")
                or {}
            )
            _sono_mem_no      = str(user_info.get("memNo", "") or "")
            _sono_user_ind_cd = str(user_info.get("memInd", "") or "")
            logger.info(
                f"[자사홈] 로그인 성공 "
                f"(memNo={_sono_mem_no}, memInd={_sono_user_ind_cd})"
            )
            _sono_session = sess
            return True
        else:
            logger.error(f"[자사홈] 로그인 실패: {fail_type or resp.status_code}")
            return False

    except Exception as e:
        logger.error(f"[자사홈] 로그인 오류: {e}")
        return False


def _parse_sono_rooms(data) -> list:
    """소노 홈페이지 room/list/pc API 응답에서 객실/가격 추출."""

    def _find_list(obj, depth=0) -> list:
        """객실 리스트를 재귀 탐색"""
        if depth > 6:
            return []
        room_keys = {"rmTypNm", "roomTypeName", "rmNm", "salAmt", "saleAmt", "typeName"}
        if isinstance(obj, list) and obj and isinstance(obj[0], dict):
            if room_keys & set(obj[0].keys()):
                return obj
        if isinstance(obj, dict):
            for v in obj.values():
                result = _find_list(v, depth + 1)
                if result:
                    return result
        return []

    room_list = None
    if isinstance(data, dict):
        # 직접 탐색
        room_list = (
            data.get("roomList")
            or data.get("list")
            or data.get("rooms")
        )
        if not room_list:
            inner = data.get("data") or {}
            room_list = (
                inner.get("roomList")
                or inner.get("list")
                or inner.get("rooms")
            )
        if not room_list:
            room_list = _find_list(data)

    if not room_list or not isinstance(room_list, list):
        return []

    rooms = []
    seen = set()
    for room in room_list:
        if not isinstance(room, dict):
            continue

        name = (
            room.get("rmTypNm") or room.get("roomTypeName") or room.get("typeName")
            or room.get("rmNm") or room.get("name") or "객실"
        )
        price = (
            room.get("salAmt") or room.get("saleAmt") or room.get("dcAmt")
            or room.get("price") or room.get("amt") or room.get("totalAmt") or 0
        )
        avail_flag = room.get("saleYn") or room.get("availYn") or room.get("status", "Y")
        is_sold = avail_flag in ("N", "CLOSED", "SOLD_OUT") or (
            isinstance(avail_flag, bool) and not avail_flag
        )

        try:
            price_int = int(float(price))
        except (TypeError, ValueError):
            price_int = 0

        if name and name not in seen:
            seen.add(name)
            rooms.append({
                "name":         str(name),
                "price":        price_int,
                "availability": "sold_out" if (is_sold or price_int == 0) else "available",
            })

    return rooms


def crawl_sono_homepage(competitor: dict, checkin: str, checkout: str, cfg: dict) -> list:
    """
    소노 자사 홈페이지 객실 가격 크롤링.
    competitor dict에 'homepage_store_cd' 키가 필요 (숫자 코드, 예: "07").
    인증: SONO_USER_ID / SONO_PASSWORD 환경변수 또는 config.yaml sono_homepage.
    """
    global _sono_session, _sono_mem_no, _sono_user_ind_cd

    store_cd = competitor.get("homepage_store_cd", "")
    if not store_cd:
        return []

    reservation_url = f"{SONO_BASE_URL}/reservation"
    records = []

    # 로그인 (세션 없으면)
    if _sono_session is None:
        if not _sono_login(cfg):
            records.append(
                _make_record(competitor, "자사홈", checkin, checkout, reservation_url, error="login_failed")
            )
            return records

    ci_ymd = checkin.replace("-", "")
    co_ymd = checkout.replace("-", "")

    # nights 계산 (체크아웃 - 체크인)
    try:
        from datetime import datetime as _dt
        nights = (_dt.strptime(co_ymd, "%Y%m%d") - _dt.strptime(ci_ymd, "%Y%m%d")).days
    except Exception:
        nights = 1

    payload = {
        "memNo":       _sono_mem_no,
        "userIndCd":   _sono_user_ind_cd,
        "rsvIndCd":    "9",
        "ciYmd":       ci_ymd,
        "coYmd":       co_ymd,
        "nights":      nights,
        "storeCdList": [store_cd],
        "rmCnt":       1,
        "adultCnt":    2,
        "childCnt":    0,
    }

    def _post_room_list():
        return _sono_session.post(
            SONO_ROOM_LIST_URL,
            json=payload,
            timeout=cfg["crawl"]["timeout"],
        )

    try:
        resp = _post_room_list()

        # 세션 만료 → 재로그인 후 재시도
        if resp.status_code == 401:
            logger.info("[자사홈] 세션 만료 — 재로그인 시도")
            _sono_session = None
            _sono_mem_no = ""
            _sono_user_ind_cd = ""
            if not _sono_login(cfg):
                records.append(
                    _make_record(competitor, "자사홈", checkin, checkout, reservation_url, error="login_failed")
                )
                return records
            resp = _post_room_list()

        if resp.status_code != 200:
            logger.error(f"[자사홈] {competitor['name']} {checkin}: HTTP {resp.status_code}")
            records.append(
                _make_record(competitor, "자사홈", checkin, checkout, reservation_url,
                             error=f"http_{resp.status_code}")
            )
            return records

        data = resp.json() if resp.content else {}
        rooms = _parse_sono_rooms(data)

        if not rooms:
            logger.warning(f"[자사홈] {competitor['name']} ({checkin}): 객실 데이터 없음")
            records.append(
                _make_record(competitor, "자사홈", checkin, checkout, reservation_url, error="no_room_data")
            )
            return records

        for room in rooms:
            records.append(PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=competitor["name"],
                ota="자사홈",
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=room["name"],
                price=room["price"],
                availability=room["availability"],
                url=reservation_url,
                is_own=True,
            ))
        logger.info(f"[자사홈] {competitor['name']} ({checkin}): {len(rooms)}개 객실")

    except Exception as e:
        logger.error(f"[자사홈] {competitor['name']} {checkin} 오류: {e}")
        records.append(
            _make_record(competitor, "자사홈", checkin, checkout, reservation_url, error=str(e)[:100])
        )

    return records


# ---------------------------------------------------------------------------
# Trip.com 크롤러 (requests + SSR 파싱)
# ---------------------------------------------------------------------------

def _extract_balanced(text: str, start: int, open_char: str, close_char: str) -> int:
    """JSON 중괄호/대괄호 균형 탐색 → 닫는 위치 반환 (없으면 -1)."""
    depth = in_str = escape = 0
    for pos, c in enumerate(text[start:], start):
        if escape:
            escape = 0
        elif c == "\\" and in_str:
            escape = 1
        elif c == '"':
            in_str = 1 - in_str
        elif not in_str:
            if c == open_char:
                depth += 1
            elif c == close_char:
                depth -= 1
                if depth == 0:
                    return pos
    return -1


def _parse_tripcom_ibu_hotel(html: str) -> dict:
    """window.IBU_HOTEL= 블록 추출 → dict. 파싱 실패 시 {} 반환."""
    ibu_idx = html.find("window.IBU_HOTEL=")
    if ibu_idx < 0:
        return {}
    seg = html[ibu_idx:]
    start = seg.find("{")
    if start < 0:
        return {}
    end = _extract_balanced(seg, start, "{", "}")
    if end < 0:
        return {}
    try:
        return json.loads(seg[start : end + 1])
    except json.JSONDecodeError:
        return {}


def _parse_tripcom_detail_rooms(html: str) -> list:
    """
    Trip.com 호텔 상세 HTML에서 객실 목록 파싱.

    Trip.com v2 페이지는 Next.js(NFES) 앱으로, window.IBU_HOTEL SSR JSON이 없음.
    방 이름은 spiderRoomList CSS 클래스로 SSR 렌더되지만, 가격은 JS 동적 로딩 → price=0 반환.
    crawl_tripcom()에서 price=0인 경우 2차/3차 폴백으로 가격을 보완한다.

    반환: [{"name": str, "price": int}, ...]  — 빈 리스트면 파싱 실패
    """
    # 방법 1: spiderRoomList CSS 클래스 (현재 v2 페이지 포맷)
    soup = BeautifulSoup(html, "html.parser")
    room_name_elems = soup.select("[class*='spiderRoomList_roomNameA']")
    if room_name_elems:
        rooms = []
        for elem in room_name_elems:
            name = elem.get_text(strip=True)
            if name:
                rooms.append({"name": name, "price": 0})
        if rooms:
            return rooms

    # 방법 2 (구형 폴백): window.IBU_HOTEL JSON에서 파싱
    data = _parse_tripcom_ibu_hotel(html)
    if not data:
        return []

    candidate_paths = [
        lambda d: d["initData"]["hotelDetailInfo"]["roomInfo"]["roomTypeList"],
        lambda d: d["initData"]["roomInfo"]["roomTypeList"],
        lambda d: d["initData"]["hotelRoomInfo"]["roomList"],
        lambda d: d["initData"]["hotelInfo"]["roomTypeList"],
        lambda d: d["initData"]["roomTypeList"],
    ]

    for path_fn in candidate_paths:
        try:
            room_list = path_fn(data)
            if not isinstance(room_list, list):
                continue
            rooms = []
            for room in room_list:
                name = (
                    room.get("roomName") or room.get("name") or
                    room.get("roomTypeName") or ""
                ).strip()
                price = (
                    room.get("lowestPrice") or room.get("price") or
                    room.get("roomLowestPrice") or 0
                )
                try:
                    price = int(price)
                except (TypeError, ValueError):
                    price = 0
                if name:
                    rooms.append({"name": name, "price": price})
            if rooms:
                return rooms
        except (KeyError, TypeError):
            continue

    return []


def _parse_tripcom_city_prices(html: str) -> dict:
    """
    Trip.com 도시 목록 SSR 페이지에서 날짜별 최저가 추출.
    두 가지 포맷 지원:
      - Format 1: window.IBU_HOTEL= → initData.firstPageList.hotelList
      - Format 2: "ErrorCode":0,"hotelList":[...] (inline BFF 응답)
    반환: {hotel_id(int): price(int)}  — 최대 10~12개 호텔
    """
    def _hotels_from_list(hotel_list):
        prices = {}
        for hotel in hotel_list:
            info = hotel.get("hotelBasicInfo", {})
            hotel_id = info.get("hotelId")
            price = info.get("price")
            if hotel_id and price:
                try:
                    # commentScore: 10점 만점 (Trip.com 기본 포맷)
                    raw_score = info.get("commentScore") or info.get("rating") or 0
                    score = round(float(raw_score), 1) if raw_score else 0.0
                    count = int(info.get("commentCount") or info.get("reviewCount") or 0)
                    prices[int(hotel_id)] = {"price": int(price), "score": score, "count": count}
                except (ValueError, TypeError):
                    pass
        return prices

    # Format 1: window.IBU_HOTEL=
    ibu_idx = html.find("window.IBU_HOTEL=")
    if ibu_idx >= 0:
        seg = html[ibu_idx:]
        start = seg.find("{")
        if start >= 0:
            end = _extract_balanced(seg, start, "{", "}")
            if end >= 0:
                try:
                    data = json.loads(seg[start : end + 1])
                    hotel_list = data["initData"]["firstPageList"]["hotelList"]
                    prices = _hotels_from_list(hotel_list)
                    if prices:
                        return prices
                except (json.JSONDecodeError, KeyError, TypeError):
                    pass

    # Format 2: "ErrorCode":0,"hotelList":[ (inline BFF response)
    inline_idx = html.find('"ErrorCode":0,"hotelList":[')
    if inline_idx >= 0:
        start = inline_idx + len('"ErrorCode":0,"hotelList":')
        end = _extract_balanced(html, start, "[", "]")
        if end >= 0:
            try:
                hotel_list = json.loads(html[start : end + 1])
                prices = _hotels_from_list(hotel_list)
                if prices:
                    return prices
            except (json.JSONDecodeError, TypeError):
                pass

    return {}


def _fetch_tripcom_city_prices(city_id: int, checkin: str, checkout: str) -> dict:
    """
    도시 검색 결과 SSR 페이지 fetch → {hotel_id: price} 반환 (캐시 + 재시도).
    서버 A/B 테스트로 응답이 일관되지 않아 최대 3회 재시도.
    """
    cache_key = (city_id, checkin, checkout)
    if cache_key in _tripcom_city_cache:
        return _tripcom_city_cache[cache_key]

    url = (
        f"https://kr.trip.com/hotels/list/searchresults"
        f"?city={city_id}&checkIn={checkin}&checkOut={checkout}"
    )
    hdrs = {
        "User-Agent": HEADERS["User-Agent"],
        "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8",
        "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
        "Referer": "https://kr.trip.com/",
    }
    prices = {}
    for attempt in range(3):
        try:
            resp = requests.get(url, headers=hdrs, timeout=20)
            resp.raise_for_status()
            prices = _parse_tripcom_city_prices(resp.text)
            if prices:
                logger.debug(f"[Trip.com] city {city_id} {checkin}: {len(prices)}개 호텔 (시도 {attempt+1})")
                break
            if attempt < 2:
                time.sleep(1)
        except Exception as e:
            logger.warning(f"[Trip.com] city {city_id} fetch 실패 (시도 {attempt+1}): {e}")
            if attempt < 2:
                time.sleep(1)

    if not prices:
        logger.debug(f"[Trip.com] city {city_id} {checkin}: 가격 데이터 없음 (3회 재시도 후)")

    _tripcom_city_cache[cache_key] = prices
    return prices


def _fetch_tripcom_pricerange(hotel_id: int, checkin: str, checkout: str) -> int:
    """
    호텔 상세 페이지 schema.org priceRange 추출 (날짜 비특정 참고값).
    반환: 가격(int, 원) 또는 0
    """
    url = (
        f"https://kr.trip.com/hotels/v2/detail/?hotelId={hotel_id}"
        f"&checkin={checkin}&checkout={checkout}"
        f"&adult=2&children=0&rooms=1&curr=KRW&lang=ko-KR"
    )
    hdrs = {
        "User-Agent": HEADERS["User-Agent"],
        "Accept-Language": "ko-KR,ko;q=0.9",
        "Referer": "https://kr.trip.com/",
    }
    try:
        resp = requests.get(url, headers=hdrs, timeout=20)
        resp.raise_for_status()
        m = re.search(r'priceRange[^\d]{0,30}([\d,]+)원부터', resp.text)
        if m:
            return int(m.group(1).replace(",", ""))
    except Exception as e:
        logger.warning(f"[Trip.com] hotel {hotel_id} 상세 fetch 실패: {e}")
    return 0


# 상세 페이지 객실 캐시: (hotel_id, checkin, checkout) → [{"name":str,"price":int}]
_tripcom_detail_cache: dict = {}


def _fetch_tripcom_detail_rooms(hotel_id: int, checkin: str, checkout: str) -> list:
    """
    Trip.com 호텔 상세 SSR → 실제 객실 목록 fetch (캐시 지원).
    반환: [{"name": str, "price": int}, ...]  — 빈 리스트면 파싱 실패
    """
    cache_key = (hotel_id, checkin, checkout)
    if cache_key in _tripcom_detail_cache:
        return _tripcom_detail_cache[cache_key]

    url = (
        f"https://kr.trip.com/hotels/v2/detail/?hotelId={hotel_id}"
        f"&checkin={checkin}&checkout={checkout}"
        f"&adult=2&children=0&rooms=1&curr=KRW&lang=ko-KR"
    )
    # Googlebot UA: Trip.com v2 페이지는 Googlebot에게만 SSR(spiderRoomList) 렌더
    # 일반 브라우저 UA는 빈 shell(CSR)만 반환하므로 방 이름을 파싱할 수 없음
    hdrs = {
        "User-Agent": "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
        "Accept-Language": "ko-KR,ko;q=0.9",
        "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
        "Referer": "https://kr.trip.com/",
    }
    rooms = []
    try:
        resp = requests.get(url, headers=hdrs, timeout=20)
        resp.raise_for_status()
        rooms = _parse_tripcom_detail_rooms(resp.text)
        if rooms:
            logger.debug(f"[Trip.com] hotel {hotel_id} {checkin}: 객실 {len(rooms)}개 파싱 성공")
        else:
            logger.debug(f"[Trip.com] hotel {hotel_id} {checkin}: 상세 페이지 객실 데이터 없음")
    except Exception as e:
        logger.warning(f"[Trip.com] hotel {hotel_id} 상세 fetch 실패: {e}")

    _tripcom_detail_cache[cache_key] = rooms
    return rooms


def crawl_tripcom(competitor: dict, checkin: str, checkout: str, cfg: dict) -> list:
    """
    Trip.com 가격 크롤러
    1차: 호텔 상세 SSR (Googlebot UA) → spiderRoomList에서 방 이름 파싱
         - 가격 포함 시: 직접 반환 (구형 window.IBU_HOTEL 포맷)
         - 이름만 있을 시: 2차/3차 가격과 결합
    2차: IBU_HOTEL 도시 목록 SSR → 날짜별 최저가 (top-10~12 호텔, 캐시)
    3차 폴백: 호텔 상세 schema.org priceRange → 참고 최저가
    """
    hotel_id = int(competitor.get("tripcom_hotel_id") or 0)
    if not hotel_id:
        return []

    city_id = int(competitor.get("tripcom_city_id") or 0)
    detail_url = (
        f"https://kr.trip.com/hotels/v2/detail/?hotelId={hotel_id}"
        f"&checkin={checkin}&checkout={checkout}"
        f"&adult=2&children=0&rooms=1&curr=KRW&lang=ko-KR"
    )

    # 1차: 호텔 상세 HTML → 객실 목록 파싱 (가격 있으면 직접 반환, 없으면 이름만 추출)
    detail_rooms = _fetch_tripcom_detail_rooms(hotel_id, checkin, checkout)
    priced_rooms = [r for r in detail_rooms if r.get("price", 0) > 0]
    if priced_rooms:
        # 가격 포함 방 데이터가 있으면 직접 사용 (구형 SSR 포맷)
        return [
            PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=competitor["name"],
                ota="Trip.com",
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=room["name"],
                price=room["price"],
                availability="available",
                url=detail_url,
            )
            for room in priced_rooms
        ]

    # 방 이름만 있는 경우 (현재 v2 SSR 포맷): 2차/3차 가격과 결합
    first_room_name = detail_rooms[0]["name"] if detail_rooms else None
    if first_room_name:
        logger.debug(f"[Trip.com] hotel {hotel_id}: 방 이름 파싱 성공 ({len(detail_rooms)}개), 2차 가격과 결합 시도")

    # 2차: 도시 목록 SSR (날짜별 최저가, 캐시)
    if city_id:
        city_prices = _fetch_tripcom_city_prices(city_id, checkin, checkout)
        if hotel_id in city_prices:
            entry = city_prices[hotel_id]
            # 구형 {hotel_id: price} 캐시와 신형 {hotel_id: dict} 모두 지원
            if isinstance(entry, dict):
                price_val = entry.get("price", 0)
                score_val = entry.get("score", 0.0)
                count_val = entry.get("count", 0)
            else:
                price_val = int(entry)
                score_val = 0.0
                count_val = 0
            return [PriceRecord(
                crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                property_name="",
                property_id="",
                competitor_name=competitor["name"],
                ota="Trip.com",
                checkin_date=checkin,
                checkout_date=checkout,
                room_type=first_room_name or "최저가",
                price=price_val,
                availability="available",
                url=detail_url,
                review_score=score_val,
                review_count=count_val,
            )]

    # 3차 폴백: priceRange (날짜 비특정)
    price = _fetch_tripcom_pricerange(hotel_id, checkin, checkout)
    if price:
        return [PriceRecord(
            crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            property_name="",
            property_id="",
            competitor_name=competitor["name"],
            ota="Trip.com",
            checkin_date=checkin,
            checkout_date=checkout,
            room_type=first_room_name or "최저가(참고)",
            price=price,
            availability="available",
            url=detail_url,
        )]

    return [_make_record(competitor, "Trip.com", checkin, checkout, detail_url, error="no_price")]


# ---------------------------------------------------------------------------
# Selenium 드라이버 관리
# ---------------------------------------------------------------------------

def _build_chrome_options() -> "Options":
    """공통 Chrome 옵션 생성"""
    from selenium.webdriver.chrome.options import Options
    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--window-size=1920,1080")
    options.add_argument(
        "user-agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    )
    options.add_argument("--lang=ko-KR")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option("useAutomationExtension", False)
    return options


def _make_fresh_driver():
    """매 요청마다 새 Chrome 드라이버 생성 (Cloudflare 우회용)"""
    from selenium import webdriver
    options = _build_chrome_options()
    d = webdriver.Chrome(options=options)
    d.execute_cdp_cmd(
        "Page.addScriptToEvaluateOnNewDocument",
        {"source": "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"},
    )
    return d


def _get_driver():
    """헤드리스 Chrome 드라이버 싱글톤 반환 (Booking.com 등 재사용 가능한 OTA용)"""
    global _driver
    if _driver is not None:
        try:
            _ = _driver.current_url
            return _driver
        except Exception:
            _driver = None

    from selenium import webdriver
    _driver = webdriver.Chrome(options=_build_chrome_options())
    _driver.execute_cdp_cmd(
        "Page.addScriptToEvaluateOnNewDocument",
        {"source": "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"},
    )
    logger.info("[Selenium] Chrome 드라이버 초기화 완료")
    return _driver


def close_driver():
    global _driver
    if _driver:
        try:
            _driver.quit()
        except Exception:
            pass
        _driver = None


# ---------------------------------------------------------------------------
# 유틸리티
# ---------------------------------------------------------------------------

def _make_record(competitor, ota, checkin, checkout, url, error="") -> PriceRecord:
    return PriceRecord(
        crawled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        property_name="",
        property_id="",
        competitor_name=competitor["name"],
        ota=ota,
        checkin_date=checkin,
        checkout_date=checkout,
        url=url,
        error=error,
    )


# ---------------------------------------------------------------------------
# 공휴일 기반 크롤링 날짜 결정 (금토 + 연휴)
# ---------------------------------------------------------------------------

def _fetch_korean_holidays_year(year: int, cfg: dict) -> frozenset:
    """
    nager.date API에서 특정 연도 한국 공휴일을 fetch해 _date 집합으로 반환.
    실패 시 빈 집합 반환 (금토 기준으로만 동작).
    결과는 _holiday_cache에 저장.

    API: https://date.nager.at/api/v3/PublicHolidays/{year}/KR
         무료, API 키 불필요. 대체공휴일(substitute holidays) 포함.
    """
    global _holiday_cache
    if year in _holiday_cache:
        return _holiday_cache[year]

    url = f"https://date.nager.at/api/v3/PublicHolidays/{year}/KR"
    try:
        resp = requests.get(url, timeout=10, headers={"Accept": "application/json"})
        resp.raise_for_status()
        items = resp.json()
        dates = frozenset(
            _date.fromisoformat(item["date"])
            for item in items
            if isinstance(item.get("date"), str)
        )
        logger.info(f"[공휴일] {year}년 한국 공휴일 {len(dates)}개 수집 (nager.date)")
        _holiday_cache[year] = dates
        return dates
    except Exception as e:
        logger.warning(f"[공휴일] {year}년 공휴일 조회 실패: {e} — 금토 기준만 적용")
        _holiday_cache[year] = frozenset()
        return frozenset()


def _add_korean_substitute_holidays(holidays: frozenset) -> frozenset:
    """
    nager.date에 누락된 한국 대체공휴일을 보완.

    규칙 (국경일법 기준):
      1. 공휴일이 일요일 → 다음 월요일 대체공휴일
      2. 어린이날(5/5)이 토요일 → 다음 월요일 대체공휴일
         (어린이날이 일요일이면 규칙1로 자동 처리)
    """
    substitutes: set = set()
    for d in holidays:
        if d.weekday() == 6:  # 일요일
            sub = d + timedelta(days=1)  # 다음 월요일
            if sub not in holidays:
                substitutes.add(sub)
        elif d.month == 5 and d.day == 5 and d.weekday() == 5:  # 어린이날 토요일
            sub = d + timedelta(days=2)  # 다음 월요일
            if sub not in holidays:
                substitutes.add(sub)
    if substitutes:
        logger.debug(f"[공휴일] 대체공휴일 추가: {sorted(substitutes)}")
    return holidays | frozenset(substitutes)


def _get_holiday_blocks(holiday_dates: frozenset, start_d: _date, end_d: _date) -> list:
    """
    주말+공휴일이 연속된 구간 중 공휴일 포함 + 3일 이상인 연휴 블록을 탐색.
    경계 연휴도 포함하도록 start_d/end_d 앞뒤 7일 확장해 탐색.

    반환: [(block_start: _date, block_end: _date), ...]
    """
    ext_start = start_d - timedelta(days=7)
    ext_end   = end_d   + timedelta(days=7)

    blocks = []
    d = ext_start
    while d <= ext_end:
        is_off = d.weekday() >= 5 or d in holiday_dates  # 토=5, 일=6
        if is_off:
            block_start  = d
            has_holiday  = d in holiday_dates
            d += timedelta(days=1)
            while d <= ext_end and (d.weekday() >= 5 or d in holiday_dates):
                if d in holiday_dates:
                    has_holiday = True
                d += timedelta(days=1)
            block_end = d - timedelta(days=1)

            block_len = (block_end - block_start).days + 1
            # 연휴 조건: 공휴일 포함 + 3일 이상 (예: 금-토-일, 토-일-월, 5일 황금연휴 등)
            if has_holiday and block_len >= 3:
                # 이 블록의 체크인 범위 [block_start-1, block_end-1]가
                # 크롤링 대상 기간 [start_d, end_d]과 겹치는지 확인
                ci_first = block_start - timedelta(days=1)
                ci_last  = block_end   - timedelta(days=1)
                if ci_last >= start_d and ci_first <= end_d:
                    blocks.append((block_start, block_end))
        else:
            d += timedelta(days=1)

    return blocks


def generate_crawl_dates(days_ahead: int, cfg: dict) -> list:
    """
    크롤링 대상 날짜 쌍 결정 (공휴일 연휴 로직 포함).

    로직:
      - 평일/주말 기본: 매주 금요일(4), 토요일(5) 체크인
      - 연휴 기간: 연휴 시작일 전날 ~ 연휴 마지막날 전날 체크인 모두 포함
        예) 5/3~5/6 연휴 → 5/2, 5/3, 5/4, 5/5 체크인 전부 크롤링

    공휴일 API: nager.date (무료, API 키 불필요)
    API 조회 실패 시 금토 기준만 적용.

    반환: [(checkin: str, checkout: str), ...]  YYYY-MM-DD 오름차순
    """
    today   = datetime.today().date()
    start_d = today + timedelta(days=1)       # 내일부터
    end_d   = today + timedelta(days=days_ahead)

    # 범위 내 연도의 공휴일 수집 + 대체공휴일 보완
    holiday_dates: frozenset = frozenset()
    for yr in {start_d.year, end_d.year}:
        holiday_dates = holiday_dates | _fetch_korean_holidays_year(yr, cfg)
    holiday_dates = _add_korean_substitute_holidays(holiday_dates)

    crawl_dates: set = set()

    # 연휴 블록 → 체크인 날짜 추가
    for block_start, block_end in _get_holiday_blocks(holiday_dates, start_d, end_d):
        ci      = block_start - timedelta(days=1)
        ci_last = block_end   - timedelta(days=1)
        while ci <= ci_last:
            if start_d <= ci <= end_d:
                crawl_dates.add(ci)
            ci += timedelta(days=1)

    # 매주 수요일·금요일·토요일 체크인 추가 (수=주중 대표, 금=금요일, 토=토요일)
    d = start_d
    while d <= end_d:
        if d.weekday() in (2, 4, 5):  # 2=수요일(주중), 4=금요일, 5=토요일
            crawl_dates.add(d)
        d += timedelta(days=1)

    return [
        (
            d.strftime("%Y-%m-%d"),
            (d + timedelta(days=1)).strftime("%Y-%m-%d"),
        )
        for d in sorted(crawl_dates)
    ]


def generate_date_pairs(days_ahead: int) -> list:
    """내일부터 days_ahead일치 모든 날짜 반환 (테스트 모드용)."""
    today = datetime.today()
    return [
        (
            (today + timedelta(days=i)).strftime("%Y-%m-%d"),
            (today + timedelta(days=i + 1)).strftime("%Y-%m-%d"),
        )
        for i in range(1, days_ahead + 1)
    ]


# ---------------------------------------------------------------------------
# 메인 실행
# ---------------------------------------------------------------------------

def run_crawl(
    config_path: str = "config.yaml",
    test_mode: bool = False,
    ota_filter: list = None,
) -> pd.DataFrame:
    """
    test_mode=True: 첫 사업장 첫 경쟁사만, 2일치만 수집 (빠른 검증용)
    ota_filter: 크롤링할 OTA 목록. None이면 활성 채널 전체.
                활성 채널: 야놀자 / 네이버호텔 / Trip.com
                예) ["야놀자"], ["네이버호텔", "Trip.com"]
    각 사업장의 own_urls가 있으면 자사 가격도 함께 수집 (is_own=True)
    """
    cfg = load_config(config_path)
    all_records = []

    if test_mode:
        date_pairs = generate_date_pairs(2)
    else:
        date_pairs = generate_crawl_dates(cfg["crawl"]["days_ahead"], cfg)
    delay = cfg["crawl"]["request_delay"]

    # 사업장별 확장 날짜 캐시: crawl_until(예: 부산/해운대 8월말)이 있는 사업장은
    # 같은 주중/주말/공휴일 로직으로 해당 일자까지 체크인을 더 멀리 생성한다.
    _extended_pairs: dict = {}

    def _pairs_for(prop: dict) -> list:
        until = prop.get("crawl_until")
        if test_mode or not until:
            return date_pairs
        if until not in _extended_pairs:
            try:
                days = (datetime.strptime(until, "%Y-%m-%d").date() - datetime.today().date()).days
            except ValueError:
                logger.warning(f"[{prop['name']}] crawl_until 형식 오류({until}) — 기본 날짜 사용")
                return date_pairs
            if days <= cfg["crawl"]["days_ahead"]:
                return date_pairs
            _extended_pairs[until] = generate_crawl_dates(days, cfg)
            logger.info(f"[확장] crawl_until={until} → 체크인 {len(_extended_pairs[until])}일 생성")
        return _extended_pairs[until]

    # 활성 채널: 야놀자(RSC, requests) / 네이버호텔(GraphQL) / Trip.com(SSR HTML)
    # 제거됨: 여기어때·Agoda(Selenium 대부분 실패), 자사홈(로그인 미설정).
    # 관련 crawl_* 함수는 다른 스크립트 호환을 위해 정의는 남겨두되 호출하지 않는다.
    all_crawlers = [
        (crawl_yanolja,        "야놀자"),
        (crawl_naver,          "네이버호텔"),
        (crawl_tripcom,        "Trip.com"),
    ]
    if ota_filter:
        crawlers = [(fn, name) for fn, name in all_crawlers if name in ota_filter]
        logger.info(f"OTA 필터 적용: {ota_filter}")
    else:
        crawlers = all_crawlers

    properties = cfg["properties"][:1] if test_mode else cfg["properties"]
    # crawl_priority 가 큰 사업장부터 수집한다(같으면 config 순서 그대로). config 의 배치(=대시보드
    # 표시 순서)는 두고, 급히 필요한 사업장만 각 단계 맨 앞에서 먼저 채우는 용도.
    properties = sorted(properties, key=lambda p: -int(p.get("crawl_priority") or 0))
    reset_block_state()

    # 채널별로 호텔에 수집 주소가 있어야 하는 키. 네이버호텔은 이름 검색이 있어 늘 대상.
    channel_key = {"야놀자": "yanolja_url", "Trip.com": "tripcom_hotel_id"}

    def _crawl_cell(crawl_fn, label, entry, checkin, checkout, prop, is_own) -> bool:
        """한 칸(채널 × 호텔 × 체크인)을 수집해 all_records 에 더한다.
        실제로 요청을 보냈으면 True — 호출한 쪽이 그때만 request_delay 만큼 쉰다."""
        key = channel_key.get(label)
        if key and not entry.get(key):
            return False  # 이 채널 주소가 없는 호텔(원래도 빈 결과) — 대기도 생략
        if label in _blocked:
            # 이번 실행에서 막힌 채널: 요청 없이 '건너뜀' 오류 행만 남긴다
            url = {"야놀자": entry.get("yanolja_url", ""), "네이버호텔": "https://hotels.naver.com/"}.get(label, "")
            records = [_make_record(entry, label, checkin, checkout, url,
                                    error=f"skipped: {_blocked[label]}")]
            sent = False
        else:
            try:
                records = crawl_fn(entry, checkin, checkout, cfg)
            except Exception as e:
                logger.error(f"[{label}]{'[자사]' if is_own else ''} {entry['name']} {checkin} 오류: {e}")
                records = []
            sent = True
        for r in records:
            r.property_name = prop["name"]
            r.property_id   = prop["id"]
            if is_own:
                r.is_own = True
        all_records.extend(records)
        return sent

    try:
        for prop in properties:
            prop_pairs = _pairs_for(prop)
            logger.info(f"=== [{prop['name']}] 크롤링 시작 (체크인 {len(prop_pairs)}일) ===")

            # ── 자사 가격 수집 ──────────────────────────────────────────────
            # own_urls 가 있으면 수집한다. 채널 ID가 하나도 없어도 네이버는 사업장 이름으로
            # 검색해 수집한다(새로 넣은 사업장처럼 ID를 아직 모를 때).
            own_urls = prop.get("own_urls") or {}
            if own_urls:
                own_entry = {
                    "name":               prop["name"],
                    "yanolja_url":        own_urls.get("yanolja_url", ""),
                    "naver_id":           own_urls.get("naver_id", ""),
                    "naver_query":        own_urls.get("naver_query", ""),
                    "tripcom_hotel_id":   own_urls.get("tripcom_hotel_id", 0),
                    "tripcom_city_id":    own_urls.get("tripcom_city_id", 0),
                }
                logger.info(f"  [자사] {prop['name']}")
                for checkin, checkout in prop_pairs:
                    for crawl_fn, label in crawlers:
                        if _crawl_cell(crawl_fn, label, own_entry, checkin, checkout, prop, True):
                            time.sleep(delay)

            # ── 경쟁사 가격 수집 ────────────────────────────────────────────
            competitors = prop["competitors"][:1] if test_mode else prop["competitors"]
            for competitor in competitors:
                logger.info(f"  경쟁사: {competitor['name']}")
                for checkin, checkout in prop_pairs:
                    for crawl_fn, label in crawlers:
                        if _crawl_cell(crawl_fn, label, competitor, checkin, checkout, prop, False):
                            time.sleep(delay)

    finally:
        close_driver()

    if _blocked:
        logger.error(f"이번 실행에서 막힌 채널: {_blocked}")

    # 객실명 키워드로 프로모션 감지 (야놀자 "[오픈런]", "★특가★" 등 Booking.com "Limited-time")
    _PROMO_KW = {"오픈런", "★특가★", "특가", "할인", "Limited-time", "genius", "Genius"}
    for r in all_records:
        if not r.is_promo and any(kw in (r.room_type or "") for kw in _PROMO_KW):
            r.is_promo = True

    df = pd.DataFrame([r.__dict__ for r in all_records])
    logger.info(f"크롤링 완료. 총 {len(df)} 건 수집")
    return df


if __name__ == "__main__":
    import sys
    test = "--test" in sys.argv
    df = run_crawl(test_mode=test)
    if not df.empty:
        print("\n=== 수집 결과 ===")
        print(df.to_string(max_rows=50))
        print(f"\n총 {len(df)}건 | 오류: {(df.get('error', pd.Series(dtype=str)) != '').sum()}건")
    else:
        print("수집된 데이터 없음")
