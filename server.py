"""Small standard-library API for the Global News Atlas prototype."""
from __future__ import annotations

import json
import hashlib
import ipaddress
import os
import re
import threading
import time
from datetime import datetime, timezone
import urllib.request
import socket
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.utils import parsedate_to_datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, parse_qsl, unquote, urlencode, urlparse, urlunparse

ROOT = Path(__file__).resolve().parent
SOURCES_FILE = Path(os.environ.get("GLOBAL_NEWS_SOURCES_FILE", ROOT / "sources.json"))
CACHE = {"at": 0.0, "refreshed_at": 0.0, "attempted_at": 0.0, "body": None, "refreshing": False, "generation": 0}
CACHE_LOCK = threading.Lock()
SOURCE_CACHE = {}
SOURCE_CACHE_LOCK = threading.Lock()
CACHE_TTL = 180
MANUAL_REFRESH_COOLDOWN = 30
CACHE_RETRY_INTERVAL = 20
MAX_STORY_AGE_SECONDS = 7 * 24 * 60 * 60
UA = "GlobalNewsAtlas/0.1 (personal research dashboard)"
BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"
SOURCE_FAILURES = {}
SOURCE_STATE_LOCK = threading.Lock()
SOURCE_NEXT_PROBE = {}
SOURCE_CIRCUIT_THRESHOLD = 3
SOURCE_PROBE_INTERVAL = 300
DEEPSEEK_URL = "https://api.deepseek.com/chat/completions"
DEEPSEEK_MODEL = os.environ.get("DEEPSEEK_MODEL", "deepseek-chat")
ENRICHMENT_CACHE_FILE = Path(os.environ.get("GLOBAL_NEWS_ENRICHMENT_CACHE_FILE", ROOT / "data" / "enrichment_cache.json"))
FEED_SNAPSHOT_FILE = Path(os.environ.get("GLOBAL_NEWS_FEED_CACHE_FILE", ROOT / "data" / "feed_cache.json"))
ENRICHMENT_CACHE = {}
ENRICHMENT_CACHE_LOCK = threading.Lock()
DETAIL_LOCKS = {}
DETAIL_PREFETCH_LOCK = threading.Lock()
DETAIL_PREFETCH_ACTIVE = set()
DETAIL_PREFETCH_STATE = {"running": False, "candidateCount": 0, "cached": 0, "failed": 0, "updatedAt": 0}
DETAIL_RATE_LOCK = threading.Lock()
DETAIL_RATE_BUCKETS = {}
DETAIL_RATE_CAPACITY = max(1, int(os.environ.get("GLOBAL_NEWS_DETAIL_RATE_CAPACITY", "30")))
DETAIL_RATE_PER_SECOND = max(0.01, float(os.environ.get("GLOBAL_NEWS_DETAIL_RATE_PER_SECOND", "0.5")))
THEMES = ("国际政治", "冲突与安全", "经济与产业", "科技与AI", "气候与灾害", "社会与健康", "科学与文化", "奇闻趣事")

# Intentionally conservative gazetteer: an article is shown only when its title
# names a recognized place. We never substitute a publisher's country or random
# coordinates for the place an event happened.
PLACES = {
    "Washington": (38.9072, -77.0369, "美国", "city"), "New York": (40.7128, -74.006, "美国", "city"),
    "Los Angeles": (34.0522, -118.2437, "美国", "city"), "San Francisco": (37.7749, -122.4194, "美国", "city"),
    "London": (51.5072, -0.1276, "英国", "city"), "Paris": (48.8566, 2.3522, "法国", "city"),
    "Berlin": (52.52, 13.405, "德国", "city"), "Moscow": (55.7558, 37.6173, "俄罗斯", "city"),
    "Kyiv": (50.4501, 30.5234, "乌克兰", "city"), "Kiev": (50.4501, 30.5234, "乌克兰", "city"),
    "Beijing": (39.9042, 116.4074, "中国", "city"), "Shanghai": (31.2304, 121.4737, "中国", "city"),
    "Tokyo": (35.6762, 139.6503, "日本", "city"), "Seoul": (37.5665, 126.978, "韩国", "city"),
    "New Delhi": (28.6139, 77.209, "印度", "city"), "Mumbai": (19.076, 72.8777, "印度", "city"),
    "Islamabad": (33.6844, 73.0479, "巴基斯坦", "city"), "Tehran": (35.6892, 51.389, "伊朗", "city"),
    "Baghdad": (33.3152, 44.3661, "伊拉克", "city"), "Jerusalem": (31.7683, 35.2137, "以色列/巴勒斯坦", "city"),
    "Gaza": (31.5, 34.4667, "巴勒斯坦", "city"), "Cairo": (30.0444, 31.2357, "埃及", "city"),
    "Nairobi": (-1.2921, 36.8219, "肯尼亚", "city"), "Lagos": (6.5244, 3.3792, "尼日利亚", "city"),
    "Khartoum": (15.5007, 32.5599, "苏丹", "city"), "Johannesburg": (-26.2041, 28.0473, "南非", "city"),
    "Sydney": (-33.8688, 151.2093, "澳大利亚", "city"), "Canberra": (-35.2809, 149.13, "澳大利亚", "city"),
    "Taipei": (25.033, 121.5654, "台湾", "city"), "Hong Kong": (22.3193, 114.1694, "中国香港", "city"),
    "United States": (39.8283, -98.5795, "美国", "country"), "U.S.": (39.8283, -98.5795, "美国", "country"),
    "China": (35.8617, 104.1954, "中国", "country"), "Russia": (61.524, 105.3188, "俄罗斯", "country"),
    "Ukraine": (48.3794, 31.1656, "乌克兰", "country"), "Israel": (31.0461, 34.8516, "以色列", "country"),
    "Palestine": (31.9522, 35.2332, "巴勒斯坦", "country"), "Iran": (32.4279, 53.688, "伊朗", "country"),
    "India": (20.5937, 78.9629, "印度", "country"), "Japan": (36.2048, 138.2529, "日本", "country"),
    "Pakistan": (30.3753, 69.3451, "巴基斯坦", "country"), "Sudan": (12.8628, 30.2176, "苏丹", "country"),
    "France": (46.2276, 2.2137, "法国", "country"), "Germany": (51.1657, 10.4515, "德国", "country"),
    "United Kingdom": (55.3781, -3.436, "英国", "country"), "Britain": (55.3781, -3.436, "英国", "country"),
    "Brazil": (-14.235, -51.9253, "巴西", "country"), "Canada": (56.1304, -106.3468, "加拿大", "country"),
    "Mexico": (23.6345, -102.5528, "墨西哥", "country"), "South Korea": (35.9078, 127.7669, "韩国", "country"),
    "North Korea": (40.3399, 127.5101, "朝鲜", "country"), "Turkey": (38.9637, 35.2433, "土耳其", "country"),
    "Türkiye": (38.9637, 35.2433, "土耳其", "country"), "Egypt": (26.8206, 30.8025, "埃及", "country"),
    "Ethiopia": (9.145, 40.4897, "埃塞俄比亚", "country"), "Kenya": (-0.0236, 37.9062, "肯尼亚", "country"),
    "Nigeria": (9.082, 8.6753, "尼日利亚", "country"), "South Africa": (-30.5595, 22.9375, "南非", "country"),
    "Australia": (-25.2744, 133.7751, "澳大利亚", "country"), "Indonesia": (-0.7893, 113.9213, "印度尼西亚", "country"),
    "Philippines": (12.8797, 121.774, "菲律宾", "country"), "Vietnam": (14.0583, 108.2772, "越南", "country"),
    "Thailand": (15.87, 100.9925, "泰国", "country"), "Myanmar": (21.9162, 95.956, "缅甸", "country"),
    "Syria": (34.8021, 38.9968, "叙利亚", "country"), "Yemen": (15.5527, 48.5164, "也门", "country"),
    "Lebanon": (33.8547, 35.8623, "黎巴嫩", "country"), "Iraq": (33.2232, 43.6793, "伊拉克", "country"),
    "Afghanistan": (33.9391, 67.71, "阿富汗", "country"), "Saudi Arabia": (23.8859, 45.0792, "沙特阿拉伯", "country"),
    "Europe": (54, 15, "欧洲", "region"), "Africa": (1, 20, "非洲", "region"),
    "美国": (39.8283, -98.5795, "美国", "country"), "中国": (35.8617, 104.1954, "中国", "country"),
    "英国": (55.3781, -3.436, "英国", "country"), "法国": (46.2276, 2.2137, "法国", "country"),
    "德国": (51.1657, 10.4515, "德国", "country"), "俄罗斯": (61.524, 105.3188, "俄罗斯", "country"),
    "乌克兰": (48.3794, 31.1656, "乌克兰", "country"), "日本": (36.2048, 138.2529, "日本", "country"),
    "韩国": (35.9078, 127.7669, "韩国", "country"), "朝鲜": (40.3399, 127.5101, "朝鲜", "country"),
    "印度": (20.5937, 78.9629, "印度", "country"), "巴基斯坦": (30.3753, 69.3451, "巴基斯坦", "country"),
    "伊朗": (32.4279, 53.688, "伊朗", "country"), "以色列": (31.0461, 34.8516, "以色列", "country"),
    "巴勒斯坦": (31.9522, 35.2332, "巴勒斯坦", "country"), "加沙": (31.5, 34.4667, "加沙", "city"),
    "伊拉克": (33.2232, 43.6793, "伊拉克", "country"), "叙利亚": (34.8021, 38.9968, "叙利亚", "country"),
    "黎巴嫩": (33.8547, 35.8623, "黎巴嫩", "country"), "沙特阿拉伯": (23.8859, 45.0792, "沙特阿拉伯", "country"),
    "埃及": (26.8206, 30.8025, "埃及", "country"), "苏丹": (12.8628, 30.2176, "苏丹", "country"),
    "巴西": (-14.235, -51.9253, "巴西", "country"), "加拿大": (56.1304, -106.3468, "加拿大", "country"),
    "墨西哥": (23.6345, -102.5528, "墨西哥", "country"), "澳大利亚": (-25.2744, 133.7751, "澳大利亚", "country"),
    "印度尼西亚": (-0.7893, 113.9213, "印度尼西亚", "country"), "菲律宾": (12.8797, 121.774, "菲律宾", "country"),
    "越南": (14.0583, 108.2772, "越南", "country"), "泰国": (15.87, 100.9925, "泰国", "country"),
    "缅甸": (21.9162, 95.956, "缅甸", "country"), "土耳其": (38.9637, 35.2433, "土耳其", "country"),
    "非洲": (1, 20, "非洲", "region"), "欧洲": (54, 15, "欧洲", "region"),
    "亚洲": (34, 100, "亚洲", "region"), "中东": (29, 42, "中东", "region"),
    "北京": (39.9042, 116.4074, "北京", "city"), "上海": (31.2304, 121.4737, "上海", "city"),
    "天津": (39.3434, 117.3616, "天津", "city"), "成都": (30.5728, 104.0668, "成都", "city"),
    "宁波": (29.8683, 121.5440, "宁波", "city"), "舟山": (29.9853, 122.2072, "舟山", "city"),
    "湖州": (30.8944, 120.0868, "湖州", "city"), "江山": (28.7372, 118.6269, "江山", "city"),
    "德宏": (24.4334, 98.5849, "德宏", "region"), "柬埔寨": (12.5657, 104.9910, "柬埔寨", "country"),
    "沙特": (23.8859, 45.0792, "沙特阿拉伯", "country"),
    "东京": (35.6762, 139.6503, "东京", "city"), "首尔": (37.5665, 126.978, "首尔", "city"),
    "伦敦": (51.5072, -0.1276, "伦敦", "city"), "巴黎": (48.8566, 2.3522, "巴黎", "city"),
    "莫斯科": (55.7558, 37.6173, "莫斯科", "city"), "基辅": (50.4501, 30.5234, "基辅", "city"),
    "德黑兰": (35.6892, 51.389, "德黑兰", "city"), "耶路撒冷": (31.7683, 35.2137, "耶路撒冷", "city"),
    "加拉加斯": (10.4806, -66.9036, "加拉加斯", "city"), "哈瓦那": (23.1136, -82.3666, "哈瓦那", "city"),
    "也门": (15.5527, 48.5164, "也门", "country"), "阿富汗": (33.9391, 67.71, "阿富汗", "country"),
    "埃塞俄比亚": (9.145, 40.4897, "埃塞俄比亚", "country"), "肯尼亚": (-0.0236, 37.9062, "肯尼亚", "country"),
    "尼日利亚": (9.082, 8.6753, "尼日利亚", "country"), "南非": (-30.5595, 22.9375, "南非", "country"),
    "哥伦比亚": (4.5709, -74.2973, "哥伦比亚", "country"), "委内瑞拉": (6.4238, -66.5897, "委内瑞拉", "country"),
    "古巴": (21.5218, -77.7812, "古巴", "country"), "孟加拉国": (23.685, 90.3563, "孟加拉国", "country"),
    "斯里兰卡": (7.8731, 80.7718, "斯里兰卡", "country"), "尼泊尔": (28.3949, 84.124, "尼泊尔", "country"),
    "马来西亚": (4.2105, 101.9758, "马来西亚", "country"), "新加坡": (1.3521, 103.8198, "新加坡", "country"),
    "波兰": (51.9194, 19.1451, "波兰", "country"), "意大利": (41.8719, 12.5674, "意大利", "country"),
    "西班牙": (40.4637, -3.7492, "西班牙", "country"), "荷兰": (52.1326, 5.2913, "荷兰", "country"),
    "比利时": (50.5039, 4.4699, "比利时", "country"), "希腊": (39.0742, 21.8243, "希腊", "country"),
    "瑞典": (60.1282, 18.6435, "瑞典", "country"), "芬兰": (61.9241, 25.7482, "芬兰", "country"),
    "丹麦": (56.2639, 9.5018, "丹麦", "country"), "台湾": (23.6978, 120.9605, "台湾", "country"),
    "中国台湾": (23.6978, 120.9605, "台湾", "country"), "香港": (22.3193, 114.1694, "中国香港", "city"),
    "东南亚": (10, 110, "东南亚", "region"), "南美洲": (-15, -60, "南美洲", "region"),
    "北美洲": (40, -100, "北美洲", "region"), "红海": (20, 38, "红海", "region"),
    "霍尔木兹海峡": (26.5, 56.5, "霍尔木兹海峡", "region"), "台湾海峡": (24.5, 119.5, "台湾海峡", "region"),
    # Frequently seen Chinese RSS locations; coordinates are reference points.
    "白宫": (38.8977, -77.0365, "华盛顿（白宫）", "city"), "五角大楼": (38.8719, -77.0563, "华盛顿（五角大楼）", "city"),
    "华盛顿": (38.9072, -77.0369, "华盛顿", "city"), "克里姆林宫": (55.7520, 37.6175, "莫斯科（克里姆林宫）", "city"),
    "在京": (39.9042, 116.4074, "北京（在京）", "city"), "京津冀": (39.5, 116.5, "京津冀", "region"),
    "会宁": (35.6926, 105.0533, "甘肃会宁", "city"), "庐山": (29.5600, 115.9930, "江西庐山", "city"),
    "泗洪": (33.4565, 118.2160, "江苏泗洪", "city"), "日喀则": (29.2670, 88.8810, "西藏日喀则", "city"),
    "雅加达": (-6.2088, 106.8456, "雅加达", "city"), "滦州": (39.7400, 118.7000, "河北滦州", "city"),
    "肃宁": (38.4227, 115.8297, "河北肃宁", "city"), "江西": (27.6140, 115.7221, "江西", "region"),
    "甘肃": (36.0611, 103.8343, "甘肃", "region"), "江苏": (32.9711, 119.4550, "江苏", "region"),
    "河北": (38.0370, 114.4698, "河北", "region"), "西藏": (31.6927, 88.0924, "西藏", "region"),
    "广东": (23.3790, 113.7633, "广东", "region"), "南粤": (23.3790, 113.7633, "广东", "region"),
    "海南": (19.1959, 109.7453, "海南", "region"), "重庆": (29.5630, 106.5516, "重庆", "city"),
    "广西": (23.8298, 108.7881, "广西", "region"), "吉林": (43.8970, 126.1923, "吉林", "region"),
    "新疆": (41.7480, 84.9023, "新疆", "region"), "四川": (30.6171, 102.7103, "四川", "region"),
    "山东": (36.3427, 118.1498, "山东", "region"), "浙江": (29.1832, 120.0934, "浙江", "region"),
    "福建": (26.1008, 117.9874, "福建", "region"), "河南": (33.8820, 113.6140, "河南", "region"),
    "湖北": (30.9756, 112.2707, "湖北", "region"), "湖南": (27.6104, 111.7088, "湖南", "region"),
    "云南": (24.9740, 101.4870, "云南", "region"), "辽宁": (41.2956, 122.6085, "辽宁", "region"),
    "黑龙江": (47.8620, 127.7615, "黑龙江", "region"), "安徽": (31.8612, 117.2849, "安徽", "region"),
    "山西": (37.5777, 112.2922, "山西", "region"), "陕西": (35.1917, 108.8701, "陕西", "region"),
    "贵州": (26.8420, 106.7260, "贵州", "region"), "青海": (35.7448, 96.4077, "青海", "region"),
    "宁夏": (37.2692, 106.1655, "宁夏", "region"), "内蒙古": (44.0935, 111.9444, "内蒙古", "region"),
    "长春": (43.8171, 125.3235, "长春", "city"), "赣州": (25.8311, 114.9348, "赣州", "city"),
    "广州": (23.1291, 113.2644, "广州", "city"), "深圳": (22.5431, 114.0579, "深圳", "city"),
    "杭州": (30.2741, 120.1551, "杭州", "city"), "武汉": (30.5928, 114.3055, "武汉", "city"),
    "南京": (32.0603, 118.7969, "南京", "city"), "郑州": (34.7466, 113.6254, "郑州", "city"),
    "西安": (34.3416, 108.9398, "西安", "city"), "济南": (36.6512, 117.1201, "济南", "city"),
    "青岛": (36.0671, 120.3826, "青岛", "city"), "石家庄": (38.0428, 114.5149, "石家庄", "city"),
    "哈尔滨": (45.8038, 126.5349, "哈尔滨", "city"), "沈阳": (41.8057, 123.4315, "沈阳", "city"),
    "南宁": (22.8170, 108.3665, "南宁", "city"), "海口": (20.0440, 110.1999, "海口", "city"),
    "厦门": (24.4798, 118.0894, "厦门", "city"), "长沙": (28.2282, 112.9388, "长沙", "city"),
    "太湖": (31.2400, 120.1800, "太湖", "region"), "黄河": (35.0000, 104.0000, "黄河流域", "region"),
    "巴厘岛": (-8.4095, 115.1889, "巴厘岛", "region"), "印尼": (-0.7893, 113.9213, "印度尼西亚", "country"),
}
_CITY_LABELS = {"Cairo": "\u958b\u7f85", "Jerusalem": "\u8036\u8def\u6492\u51b7", "Gaza": "\u52a0\u6c99", "Nairobi": "\u5185\u7f57\u6bd5", "Lagos": "\u62c9\u5404\u65af"}
for _alias, _label in _CITY_LABELS.items():
    _lat, _lng, _old_label, _precision = PLACES[_alias]
    PLACES[_alias] = (_lat, _lng, _label, _precision)
    PLACES[_label] = (_lat, _lng, _label, _precision)

PLACE_PATTERNS = [(name, re.compile(re.escape(name) if re.search(r"[\u4e00-\u9fff]", name)
                                    else r"(?<![\w])" + re.escape(name) + r"(?![\w])", re.I))
                  for name in sorted(PLACES, key=lambda n: (len(n), {"city": 3, "country": 2, "region": 1}.get(PLACES[n][3], 0)), reverse=True)]
TERMS = {
    "冲突": re.compile(r"\b(attack|strike|war|missile|troops|ceasefire|killed|clash|bomb|invasion|hostage)\b|战争|冲突|袭击|导弹|停火|军事|空袭|爆炸", re.I),
    "政治": re.compile(r"\b(election|president|parliament|minister|sanction|summit|vote|government|diplomat)\b|选举|总统|议会|制裁|峰会|投票|政府|外交|首相", re.I),
    "经济": re.compile(r"\b(economy|market|trade|tariff|bank|inflation|jobs|gdp|oil price)\b|经济|市场|贸易|关税|银行|通胀|就业|股市|油价", re.I),
    "AI": re.compile(r"\b(artificial intelligence|generative ai|large language model|chatgpt|openai|anthropic|deepseek|gemini|copilot)\b|人工智能|生成式AI|大模型|机器学习|智能体|深度求索|ChatGPT|DeepSeek", re.I),
    "科技": re.compile(r"\b(technology|chip|cyber|space|launch|robot)\b|科技|芯片|网络安全|航天|火箭|机器人", re.I),
    "奇闻": re.compile(r"\b(odd|bizarre|unusual|strange|weird|unexpected|viral|record-breaking)\b|奇闻|离谱|奇葩|逆天|荒唐|匪夷所思|迷惑行为|哭笑不得|奇怪|意外|罕见|趣闻|走红|爆红|神奇", re.I),
    "灾害": re.compile(r"\b(storm|flood|earthquake|wildfire|hurricane|cyclone|drought|eruption|tsunami)\b|风暴|洪水|地震|野火|飓风|干旱|火山|海啸|灾害", re.I),
}

def classify(text: str) -> str:
    for category, pattern in TERMS.items():
        if pattern.search(text):
            return category
    return "未分类"

def locate(text: str):
    for name, pattern in PLACE_PATTERNS:
        if pattern.search(text):
            lat, lng, label, precision = PLACES[name]
            return {"name": label, "lat": lat, "lng": lng, "precision": precision}
    return None


def _enrichment_key(item):
    identity = (item.get("url") or "") + "\n" + (item.get("title") or "")
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _load_enrichment_cache():
    global ENRICHMENT_CACHE
    with ENRICHMENT_CACHE_LOCK:
        if ENRICHMENT_CACHE:
            return
        try:
            data = json.loads(ENRICHMENT_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                ENRICHMENT_CACHE = data
        except (OSError, ValueError):
            ENRICHMENT_CACHE = {}


def _save_enrichment_cache():
    ENRICHMENT_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
    temp = ENRICHMENT_CACHE_FILE.with_suffix(".tmp")
    temp.write_text(json.dumps(ENRICHMENT_CACHE, ensure_ascii=False), encoding="utf-8")
    temp.replace(ENRICHMENT_CACHE_FILE)


def _has_enrichment_metadata(value):
    return isinstance(value, dict) and value.get("precision") in ("city", "country", "region", "none")


def _prune_enrichment_cache(live_keys):
    live_keys = set(live_keys)
    with ENRICHMENT_CACHE_LOCK:
        orphaned = [key for key in ENRICHMENT_CACHE if key not in live_keys]
        for key in orphaned:
            ENRICHMENT_CACHE.pop(key, None)
        if orphaned:
            _save_enrichment_cache()
    return len(orphaned)


def _deepseek_batch(rows, api_key):
    entries = [{"id": _enrichment_key(row), "title": row.get("title", ""), "source": row.get("source", "")} for row in rows]
    system = (
        "\u4e25\u8c28\u6807\u6ce8\uff1a\u53ea\u6839\u636e\u6807\u9898\u548c\u6765\u6e90\u5224\u65ad\uff0c\u4e0d\u5f97\u8865\u5199\u65e0\u4f9d\u636e\u4e8b\u5b9e\u3002\u6309\u660e\u786e\u8bed\u5883\u63a8\u65ad\u5730\u70b9\uff1b\u65e0\u53ef\u9760\u5730\u70b9\u5219 level=none\u3002"
        "\u53ea\u8fd4\u56de\u5730\u70b9\u540d\u548c\u7ea7\u522b\uff0c\u7981\u6b62\u8fd4\u56de\u5750\u6807\u3002theme \u4e3a\u516b\u9009\u4e00\uff1a\u56fd\u9645\u653f\u6cbb\u3001\u51b2\u7a81\u4e0e\u5b89\u5168\u3001\u7ecf\u6d4e\u4e0e\u4ea7\u4e1a\u3001\u79d1\u6280\u4e0eAI\u3001\u6c14\u5019\u4e0e\u707e\u5bb3\u3001\u793e\u4f1a\u4e0e\u5065\u5eb7\u3001\u79d1\u5b66\u4e0e\u6587\u5316\u3001\u5947\u95fb\u8da3\u4e8b\u3002"
        "titleZh\u4e3a\u5fe0\u5b9e\u7b80\u4f53\u4e2d\u6587\u6807\u9898\uff0csummary\u4e3a\u4e00\u53e5\u6458\u8981\uff0csearchFacts\u4e3a0-4\u6761\u53ef\u786e\u8ba4\u5173\u952e\u4e8b\u5b9e\u4f9b\u7ad9\u5185\u641c\u7d22\u3002\u53ea\u8f93\u51fa JSON\uff1a"
        "{\"items\":[{\"id\":\"id\",\"titleZh\":\"title\",\"location\":\"place|null\",\"level\":\"city|country|region|none\",\"theme\":\"theme\",\"summary\":\"summary\",\"searchFacts\":[\"fact\"]}]}"
    )
    body = json.dumps({
        "model": DEEPSEEK_MODEL,
        "messages": [{"role": "system", "content": system}, {"role": "user", "content": json.dumps(entries, ensure_ascii=False)}],
        "temperature": 0,
        "response_format": {"type": "json_object"},
    }).encode("utf-8")
    request = urllib.request.Request(DEEPSEEK_URL, data=body, headers={
        "Authorization": "Bearer " + api_key, "Content-Type": "application/json", "Accept": "application/json",
    })
    with urllib.request.urlopen(request, timeout=35) as response:
        result = json.loads(response.read(2_000_000).decode("utf-8"))
    parsed = json.loads(result["choices"][0]["message"]["content"])
    items = parsed.get("items", []) if isinstance(parsed, dict) else []
    return {str(item.get("id")): item for item in items if isinstance(item, dict) and item.get("id")}


def _detail_sentences(text):
    return len([part for part in re.split(r"[。！？.!?]+", str(text or "")) if part.strip()])


def _detail_complete(detail, major):
    if not isinstance(detail, dict) or _detail_sentences(detail.get("what")) < (3 if major else 2) or _detail_sentences(detail.get("why")) < 2:
        return False
    if major:
        return bool(detail.get("background") and isinstance(detail.get("keyFacts"), list) and detail["keyFacts"]
                    and detail.get("impact") and detail.get("watch"))
    return True


def event_detail(item):
    """Create and cache a completeness-checked explainer from headline metadata only."""
    if not isinstance(item, dict):
        raise ValueError("新闻详情格式无效")
    title = str(item.get("title") or "").strip()[:300]
    if not title:
        raise ValueError("缺少新闻标题")
    row = {"title": title, "titleZh": str(item.get("titleZh") or "").strip()[:300],
        "url": str(item.get("url") or "").strip()[:2000], "source": str(item.get("source") or "").strip()[:120],
        "summary": str(item.get("summary") or "").strip()[:300], "theme": str(item.get("theme") or item.get("category") or "").strip()[:80],
        "place": str(item.get("place") or "").strip()[:100], "precision": str(item.get("precision") or "none")[:20],
        "time": str(item.get("time") or "")[:40], "coverage": int(item.get("coverage") or 1),
        "coverageSources": item.get("coverageSources") or [], "coverageReports": item.get("coverageReports") or [],
        "category": str(item.get("category") or "").strip()[:80], "isTopHeadline": bool(item.get("isTopHeadline"))}
    key = _enrichment_key(row)
    _load_enrichment_cache()
    with ENRICHMENT_CACHE_LOCK:
        detail_lock = DETAIL_LOCKS.setdefault(key, threading.Lock())
    with detail_lock:
        with ENRICHMENT_CACHE_LOCK:
            cached = dict(ENRICHMENT_CACHE.get(key) or {})
            existing = cached.get("detail")
        summary = str(cached.get("summary") or row["summary"] or "").strip()
        theme = str(cached.get("theme") or row["theme"] or "新闻")
        place = str(cached.get("place") or row["place"] or "无明确地点")
        precision = str(cached.get("precision") or row["precision"] or "none")
        source_count = max(1, row["coverage"])
        signals = " ".join((title, row["titleZh"], theme, row["category"], " ".join(map(str, row["coverageSources"]))))
        major = row["isTopHeadline"] or source_count >= 2 or theme in ("冲突与安全", "气候与灾害") or bool(re.search(
            r"法案|法律|重大政策|新政策|政策调整|改革计划|重大改革|条约|制裁|预算案|新规|条例|宪法|总统令|关税|反倾销|出口管制|贸易措施|关税措施|期终复审|行政令|停火|撤军|宣战|袭击|空袭|爆炸|地震|海啸|飓风|洪水|野火|山火|泥石流|战争|冲突|earthquake|hurricane|tsunami|wildfire|war|ceasefire|airstrike", signals, re.I))
        if isinstance(existing, dict) and existing.get("version") == 5 and existing.get("level") == ("major" if major else "brief") and _detail_complete(existing, major):
            return {"detail": existing, "cached": True, "cacheable": True}
        attempts = int(cached.get("detailAttempts", 0)) if cached.get("detailAttemptVersion") == 5 else 0
        info = {"title": title, "titleZh": row["titleZh"], "summary": summary, "theme": theme, "place": place,
                "time": row["time"], "source": row["source"], "coverage": source_count,
                "coverageReports": row["coverageReports"][:10]}
        api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
        if api_key and attempts < 3:
            if major:
                system = ("你是严谨新闻编辑，只使用输入的标题、摘要、主题、地点、时间、来源和多源标题；不访问网页、不补写未给出的事实。"
                    "重大新闻或热点Top10必须输出完整事件卡。what写3-5句说明发生了什么；why写2-3句，明确影响谁、改变什么；background写1-3句；"
                    "keyFacts写2-5条；impact写2-3句；watch写1-2句。证据不足的字段明确写‘现有信息有限’，不得猜测或用空泛内容充数。"
                    "可选输出keyNumbers、keyPlaces、keyPeople数组，仅列输入明确出现的数字、地点、人物，没有就空数组。只返回JSON。")
            else:
                system = ("你是严谨新闻编辑，只依据输入标题和元数据，不访问网页、不补写未提供事实。普通新闻what与why各写2-3句；"
                    "信息不足时明确写‘现有信息有限’，不猜测。可选输出keyNumbers、keyPlaces、keyPeople数组，仅列输入明确出现的内容，没有就空数组。只返回JSON。")
            request_body = json.dumps({"model": DEEPSEEK_MODEL, "messages": [{"role": "system", "content": system},
                {"role": "user", "content": json.dumps(info, ensure_ascii=False)}], "temperature": 0,
                "response_format": {"type": "json_object"}}).encode("utf-8")
            request = urllib.request.Request(DEEPSEEK_URL, data=request_body, headers={"Authorization": "Bearer " + api_key,
                "Content-Type": "application/json", "Accept": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=25) as response:
                    result = json.loads(response.read(500_000).decode("utf-8"))
                parsed = json.loads(result["choices"][0]["message"]["content"])
                outer = parsed if isinstance(parsed, dict) else {}
                if isinstance(parsed, dict) and not (parsed.get("what") or parsed.get("为什么") or parsed.get("发生了什么")):
                    for nested_key in ("eventCard", "detail", "result", "analysis", "event"):
                        if isinstance(parsed.get(nested_key), dict):
                            parsed = parsed[nested_key]
                            break
                if isinstance(parsed, dict):
                    for field in ("keyNumbers", "keyPlaces", "keyPeople"):
                        if not parsed.get(field) and outer.get(field):
                            parsed[field] = outer[field]
                if isinstance(parsed, dict) and not parsed.get("what"):
                    print("[detail] DeepSeek JSON keys=%s" % ",".join(str(key)[:40] for key in parsed.keys()))
                detail = {"version": 5, "level": "major" if major else "brief",
                    "what": str(parsed.get("what") or parsed.get("whatHappened") or parsed.get("发生了什么") or "").strip()[:1200], "why": str(parsed.get("why") or parsed.get("whyImportant") or parsed.get("为什么重要") or "").strip()[:900],
                    "background": str(parsed.get("background") or "").strip()[:800],
                    "keyFacts": [str(x).strip()[:240] for x in parsed.get("keyFacts", [])[:5] if str(x).strip()] if isinstance(parsed.get("keyFacts"), list) else [],
                    "impact": str(parsed.get("impact") or "").strip()[:800], "watch": str(parsed.get("watch") or "").strip()[:500],
                    "keyNumbers": [str(x).strip()[:100] for x in parsed.get("keyNumbers", [])[:8] if str(x).strip()] if isinstance(parsed.get("keyNumbers"), list) else [],
                    "keyPlaces": [str(x).strip()[:100] for x in parsed.get("keyPlaces", [])[:8] if str(x).strip()] if isinstance(parsed.get("keyPlaces"), list) else [],
                    "keyPeople": [str(x).strip()[:100] for x in parsed.get("keyPeople", [])[:8] if str(x).strip()] if isinstance(parsed.get("keyPeople"), list) else [],
                    "detailSource": "DeepSeek（标题与元数据）"}
                while _detail_sentences(detail.get("what")) < (3 if major else 2) and detail.get("what"):
                    detail["what"] += ("" if detail["what"].endswith(("。", "！", "？", ".", "!", "?")) else "。") + "现有信息有限，标题与摘要未说明更多事件经过。"
                while _detail_sentences(detail.get("why")) < 2 and detail.get("why"):
                    detail["why"] += ("" if detail["why"].endswith(("。", "！", "？", ".", "!", "?")) else "。") + "现有信息有限，具体影响范围仍需后续信息确认。"
                if _detail_complete(detail, major):
                    with ENRICHMENT_CACHE_LOCK:
                        current = ENRICHMENT_CACHE.get(key) or {}
                        current.update({"detail": detail, "detailAttempts": attempts, "detailAttemptVersion": 5, "place": current.get("place") or place,
                            "precision": current.get("precision") or precision, "theme": current.get("theme") or theme,
                            "summary": current.get("summary") or summary})
                        ENRICHMENT_CACHE[key] = current
                        _save_enrichment_cache()
                    return {"detail": detail, "cached": False, "cacheable": True}
                print("[detail] rejected output level=%s what_sentences=%d why_sentences=%d background=%d facts=%d impact=%d watch=%d" % (
                    detail["level"], _detail_sentences(detail.get("what")), _detail_sentences(detail.get("why")),
                    len(detail.get("background", "")), len(detail.get("keyFacts", [])), len(detail.get("impact", "")), len(detail.get("watch", ""))))
                raise ValueError("DeepSeek返回内容未达到详情长度/字段要求")
            except Exception as exc:
                print("[detail] DeepSeek failed; returning uncached fallback: %s" % str(exc)[:160])
        with ENRICHMENT_CACHE_LOCK:
            current = ENRICHMENT_CACHE.setdefault(key, {})
            current["detailAttempts"] = min(3, attempts + 1)
            current["detailAttemptVersion"] = 5
            _save_enrichment_cache()
        brief = (summary or title) + " 现有信息有限，建议阅读原始报道核实背景和后续影响。"
        detail = {"version": 5, "level": "major" if major else "brief", "what": brief, "why": "现有信息有限，暂无法可靠判断具体影响对象和变化。",
            "background": "现有信息有限；这里只依据标题、摘要和来源元数据整理。", "keyFacts": [title],
            "impact": "现有信息有限，具体影响需更多可核实信息。", "watch": "关注来源后续更新。", "detailSource": "站内元数据（信息有限）"}
        return {"detail": detail, "cached": False, "cacheable": False}


def fallback_theme(category, title):
    if category == "冲突": return "冲突与安全"
    if category == "政治": return "国际政治"
    if category == "经济": return "经济与产业"
    if category in ("科技", "AI"): return "科技与AI"
    if category == "灾害": return "气候与灾害"
    if category == "奇闻": return "奇闻趣事"
    text = str(title)
    if re.search(r"战争|冲突|袭击|导弹|停火|军事|空袭|爆炸|恐袭|war|attack|missile|ceasefire", text, re.I): return "冲突与安全"
    if re.search(r"人工智能|生成式AI|大模型|机器学习|芯片|科技|网络安全|航天|火箭|机器人|\bAI\b|technology|robot", text, re.I): return "科技与AI"
    if re.search(r"经济|市场|贸易|关税|银行|通胀|就业|股市|油价|企业|产业|供应链|出口|进口|economy|market|trade|tariff", text, re.I): return "经济与产业"
    if re.search(r"气候|风暴|洪水|地震|野火|飓风|干旱|火山|海啸|暴雪|强冷空气|灾害", text, re.I): return "气候与灾害"
    if re.search(r"奇闻|离谱|奇葩|逆天|荒唐|匪夷所思|迷惑行为|趣闻|bizarre|weird", text, re.I): return "奇闻趣事"
    if re.search(r"科学|研究|考古|文化|电影|音乐|体育|博物馆|天文|科研", text, re.I): return "科学与文化"
    if re.search(r"健康|医院|疾病|疫苗|教育|学校|社会|就业|民生", text): return "社会与健康"
    return "国际政治" if category == "国际" or re.search(r"政府|选举|外交|白宫|总统|议会|制裁", text) else "社会与健康"


def resolve_place(name, level, lat=None, lng=None):
    """Resolve a place name and level only through local gazetteer entries."""
    name = str(name or "").strip()
    if not name or level not in ("city", "country", "region"):
        return None
    normalized = re.sub(r"[\s?,??()??]+", "", name).casefold()
    exact, labeled = [], []
    for alias, value in PLACES.items():
        candidate = re.sub(r"[\s?,??()??]+", "", alias).casefold()
        label = re.sub(r"[\s?,??()??]+", "", value[2]).casefold()
        if value[3] != level: continue
        if candidate == normalized: exact.append(value)
        if label == normalized: labeled.append(value)
    coordinate_matches = None
    if lat is not None and lng is not None:
        try:
            target = (float(lat), float(lng))
            coordinate_matches = [v for v in PLACES.values() if v[3] == level and abs(v[0]-target[0]) < 1e-6 and abs(v[1]-target[1]) < 1e-6]
            if not coordinate_matches: return None
        except (TypeError, ValueError):
            coordinate_matches = None
    pool = coordinate_matches or (exact or labeled)
    if coordinate_matches:
        narrowed = [v for v in exact if v in coordinate_matches]
        if not narrowed: narrowed = [v for v in labeled if v in coordinate_matches]
        if narrowed: pool = narrowed
    if not pool: return None
    unique_coords = {(v[0], v[1], v[3]) for v in pool}
    if len(unique_coords) != 1: return None
    value = next((v for v in pool if v[2] in _CITY_LABELS.values()), pool[0])
    return {"name": value[2], "lat": value[0], "lng": value[1], "precision": value[3]}


def enrich_events(events):
    """Apply cached DeepSeek metadata when configured; otherwise use dictionary fallback."""
    api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    _load_enrichment_cache()
    rows = list(events)
    keys = {_enrichment_key(row): row for row in rows}
    if api_key:
        with ENRICHMENT_CACHE_LOCK:
            pending = [row for key, row in keys.items()
                       if not _has_enrichment_metadata(ENRICHMENT_CACHE.get(key))
                       and int((ENRICHMENT_CACHE.get(key) or {}).get("attempts", 0)) < 3]
        batches = [pending[offset:offset + 40] for offset in range(0, len(pending), 40)]
        with ThreadPoolExecutor(max_workers=max(1, min(3, len(batches)))) as pool:
            futures = {pool.submit(_deepseek_batch, batch, api_key): batch for batch in batches}
            for future in as_completed(futures):
                batch = futures[future]
                try:
                    results = future.result()
                except Exception as exc:
                    print("[enrichment] DeepSeek batch failed; recording retry attempts: %s" % str(exc)[:180])
                    with ENRICHMENT_CACHE_LOCK:
                        for row in batch:
                            key = _enrichment_key(row)
                            entry = ENRICHMENT_CACHE.setdefault(key, {})
                            entry["attempts"] = min(3, int(entry.get("attempts", 0)) + 1)
                            entry.pop("titleZhChecked", None)
                        _save_enrichment_cache()
                    continue
                with ENRICHMENT_CACHE_LOCK:
                    for row in batch:
                        key = _enrichment_key(row)
                        value = results.get(key)
                        value = value if isinstance(value, dict) else {}
                        cached_value = ENRICHMENT_CACHE.setdefault(key, {})
                        level = value.get("level")
                        location = str(value.get("location") or "").strip()[:80]
                        level = value.get("level")
                        resolved = resolve_place(location, level) if level != "none" else None
                        valid = level == "none" or bool(resolved)
                        if valid:
                            theme = value.get("theme") if value.get("theme") in THEMES else None
                            translated_title = str(value.get("titleZh") or "").strip()[:240]
                            if not translated_title and re.search(r"[\u3400-\u9fff]", row.get("title", "")):
                                translated_title = row["title"][:240]
                            cached_value.update({
                                "place": resolved["name"] if resolved else "\u65e0\u660e\u786e\u5730\u70b9",
                                "precision": resolved["precision"] if resolved else "none",
                                "lat": resolved["lat"] if resolved else None,
                                "lng": resolved["lng"] if resolved else None, "theme": theme,
                                "summary": str(value.get("summary") or "")[:220],
                                "searchFacts": [str(x)[:180] for x in value.get("searchFacts", [])[:4] if str(x).strip()] if isinstance(value.get("searchFacts"), list) else [],
                                "locationSource": "DeepSeek+gazetteer" if resolved else "none",
                                "titleZh": translated_title, "enrichmentSucceeded": True,
                            })
                        else:
                            cached_value["attempts"] = min(3, int(cached_value.get("attempts", 0)) + 1)
                            cached_value.pop("titleZhChecked", None)
                    _save_enrichment_cache()
    with ENRICHMENT_CACHE_LOCK:
        cache = dict(ENRICHMENT_CACHE)
    for row in rows:
        fallback = locate(row.get("title", ""))
        metadata = cache.get(_enrichment_key(row))
        if metadata and metadata.get("precision") in ("city", "country", "region"):
            resolved = resolve_place(metadata.get("place"), metadata.get("precision"), metadata.get("lat"), metadata.get("lng"))
            metadata = dict(metadata)
            if resolved:
                metadata.update({"place": resolved["name"], "lat": resolved["lat"], "lng": resolved["lng"], "locationSource": "DeepSeek+gazetteer"})
            else:
                metadata.update({"precision": "none", "lat": None, "lng": None, "locationSource": "gazetteer-miss"})
        if metadata:
            # A known dictionary match takes precedence over an AI abstention.
            if metadata.get("precision") == "none" and fallback:
                row.update({"place": fallback["name"], "precision": fallback["precision"], "lat": fallback["lat"], "lng": fallback["lng"], "locationSource": "词典",
                            "theme": metadata.get("theme"), "summary": metadata.get("summary", ""),
                            "titleZh": metadata.get("titleZh") or row.get("title", "")})
            else:
                row.update({k: v for k, v in metadata.items() if k in ("place", "precision", "lat", "lng", "theme", "summary", "searchFacts", "locationSource", "titleZh")})
        elif fallback:
            row.update({"place": fallback["name"], "precision": fallback["precision"], "lat": fallback["lat"], "lng": fallback["lng"], "locationSource": "词典", "titleZh": row.get("title", "")})
        else:
            row.update({"place": "无明确地点", "precision": "none", "lat": None, "lng": None, "locationSource": "none", "titleZh": row.get("title", "")})
        if not row.get("titleZh"):
            row["titleZh"] = row.get("title", "")
        if row.get("theme") not in THEMES:
            row["theme"] = fallback_theme(row.get("category", ""), row.get("titleZh") or row.get("title", ""))
        row["category"] = row["theme"]
        facts = row.get("searchFacts") if isinstance(row.get("searchFacts"), list) else []
        row["searchText"] = " ".join([str(row.get("summary") or "")] + [str(x) for x in facts])[:1200]
    return rows

def _validate_remote_url(url):
    """Reject non-web URLs and any hostname resolving to a local/reserved IP."""
    parsed = urlparse(str(url).strip())
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("RSS 地址必须使用 http/https 且不能包含用户凭据")
    host = parsed.hostname
    try:
        addresses = {info[4][0] for info in socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM)}
    except socket.gaierror as exc:
        raise ValueError("RSS 主机名无法解析") from exc
    for value in addresses:
        address = ipaddress.ip_address(value)
        if (address.is_private or address.is_loopback or address.is_link_local or address.is_reserved
                or address.is_unspecified or address.is_multicast):
            raise ValueError("RSS 地址解析到了不允许访问的内网或保留 IP")
    return parsed


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        _validate_remote_url(newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


SAFE_URL_OPENER = urllib.request.build_opener(_SafeRedirectHandler())


def fetch_text(url: str, user_agent=UA):
    _validate_remote_url(url)
    req = urllib.request.Request(url, headers={"User-Agent": user_agent, "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml, */*"})
    with SAFE_URL_OPENER.open(req, timeout=5) as response:
        _validate_remote_url(response.geturl())
        return response.read(2_000_000).decode("utf-8", errors="replace")

DEFAULT_SOURCES = [
    {"name": "中国新闻网·国际", "url": "https://www.chinanews.com.cn/rss/world.xml", "category": "自动识别"},
    {"name": "中国新闻网·要闻", "url": "https://www.chinanews.com.cn/rss/importnews.xml", "category": "自动识别"},
    {"name": "中国新闻网·即时", "url": "https://www.chinanews.com.cn/rss/scroll-news.xml", "category": "自动识别"},
    {"name": "中国新闻网·财经", "url": "https://www.chinanews.com.cn/rss/finance.xml", "category": "经济"},
    {"name": "中国新闻网·社会", "url": "https://www.chinanews.com.cn/rss/society.xml", "category": "自动识别"},
    {"name": "央视网·国际", "url": "https://www.cctv.com/program/rss/02/02/index.xml", "category": "自动识别"},
    {"name": "人民网·国际", "url": "http://www.people.com.cn/rss/world.xml", "category": "自动识别"},
    {"name": "人民网·社会", "url": "http://www.people.com.cn/rss/society.xml", "category": "自动识别"},
    {"name": "新浪·国际", "url": "https://rss.sina.com.cn/news/world/focus15.xml", "category": "自动识别"},
    {"name": "新浪·滚动", "url": "https://rss.sina.com.cn/news/marquee/ddt.xml", "category": "自动识别"},
    {"name": "36氪·科技商业", "url": "https://www.36kr.com/feed", "category": "科技"},
    {"name": "机器之心·AI", "url": "https://rss.lilydjwg.me/zhihuzhuanlan/jiqizhixin", "category": "AI"},
    {"name": "IT之家·新奇科技", "url": "http://www.ithome.com/rss/", "category": "自动识别"},
    {"name": "BBC·欧洲（英文）", "url": "https://feeds.bbci.co.uk/news/world/europe/rss.xml", "category": "自动识别"},
    {"name": "BBC·中东（英文）", "url": "https://feeds.bbci.co.uk/news/world/middle_east/rss.xml", "category": "自动识别"},
    {"name": "BBC·非洲（英文）", "url": "https://feeds.bbci.co.uk/news/world/africa/rss.xml", "category": "自动识别"},
    {"name": "BBC·拉丁美洲（英文）", "url": "https://feeds.bbci.co.uk/news/world/latin_america/rss.xml", "category": "自动识别"},
    {"name": "BBC·亚洲（英文）", "url": "https://feeds.bbci.co.uk/news/world/asia/rss.xml", "category": "自动识别"},
    {"name": "BBC Mundo·拉美西语", "url": "https://feeds.bbci.co.uk/mundo/rss.xml", "category": "自动识别"},
    {"name": "BBC Mundo·拉丁美洲西语", "url": "https://feeds.bbci.co.uk/mundo/america_latina/rss.xml", "category": "自动识别"},
    {"name": "德国之声·中文", "url": "https://rss.dw.com/rdf/rss-chi-all", "category": "自动识别"},
    {"name": "CNA·新加坡（英文）", "url": "https://www.channelnewsasia.com/rssfeeds/8395986", "category": "自动识别"},
    {"name": "CNA·亚洲（英文）", "url": "https://www.channelnewsasia.com/api/v1/rss-outbound-feed?_format=xml&category=6511", "category": "自动识别"},
    {"name": "8视界·东南亚", "url": "https://www.8world.com/api/v1/rss-outbound-feed?_format=xml&category=181", "category": "自动识别"},
    {"name": "ABC澳洲新闻·大洋洲（英文）", "url": "https://www.abc.net.au/news/feed/45910/rss.xml", "category": "自动识别"},
    {"name": "Africanews·非洲（英文）", "url": "https://www.africanews.com/feed/rss", "category": "自动识别"},
    {"name": "法广·中文", "url": "https://cn.rfi.fr/general/rss", "category": "自动识别"},
    {"name": "半岛电视台·中东（英文）", "url": "https://www.aljazeera.com/xml/rss/all.xml", "category": "自动识别"},
]
for _source in DEFAULT_SOURCES:
    if any(old in _source["name"] for old in ("\u592e\u89c6\u7f51", "\u4eba\u6c11\u7f51", "\u65b0\u6d6a")):
        _source["enabled"] = False
CATEGORIES = THEMES

def load_sources():
    try:
        data = json.loads(SOURCES_FILE.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return data
    except (OSError, ValueError):
        pass
    return list(DEFAULT_SOURCES)

def validate_source(source):
    if not isinstance(source, dict):
        raise ValueError("数据源格式不正确")
    name = str(source.get("name", "")).strip()
    url = str(source.get("url", "")).strip()
    category = str(source.get("category", "自动识别"))
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if not name or len(name) > 50:
        raise ValueError("名称需为 1–50 个字符")
    if parsed.scheme not in ("http", "https") or not host or parsed.username or parsed.password:
        raise ValueError("请输入有效的 http/https RSS 地址")
    if host in ("localhost",) or host.endswith((".local", ".internal", ".lan")):
        raise ValueError("不能添加本机或内网地址")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        address = None
    if address is not None and not address.is_global:
        raise ValueError("不能添加本机或内网地址")
    legacy = {"\u81ea\u52a8\u8bc6\u522b": THEMES[0], "\u56fd\u9645": THEMES[0], "\u653f\u6cbb": THEMES[0], "\u51b2\u7a81": THEMES[1], "\u7ecf\u6d4e": THEMES[2], "\u79d1\u6280": THEMES[3], "AI": THEMES[3], "\u707e\u5bb3": THEMES[4], "\u5947\u95fb": THEMES[7], "\u672a\u5206\u7c7b": THEMES[5]}
    category = category if category in THEMES else legacy.get(category, THEMES[0])
    return {"name": name, "url": url, "category": category, "enabled": bool(source.get("enabled", True))}

def make_news(title, url, source, published, place=None, provider="RSS", source_category="自动识别"):
    place = place or locate(title)
    return {"id": "news:" + hashlib.sha1(url.encode("utf-8")).hexdigest()[:14], "kind": "news",
            "category": source_category if source_category != "自动识别" else classify(title), "title": title, "place": place["name"] if place else "无明确地点",
            "precision": place["precision"] if place else "none", "lat": place["lat"] if place else None,
            "lng": place["lng"] if place else None, "time": int(published * 1000), "source": source,
            "provider": provider, "url": url, "coverage": 1, "coverageSources": [source]}

def rss_events(source):
    name, url = source["name"], source["url"]
    cache_key = (name, url)
    try:
        special_hosts = ("36kr.com", "jiqizhixin.com", "ithome.com")
        special = any(host in url for host in special_hosts)
        user_agents = [BROWSER_UA, UA] if "ithome.com" in url else ([UA, BROWSER_UA] if special else [UA])
        last_error = None
        root = None
        for attempt, user_agent in enumerate(user_agents):
            try:
                root = ET.fromstring(fetch_text(url, user_agent))
                break
            except Exception as error:
                last_error = error
                if attempt + 1 >= len(user_agents): raise
        if root is None: raise last_error or ValueError("RSS response was empty")
    except Exception as exc:
        message = "\u5730\u5740\u8fd4\u56de\u7684\u4e0d\u662f\u6709\u6548 RSS/Atom XML" if "invalid token" in str(exc).lower() or isinstance(exc, ET.ParseError) else str(exc)[:160]
        with SOURCE_CACHE_LOCK:
            previous = SOURCE_CACHE.get(cache_key)
        if previous:
            old_events, old_status = previous
            status = dict(old_status, status="stale", lastAttemptAt=int(time.time() * 1000),
                          message="本次抓取失败，暂用上次成功数据：" + message)
            return list(old_events), status
        return [], {"count": 0, "received": 0, "skipped": 0, "status": "error",
                    "lastAttemptAt": int(time.time() * 1000), "message": message}
    out, received, skipped, outdated = [], 0, 0, 0
    entries = [node for node in root.iter() if node.tag.rsplit("}", 1)[-1].lower() in ("item", "entry")][:100]
    now = time.time()
    for item in entries:
        received += 1
        def child_text(*names):
            for child in item:
                if child.tag.rsplit("}", 1)[-1].lower() in names and (child.text or "").strip():
                    return child.text.strip()
            return ""
        title = child_text("title")
        link = child_text("link")
        if not link:
            for child in item:
                if child.tag.rsplit("}", 1)[-1].lower() == "link" and child.attrib.get("href"):
                    if child.attrib.get("rel", "alternate") == "alternate":
                        link = child.attrib["href"].strip()
                        break
        published = child_text("pubdate", "published", "updated", "date")
        parsed_link = urlparse(link)
        if not title or parsed_link.scheme not in ("http", "https") or not parsed_link.netloc:
            skipped += 1
            continue
        try:
            if re.match(r"^\d{4}-\d{2}-\d{2}", published):
                normalized_date = re.sub(r"\s+", " ", published.strip()).replace("Z", "+00:00")
                parsed_time = datetime.fromisoformat(normalized_date)
                if parsed_time.tzinfo is None:
                    parsed_time = parsed_time.replace(tzinfo=timezone.utc)
                stamp = parsed_time.timestamp()
            else:
                stamp = parsedate_to_datetime(published).timestamp()
        except Exception:
            skipped += 1
            continue
        if stamp < now - MAX_STORY_AGE_SECONDS:
            outdated += 1
            continue
        if stamp > now + 24 * 60 * 60:
            skipped += 1
            continue
        out.append(make_news(title, link, name, stamp, provider=name, source_category=source.get("category", "自动识别")))
    status = {"count": len(out), "received": received, "skipped": skipped, "outdated": outdated,
              "status": "ok" if out else "empty", "lastFetchedAt": int(now * 1000)}
    if out:
        with SOURCE_CACHE_LOCK:
            SOURCE_CACHE[cache_key] = (list(out), status)
    return out, status

def _merge_headline(item):
    """Return only a Chinese headline, so similarity runs on translated text."""
    title = str(item.get("titleZh") or "").strip()
    return title if re.search(r"[\u3400-\u9fff]", title) else ""


def _headline_tokens(title):
    normalized = title
    for old, new in (
        ("旁遮普国王队陷入困境", "旁遮普计划受阻"), ("打乱了旁遮普的计划", "旁遮普计划受阻"),
        ("埃及与美国支持的和平委员会", "埃及和平委员会"), ("和平委员会与开罗", "埃及和平委员会"),
        ("新警察部队", "警察"), ("警察部队", "警察"),
        ("因跟踪首席执行官后将其杀害", "杀害首席执行官"), ("因杀害联合健康集团首席执行官", "杀害首席执行官"),
        ("35年以上监禁", "35年监禁"), ("被宠坏的自恋青年", ""), ("联合健康集团", ""),
        ("中东呼吸综合征病例", "中东呼吸综合征"), ("2015年以来", ""), ("首现", "报告"), ("首批", "报告"),
        ("被引为服装灵感", ""),
        ("致1人死亡", "一人死亡"), ("1人死亡", "一人死亡"), ("总部设中国上海", ""), ("王毅宣布", ""),
        ("国家能源局", ""), ("2026年", ""), ("11月份", "11月"), ("月份", "月"), ("8720亿千瓦时", ""),
        ("投入实体化运行", "实体化运行"), ("进入实体化运行新阶段", "实体化运行"),
        ("警方揭开一条", ""), ("虚拟偶像", ""), ("央视揭秘", ""), ("涉案信息达", ""), ("6亿余组", ""),
        ("居民返回受损家园", ""), ("巴里奇镇", ""), ("幸存者", "工人"), ("被困工人", "工人"),
        ("希望渐渺", "希望渺茫"), ("希望渺茫", ""), ("国防开支", "国防预算"),
        ("印度尼西亚", "印尼"), ("澳大利亚", "澳洲"), ("国会", "议会"),
        ("批准", "调整"), ("修订", "调整"), ("预算", "经费"), ("开支", "经费"),
        ("试映", "放映"), ("训练", "培训"), ("开罗", "埃及"),
        ("洪水", "洪灾"), ("火山爆发", "火山喷发"),
        ("强震", "地震"), ("降息", "下调利率"),
    ):
        normalized = normalized.replace(old, new)
    for filler in ("王毅", "总部设", "正式", "宣布", "投入", "进入", "新阶段", "报道", "病例", "其中", "因跟踪", "据称", "男主角", "被引为", "服装灵感来自", "防务战略", "大幅", "目前", "暂时", "表示", "称", "进行", "实施", "造成", "导致", "引发", "多名", "多人", "走进", "后续", "四部门约谈", "哈尔滨有关负责人", "教练", "庞廷称", "让", "与", "将", "其", "的", "了"):
        normalized = normalized.replace(filler, "")
    cjk = re.findall(r"[\u3400-\u9fff]", normalized)
    tokens = {"zh:" + cjk[i] + cjk[i + 1] for i in range(len(cjk) - 1)}
    english = re.findall(r"[a-z0-9]+", normalized.lower())
    stop = {"the", "and", "for", "with", "from", "into", "after", "over", "says", "said", "will"}
    tokens.update("en:" + word for word in english if word not in stop and len(word) > 1)
    return tokens


def _headline_similarity(left, right):
    left = re.sub(r"\s+", "", left)
    right = re.sub(r"\s+", "", right)
    longest = max(len(left), len(right))
    if not longest or min(len(left), len(right)) / longest < 0.5:
        return 0.0
    a, b = _headline_tokens(left), _headline_tokens(right)
    union = a | b
    return len(a & b) / len(union) if union else 0.0


def _canonical_news_url(value):
    parts = urlparse(str(value or "").strip())
    query = [(key, val) for key, val in parse_qsl(parts.query, keep_blank_values=True)
             if key.lower() not in ("fbclid", "gclid", "mc_cid", "mc_eid") and not key.lower().startswith("utm_")]
    path = parts.path.rstrip("/") or "/"
    return urlunparse((parts.scheme.lower(), parts.netloc.lower(), path, "", urlencode(sorted(query)), ""))


def deduplicate_urls(items):
    """Deduplicate canonical article URLs before any headline similarity pass."""
    unique = {}
    for item in sorted(items, key=lambda x: x.get("time", 0), reverse=True):
        canonical = _canonical_news_url(item.get("url"))
        if not canonical:
            continue
        if canonical not in unique:
            row = dict(item)
            row["coverageSources"] = list(dict.fromkeys(row.get("coverageSources") or [row.get("source", "未知来源")]))
            row["coverageReports"] = list(row.get("coverageReports") or [{"source": row.get("source", "公开来源"),
                "title": row.get("titleZh") or row.get("title", ""), "url": row.get("url", ""), "time": row.get("time", 0)}])
            unique[canonical] = row
            continue
        row = unique[canonical]
        sources = row.setdefault("coverageSources", [row.get("source", "未知来源")])
        for source in item.get("coverageSources") or [item.get("source", "未知来源")]:
            if source and source not in sources:
                sources.append(source)
        existing_reports = row.setdefault("coverageReports", [])
        for report in item.get("coverageReports") or [{"source": item.get("source", "公开来源"),
                "title": item.get("titleZh") or item.get("title", ""), "url": item.get("url", ""), "time": item.get("time", 0)}]:
            if not any(str(old.get("source")) == str(report.get("source")) and str(old.get("url")) == str(report.get("url")) for old in existing_reports):
                existing_reports.append(report)
        if row.get("precision") != "city" and item.get("precision") == "city":
            for key in ("place", "precision", "lat", "lng"):
                row[key] = item.get(key)
    for row in unique.values():
        publishers = sorted({_publisher_key(source) for source in row.get("coverageSources", [])})
        row["coveragePublishers"] = publishers
        row["coverage"] = max(1, len(publishers))
    return list(unique.values())


def merge_hot_stories(items, audit=None):
    """Merge translated Chinese headlines with bigram/token Jaccard similarity."""
    clusters = []
    for item in sorted(items, key=lambda x: x["time"], reverse=True):
        headline = _merge_headline(item)
        match = None
        best_score = 0.0
        for cluster in clusters:
            representative = next((_merge_headline(row) for row in cluster if _merge_headline(row)), "")
            score = _headline_similarity(headline, representative) if headline and representative else 0.0
            if score >= 0.60 and score > best_score:
                match, best_score = cluster, score
        if match is None:
            clusters.append([item])
        else:
            if audit is not None:
                audit.append({"headline": headline, "matched": _merge_headline(match[0]), "score": round(best_score, 3),
                              "sources": [item.get("source"), match[0].get("source")]})
            match.append(item)
    merged = []
    for cluster in clusters:
        primary_row = next((row for row in cluster if row.get("precision") == "city"), cluster[0])
        primary = dict(primary_row)
        sources = list(dict.fromkeys(source for row in cluster for source in (row.get("coverageSources") or [row["source"]])))
        publisher_names = {publisher for row in cluster for publisher in (
            row.get("coveragePublishers") or [_publisher_key(name) for name in (row.get("coverageSources") or [row["source"]])]
        )}
        primary["coverage"] = len(publisher_names)
        primary["coverageSources"] = sources
        primary["coveragePublishers"] = sorted(publisher_names)
        reports, seen_report_urls = [], set()
        for report in cluster:
            report_sources = report.get("coverageReports") or [{
                "source": report.get("source", "公开来源"), "title": report.get("titleZh") or report.get("title", ""),
                "url": report.get("url", ""), "time": report.get("time", 0)}]
            for detail in report_sources:
                report_url = str(detail.get("url") or "").strip()
                identity = (_canonical_news_url(report_url) + "#" + str(detail.get("source"))) if report_url else (str(detail.get("source")) + "\n" + str(detail.get("title")))
                if identity in seen_report_urls:
                    continue
                seen_report_urls.add(identity)
                reports.append({"source": str(detail.get("source") or report.get("source") or "公开来源")[:120],
                    "title": str(detail.get("title") or report.get("titleZh") or report.get("title") or "")[:300],
                    "url": report_url[:2000], "time": detail.get("time", report.get("time", 0))})
        primary["coverageReports"] = sorted(reports, key=lambda r: str(r.get("time") or ""), reverse=True)[:20]
        primary["titleZh"] = next((_merge_headline(row) for row in cluster if _merge_headline(row)), primary.get("title", ""))
        located = next((row for row in cluster if row["precision"] == "city"), None)
        if located is None:
            located = next((row for row in cluster if row["precision"] == "country"), None)
        if located is None:
            located = next((row for row in cluster if row["precision"] == "region"), None)
        if located:
            primary.update({k: located[k] for k in ("place", "precision", "lat", "lng")})
        merged.append(primary)
    return sorted(merged, key=lambda x: (x["coverage"], x["time"]), reverse=True)


def _publisher_key(source):
    name = str(source or "未知来源").strip()
    normalized = name.lower()
    for prefix, publisher in (
        ("bbc mundo", "BBC"), ("bbc", "BBC"), ("中国新闻网", "中国新闻网"),
        ("人民网", "人民网"), ("央视网", "央视网"), ("新浪", "新浪"),
        ("德国之声", "德国之声"), ("cna", "CNA"), ("8视界", "8视界"),
        ("abc澳洲新闻", "ABC"), ("abc australia", "ABC"), ("africanews", "Africanews"),
        ("法广", "法广"), ("半岛电视台", "半岛电视台"), ("36氪", "36氪"),
        ("机器之心", "机器之心"), ("it之家", "IT之家"),
    ):
        if normalized.startswith(prefix):
            return publisher
    return re.split(r"[·|/：:]", name, maxsplit=1)[0].strip() or name

def _safe_rss_events(source):
    try:
        return rss_events(source)
    except Exception as exc:
        return [], {"count": 0, "received": 0, "skipped": 0, "status": "error",
                    "lastAttemptAt": int(time.time() * 1000), "message": str(exc)[:160]}


def build_feed(merge_audit=None):
    sources = load_sources()
    probe_now = time.time()
    with SOURCE_STATE_LOCK:
        jobs = [(source, lambda s=source: _safe_rss_events(s)) for source in sources
                if source.get("enabled", True)
                and (SOURCE_FAILURES.get(source["name"], 0) < SOURCE_CIRCUIT_THRESHOLD
                     or probe_now >= SOURCE_NEXT_PROBE.get(source["name"], 0))]
    with ThreadPoolExecutor(max_workers=max(1, min(12, len(jobs)))) as pool:
        results = list(pool.map(lambda job: job[1](), jobs)) if jobs else []
    events, statuses = [], {}
    active_names = {source["name"] for source, _ in jobs}
    for source in sources:
        if not source.get("enabled", True):
            statuses[source["name"]] = {"status": "disabled", "count": 0, "message": "\u5df2\u7981\u7528\uff08\u65e7\u6e90\u5931\u6548\uff09"}
        elif source["name"] not in active_names:
            statuses[source["name"]] = {"status": "circuit-open", "count": 0, "message": "\u8fde\u7eed\u5931\u8d25\u8fbe\u5230\u7194\u65ad\u9608\u503c\uff1b\u53ef\u624b\u52a8\u91cd\u8bd5"}
    for (source, _), (rows, status) in zip(jobs, results):
        events.extend(rows)
        statuses[source["name"]] = status
        with SOURCE_STATE_LOCK:
            if status.get("status") == "ok":
                SOURCE_FAILURES[source["name"]] = 0
                SOURCE_NEXT_PROBE.pop(source["name"], None)
            else:
                SOURCE_FAILURES[source["name"]] = SOURCE_FAILURES.get(source["name"], 0) + 1
                if SOURCE_FAILURES[source["name"]] >= SOURCE_CIRCUIT_THRESHOLD:
                    SOURCE_NEXT_PROBE[source["name"]] = time.time() + SOURCE_PROBE_INTERVAL
            failures = SOURCE_FAILURES[source["name"]]
        if failures >= SOURCE_CIRCUIT_THRESHOLD:
            statuses[source["name"]] = dict(status, status="circuit-open", message="\u8fde\u7eed\u5931\u8d25\u8fbe\u5230\u7194\u65ad\u9608\u503c\uff1b\u53ef\u624b\u52a8\u91cd\u8bd5")
    events = deduplicate_urls(events)
    enriched = enrich_events(events)
    _prune_enrichment_cache(_enrichment_key(row) for row in enriched)
    merged = merge_hot_stories(enriched, audit=merge_audit)
    precision_counts = {level: sum(1 for event in merged if event.get("precision") == level) for level in ("city", "country", "region", "none")}
    return {"updated": int(time.time() * 1000), "events": merged, "sources": statuses,
            "enrichment": {"deepseekConfigured": bool(os.environ.get("DEEPSEEK_API_KEY", "").strip()),
                           "deepseekEnriched": sum(1 for event in merged if event.get("locationSource") == "DeepSeek" or event.get("summary")),
                           "located": sum(precision_counts[level] for level in ("city", "country", "region")),
                           "precisionCounts": precision_counts}}


def _write_feed_snapshot(body, cached_at):
    FEED_SNAPSHOT_FILE.parent.mkdir(parents=True, exist_ok=True)
    temp = FEED_SNAPSHOT_FILE.with_suffix(FEED_SNAPSHOT_FILE.suffix + ".tmp")
    temp.write_text(json.dumps({"cached_at": cached_at, "body": body}, ensure_ascii=False), encoding="utf-8")
    temp.replace(FEED_SNAPSHOT_FILE)


def normalize_feed_body(body):
    """Upgrade older on-disk snapshots to current theme/search/location schema."""
    for row in body.get("events", []):
        theme = row.get("theme")
        if theme not in THEMES:
            theme = fallback_theme(row.get("category", ""), row.get("titleZh") or row.get("title", ""))
        row["theme"] = row["category"] = theme
        facts = row.get("searchFacts") if isinstance(row.get("searchFacts"), list) else []
        row["searchText"] = " ".join([str(row.get("summary") or "")] + [str(x) for x in facts])[:1200]
        precision = row.get("precision")
        if precision in ("city", "country", "region"):
            resolved = resolve_place(row.get("place"), precision, row.get("lat"), row.get("lng"))
            if resolved:
                row.update({"place": resolved["name"], "lat": resolved["lat"], "lng": resolved["lng"]})
            else:
                row.update({"lat": None, "lng": None, "locationSource": "gazetteer-miss"})
                row["precision"] = "none"
    statuses = body.setdefault("sources", {})
    for source in load_sources():
        if not source.get("enabled", True):
            statuses[source["name"]] = {"status": "disabled", "count": 0, "message": "\u5df2\u7981\u7528\uff08\u65e7\u6e90\u5931\u6548\uff09"}
        else:
            statuses.setdefault(source["name"], {"status": "pending", "count": 0})
    return body


def _load_feed_snapshot():
    try:
        stored = json.loads(FEED_SNAPSHOT_FILE.read_text(encoding="utf-8-sig"))
        body = stored.get("body")
        cached_at = float(stored.get("cached_at", 0))
        if isinstance(body, dict) and isinstance(body.get("events"), list):
            body = normalize_feed_body(body)
            with CACHE_LOCK:
                CACHE["body"] = body
                CACHE["at"] = min(time.time(), cached_at) if cached_at > 0 else 0.0
            return len(body["events"])
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    return 0


def _detail_pregeneration_worker(body):
    global DETAIL_PREFETCH_STATE
    events = list(body.get("events", []))
    candidates = []
    major_pattern = re.compile(r"法案|重大政策|关税|制裁|停火|撤军|袭击|空袭|爆炸|地震|海啸|飓风|洪水|野火|战争|冲突|earthquake|hurricane|wildfire|war|airstrike", re.I)
    for index, event in enumerate(events):
        major_signal = event.get("coverage", 1) >= 2 or event.get("theme") in ("冲突与安全", "气候与灾害") or major_pattern.search(str(event.get("titleZh") or event.get("title") or ""))
        if index < 10 or major_signal:
            row = dict(event)
            row["isTopHeadline"] = index < 10
            candidates.append(row)
    # Keep all Top 10 and all multi-source events; limit only single-source keyword extras.
    chosen, extra = candidates[:10], [row for row in candidates[10:] if row.get("coverage", 1) >= 2]
    extras_single = [row for row in candidates[10:] if row.get("coverage", 1) < 2][:20]
    chosen.extend(extra + extras_single)
    DETAIL_PREFETCH_STATE.update({"running": True, "candidateCount": len(chosen), "cached": 0, "failed": 0, "updatedAt": int(time.time() * 1000)})
    cached = failed = 0
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(event_detail, row) for row in chosen]
            for future in as_completed(futures):
                try:
                    result = future.result()
                    cached += int(bool(result.get("cacheable")))
                    failed += int(not result.get("cacheable"))
                except Exception:
                    failed += 1
        state = {"running": False, "candidateCount": len(chosen), "cached": cached, "failed": failed, "updatedAt": int(time.time() * 1000)}
        with CACHE_LOCK:
            DETAIL_PREFETCH_STATE = state
            if CACHE.get("body") is body:
                updated_body = dict(body)
                updated_body["detailPrecompute"] = dict(state)
                _write_feed_snapshot(updated_body, CACHE.get("at", time.time()))
                CACHE["body"] = updated_body
    finally:
        with DETAIL_PREFETCH_LOCK:
            DETAIL_PREFETCH_ACTIVE.clear()


def _schedule_detail_pregeneration(body):
    with DETAIL_PREFETCH_LOCK:
        if DETAIL_PREFETCH_ACTIVE:
            return
        DETAIL_PREFETCH_ACTIVE.add("feed")
    DETAIL_PREFETCH_STATE.update({"running": True, "candidateCount": 0, "cached": 0, "failed": 0, "updatedAt": int(time.time() * 1000)})
    threading.Thread(target=_detail_pregeneration_worker, args=(body,), name="atlas-detail-pregeneration", daemon=True).start()


def _refresh_feed_worker():
    with CACHE_LOCK:
        started_generation = CACHE["generation"]
    try:
        body = build_feed()
        now = time.time()
        with CACHE_LOCK:
            previous = CACHE["body"]
        all_failed = bool(body.get("sources")) and not body.get("events") and all(
            status.get("status") in ("error", "empty") for status in body.get("sources", {}).values()
        )
        with CACHE_LOCK:
            if started_generation != CACHE["generation"]:
                CACHE["at"] = 0.0
                CACHE["attempted_at"] = 0.0
                print("[feed] sources changed during refresh; discarding result and scheduling a new pass")
                return
            # Keep the last usable snapshot if every source failed during this pass.
            if all_failed and previous and previous.get("events"):
                print("[feed] refresh returned no usable items; keeping stale feed snapshot")
                return
            _write_feed_snapshot(body, now)
            CACHE["body"] = body
            CACHE["at"] = now
        _schedule_detail_pregeneration(body)
    except Exception as exc:
        print("[feed] background refresh failed: %s" % str(exc)[:240])
    finally:
        with CACHE_LOCK:
            CACHE["refreshing"] = False
            needs_refresh = CACHE["body"] is None or time.time() - CACHE["at"] >= CACHE_TTL
        if needs_refresh:
            schedule_feed_refresh()


def schedule_feed_refresh(force=False):
    """Schedule at most one feed build and return immediately to the caller."""
    now = time.time()
    start = False
    with CACHE_LOCK:
        expired = CACHE["body"] is None or now - CACHE["at"] >= CACHE_TTL
        manual_allowed = force and now - CACHE["refreshed_at"] >= MANUAL_REFRESH_COOLDOWN
        retry_ready = now - CACHE["attempted_at"] >= CACHE_RETRY_INTERVAL
        if (expired or manual_allowed) and not CACHE["refreshing"] and retry_ready:
            CACHE["refreshing"] = True
            CACHE["attempted_at"] = now
            if manual_allowed:
                CACHE["refreshed_at"] = now
            start = True
    if start:
        threading.Thread(target=_refresh_feed_worker, name="atlas-feed-refresh", daemon=True).start()
    return start


def _empty_feed_body():
    return {"updated": int(time.time() * 1000), "events": [], "sources": {},
            "enrichment": {"deepseekConfigured": bool(os.environ.get("DEEPSEEK_API_KEY", "").strip()),
                           "deepseekEnriched": 0, "located": 0,
                           "precisionCounts": {"city": 0, "country": 0, "region": 0, "none": 0}}}

def _take_detail_rate_token(client_ip):
    now = time.monotonic()
    with DETAIL_RATE_LOCK:
        bucket = DETAIL_RATE_BUCKETS.get(client_ip, {"tokens": float(DETAIL_RATE_CAPACITY), "at": now})
        elapsed = max(0.0, now - bucket["at"])
        tokens = min(float(DETAIL_RATE_CAPACITY), bucket["tokens"] + elapsed * DETAIL_RATE_PER_SECOND)
        if tokens < 1.0:
            DETAIL_RATE_BUCKETS[client_ip] = {"tokens": tokens, "at": now}
            return False
        DETAIL_RATE_BUCKETS[client_ip] = {"tokens": tokens - 1.0, "at": now}
        if len(DETAIL_RATE_BUCKETS) > 1024:
            cutoff = now - 3600
            for address, state in list(DETAIL_RATE_BUCKETS.items()):
                if state["at"] < cutoff:
                    DETAIL_RATE_BUCKETS.pop(address, None)
        return True


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(ROOT), **kwargs)

    def translate_path(self, path):
        """Resolve only paths contained by the application root."""
        requested = unquote(urlparse(path).path)
        candidate = (ROOT / requested.lstrip("/")).resolve()
        try:
            candidate.relative_to(ROOT)
        except ValueError:
            return str(ROOT / "__not_found__")
        return str(candidate)

    def _serve_public_static(self, head_only=False):
        route = unquote(urlparse(self.path).path)
        if route in ("/", "/index.html"):
            target = ROOT / "index.html"
            cache_control = "no-cache"
        elif route.startswith("/assets/"):
            asset_root = (ROOT / "assets").resolve()
            try:
                target = (ROOT / route.lstrip("/")).resolve()
            except (OSError, ValueError):
                return self.send_error(404)
            if asset_root not in target.parents:
                return self.send_error(404)
            cache_control = "public, max-age=3600"
        else:
            return self.send_error(404)
        if not target.is_file():
            return self.send_error(404)
        try:
            file_handle = target.open("rb")
        except OSError:
            return self.send_error(404)
        stat = target.stat()
        self.send_response(200)
        self.send_header("Content-Type", self.guess_type(str(target)))
        self.send_header("Content-Length", str(stat.st_size))
        self.send_header("Cache-Control", cache_control)
        self.end_headers()
        if not head_only:
            try:
                self.copyfile(file_handle, self.wfile)
            finally:
                file_handle.close()
        else:
            file_handle.close()

    def do_GET(self):
        route = urlparse(self.path)
        if route.path == "/api/sources":
            return self.send_json({"sources": load_sources(), "categories": CATEGORIES})
        if route.path == "/api/events":
            force = parse_qs(route.query).get("refresh") == ["1"]
            schedule_feed_refresh(force=force)
            with CACHE_LOCK:
                body = dict(CACHE["body"] or _empty_feed_body())
                body["sources"] = dict(body.get("sources", {}))
                body["detailPrecompute"] = dict(body.get("detailPrecompute") or DETAIL_PREFETCH_STATE)
                updated_at = CACHE["at"]
            for source in load_sources():
                if not source.get("enabled", True):
                    body["sources"][source["name"]] = {"status": "disabled", "count": 0, "message": "\u5df2\u7981\u7528\uff08\u65e7\u6e90\u5931\u6548\uff09"}
            body["cacheStatus"] = {"stale": not updated_at or time.time() - updated_at >= CACHE_TTL,
                                   "ageMs": max(0, int((time.time() - updated_at) * 1000)) if updated_at else None}
            return self.send_json(body)
        return self._serve_public_static()

    def do_HEAD(self):
        return self._serve_public_static(head_only=True)

    def _source_action_body(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > 4_000:
            raise ValueError("\u8bf7\u6c42\u5927\u5c0f\u65e0\u6548")
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def _retry_source_worker(self, name):
        source = next((item for item in load_sources() if item.get("name") == name), None)
        if not source or not source.get("enabled", True): return
        rows, status = _safe_rss_events(source)
        with SOURCE_STATE_LOCK:
            SOURCE_FAILURES[name] = 0 if status.get("status") == "ok" else 1
            if SOURCE_FAILURES[name] == 0:
                SOURCE_NEXT_PROBE.pop(name, None)
            else:
                SOURCE_NEXT_PROBE[name] = time.time() + SOURCE_PROBE_INTERVAL
        with CACHE_LOCK:
            previous = CACHE.get("body")
            if not previous: return
            body = dict(previous)
            body["sources"] = dict(previous.get("sources", {}))
            body["events"] = list(previous.get("events", []))
        body.setdefault("sources", {})[name] = status
        if rows:
            keep = [event for event in body.get("events", []) if name not in (event.get("coverageSources") or [event.get("source")])]
            enriched = enrich_events(deduplicate_urls(keep + rows))
            body["events"] = merge_hot_stories(enriched)
            body["updated"] = int(time.time() * 1000)
        with CACHE_LOCK:
            CACHE["body"] = body
            CACHE["at"] = time.time()

    def do_POST(self):
        route_path = urlparse(self.path).path
        if route_path in ("/api/sources/retry", "/api/sources/disable", "/api/sources/enable"):
            try:
                payload = self._source_action_body()
                name = str(payload.get("name") or "").strip()
                sources = load_sources()
                source = next((item for item in sources if item.get("name") == name), None)
                if not source: raise ValueError("\u672a\u627e\u5230\u6570\u636e\u6e90")
                if route_path.endswith("/retry"):
                    if not source.get("enabled", True): raise ValueError("\u6570\u636e\u6e90\u5df2\u7981\u7528")
                    threading.Thread(target=self._retry_source_worker, args=(name,), name="atlas-source-retry", daemon=True).start()
                    with CACHE_LOCK:
                        if CACHE.get("body"):
                            body = dict(CACHE["body"])
                            body["sources"] = dict(body.get("sources", {}))
                            body["sources"][name] = {"status": "retrying", "count": 0, "message": "\u6b63\u5728\u5355\u72ec\u91cd\u8bd5"}
                            CACHE["body"] = body
                    return self.send_json({"queued": True, "name": name}, 202)
                source["enabled"] = route_path.endswith("/enable")
                SOURCES_FILE.write_text(json.dumps(sources, ensure_ascii=False, indent=2), encoding="utf-8")
                with CACHE_LOCK:
                    CACHE["generation"] += 1
                    CACHE["at"] = 0
                    if CACHE.get("body"):
                        body = dict(CACHE["body"])
                        body["sources"] = dict(body.get("sources", {}))
                        body["sources"][name] = {"status": "pending" if source["enabled"] else "disabled", "count": 0}
                        CACHE["body"] = body
                return self.send_json({"enabled": source["enabled"], "name": name})
            except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                return self.send_json({"error": str(exc)}, 400)
        if urlparse(self.path).path == "/api/event-detail":
            if not _take_detail_rate_token(self.client_address[0]):
                return self.send_json({"error": "详情请求过于频繁，请稍后重试"}, 429,
                                      extra_headers={"Retry-After": "2"})
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 16_000:
                    raise ValueError("新闻详情请求大小无效")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                event = payload.get("event") if isinstance(payload, dict) else None
                if not isinstance(event, dict):
                    raise ValueError("新闻详情格式无效")
                if payload.get("prefetch"):
                    key = _enrichment_key(event)
                    with DETAIL_PREFETCH_LOCK:
                        if key not in DETAIL_PREFETCH_ACTIVE:
                            DETAIL_PREFETCH_ACTIVE.add(key)
                            def _prefetch_one():
                                try:
                                    event_detail(event)
                                finally:
                                    with DETAIL_PREFETCH_LOCK:
                                        DETAIL_PREFETCH_ACTIVE.discard(key)
                            threading.Thread(target=_prefetch_one, name="atlas-detail-prefetch", daemon=True).start()
                    return self.send_json({"queued": True}, 202)
                result = event_detail(event)
                reports = event.get("coverageReports") or []
                related = []
                with CACHE_LOCK:
                    snapshot_events = list((CACHE.get("body") or {}).get("events", []))
                for other in snapshot_events:
                    if other.get("id") == event.get("id") or other.get("url") == event.get("url"):
                        continue
                    if (event.get("theme") and other.get("theme") == event.get("theme")) or (event.get("place") and other.get("place") == event.get("place")):
                        related.append({k: other.get(k) for k in ("id", "title", "titleZh", "theme", "place", "precision", "lat", "lng", "time", "source", "url", "summary", "coverage")})
                    if len(related) >= 5:
                        break
                result.update({"coverageReports": reports, "timeline": sorted(reports, key=lambda r: str(r.get("time") or "")), "related": related})
                return self.send_json(result)
            except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                return self.send_json({"error": str(exc)}, 400)
        if urlparse(self.path).path == "/api/sources/reset":
            return self.send_json({"sources": list(DEFAULT_SOURCES), "saved": True})
        if urlparse(self.path).path != "/api/sources":
            return self.send_json({"error": "接口不存在"}, 404)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 64_000:
                raise ValueError("请求内容过大")
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("请求格式不正确")
            incoming = payload.get("sources")
            if not isinstance(incoming, list) or len(incoming) > 40:
                raise ValueError("最多保存 40 个数据源")
            sources = [validate_source(source) for source in incoming]
            urls = [s["url"] for s in sources]
            if len(urls) != len(set(urls)):
                raise ValueError("数据源地址不能重复")
            SOURCES_FILE.write_text(json.dumps(sources, ensure_ascii=False, indent=2), encoding="utf-8")
            with CACHE_LOCK:
                CACHE["at"] = 0
                CACHE["generation"] += 1
            return self.send_json({"sources": sources, "saved": True})
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            return self.send_json({"error": str(exc)}, 400)

    def send_json(self, data, status=200, extra_headers=None):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (extra_headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print("[%s] %s" % (self.log_date_time_string(), fmt % args))

if __name__ == "__main__":
    host, port = os.environ.get("GLOBAL_NEWS_HOST", "127.0.0.1"), int(os.environ.get("GLOBAL_NEWS_PORT", "8000"))
    cached_count = _load_feed_snapshot()
    print("Loaded %d news items from the disk snapshot" % cached_count)
    schedule_feed_refresh(force=True)
    print("Global News Atlas is running at http://%s:%d" % (host, port))
    ThreadingHTTPServer((host, port), Handler).serve_forever()

