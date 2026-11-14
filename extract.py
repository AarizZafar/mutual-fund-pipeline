import time
import re
import requests
import pandas as pd

from config import GROWW_URL, MFAPI_URL, HEADERS


def fetch_page(sub_cat, cat="Equity", page=0, fetch_funds=100):
    params = {
        "available_for_investment"   : "true",
        "cat"                        : cat,
        "doc_type"                   : "scheme",
        "index"                      : "false",
        "page"                       : page,
        "plan_type"                  : "Direct",
        "scheme_type"                : "Growth",
        "size"                       : fetch_funds,
        "sort_by"                    : 3,
        "sub_cat"                    : sub_cat,
        "sub_sub_cat"                : "null",
        "tags"                       : "null",
    }
    resp = requests.get(GROWW_URL, params=params, headers=HEADERS, timeout=15)
    resp.raise_for_status()
    return resp.json()


def fetch_all_in_category(sub_cat, cat="Equity", fetch_funds=100):
    all_funds     = []
    page          = 0
    while True:
        data      = fetch_page(sub_cat, cat, page=page, fetch_funds=fetch_funds)
        all_funds.extend(data["content"])
        if len(all_funds) >= data["total_results"] or not data["content"]:
            break
        page += 1
        time.sleep(0.5)
    return all_funds


def get_top_n_by_aum(sub_cat, n=15, cat="Equity", fetch_funds=100):
    funds              = fetch_all_in_category(sub_cat, cat, fetch_funds)
    funds_with_aum     = [f for f in funds if "aum" in f]
    return sorted(funds_with_aum, key=lambda f: f["aum"], reverse=True)[:n]


def safe_filename(name):
    name = re.sub(r'[\\/:"*?<>|]+', "", name)
    return name.strip().replace(" ", "_")


def fetch_daily_nav_history(scheme_code):
    resp                    = requests.get(MFAPI_URL.format(scheme_code), headers=HEADERS, timeout=15)
    resp.raise_for_status()
    payload                 = resp.json()
    df                      = pd.DataFrame(payload["data"])
    df["date"]              = pd.to_datetime(df["date"], format="%d-%m-%Y")
    df["nav"]               = df["nav"].astype(float)
    return df.sort_values("date").reset_index(drop=True)