import os

GROWW_URL = os.environ.get(
    "GROWW_URL",
    "https://groww.in/v1/api/search/v3/query/filter_derived_data/st_filter"
)

MFAPI_URL = os.environ.get("MFAPI_URL", "https://api.mfapi.in/mf/{}")
HEADERS   = {
    "User-Agent": os.environ.get(
        "SCRAPER_USER_AGENT",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36" 
    )
}
CONTAINER_NAME        = os.environ.get("MF_CONTAINER_NAME", "mutual-fund-data")
FUNDS_PER_CATEGORY    = int(os.environ.get("MF_FUNDS_PER_CATEGORY", "15"))

CATEGORIES = {
    "Large Cap"      : "Large Cap",
    "Mid Cap"        : "Mid Cap",
    "Small Cap"      : "Small Cap",
    "Flexi Cap"      : "Flexi Cap",
}