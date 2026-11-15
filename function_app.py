import logging
import time
import azure.functions as func

from config import CATEGORIES, FUNDS_PER_CATEGORY
from extract import get_top_n_by_aum, fetch_daily_nav_history, safe_filename
from load import get_container_client, upload_csv

app = func.FunctionApp()

@app.timer_trigger(schedule="0 30 15 * * 2-6", arg_name="myTimer", run_on_startup=False, use_monitor=False)
def fetch_mutual_funds_timer(myTimer: func.TimerRequest) -> None:
    logging.info("Starting mutual fund fetch run.")
    file_system_client           = get_container_client()

    for category_name, sub_cat in CATEGORIES.items():
        folder_name              = category_name.lower().replace(" ", "_")
        logging.info(f"[{category_name}] fetching top {FUNDS_PER_CATEGORY} funds by AUM...")
        top_funds                = get_top_n_by_aum(sub_cat, n=FUNDS_PER_CATEGORY)

        rows = []
        for i, fund in enumerate(top_funds, 1):
            code, name           = fund["scheme_code"], fund["scheme_name"]
            df                   = fetch_daily_nav_history(code)
            filename             = safe_filename(name) + ".csv"
            path                 = f"{folder_name}/nav/{filename}"
            upload_csv(file_system_client, path, df)
            logging.info(f"[{category_name}] [{i:>2}/{len(top_funds)}] uploaded -> {path} ({len(df)} rows)")
            rows.append({
                "scheme_code"      : code,
                "scheme_name"      : name,
                "fund_house"       : fund["fund_house"],
                "aum_cr"           : fund["aum"],
                "expense_ratio"    : fund["expense_ratio"],
            })
            time.sleep(0.5)

        aum_df = __import__("pandas").DataFrame(rows)
        upload_csv(file_system_client, f"{folder_name}/aum.csv", aum_df)
        logging.info(f"[{category_name}] uploaded AUM snapshot -> {folder_name}/aum.csv")

    logging.info("Mutual fund fetch run complete.")