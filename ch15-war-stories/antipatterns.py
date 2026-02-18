"""Chapter 15: Common Anti-Patterns (what NOT to do)."""

# ❌ Anti-Pattern 1: Heavy imports at module level
# import pandas as pd
# HUGE_CONFIG = pd.read_csv("/data/config.csv")  # Runs on EVERY parse!

# ❌ Anti-Pattern 2: API calls at parse time
# import requests
# API_KEY = requests.get("https://config-service/key").text

# ❌ Anti-Pattern 3: Sleeping in tasks
# import time; time.sleep(300)  # Use sensors or deferrable operators!

# ❌ Anti-Pattern 4: Massive XCom values
# @task
# def bad_extract():
#     return huge_dataframe.to_dict()  # 500MB in metadata DB!

# ✅ Better: Return file paths, use object storage
# @task
# def good_extract():
#     df.to_parquet("/tmp/data.parquet")
#     return "/tmp/data.parquet"

print("See chapter 15 for war stories and lessons learned!")
