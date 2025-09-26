import requests
import json
import time

# Base URL
url = "https://clinicaltrials.gov/api/v2/studies"

# Query parameters
params = {
    "query.cond": "cancer",
    "query.term": "AREA[LastUpdatePostDate]RANGE[06/06/2025, MAX]",
    "postFilter.overallStatus": "RECRUITING,ACTIVE_NOT_RECRUITING,NOT_YET_RECRUITING,ENROLLING_BY_INVITATION",
    "pageSize": 1000
}

headers = {"accept": "application/json"}

all_studies = []
page = 1
next_page_token = None

while True:
    if next_page_token:
        params["pageToken"] = next_page_token
    else:
        params.pop("pageToken", None)
    
    print(f"📥 Fetching page {page}...")
    response = requests.get(url, headers=headers, params=params)
    
    if response.status_code != 200:
        print(f"❌ Failed at page {page}: {response.status_code} - {response.text}")
        break
    
    data = response.json()
    studies = data.get("studies", [])
    all_studies.extend(studies)
    
    next_page_token = data.get("nextPageToken")
    if not next_page_token:
        break
    
    page += 1
    time.sleep(0.2)

# Save JSON
with open(f"data/raw/clinical_trials_all.json", "w") as f:
    json.dump(all_studies, f, indent=4)

print(f"✅ Done. Total studies fetched: {len(all_studies)}")
