import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from http.cookiejar import CookieJar


BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8787"
USERNAME = sys.argv[2] if len(sys.argv) > 2 else "admin"
PASSWORD = sys.argv[3] if len(sys.argv) > 3 else "admin"

DATABASE_NAME = "StarRocks ecommerce_ads"
SQLALCHEMY_URI = "mysql+pymysql://root@hadoop102:9030/ecommerce_ads?charset=utf8"
DATASETS = [
    "ads_trade_minute",
    "ads_traffic_minute",
    "ads_business_trade_minute",
]


class SupersetClient:
    def __init__(self, base_url):
        self.base_url = base_url.rstrip("/")
        self.cookie_jar = CookieJar()
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self.cookie_jar)
        )
        self.access_token = None
        self.csrf_token = None

    def request(self, method, path, payload=None, extra_headers=None):
        body = None
        headers = extra_headers.copy() if extra_headers else {}
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.access_token:
            headers["Authorization"] = f"Bearer {self.access_token}"
        if self.csrf_token and method in {"POST", "PUT", "DELETE"}:
            headers["X-CSRFToken"] = self.csrf_token

        request = urllib.request.Request(
            f"{self.base_url}{path}",
            data=body,
            headers=headers,
            method=method,
        )
        try:
            response = self.opener.open(request, timeout=60)
            raw = response.read().decode("utf-8", errors="replace")
            return response.status, json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                parsed = {"message": raw}
            return exc.code, parsed

    def form_request(self, method, path, payload):
        body = urllib.parse.urlencode(payload).encode("utf-8")
        request = urllib.request.Request(
            f"{self.base_url}{path}",
            data=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method=method,
        )
        response = self.opener.open(request, timeout=60)
        raw = response.read().decode("utf-8", errors="replace")
        return response.status, response.url, raw

    def login(self, username, password):
        response = self.opener.open(f"{self.base_url}/login/", timeout=60)
        login_html = response.read().decode("utf-8", errors="replace")
        match = re.search(r'name="csrf_token".*?value="([^"]+)"', login_html, re.S)
        if not match:
            raise RuntimeError("csrf_token not found on login page")

        self.csrf_token = match.group(1)
        status, url, body = self.form_request(
            "POST",
            "/login/",
            {
                "csrf_token": self.csrf_token,
                "username": username,
                "password": password,
            },
        )
        if status != 200 or "Sign In" in body:
            raise RuntimeError(f"form login failed: status={status} url={url}")

    def find_database(self, database_name):
        query = urllib.parse.quote(
            json.dumps(
                {
                    "filters": [
                        {
                            "col": "database_name",
                            "opr": "eq",
                            "value": database_name,
                        }
                    ]
                }
            )
        )
        status, data = self.request("GET", f"/api/v1/database/?q={query}")
        if status != 200:
            raise RuntimeError(f"database lookup failed: {status} {data}")
        results = data.get("result", [])
        return results[0] if results else None

    def create_database(self):
        existing = self.find_database(DATABASE_NAME)
        if existing:
            return existing["id"], "exists"

        status, data = self.request(
            "POST",
            "/api/v1/database/",
            {
                "database_name": DATABASE_NAME,
                "sqlalchemy_uri": SQLALCHEMY_URI,
                "expose_in_sqllab": True,
                "allow_run_async": False,
                "allow_ctas": False,
                "allow_cvas": False,
                "allow_dml": False,
                "allow_file_upload": False,
            },
        )
        if status not in {200, 201}:
            raise RuntimeError(f"database create failed: {status} {data}")
        result = data.get("result", data)
        database_id = result.get("id")
        if database_id is None:
            existing = self.find_database(DATABASE_NAME)
            if existing:
                database_id = existing["id"]
            else:
                raise RuntimeError(f"database create response missing id: {data}")
        return database_id, "created"

    def find_dataset(self, table_name):
        query = urllib.parse.quote(
            json.dumps(
                {
                    "filters": [
                        {"col": "table_name", "opr": "eq", "value": table_name},
                    ]
                }
            )
        )
        status, data = self.request("GET", f"/api/v1/dataset/?q={query}")
        if status != 200:
            raise RuntimeError(f"dataset lookup failed: {status} {data}")
        for dataset in data.get("result", []):
            database = dataset.get("database", {})
            if database.get("database_name") == DATABASE_NAME:
                return dataset
        return None

    def create_dataset(self, database_id, table_name):
        existing = self.find_dataset(table_name)
        if existing:
            return existing["id"], "exists"

        status, data = self.request(
            "POST",
            "/api/v1/dataset/",
            {
                "database": database_id,
                "schema": "ecommerce_ads",
                "table_name": table_name,
            },
        )
        if status not in {200, 201}:
            raise RuntimeError(f"dataset create failed for {table_name}: {status} {data}")
        result = data.get("result", data)
        dataset_id = result.get("id")
        if dataset_id is None:
            existing = self.find_dataset(table_name)
            if existing:
                dataset_id = existing["id"]
            else:
                raise RuntimeError(f"dataset create response missing id: {data}")
        return dataset_id, "created"


def main():
    client = SupersetClient(BASE_URL)
    client.login(USERNAME, PASSWORD)
    database_id, database_status = client.create_database()
    print(f"database {database_status}: id={database_id} name={DATABASE_NAME}")
    for table_name in DATASETS:
        dataset_id, dataset_status = client.create_dataset(database_id, table_name)
        print(f"dataset {dataset_status}: id={dataset_id} table={table_name}")


if __name__ == "__main__":
    main()
