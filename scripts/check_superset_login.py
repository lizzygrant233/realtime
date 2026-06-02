import re
import sys
import urllib.parse
import urllib.request
from http.cookiejar import CookieJar


base_url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8787"
cookie_jar = CookieJar()
opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cookie_jar))

login_response = opener.open(f"{base_url}/login/", timeout=60)
login_html = login_response.read().decode("utf-8", errors="replace")

match = re.search(r'name="csrf_token".*?value="([^"]+)"', login_html, re.S)
if not match:
    raise RuntimeError("csrf_token not found on login page")

payload = urllib.parse.urlencode(
    {
        "csrf_token": match.group(1),
        "username": "admin",
        "password": "admin",
    }
).encode("utf-8")

request = urllib.request.Request(f"{base_url}/login/", data=payload, method="POST")
response = opener.open(request, timeout=60)
body = response.read().decode("utf-8", errors="replace")

print(f"status={response.status}")
print(f"url={response.url}")
print(f"welcome_ok={'/superset/welcome/' in response.url or 'Welcome' in body}")
print(f"still_login_page={'Sign In' in body}")
