import hashlib
import hmac
import polars as pl
import requests

from email.utils import formatdate


def get_views(hmac_auth: str) -> str:
    """given hashed headers, returns json response

    Keyword-arguments:
    hmac_auth -- output from sist_auth that provides a hashed string to authenticate
    """
    r = requests.get(
        "https://fmcusa.sitestacker.net/api/reports/views",
        headers=hmac_auth,
        timeout=30,
    )
    return r


def get_view_details(hmac_auth: str, view: str, response_timeout: int=30) -> str:
    """given a view name, returns a json response with view details

    Keyword-arguments:
    hmac_auth -- output from sist_auth that provides a hashed string to authenticate
    view -- string of the view id or name in Site Stacker
    max_time -- timeout in s
    """
    r = requests.get(
        f"https://fmcusa.sitestacker.net/api/reports/views/{view}",
        headers=hmac_auth,
        timeout=response_timeout,
    )
    return r


def get_view_data(hmac_auth: str, view: str, response_timeout: int=30) -> str:
    """given a view name, returns a json response with view data from Site Stacker report view

    Keyword-arguments:
    hmac_auth -- output from sist_auth that provides a hashed string to authenticate
    view -- string of the view id or name in Site Stacker
    max_time -- timeout in s
    """

    # TODO: ADD PROCESS WHERE STARTING POINT CAN BE ADDED (DEFAULT 0)

    r = requests.get(
        f"https://fmcusa.sitestacker.net/api/reports/views/{view}/data",
        headers=hmac_auth,
        timeout=response_timeout,
    )
    return r


'''
Code received on 2026-10-09 from JB (employed at sist)
Refactored slightly by KM on 2026-10-09

def ss_auth_headers(api_id: str, api_secret: str, method: str = "GET", content_type: str = "") -> dict:
    """Site Stacker HMAC headers. Build fresh for every request (the date must be within 5 minutes)."""
    date = formatdate(usegmt=True)  # e.g. "Fri, 09 Oct 2026 17:19:44 GMT"
    string_to_sign = f"{method.upper()}\n{content_type}\n{date}"
    signature = hmac.new(api_secret.encode(), string_to_sign.encode(), hashlib.sha256).hexdigest()
    headers = {"ss-date": date, "Authorization": f"HMAC {api_id}:{signature}"}
    if content_type:
        headers["Content-Type"] = content_type
    return headers
'''


def sist_auth(usr: str, key: str, method: str = "GET", content_type: str = "") -> dict:
    """
    Generates Site Stacker HMAC headers. Time sensitive within 300s of generation.

    Keyword Arguments:
    usr -- API id
    key -- API secret
    method -- defaults to GET, use uppercase
    content_type -- defaults to empty string - stolen from sist rep
    """
    date = formatdate(usegmt=True)  # not ISO "Fri, 09 Oct 2026 17:19:44 GMT"
    string_to_sign = f"{method}\n{content_type}\n{date}"
    signature = hmac.new(
        key.encode(), string_to_sign.encode(), hashlib.sha256
    ).hexdigest()
    headers = {"ss-date": date, "Authorization": f"HMAC {usr}:{signature}"}
    if content_type:
        headers["Content-Type"] = content_type
    return headers


def main():
    print("success")


if __name__ == "__main__":
    main()
