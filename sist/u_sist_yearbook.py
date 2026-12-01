import hashlib
import hmac
import polars as pl
import requests
import tomllib

from email.utils import formatdate
from fmccfg import read_toml
from sist_tools import get_views, get_view_details, sist_auth


def main():
    sist_cfg = read_toml("sist_cfg.toml")
    usr = sist_cfg.get("api").get("usr")
    key = sist_cfg.get("api").get("key")

    report_details = get_view_details(sist_auth(usr, key), 'All Ministers')
    reports = get_views(sist_auth(usr, key))

    print(report_details)


if __name__ == "__main__":
    main()
