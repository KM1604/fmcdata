import hashlib
import hmac
import polars as pl
import requests
import tomllib

from email.utils import formatdate
from fmccfg import read_toml
from sist_tools import get_views, get_view_data, get_view_details, sist_auth


def main():
    sist_cfg = read_toml("sist_cfg.toml")
    usr = sist_cfg.get("api").get("usr")
    key = sist_cfg.get("api").get("key")

    r = get_view_data(sist_auth(usr, key), 'All Ministers', 30)

    print(r.headers)
    print(r.text)


if __name__ == "__main__":
    main()
