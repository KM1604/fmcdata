import hashlib
import hmac
import json
import polars as pl
import requests
import tomllib

from email.utils import formatdate
from fmccfg import read_toml
from io import StringIO
from sist_tools import get_views, get_view_data, get_view_details, get_view_rows, sist_auth


def main():
    sist_cfg = read_toml("sist_cfg.toml")
    usr = sist_cfg.get("api").get("usr")
    key = sist_cfg.get("api").get("key")

    offset=0
    limit=50

    r = get_view_data(sist_auth(usr, key), 'All Ministers', offset=offset, limit=limit,)
    total_rows = get_view_rows(r)
    report = pl.read_json(StringIO(r.text))
    print(report)

    while offset <= total_rows:
        r = get_view_data(sist_auth(usr, key), 'All Ministers', offset=offset, limit=limit,)
        r_frame = pl.read_json(StringIO(r.text))
        print(r_frame)
        report = pl.concat([report, r_frame])
        offset += limit
    print(report)



if __name__ == "__main__":
    main()
