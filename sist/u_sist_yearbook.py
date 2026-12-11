import hashlib
import hmac
import json
import polars as pl
import requests
import sqlite3
import tomllib

from email.utils import formatdate
from fmccfg import read_toml
from io import StringIO
from sist_tools import get_views, get_view_all, get_view_data, get_view_details, get_view_rows, sist_auth


def main():
    sist_cfg = read_toml("sist_cfg.toml")
    usr = sist_cfg.get("api").get("usr")
    key = sist_cfg.get("api").get("key")

    con = sqlite3.connect("sist.db")
    con.close()

    datagroup = get_view_all(sist_auth(usr, key), 'All Ministers', 30, 50)
    datagroup.write_database(
        table_name='datagroup',
        connection='sqlite:///.sist.db', 
        if_table_exists='replace',
        )
    print(datagroup)


if __name__ == "__main__":
    main()
