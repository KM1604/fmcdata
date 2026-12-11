import pyodbc
import polars


class SQLServer:
    def __init__(self, cfg_dict):
        self.usr = cfg_dict["usr"]
        self.pw = cfg_dict["pw"]
        self.server = cfg_dict["server"]
        self.db = cfg_dict["db"]
        self.port = cfg_dict["port"]
        self.read_flags = cfg_dict["read_flags"]
        self.read_flags_2 = cfg_dict["read_flags_2"]
        self.driver = cfg_dict["driver"]
        self.polars_conn = (
            f"mssql://{self.usr}:{self.pw}@"
            f"{self.server}:{self.port}/"
            f"{self.db}?{self.read_flags}"
        )
        self.polars_conn_2 = (
            f"mssql://{self.usr}:{self.pw}@"
            f"{self.server}:{self.port}/"
            f"{self.db}?{self.read_flags_2}"
        )
        self.pyodbc_conn = (
            f"DRIVER={self.driver};"
            f"SERVER={self.server},{self.port};"
            f"DATABASE={self.db};"
            f"UID={self.usr};"
            f"PWD={self.pw};"
        )


def execute_sql(conn_str, script):
    print(f"executing {script}...")
    conn = pyodbc.connect(conn_str)
    csr = conn.cursor()
    csr.execute(script)
    conn.commit()
    csr.close()
    conn.close()
    print(f"{script} executed")


def insert_to_table(conn, frame, tgt_table):
    connection = pyodbc.connect(conn)
    with connection.cursor() as cursor:
        insert_row = f"INSERT INTO {tgt_table} ({", ".join(frame.columns)}) VALUES({', '.join(['?'] * len(frame.columns))})"
        print(f"beginning INSERT into {tgt_table}")
        cursor.executemany(insert_row, frame.rows())
        connection.commit()
    connection.close()
    print(f"INSERT complete into {tgt_table}")


def return_query(conn_string, query):
    df = polars.read_database_uri(query, conn_string)
    print(df)
    return df
