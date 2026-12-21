"""PII protection (tokenization) for PySpark, Protegrity-style.

In the real project the Protegrity Application Protector (Python SDK) or Big Data Protector is installed on every
Spark executor, and policies/data elements are managed centrally in the ESA. Its exact API depends on the product
version, so here we hide it behind a tiny interface:

    tokenizer.protect(values: list[str], data_element: str) -> list[str]

`ProtegrityTokenizer` shows where the real SDK call goes. `MockTokenizer` is a deterministic, format-preserving
stand-in so the lab runs anywhere. NEVER use the mock for real data: it is keyed hashing, not real tokenization.

Production patterns shown here:
  * batch calls per Arrow batch (pandas_udf) instead of one call per row
  * data elements come from config (PII_COLUMNS), not hard-coded in job logic
  * deterministic tokens, so tokenized columns can still be joined / grouped
  * NULLs pass through untouched
"""
import hashlib
import hmac
import os
import string

import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

# column -> Protegrity data element. In prod this lives in a config file reviewed by InfoSec.
PII_COLUMNS = {
    "card_number": "DE_PAN_KEEP_LAST4",
    "customer_name": "DE_ALPHANUM",
    "phone": "DE_NUMERIC",
    "email": "DE_EMAIL",
}


class MockTokenizer:
    """Deterministic format-preserving pseudo-tokens (digits stay digits, letters stay letters)."""

    def __init__(self, key: bytes):
        self.key = key

    def _token(self, value: str, data_element: str) -> str:
        digest = hmac.new(self.key, f"{data_element}|{value}".encode(), hashlib.sha256).digest()
        keep_tail = 4 if data_element.endswith("KEEP_LAST4") else 0
        head, tail = (value[:-keep_tail], value[-keep_tail:]) if keep_tail else (value, "")
        out = []
        for i, ch in enumerate(head):
            b = digest[i % len(digest)] ^ i
            if ch.isdigit():
                out.append(string.digits[b % 10])
            elif ch.isupper():
                out.append(string.ascii_uppercase[b % 26])
            elif ch.islower():
                out.append(string.ascii_lowercase[b % 26])
            else:  # keep separators such as '-', ' ', '@', '.'
                out.append(ch)
        return "".join(out) + tail

    def protect(self, values, data_element):
        return [None if v is None else self._token(v, data_element) for v in values]


class ProtegrityTokenizer:
    """Where the real Protegrity call goes (illustrative; check your SDK version's docs)."""

    def __init__(self, user: str):
        from appython import Protector  # Protegrity Application Protector for Python, installed on executors

        self.session = Protector().create_session(user)

    def protect(self, values, data_element):
        # Bulk protect: one call per batch, NULLs handled by the caller.
        idx = [i for i, v in enumerate(values) if v is not None]
        protected = self.session.protect([values[i] for i in idx], data_element)
        if isinstance(protected, tuple):  # some SDK versions return (values, error_codes)
            protected = protected[0]
        out = list(values)
        for i, p in zip(idx, protected):
            out[i] = p
        return out


_TOKENIZER = None


def _get_tokenizer():
    """Created lazily once per Python worker process on each executor (not on the driver, not per row)."""
    global _TOKENIZER
    if _TOKENIZER is None:
        if os.getenv("PROTECTION_PROVIDER", "mock") == "protegrity":
            _TOKENIZER = ProtegrityTokenizer(user=os.getenv("PROTEGRITY_USER", "svc_spark_etl"))
        else:
            _TOKENIZER = MockTokenizer(key=os.getenv("MOCK_TOKEN_KEY", "lab-only-key").encode())
    return _TOKENIZER


def _protect_udf(data_element: str):
    @pandas_udf("string")
    def protect(batch: pd.Series) -> pd.Series:
        values = [None if pd.isna(v) else str(v) for v in batch]
        return pd.Series(_get_tokenizer().protect(values, data_element))

    return protect


def protect_column(col: Column, data_element: str) -> Column:
    return _protect_udf(data_element)(col)


def protect_pii(df: DataFrame, columns: dict = None) -> DataFrame:
    """Tokenize every configured PII column that is present in df."""
    for name, data_element in (columns or PII_COLUMNS).items():
        if name in df.columns:
            df = df.withColumn(name, protect_column(F.col(name), data_element))
    return df
