"""Shared Spark text expressions (single implementation for silver and agents)."""

from __future__ import annotations

import re
import unicodedata

import pandas as pd
from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StringType

_INVISIBLES = r"[​‌‍⁠﻿­]"
_WEEKDAYS = r"\b(monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b"


@pandas_udf(StringType())
def _nfkc(s: pd.Series) -> pd.Series:
    return s.map(lambda v: unicodedata.normalize("NFKC", v) if isinstance(v, str) else v)


def normalize_python(value: str) -> str:
    """Python mirror of normalize_text_col, for normalizing config values."""
    v = unicodedata.normalize("NFKC", value).lower()
    v = re.sub("[​‌‍⁠﻿­]", "", v)
    return re.sub(r"\s+", " ", v).strip()


def normalize_text_col(c: Column) -> Column:
    """NFKC, lower, strip NBSP/zero-width/BOM, collapse whitespace, trim."""
    t = F.lower(_nfkc(c.cast("string")))
    t = F.regexp_replace(t, _INVISIBLES, "")
    t = F.regexp_replace(t, r"\s+", " ")
    return F.trim(t)


def normalized_hash_col(c: Column) -> Column:
    return F.sha2(normalize_text_col(c), 256)


def template_col(c: Column, entity_values: dict[str, list[str]]) -> Column:
    """Normalize, then entity values -> <key> (longest first), digit runs -> #, weekdays -> <day>."""
    t = normalize_text_col(c)
    pairs = [
        (normalize_python(v), key)
        for key, values in entity_values.items()
        for v in values
        if normalize_python(v)
    ]
    for value, key in sorted(pairs, key=lambda p: len(p[0]), reverse=True):
        t = F.regexp_replace(t, "(?i)" + re.escape(value), f"<{key}>")
    t = F.regexp_replace(t, r"\d+", "#")
    return F.regexp_replace(t, _WEEKDAYS, "<day>")
