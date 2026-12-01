"""Generic, data-agnostic rule types executed by the silver engine from YAML config."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime, time
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from pipeline.silver.contracts import Rule
from pipeline.common.text import normalize_python, normalize_text_col

GLOBAL_NULL_TOKENS = ["null", "n/a", "na", "none", "-", "?", "???", "tbd", "#n/a", "nan", ""]

_EXCEL_EPOCH_SECONDS = -2209161600  # 1899-12-30T00:00:00Z
_NUMERIC_RE = r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$"
_OFFSET_RE = r"^(.*?)(?:[zZ]|([+-])(\d{2}):(\d{2}))$"


@dataclass
class RuleContext:
    run_date: date
    entity_values: dict[str, list[str]] = field(default_factory=dict)
    seeds: dict[str, DataFrame] = field(default_factory=dict)


@dataclass
class RuleOutput:
    df: DataFrame
    affected: Column  # boolean expr over the returned df: rows the rule touched


class RuleType(Protocol):
    params_model: type[BaseModel]

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput: ...


RULE_TYPES: dict[str, RuleType] = {}


def register(name: str):
    def deco(cls):
        RULE_TYPES[name] = cls()
        return cls

    return deco


@dataclass
class ColumnResult:
    value: Column  # parsed/cleaned value for the column
    changed: Column  # boolean: rows whose value this rule rewrote (incl. harmless normalization)
    flags: list[tuple[Column, str]] = field(default_factory=list)  # (violation cond, default label)

    @property
    def violation(self) -> Column:
        v = F.lit(False)
        for cond, _ in self.flags:
            v = v | F.coalesce(cond, F.lit(False))
        return v


class StrictParams(BaseModel):
    model_config = ConfigDict(extra="forbid")


def marker_name(rule_id: str) -> str:
    """Hidden boolean column carrying `affected`; underscore-prefixed so the engine can drop it."""
    return "_affected_" + re.sub(r"\W", "_", rule_id)


def reason_name(rule_id: str) -> str:
    """Hidden column carrying this rule's own label for the rows it affected (NULL elsewhere)."""
    return "_reason_" + re.sub(r"\W", "_", rule_id)


def _labels(pairs: list[tuple[Column, Column | str]]) -> Column:
    """Comma-joined labels whose condition holds; NULL when none do."""
    r = F.concat_ws(",", *[F.when(F.coalesce(c, F.lit(False)), F.lit(l) if isinstance(l, str) else l) for c, l in pairs])
    return F.when(r != "", r)


class ColumnRule:
    """Applies `column()` to every column in rule.columns.

    The parsed value is written back only for actions fix/nullify; flags (label =
    rule.flag or the type default) are always written to `<col>_flag` (comma-joined
    with any existing flag). `affected` is value-changed OR violation for fix/nullify,
    violation only for flag/quarantine.
    """

    params_model: type[BaseModel]

    def column(self, c: Column, p, ctx: RuleContext, action: str) -> ColumnResult:
        raise NotImplementedError

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        write_back = rule.action in ("fix", "nullify")
        marker = marker_name(rule.id)
        reason = reason_name(rule.id)
        df = df.withColumns({marker: F.lit(False), reason: F.lit(None).cast("string")})
        for name in rule.columns:
            res = self.column(F.col(name), p, ctx, rule.action)
            flag_name = f"{name}_flag"
            flag = F.col(flag_name) if flag_name in df.columns else F.lit(None).cast("string")
            for cond, label in res.flags:
                flag = F.when(cond, F.concat_ws(",", flag, F.lit(rule.flag or label))).otherwise(flag)
            touched = res.violation if not write_back else (F.coalesce(res.changed, F.lit(False)) | res.violation)
            cols = {marker: F.col(marker) | touched}
            if res.flags:
                cols[reason] = F.concat_ws(",", F.col(reason), _labels([(c, rule.flag or l) for c, l in res.flags]))
                cols[reason] = F.when(cols[reason] != "", cols[reason])
            if res.flags:
                cols[flag_name] = flag
            if write_back:
                cols[name] = res.value
            df = df.withColumns(cols)  # all exprs resolve against the pre-overwrite df
        return RuleOutput(df, F.col(marker))


def _is_null_token(c: Column, extra: list[str] | None = None) -> Column:
    tokens = GLOBAL_NULL_TOKENS + [normalize_python(t) for t in (extra or [])]
    return normalize_text_col(c).isin(tokens)


is_null_token = _is_null_token  # public alias for non-silver consumers (agents/evidence/profiler)


def _changed(original: Column, parsed: Column) -> Column:
    return original.isNotNull() & ~parsed.cast("string").eqNullSafe(original.cast("string"))


class NullTokensParams(StrictParams):
    extra_tokens: list[str] = []


@register("null_tokens")
class NullTokens(ColumnRule):
    """Treat the given tokens (plus global null tokens) as NULL."""
    params_model = NullTokensParams

    def column(self, c, p, ctx, action):
        hit = c.isNotNull() & _is_null_token(c, p.extra_tokens)
        return ColumnResult(F.when(~hit, c), hit, [(hit, "null_token")])


class TextSanitizeParams(StrictParams):
    escape_formula: bool = False


@register("text_sanitize")
class TextSanitize(ColumnRule):
    """Clean text columns (whitespace, control characters; optionally neutralize spreadsheet formulas)."""
    params_model = TextSanitizeParams

    def column(self, c, p, ctx, action):
        s = c.cast("string")
        t = F.regexp_replace(s, "[   ]", " ")
        t = F.regexp_replace(t, "[​‌‍⁠﻿­]", "")
        t = F.translate(t, "‘’“”", "''\"\"")
        flags = []
        if p.escape_formula:
            formula = t.rlike(r"^[\s\x00-\x1f]*[=+\-@\t\r]")
            flags.append((formula, "formula_injection"))
            if action == "fix":
                t = F.when(formula, F.concat(F.lit("'"), t)).otherwise(t)
            elif action == "nullify":
                t = F.when(~F.coalesce(formula, F.lit(False)), t)
        return ColumnResult(t, _changed(s, t), flags)


class ParseTimestampParams(StrictParams):
    formats: list[str]
    epoch: bool = True
    excel_serial: bool = True
    min_date: str = "2000-01-01"
    future_tolerance_days: int = 1


@register("parse_timestamp")
class ParseTimestamp(ColumnRule):
    """Parse strings to timestamps with the listed formats (UTC); unparseable values are affected."""
    params_model = ParseTimestampParams

    def column(self, c, p, ctx, action):
        s = F.trim(c.cast("string"))
        null_tok = _is_null_token(c)

        def by_formats(x: Column) -> Column:
            return F.coalesce(*[F.to_timestamp(x, f) for f in p.formats], F.lit(None).cast("timestamp"))

        parsed = by_formats(s)
        if p.epoch:
            parsed = F.coalesce(
                parsed,
                F.when(s.rlike(r"^\d{10}$"), F.timestamp_seconds(s.cast("long"))),
                F.when(s.rlike(r"^\d{13}$"), F.timestamp_millis(s.cast("long"))),
            )
        if p.excel_serial:
            parsed = F.coalesce(
                parsed,
                F.when(
                    s.rlike(r"^\d{5}(\.\d+)?$"),
                    F.timestamp_seconds(F.lit(_EXCEL_EPOCH_SECONDS) + s.cast("double") * 86400),
                ),
            )
        # trailing Z / +hh:mm offset: parse the remainder and shift to UTC
        has_offset = s.rlike(_OFFSET_RE) & s.rlike(r"(?i)(z|[+-]\d{2}:\d{2})$")
        base = F.regexp_extract(s, _OFFSET_RE, 1)
        sign = F.when(F.regexp_extract(s, _OFFSET_RE, 2) == "-", -1).otherwise(1)
        offset_s = sign * (
            F.coalesce(F.regexp_extract(s, _OFFSET_RE, 3).cast("int"), F.lit(0)) * 3600
            + F.coalesce(F.regexp_extract(s, _OFFSET_RE, 4).cast("int"), F.lit(0)) * 60
        )
        local = by_formats(base)
        shifted = F.timestamp_micros(F.unix_micros(local) - offset_s.cast("long") * 1_000_000)
        parsed = F.coalesce(parsed, F.when(has_offset, shifted))

        lo = F.lit(datetime.fromisoformat(p.min_date)).cast("timestamp")
        hi = F.lit(datetime.combine(ctx.run_date, time.min)).cast("timestamp") + F.expr(
            f"INTERVAL {int(p.future_tolerance_days)} DAYS"
        )
        out_of_range = parsed.isNotNull() & ((parsed < lo) | (parsed > hi))
        unparseable = s.isNotNull() & ~null_tok & parsed.isNull()
        value = F.when(~out_of_range, parsed)
        return ColumnResult(
            value,
            _changed(c.cast("string"), value),
            [(out_of_range, "out_of_range"), (unparseable, "unparseable")],
        )


def _numeric(c: Column, decimal: str, strip: list[str]):
    """Return (trimmed string, finite double or NULL)."""
    s = F.trim(c.cast("string"))
    t = s
    for sym in strip:
        t = F.regexp_replace(t, re.escape(sym), "")
    t = F.regexp_replace(t, r"\s+", "")
    if decimal == ",":
        t = F.regexp_replace(F.regexp_replace(t, r"\.", ""), ",", ".")
    else:
        t = F.regexp_replace(t, ",", "")
    num = F.when(t.rlike(_NUMERIC_RE), t.cast("double"))
    inf = F.lit(float("inf"))
    num = F.when(~F.isnan(num) & (F.abs(num) < inf), num)
    return s, num


class ParseMoneyParams(StrictParams):
    allow_negative: bool = False
    decimal: str = "."
    currency_symbols: list[str] = ["$", "€", "£"]


@register("parse_money")
class ParseMoney(ColumnRule):
    """Parse currency strings to doubles; unparseable or disallowed negative values are affected."""
    params_model = ParseMoneyParams

    def column(self, c, p, ctx, action):
        s, num = _numeric(c, p.decimal, p.currency_symbols)
        null_tok = _is_null_token(c)
        negative = num.isNotNull() & (num < 0) & F.lit(not p.allow_negative)
        unparseable = s.isNotNull() & ~null_tok & num.isNull()
        value = F.when(~negative, num)
        return ColumnResult(
            value,
            _changed(c.cast("string"), value),
            [(unparseable, "unparseable"), (negative, "negative")],
        )


class ParseNumberParams(StrictParams):
    allow_negative: bool = True
    integer: bool = False


@register("parse_number")
class ParseNumber(ColumnRule):
    """Parse numeric strings to double or int; unparseable values are affected."""
    params_model = ParseNumberParams

    def column(self, c, p, ctx, action):
        s, num = _numeric(c, ".", [])
        null_tok = _is_null_token(c)
        negative = num.isNotNull() & (num < 0) & F.lit(not p.allow_negative)
        fractional = num.isNotNull() & (num != F.floor(num)) & F.lit(p.integer)
        unparseable = s.isNotNull() & ~null_tok & num.isNull()
        value = F.when(~negative & ~fractional, num)
        if p.integer:
            value = value.cast("long")
        return ColumnResult(
            value,
            _changed(c.cast("string"), value),
            [(unparseable, "unparseable"), (negative, "negative"), (fractional, "not_integer")],
        )


# --------------------------------------------------------------------------- validation types


def emit(
    df: DataFrame,
    rule: Rule,
    *,
    touched: Column,
    flags: list[tuple[str, Column, Column | str]] | None = None,
    values: dict[str, Column] | None = None,
    reason: Column | str | None = None,
) -> RuleOutput:
    """Write the hidden marker, comma-joined flags (flag_col, condition, label) and new/rewritten columns.

    All expressions resolve against the incoming df (single withColumns), flags to the same
    column chain in order.
    """
    marker = marker_name(rule.id)
    cols: dict[str, Column] = {marker: F.coalesce(touched, F.lit(False))}
    if reason is not None:
        r = F.lit(reason) if isinstance(reason, str) else reason
        cols[reason_name(rule.id)] = F.when(cols[marker], r)
    else:
        cols[reason_name(rule.id)] = _labels([(cond, label) for _, cond, label in flags or []])
    for flag_col, cond, label in flags or []:
        cur = cols.get(flag_col)
        if cur is None:
            cur = F.col(flag_col) if flag_col in df.columns else F.lit(None).cast("string")
        lab = F.lit(label) if isinstance(label, str) else label
        cols[flag_col] = F.when(F.coalesce(cond, F.lit(False)), F.concat_ws(",", cur, lab)).otherwise(cur)
    cols.update(values or {})
    return RuleOutput(df.withColumns(cols), F.col(marker))


def _present(c: Column) -> Column:
    return c.isNotNull() & (F.trim(c.cast("string")) != "")


class EnumMapParams(StrictParams):
    mapping: dict[str, str] | None = None
    seed: str | None = None
    seed_key: str = "key"
    seed_value: str = "value"
    unknown: str = "Unknown"
    output_column: str | None = None

    def model_post_init(self, __context) -> None:
        if self.mapping is None and self.seed is None:
            raise ValueError("enum_map needs `mapping` and/or `seed`")


@register("enum_map")
class EnumMap:
    """Normalized lookup; unseen non-null -> `unknown` + flag `unmapped`; NULL stays NULL.

    Without output_column the mapped value replaces the column only for fix/nullify.
    """

    params_model = EnumMapParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        write_back = rule.action in ("fix", "nullify")
        name = rule.columns[0]
        c = F.col(name)
        n = normalize_text_col(c)
        mapped = F.lit(None).cast("string")
        if p.mapping:
            pairs = [x for k, v in p.mapping.items() for x in (F.lit(normalize_python(k)), F.lit(v))]
            mapped = F.create_map(*pairs)[n]
        k_, v_, m_ = "_enum_k", "_enum_v", "_enum_m"
        if p.seed is not None:
            seed = ctx.seeds[p.seed].select(
                normalize_text_col(F.col(p.seed_key)).alias(k_), F.col(p.seed_value).cast("string").alias(v_)
            )
            dups = seed.groupBy(k_).agg(F.countDistinct(F.coalesce(F.col(v_), F.lit("\0<NULL>"))).alias("_n")).where("_n > 1")
            if dups.limit(1).count():
                keys = sorted(r[k_] for r in dups.limit(10).collect())
                raise ValueError(f"enum_map: seed {p.seed!r} has conflicting values for normalized key(s) {keys}")
            seed = seed.dropDuplicates([k_])
            df = df.join(F.broadcast(seed), n == F.col(k_), "left")
            mapped = F.coalesce(mapped, F.col(v_))
        df = df.withColumn(m_, mapped).drop(*[x for x in (k_, v_) if x in df.columns])
        m = F.col(m_)
        unmapped = c.isNotNull() & m.isNull()
        value = F.when(c.isNotNull(), F.coalesce(m, F.lit(p.unknown)))
        target = p.output_column or name
        values = {target: value} if (p.output_column or write_back) else {}
        changed = c.isNotNull() & ~value.eqNullSafe(c.cast("string"))
        touched = unmapped if (rule.action in ("flag", "quarantine") or p.output_column) else changed | unmapped
        out = emit(df, rule, touched=touched, flags=[(f"{name}_flag", unmapped, rule.flag or "unmapped")], values=values)
        return RuleOutput(out.df.drop(m_), out.affected)


class RangeParams(StrictParams):
    min: float | None = None
    max: float | None = None
    sentinels: list[float] = []


@register("range")
class RangeRule(ColumnRule):
    """Values outside min/max, or equal to a sentinel value, are affected."""
    params_model = RangeParams

    def column(self, c, p, ctx, action):
        num = c.cast("double")
        sentinel = num.isin(*p.sentinels) if p.sentinels else F.lit(False)
        out = F.lit(False)
        if p.min is not None:
            out = out | (num < p.min)
        if p.max is not None:
            out = out | (num > p.max)
        sentinel = F.coalesce(sentinel & num.isNotNull(), F.lit(False))
        out = F.coalesce(out & ~sentinel, F.lit(False))
        bad = sentinel | out
        return ColumnResult(F.when(~bad, c), bad, [(sentinel, "sentinel"), (out, "out_of_range")])


class PatternParams(StrictParams):
    regex: str


@register("pattern")
class PatternRule(ColumnRule):
    """Non-null values not matching the regex are affected."""
    params_model = PatternParams

    def column(self, c, p, ctx, action):
        bad = c.isNotNull() & ~c.cast("string").rlike(p.regex)
        return ColumnResult(F.when(~bad, c), bad, [(bad, "pattern_mismatch")])


class FieldOrderParams(StrictParams):
    before: str
    after: str
    flag_column: str
    flag_value: str


@register("field_order")
class FieldOrder:
    """Flag rows where `after` is earlier than `before`; values are never changed."""

    params_model = FieldOrderParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        bad = F.col(p.after) < F.col(p.before)
        return emit(df, rule, touched=bad, flags=[(p.flag_column, bad, rule.flag or p.flag_value)])


class ConditionalPresenceParams(StrictParams):
    if_column: str
    in_values: list[str]
    then_column: str
    expect: Literal["present", "absent"]
    flag_column: str
    flag_value: str


@register("conditional_presence")
class ConditionalPresence:
    """Flag rows where then_column is missing (or present) when if_column holds one of the given values."""
    params_model = ConditionalPresenceParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        cond = normalize_text_col(F.col(p.if_column)).isin([normalize_python(v) for v in p.in_values])
        here = _present(F.col(p.then_column))
        bad = cond & (~here if p.expect == "present" else here)
        return emit(df, rule, touched=bad, flags=[(p.flag_column, bad, rule.flag or p.flag_value)])


class TestRecordParams(StrictParams):
    columns: list[str]
    patterns: list[str] = [r"^test\b", r"\btest (building|user|record)\b"]


@register("test_record")
class TestRecord:
    """Flag rows whose normalized text in any listed column matches any pattern (flag -> `<first col>_flag`)."""

    __test__ = False
    params_model = TestRecordParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        hit = F.lit(False)
        for col in p.columns:
            n = normalize_text_col(F.col(col))
            for pat in p.patterns:
                hit = hit | F.coalesce(n.rlike(pat), F.lit(False))
        base = rule.columns[0] if rule.columns else p.columns[0]
        return emit(df, rule, touched=hit, flags=[(f"{base}_flag", hit, rule.flag or "test_data")])


class KeyParams(StrictParams):
    column: str
    pattern: str | None = None


@register("key")
class KeyRule:
    """Null / null-token / blank / pattern-failing key -> affected (flag `missing_key`)."""

    params_model = KeyParams

    def apply(self, df: DataFrame, rule: Rule, ctx: RuleContext) -> RuleOutput:
        p = self.params_model.model_validate(rule.params)
        c = F.col(p.column)
        bad = c.isNull() | _is_null_token(c)
        if p.pattern:
            bad = bad | ~F.trim(c.cast("string")).rlike(p.pattern)
        values = {p.column: F.when(~bad, c)} if rule.action in ("fix", "nullify") else {}
        return emit(df, rule, touched=bad, flags=[(f"{p.column}_flag", bad, rule.flag or "missing_key")], values=values)


from pipeline.silver import rule_types_xrow  # noqa: E402,F401  (registers cross-row types)
