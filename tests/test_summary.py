import io

from pipeline.orchestration.summary import WIDTH, file_list, format_bronze, use_color


def _bronze(**kw):
    args = dict(run_id="r1", ingested=[], skipped=[], blocked=[], rows=0, duration=1.0)
    return format_bronze(**{**args, **kw})


def test_bronze_block_layout():
    text = _bronze(ingested=["data/raw/raw_tickets.csv"], rows=10280, duration=6.21)
    assert text.splitlines() == [
        "── Bronze " + "─" * (WIDTH - 10),
        "  run         r1",
        "  ingested    1 file     raw_tickets.csv",
        "  skipped     0 files",
        "  rows added  10,280",
        "  duration    6.2s",
        "─" * WIDTH,
    ]


def test_bronze_names_skipped_and_blocked_files():
    text = _bronze(skipped=["a.csv", "data/raw/b.csv"], blocked=["bad.csv"])
    assert "  skipped     2 files    a.csv, b.csv  (already ingested)" in text
    assert "  blocked     1 file     bad.csv  (see errors above)" in text


def test_no_blocked_row_when_nothing_blocked():
    assert "blocked" not in _bronze()


def test_file_list_truncates():
    assert file_list(["a", "b", "c", "d", "e"]) == "a, b, c, +2 more"
    assert file_list(["x/a.csv"]) == "a.csv"


def test_colour_only_on_a_terminal(monkeypatch):
    class Tty(io.StringIO):
        def isatty(self):
            return True

    monkeypatch.delenv("NO_COLOR", raising=False)
    assert use_color(Tty()) is True
    assert use_color(io.StringIO()) is False
    monkeypatch.setenv("NO_COLOR", "1")
    assert use_color(Tty()) is False


def test_plain_text_by_default():
    assert "\033[" not in _bronze(blocked=["bad.csv"])
    assert "\033[31m" in _bronze(blocked=["bad.csv"], color=True)
