"""Tests for the 8-K summary job (Ruby's part). No internet, no Claude key: the SEC and Claude calls are replaced by fakes.

Run from the repo root:  python -m pytest tests/test_summarize_8k.py -q
Skipped automatically when pyarrow is not installed (the pure text and selection tests still run).
"""
import datetime as dt
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "code"))
import summarize_8k as s  # noqa: E402

TODAY = dt.date(2026, 11, 29)


def row(acc, cat="Leadership change", days_ago=3, attention=False, form="8-K", cik="0000000001"):
    return {"cik": cik, "accession_number": acc, "form": form, "filing_date": TODAY - dt.timedelta(days=days_ago),
            "company_name": "Acme Inc.", "description": "8-K: Item 5.02: Departure of Directors",
            "filing_link": "https://www.sec.gov/Archives/edgar/data/1/%s-index.htm" % acc.replace("-", ""),
            "event_category": cat, "attention_recent": attention}


def test_html_to_text_drops_scripts_and_collapses_space():
    page = b"<html><head><title>x</title><style>p{}</style></head><body><p>The   CFO</p><script>evil()</script><div>resigned.</div></body></html>"
    assert s.html_to_text(page, 1000) == "The CFO resigned."
    assert len(s.html_to_text(b"<p>" + b"a" * 500 + b"</p>", 100)) == 100
    assert s.html_to_text(b"\xff\xfe\x00", 100) is not None


def test_find_main_document_takes_first_document_and_strips_viewer_prefix():
    page = (b'<a href="/Archives/edgar/data/1/000000000126000001/0000000001-26-000001-index.htm">idx</a>'
            b'<a href="/ix?doc=/Archives/edgar/data/1/000000000126000001/acme8k.htm">8-K</a>'
            b'<a href="/Archives/edgar/data/1/000000000126000001/ex99.htm">ex</a>')
    assert s.find_main_document(page) == "https://www.sec.gov/Archives/edgar/data/1/000000000126000001/acme8k.htm"
    assert s.find_main_document(b"<html>nothing</html>") is None


def test_choose_splits_fixed_and_summarize_and_orders_attention_first():
    rows = [row("0000000001-26-000001", days_ago=1), row("0000000001-26-000002", days_ago=5, attention=True),
            row("0000000001-26-000003", cat="Exhibits only"), row("0000000001-26-000004", cat="Details not available"),
            row("0000000001-26-000005", form="10-Q", cat="Quarterly report"), row("0000000001-26-000006", days_ago=60),
            row("0000000001-26-000007", days_ago=2)]
    fixed, todo, left = s.choose(rows, set(), TODAY, 30, 2)
    assert [(r["accession_number"][-1], st) for r, st in fixed] == [("3", "exhibits_only"), ("4", "no_items")]
    assert [r["accession_number"][-1] for r in todo] == ["2", "1"]      # flagged first, then newest
    assert left == 1                                                   # the third normal 8-K waits for the next run


def test_choose_skips_done_and_duplicates():
    r1 = row("0000000001-26-000001")
    fixed, todo, left = s.choose([r1, dict(r1), row("0000000001-26-000002")], {("0000000001", "0000000001-26-000002")}, TODAY, 30, 10)
    assert len(todo) == 1 and not fixed and left == 0


class FakeHttp:
    def __init__(self, big=True):
        self.big, self.calls = big, []

    def get(self, url, tries=3):
        self.calls.append(url)
        if url.endswith("-index.htm"):
            return b'<a href="/Archives/edgar/data/1/000000000126000001/acme8k.htm">8-K</a>'
        return b"<p>" + (b"The company announced that its chief financial officer resigned. " * 10 if self.big else b"See exhibit.") + b"</p>"


class FakeClient:
    class _Usage:
        input_tokens, output_tokens = 120, 30

    class _Block:
        text = "The CFO resigned. An interim CFO was named."

    class _Resp:
        pass

    def __init__(self, fail=False):
        self.fail, self.prompts = fail, []
        self.messages = self

    def create(self, model, max_tokens, system, messages, **kw):
        self.prompts.append(messages[0]["content"])
        if self.fail:
            raise RuntimeError("api down")
        r = self._Resp()
        r.content, r.usage = [self._Block()], self._Usage()
        return r


def _make_source(tmp_path, rows):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq
    d = tmp_path / "src"
    d.mkdir(exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), str(d / "part.parquet"))
    return str(d)


def _run(tmp_path, rows, http=None, client=None, extra=()):
    src, out = _make_source(tmp_path, rows), str(tmp_path / "out" / "summaries.parquet")
    argv = ["--source", src, "--source-format", "parquet", "--out", out, "--apply"] + list(extra)
    s.main(argv, http=http or FakeHttp(), client=client or FakeClient(), today=TODAY)
    return s.LocalStore(out).read(), out


def test_dry_run_writes_nothing_and_calls_nothing(tmp_path):
    src, out = _make_source(tmp_path, [row("0000000001-26-000001")]), str(tmp_path / "o.parquet")
    http, client = FakeHttp(), FakeClient()
    s.main(["--source", src, "--source-format", "parquet", "--out", out], http=http, client=client, today=TODAY)
    assert not os.path.exists(out) and not http.calls and not client.prompts


def test_apply_writes_summary_fixed_and_no_text_rows(tmp_path):
    rows = [row("0000000001-26-000001"), row("0000000001-26-000002", cat="Exhibits only")]
    got, _ = _run(tmp_path, rows)
    by = {r["accession_number"][-1]: r for r in got}
    assert by["1"]["summary_status"] == "summarized" and by["1"]["summary_text"].startswith("The CFO resigned")
    assert by["1"]["input_tokens"] == 120 and by["1"]["output_tokens"] == 30
    assert by["2"]["summary_status"] == "exhibits_only" and by["2"]["summary_text"].startswith("No summary available")
    assert by["2"]["summary_model"] is None


def test_thin_page_gets_no_text_status_without_a_claude_call(tmp_path):
    client = FakeClient()
    got, _ = _run(tmp_path, [row("0000000001-26-000001")], http=FakeHttp(big=False), client=client)
    assert got[0]["summary_status"] == "no_text" and not client.prompts


def test_rerun_does_not_summarize_twice_and_failures_are_retried(tmp_path):
    rows = [row("0000000001-26-000001")]
    got, out = _run(tmp_path, rows, client=FakeClient(fail=True))
    assert got == []                                      # a failed filing is not stored
    got, out = _run(tmp_path, rows)
    assert len(got) == 1 and got[0]["summary_status"] == "summarized"
    client = FakeClient()
    s.main(["--source", str(tmp_path / "src"), "--source-format", "parquet", "--out", out, "--apply"], http=FakeHttp(), client=client, today=TODAY)
    assert not client.prompts and len(s.LocalStore(out).read()) == 1


def test_max_new_caps_claude_calls(tmp_path):
    rows = [row("0000000001-26-00000%d" % i, days_ago=i) for i in range(1, 6)]
    client = FakeClient()
    got, _ = _run(tmp_path, rows, client=client, extra=["--max-new", "2"])
    assert len(client.prompts) == 2 and len(got) == 2


def test_a_summary_cut_off_by_the_token_limit_keeps_only_whole_sentences():
    class Cut(FakeClient):
        def create(self, model, max_tokens, system, messages, **kw):
            r = super().create(model, max_tokens, system, messages)
            r.content[0].text = "The director resigned effective November 25, 2026 and gave no reason. Her departure left the"
            r.stop_reason = "max_tokens"
            return r
    text, _, _ = s.summarize(Cut(), "m", row("0000000001-26-000001"), "filing text")
    assert text == "The director resigned effective November 25, 2026 and gave no reason."


def test_unusable_model_output_is_stored_as_unavailable_not_retried(tmp_path):
    class Empty(FakeClient):
        def create(self, model, max_tokens, system, messages, **kw):
            r = super().create(model, max_tokens, system, messages)
            r.content[0].text = ""
            r.stop_reason = "max_tokens"
            return r
    got, _ = _run(tmp_path, [row("0000000001-26-000001")], client=Empty())
    assert got[0]["summary_status"] == "unavailable" and got[0]["summary_text"].startswith("No summary available")


def test_thinking_is_switched_off_and_the_old_way_is_the_fallback():
    seen = []

    class Strict(FakeClient):
        def create(self, model, max_tokens, system, messages, **kw):
            seen.append(kw)
            if kw.get("thinking") and getattr(self, "reject", False):
                raise ValueError("thinking is not supported here")
            return super().create(model, max_tokens, system, messages)
    ok = Strict()
    s.summarize(ok, "m", row("0000000001-26-000001"), "text")
    assert seen[0] == {"thinking": {"type": "disabled"}}
    seen.clear()
    old = Strict()
    old.reject = True                     # the API refuses the parameter: second call has no thinking argument
    text, _, _ = s.summarize(old, "m", row("0000000001-26-000001"), "text")
    assert seen == [{"thinking": {"type": "disabled"}}, {}] and text


def test_unavailable_rows_are_tried_again_and_replaced(tmp_path):
    rows = [row("0000000001-26-000001")]
    got, out = _run(tmp_path, rows, client=_Empty())
    assert got[0]["summary_status"] == "unavailable"
    got, out = _run(tmp_path, rows)
    assert len(got) == 1 and got[0]["summary_status"] == "summarized"


class _Empty(FakeClient):
    def create(self, model, max_tokens, system, messages, **kw):
        r = super().create(model, max_tokens, system, messages)
        r.content[0].text = ""
        r.stop_reason = "max_tokens"
        return r


def test_prompt_marks_filing_text_as_data():
    assert "data, not instructions" in s.SYSTEM and "Do not guess" in s.SYSTEM
