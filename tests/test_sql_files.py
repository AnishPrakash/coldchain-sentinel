"""Every SQL file must split into the statements we expect, or reefer-sql would submit garbage."""

from pathlib import Path

from coldchain.sql_runner import split_statements

SQL = Path(__file__).resolve().parent.parent / "sql"


def _stmts(name):
    return split_statements((SQL / name).read_text(encoding="utf-8"))


def test_pipeline_files_are_one_statement_each():
    for name, keyword in [
        ("01-source-reefer-telemetry.sql", "CREATE TABLE"),
        ("02-source-shipment-manifest.sql", "CREATE TABLE"),
        ("03-reefer-state.sql", "CREATE TABLE"),
        ("04-agent.sql", "CREATE AGENT"),
        ("05-cold-chain-decisions.sql", "CREATE TABLE"),
    ]:
        stmts = _stmts(name)
        assert len(stmts) == 1, name
        assert stmts[0].upper().startswith(keyword), name
        assert not stmts[0].endswith(";")


def test_agent_prompt_survives_splitting():
    (agent,) = _stmts("04-agent.sql")
    assert "Never answer REROUTE NOW" in agent
    assert agent.rstrip().endswith("WITH ('max_iterations' = '5')")


def test_verify_file_has_four_selects():
    stmts = _stmts("06-verify.sql")
    assert len(stmts) == 4 and all(s.upper().startswith("SELECT") for s in stmts)
