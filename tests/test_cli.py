import pytest

from app.cli import build_parser, main


def test_parses_run_arguments():
    args = build_parser().parse_args(["run", "--year", "2025", "--month", "1"])
    assert (args.year, args.month) == (2025, 1)
    assert args.output == "data/output"


def test_rejects_invalid_month():
    with pytest.raises(SystemExit):
        build_parser().parse_args(["run", "--year", "2025", "--month", "13"])


def test_rejects_year_before_dataset_exists():
    assert main(["run", "--year", "2001", "--month", "1"]) == 2


def test_requires_a_command():
    with pytest.raises(SystemExit):
        build_parser().parse_args([])
