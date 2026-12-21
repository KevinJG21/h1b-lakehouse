import os
from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


@dataclass
class Source:
    name: str
    format: str
    file_pattern: str
    bronze_table: str
    key: str
    landing_path: str | None = None
    description: str = ""


class Config:
    def __init__(self, path: Path | str = ROOT / "config" / "pipeline.yml", lake_path: str | None = None):
        with open(path) as f:
            raw = yaml.safe_load(f)

        self.landing = ROOT / raw["paths"]["landing"]
        self.lake = Path(lake_path) if lake_path else ROOT / raw["paths"]["lake"]
        self.sources = [Source(**s) for s in raw["sources"]]
        self.wage_unit_to_annual: dict[str, int] = raw["wage_unit_to_annual"]
        self.employer_tracked_columns: list[str] = raw["employer_tracked_columns"]
        self.employer_untracked_columns: list[str] = raw.get("employer_untracked_columns", [])
        self.law_firm_aliases: dict[str, str] = raw.get("law_firm_aliases", {})

    def source(self, name: str) -> Source:
        return next(s for s in self.sources if s.name == name)

    def landing_dir(self, source: Source) -> Path:
        return ROOT / source.landing_path if source.landing_path else self.landing

    def table(self, layer: str, name: str) -> str:
        """Path of a delta table, e.g. table('silver', 'lca_case')."""
        return str(self.lake / layer / name)


def sql_settings() -> dict:
    """SQL Server connection details. Read from the environment (.env is loaded by __main__)."""
    return {
        "host": os.getenv("SQL_HOST", "localhost"),
        "port": int(os.getenv("SQL_PORT", "1433")),
        "user": os.getenv("SQL_USER", "sa"),
        "password": os.getenv("SQL_PASSWORD", ""),
        "database": os.getenv("SQL_DATABASE", "h1b_dw"),
    }
