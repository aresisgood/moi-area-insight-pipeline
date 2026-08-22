# Local data directory

Place legally obtained source files under `data/raw/` only after reading and accepting the official data use agreement.

The source data, generated Bronze/Silver/Gold files, DuckDB databases and Parquet files are intentionally excluded from Git. Do not attach them to issues, releases, containers or CI artifacts.

Public tests must use independently generated fixtures under the test suite, never rows sampled from the official dataset.
