# Welcome to the Trilogy Contributing Guide <!-- omit in toc -->

Thank you for investing your time in contributing to our project!

Read our [Code of Conduct](./CODE_OF_CONDUCT.md) to keep our community approachable and respectable.

This guide gives an overview of the contribution workflow, from opening an issue to creating, reviewing and merging a PR.

## New contributor guide

To get an overview of the project, read the [README](./README.md). Here are some resources to help you get started with open source contributions:

- [Finding ways to contribute to open source on GitHub](https://docs.github.com/en/get-started/exploring-projects-on-github/finding-ways-to-contribute-to-open-source-on-github)
- [Set up Git](https://docs.github.com/en/get-started/getting-started-with-git/set-up-git)
- [GitHub flow](https://docs.github.com/en/get-started/using-github/github-flow)
- [Collaborating with pull requests](https://docs.github.com/en/github/collaborating-with-pull-requests)

### Issues

#### Create a new issue

If you spot a problem, [search if an issue already exists](https://docs.github.com/en/github/searching-for-information-on-github/searching-on-github/searching-issues-and-pull-requests#search-by-the-title-body-or-comments). If a related issue doesn't exist, you can open a new issue.

Security vulnerabilities are the exception: follow [SECURITY.md](./SECURITY.md) and do not post details in a public issue.

#### Solve an issue

Scan through our [existing issues](https://github.com/trilogy-data/pytrilogy/issues) to find one that interests you. You can narrow down the search using `labels` as filters.

## Setting Up Your Environment

Python 3.11+ is required, and a Rust toolchain is needed to build the native extension (the package builds with [maturin](https://www.maturin.rs/)).

Work in a virtual environment at the root of the repository:

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt -r requirements-test.txt
pip install -e .
```

## Code Style

The project is fully type-hinted. Before opening a PR, run:

```bash
ruff check . --fix
mypy trilogy
black .
```

## Running Tests

Tests are written in pytest. Most of the suite runs locally against DuckDB with no extra setup:

```bash
python -m pytest tests -m "not adventureworks_execution"
```

A portion of the tests (marked `adventureworks_execution`) run against an AdventureWorksDW2019 example database in Microsoft SQL Server, which the
tests start as a docker container if one is not already running. Docker is strongly recommended for these; guidance for a non-docker SQL Server is not provided.

Before running them you must build the docker image. From the root of this repository run the following to fetch the database backup and build the image:

```bash
/bin/bash ./docker/build_image.sh
```

On Windows, download the [AdventureWorksDW2019 backup](https://github.com/Microsoft/sql-server-samples/releases/download/adventureworks/AdventureWorksDW2019.bak),
place it in the `./docker` directory, and from the root of the repo run:

```bash
docker build --no-cache ./docker/ -t pyreql-test-sqlserver
```

Then run the full suite:

```bash
python -m pytest tests
```
