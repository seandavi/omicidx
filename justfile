# Task runner for the workspace root. `just --list` for recipes.
# (packages/omicidx-etl/justfile has the extraction recipes.)

default:
    @just --list

# once per checkout
install:
    uv sync
    cd site && npm ci

# the lint, test and typecheck commands of .github/workflows/ci.yaml
check:
    uv sync
    uv run ruff check packages/
    uv run ruff format --check packages/
    uv lock --locked
    uv run pytest packages/ -x -q
    cd site && npm test && npm run typecheck

# CI's docs job (renders from docs/_freeze/; needs quarto)
docs:
    quarto render docs
