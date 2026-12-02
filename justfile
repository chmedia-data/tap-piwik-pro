default:
    @just --list

install:
    uv tool install .

sync:
    uv sync

about:
    uv run tap-piwik-pro --about

test:
    uv run pytest

lint:
    uvx ruff check .
    uvx ruff format --check .

# full run against the API configured in .env, records to output/
run:
    mkdir -p output
    uv run tap-piwik-pro --config ENV > output/run.singer

meltano-run:
    meltano run tap-piwik-pro target-jsonl
