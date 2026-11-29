.PHONY: install run test lint dashboard dagster docs clean

install:        ## dev install with every extra
	pip install -e ".[dev,dashboard,orchestration]"

run:            ## the one command: generate -> ingest -> dbt -> ML -> dbt -> evaluate
	ledgerflow run --docs

test:           ## unit + e2e tests
	pytest

lint:
	ruff check . && ruff format --check . && sqlfluff lint dbt/models

dashboard:
	streamlit run dashboard/app.py

dagster:        ## asset graph UI on :3000
	dagster dev -f orchestration/definitions.py

docs:           ## serve dbt docs on :8080
	cd dbt && dbt docs serve --profiles-dir .

clean:
	rm -rf data warehouse artifacts reports dbt/target
