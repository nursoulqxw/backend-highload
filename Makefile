.PHONY: install proto test lint bench up down fix

# Generate Python code from proto/counter.proto into app/grpc_api/generated/.
# The "-I app/grpc_api/generated=proto" trick makes the generated code use
# full imports (from app.grpc_api.generated import counter_pb2).
proto:
	poetry run python -m grpc_tools.protoc \
		-I app/grpc_api/generated=proto \
		--python_out=. --pyi_out=. --grpc_python_out=. \
		app/grpc_api/generated/counter.proto

install:
	poetry install

test:
	poetry run pytest -v

lint:
	poetry run ruff check .
	poetry run ruff format --check .

# Runs inside Docker, next to the servers (see the benchmark service in docker-compose.yml).
bench:
	docker compose run --rm benchmark

up:
	docker compose up --build

down:
	docker compose down

fix:
	poetry run ruff check --fix .
	poetry run ruff format .