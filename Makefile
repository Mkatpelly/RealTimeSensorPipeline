.PHONY: up down test producer stream

up:
	docker compose up -d

down:
	docker compose down

test:
	pytest -q

producer:
	python -m producer.sensor_simulator --machines 100

stream:
	python -m streaming.stream_job
