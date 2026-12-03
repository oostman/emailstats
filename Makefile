.PHONY: up reset-db

up:
	docker compose up --build

reset-db:
	docker compose exec -T app /emailstats reset-db
