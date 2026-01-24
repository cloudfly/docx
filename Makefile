.PHONY: run

build:
	go build -o docx

dev:
	go run ./ --mongo.uri mongodb://127.0.0.1:27017/docx