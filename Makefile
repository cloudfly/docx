.PHONY: run

build:
	go build -o docx

pub:
	GOOS=linux GOARCH=amd64 go build -o docx-prod
	scp docx-prod root@123.207.216.116:/root/docx-prod

dev:
	go run ./ --mongo.uri mongodb://127.0.0.1:27017/docx