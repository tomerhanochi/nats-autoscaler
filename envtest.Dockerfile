FROM docker.io/library/golang:1.25.0-trixie

WORKDIR /project

CMD ["make", "test"]