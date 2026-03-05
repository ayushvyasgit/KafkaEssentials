# --- STAGE 1: The Workshop (Build) ---
  FROM golang:1.26-alpine AS builder

  RUN apk add --no-cache gcc musl-dev
  WORKDIR /app
  
  COPY go.mod go.sum ./
  RUN go mod download
  
  COPY . .
  
  # ARG allows us to pass the folder name during 'docker compose build'
  ARG APP_NAME
  
  # We build from the specific folder passed in (e.g., ./producer/main.go)
  RUN CGO_ENABLED=0 GOOS=linux go build -o myapp ./${APP_NAME}/main.go
  
  
  # --- STAGE 2: The Delivery (Run) ---
  FROM alpine:latest
  RUN adduser -D gopher
  USER gopher
  WORKDIR /home/gopher
  
  COPY --from=builder /app/myapp .
  
  CMD ["./myapp"]