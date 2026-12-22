# Blinkut Flash Sale

Zero-oversell inventory and checkout pipeline built with Node.js 20, TypeScript, Fastify, PostgreSQL 16 (isolated schemas: `catalog`, `inventory`, `checkout`, `worker`), and Redis 7 (cache + Redis Streams + DLQ).

## Quickstart

```bash
cp .env.example .env
docker compose up -d
npm install
npm run typecheck
```

## Documentation

- API Contracts: [docs/openapi.yaml](docs/openapi.yaml)
- Event Schemas: [docs/events.md](docs/events.md)
