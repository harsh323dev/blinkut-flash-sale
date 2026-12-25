# Multi-stage production Dockerfile for Blinkut Flash Sale Unified Gateway + Dashboard

FROM node:20-alpine AS builder
WORKDIR /app

# Install root & workspace dependencies
COPY package.json package-lock.json tsconfig.base.json ./
COPY packages/shared/package.json packages/shared/package.json
COPY services/catalog/package.json services/catalog/package.json
COPY services/inventory/package.json services/inventory/package.json
COPY services/checkout/package.json services/checkout/package.json
COPY services/worker/package.json services/worker/package.json
COPY services/ops-mcp/package.json services/ops-mcp/package.json
RUN npm ci

# Install & build Vite React dashboard
COPY frontend/package.json frontend/package-lock.json frontend/
RUN npm --prefix frontend ci
COPY frontend/ frontend/
RUN npm run build:frontend

# Copy backend sources and compile all workspaces
COPY packages/ packages/
COPY services/ services/
COPY src/ src/
COPY infra/ infra/
RUN npm run build && npm run typecheck

FROM node:20-alpine AS runner
WORKDIR /app

ENV NODE_ENV=production
ENV PORT=3000

COPY --from=builder /app/package.json /app/package-lock.json /app/tsconfig.base.json ./
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/packages ./packages
COPY --from=builder /app/services ./services
COPY --from=builder /app/src ./src
COPY --from=builder /app/infra ./infra
COPY --from=builder /app/frontend/dist ./frontend/dist

EXPOSE 3000

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- "http://127.0.0.1:${PORT:-3000}/health" >/dev/null || exit 1

CMD ["./node_modules/.bin/tsx", "src/dev-server.ts"]
