# syntax=docker/dockerfile:1
#
# The web app: `next build` with output "standalone" makes a self-contained
# server (.next/standalone) that needs only Node, not node_modules.
#   docker build -t deliverit/web .

# Same major as web/.nvmrc and CI.
FROM node:24-alpine AS deps
WORKDIR /app
# Dependencies first, in their own layer: only rebuilt when the lock changes.
COPY package.json package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci

FROM node:24-alpine AS build
WORKDIR /app
# Read by `next build`: the rewrite's target (next.config.ts) and the
# browser-side settings (NEXT_PUBLIC_*) are fixed into the build.
ARG GATEWAY_URL=http://gateway:8080
ARG NEXT_PUBLIC_WS_URL=ws://localhost:8080
ARG NEXT_PUBLIC_GRAFANA_URL=http://localhost:3000
ENV GATEWAY_URL=$GATEWAY_URL \
    NEXT_PUBLIC_WS_URL=$NEXT_PUBLIC_WS_URL \
    NEXT_PUBLIC_GRAFANA_URL=$NEXT_PUBLIC_GRAFANA_URL \
    NEXT_TELEMETRY_DISABLED=1
COPY --from=deps /app/node_modules node_modules
COPY . .
RUN npm run build

FROM node:24-alpine
WORKDIR /app
ENV NODE_ENV=production PORT=3001 HOSTNAME=0.0.0.0 NEXT_TELEMETRY_DISABLED=1
# The standalone server, plus the static files it doesn't copy itself.
COPY --from=build --chown=node:node /app/.next/standalone ./
COPY --from=build --chown=node:node /app/.next/static .next/static
COPY --from=build --chown=node:node /app/public public
USER node
EXPOSE 3001
CMD ["node", "server.js"]
