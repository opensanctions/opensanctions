# Test with e.g.
# docker run -ti -p3000:3000 --rm -e ZAVOD_DATABASE_URI=postgresql://postgres:password@host.docker.internal:5432/dev -e ZAVOD_ALLOW_UNAUTHENTICATED=true zavod-ui

FROM node:24-slim AS build

ENV NODE_ENV=production
ENV NEXT_TELEMETRY_DISABLED=1

WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-fund --include=dev

COPY . .
RUN npm run build

FROM node:24-slim

LABEL org.opencontainers.image.title="Zavod UI"

# CI sets BUILD_DATE to the current day, which busts the layer cache here so
# that builds pick up Debian security fixes even when the base image tag hasn't
# moved. Keep it directly above the upgrade.
ARG BUILD_DATE=static
RUN apt-get update && apt-get upgrade -y \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && rm -rf /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/corepack \
       /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack

RUN useradd -u 10000 -s /bin/false app

ENV TZ="UTC"
ENV NODE_ENV=production
ENV NEXT_TELEMETRY_DISABLED=1
ENV HOSTNAME=0.0.0.0
ENV PORT=3000

WORKDIR /app
COPY --from=build --chown=app:app /app/.next/standalone ./
COPY --from=build --chown=app:app /app/.next/static ./.next/static

USER app
EXPOSE 3000
CMD ["node", "server.js"]
