FROM node:26-slim AS build
ENV NEXT_TELEMETRY_DISABLED=1
WORKDIR /app
COPY package.json package-lock.json /app/
RUN npm ci --no-fund
COPY . /app
RUN npm run build && npm prune --omit=dev --no-fund

FROM node:26-slim
LABEL org.opencontainers.image.title="kontrol"
LABEL org.opencontainers.image.source="https://github.com/opensanctions/opensanctions"
ENV NODE_ENV=production \
    NEXT_TELEMETRY_DISABLED=1 \
    TZ="UTC"
# CI sets BUILD_DATE to the current day, which busts the layer cache here so
# the daily rebuild picks up Debian security fixes even when the base image
# tag hasn't moved. Keep it directly above the upgrade.
ARG BUILD_DATE=static
# The app and the jobs run node directly, so npm only adds scanner findings.
RUN apt-get update && apt-get upgrade -y \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && rm -rf /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/corepack \
       /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack
RUN useradd -u 10000 -s /bin/false app
WORKDIR /app
COPY --from=build /app /app
RUN mkdir -p /app/.next/cache && chown -R app:app /app/.next/cache
USER app
EXPOSE 3000
CMD ["node_modules/.bin/next", "start"]
