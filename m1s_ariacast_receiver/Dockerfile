FROM ghcr.io/home-assistant/base:3.23
RUN apk add --no-cache nodejs npm ffmpeg
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund
COPY receiver.mjs membership.mjs settings.mjs assignment-alerts.mjs settings.html ./
CMD ["/usr/bin/with-contenv", "node", "/app/receiver.mjs"]
