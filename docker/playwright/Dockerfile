FROM node:24-alpine

RUN apk add --no-cache chromium nss freetype harfbuzz ca-certificates ttf-freefont \
    && mkdir -p /workspace \
    && cd /workspace \
    && npm init -y >/dev/null \
    && npm install --ignore-scripts --no-audit --no-fund playwright-core@1.65.2

ENV PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH=/usr/bin/chromium-browser
WORKDIR /workspace
