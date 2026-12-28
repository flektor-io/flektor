ARG NODE_VERSION=22.13.0
FROM --platform=$TARGETPLATFORM node:${NODE_VERSION}-bookworm-slim AS prepare

ARG TARGETARCH
ARG FLEKTOR_TARGET_TRIPLE
WORKDIR /opt/flektor

COPY .build/flektor-sdk.tgz /tmp/flektor-sdk.tgz
COPY .build/runtime-assets/ /opt/flektor/source-assets/

RUN npm init --yes >/dev/null \
    && npm install --no-audit --no-fund --no-save /tmp/flektor-sdk.tgz \
    && rm -rf node_modules/@flektor-io/runtime-* \
    && case "$TARGETARCH:$FLEKTOR_TARGET_TRIPLE" in \
         amd64:x86_64-unknown-linux-gnu|arm64:aarch64-unknown-linux-gnu) ;; \
         *) echo "Unsupported target: $TARGETARCH / $FLEKTOR_TARGET_TRIPLE" >&2; exit 1 ;; \
       esac

ENV FLEKTOR_NATIVE_RUNTIME_ASSET_DIR=/opt/flektor/source-assets
RUN npx --no-install flektor runtime prepare \
      --profile service \
      --target "$FLEKTOR_TARGET_TRIPLE" \
      --output /opt/flektor/runtime \
    && chmod -R a-w /opt/flektor/runtime

FROM node:${NODE_VERSION}-bookworm-slim AS runtime
ENV NODE_ENV=production \
    PORT=3000 \
    FLEKTOR_CACHE_DIR=/var/cache/flektor \
    FLEKTOR_NATIVE_RUNTIME_ASSET_DIR=/opt/flektor/runtime \
    FLEKTOR_DISABLE_NATIVE_RUNTIME_DOWNLOAD=1
WORKDIR /app

COPY --from=prepare --chown=node:node /opt/flektor/node_modules ./node_modules
COPY --from=prepare --chown=root:root /opt/flektor/runtime /opt/flektor/runtime
COPY --chown=node:node package.json ./package.json
COPY --chown=node:node workflows.yaml ./workflows.yaml
COPY --chown=node:node src/ ./src/
COPY --chown=node:node scripts/smoke-client.mjs ./scripts/smoke-client.mjs

RUN chmod -R a-w /opt/flektor/runtime \
    && mkdir -p /var/cache/flektor \
    && chown node:node /var/cache/flektor

USER node:node
EXPOSE 3000
STOPSIGNAL SIGTERM
CMD ["node", "src/main.mjs"]
