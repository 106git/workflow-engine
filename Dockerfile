FROM node:24-bookworm-slim AS build
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY build-dashboard.mjs dashboard.js ./
RUN npm run build

FROM node:24-bookworm-slim
WORKDIR /app
COPY --from=build /app/dist ./dist
COPY gateway.ts index.html package.json ./
RUN install -d -o node -g node /data
USER node
CMD ["node", "gateway.ts"]
