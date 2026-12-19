FROM node:22-alpine AS builder
WORKDIR /app

COPY package.json package-lock.json tsconfig.base.json tsconfig.build.json ./
COPY packages ./packages
COPY examples ./examples

RUN npm ci --ignore-scripts
RUN npm run build

COPY live-demo/service ./live-demo/service

WORKDIR /app/live-demo/service
RUN npm install --no-audit --no-fund
RUN npm run build

FROM node:22-alpine AS runner
WORKDIR /app

ENV NODE_ENV=production
ENV PORT=4000

COPY --from=builder /app/packages ./packages
COPY --from=builder /app/node_modules/@txbus ./node_modules/@txbus
COPY --from=builder /app/live-demo/service/package.json ./live-demo/service/package.json
COPY --from=builder /app/live-demo/service/node_modules ./live-demo/service/node_modules
COPY --from=builder /app/live-demo/service/dist ./live-demo/service/dist

WORKDIR /app/live-demo/service

EXPOSE 4000
CMD ["node", "dist/server.js"]
